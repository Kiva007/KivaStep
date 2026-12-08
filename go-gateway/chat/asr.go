package chat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/textproto"
	"strings"
)

const (
	maxASRUpload = 2_560_000 + 4096
	maxASRLine   = 128 << 10
)

func hasRawChunked(raw []byte) bool {
	reader := textproto.NewReader(bufio.NewReader(bytes.NewReader(raw)))
	if _, err := reader.ReadLine(); err != nil {
		return false
	}
	headers, err := reader.ReadMIMEHeader()
	if err != nil {
		return false
	}
	for _, value := range headers.Values("Transfer-Encoding") {
		for token := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "chunked") {
				return true
			}
		}
	}
	return false
}

// ASR transport relays raw SSE input lines (not events) on demand. Existing
// Python code owns JSON, duplicate detection, the total stream cap, terminal
// interpretation, all accounting, and the public event formatting.
func serveASR(ctx context.Context, next <-chan struct{}, transport *chatTransport,
	body []byte, key string, write func(byte, []byte) error, fail func(string)) {
	stopProgress := audioProgress(ctx, transport.asrTimeout, write)
	defer stopProgress()
	reply, err := transport.openAudio(ctx, body, key, transport.asrEndpoint, "text/event-stream", transport.asrTimeout, true)
	if err != nil {
		if ctx.Err() == nil {
			fail(workerFailure(err))
		}
		return
	}
	defer reply.close()
	if reply.head.Status < 200 || reply.head.Status >= 300 {
		head, _ := json.Marshal(ttsHead{Status: reply.head.Status})
		_ = write(wireHTTP, append(head, '\n'))
		return
	}
	head, _ := json.Marshal(reply.head)
	if write(wireHeaders, head) != nil {
		return
	}
	r := bufio.NewReaderSize(reply.body, 4096)
	ended := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-next:
		}
		if ctx.Err() != nil {
			return
		}
		if reply.framing != nil || reply.body == nil {
			fail("upstream_unavailable")
			return
		}
		if ended {
			_ = write(wireEnd, nil)
			return
		}
		line, err := boundedRawLine(r, maxASRLine+1)
		eof := errors.Is(err, io.EOF) ||
			(errors.Is(err, io.ErrUnexpectedEOF) && reply.contentLength >= 0)
		if err != nil && !eof {
			if ctx.Err() == nil {
				fail(workerFailure(err))
			}
			return
		}
		if eof && len(line) == 0 {
			_ = write(wireEnd, nil)
			return
		}
		ended = eof
		if write(wireLine, line) != nil {
			return
		}
	}
}
