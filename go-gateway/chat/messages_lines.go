package chat

import (
	"bufio"
	"context"
	"errors"
	"io"
)

// Python still owns Messages framing, parser errors, event identity,
// raw downstream bytes, observe/settle policy and terminal recognition.
// The worker never unmarshals, labels or synthesizes an upstream event.
func relayMessagesLines(
	ctx context.Context, next <-chan struct{}, session *session,
	write func(byte, []byte) error, fail func(string),
) {
	r := bufio.NewReaderSize(sessionReader{session}, 4096)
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
		if ended {
			_ = write(wireEnd, nil)
			return
		}
		line, err := boundedRawLine(r, maxEvent+1)
		// HTTPResponse.readline exposes short fixed-length EOF to
		// the existing Python Messages parser. Preserve its partial
		// line/event vs no-frame diagnostic; chunked short reads remain
		// upstream transport errors.
		eof := errors.Is(err, io.EOF) ||
			(errors.Is(err, io.ErrUnexpectedEOF) && session.resp.ContentLength >= 0)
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
		// Hand Python the exact bounded bytes including CR/LF, empty
		// logical lines and the one explicitly truncated line.
		if write(wireLine, line) != nil {
			return
		}
	}
}

// Bound a private IPC record at the exact legacy readline(MAX_EVENT+1)
// size. If it is overlarge, the Python parser records the specific reason.
func boundedRawLine(r *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		part, err := r.ReadSlice('\n')
		left := limit - len(line)
		if len(part) >= left {
			return append(line, part[:left]...), nil
		}
		line = append(line, part...)
		if err != bufio.ErrBufferFull {
			return line, err
		}
	}
}
