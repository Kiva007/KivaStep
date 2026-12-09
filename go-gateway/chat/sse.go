package chat

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

const (
	maxEvent  = 64 << 10
	maxStream = 16 << 20
)

var errInvalidSSE = errors.New("invalid or oversized SSE event")

type events struct {
	r     *bufio.Reader
	total int
}

func newEvents(r io.Reader) *events { return &events{r: bufio.NewReaderSize(r, 4096)} }

func (s *events) next() ([]byte, error) {
	var event []byte
	size, parts := 0, 0
	for {
		line, err := s.r.ReadSlice('\n')
		size += len(line)
		s.total += len(line)
		if size > maxEvent || s.total > maxStream {
			return nil, errInvalidSSE
		}
		if err == bufio.ErrBufferFull {
			// ReadSlice's bytes are invalidated by the next call. Store an
			// incomplete line only, not all upstream output.
			prefix := append([]byte(nil), line...)
			for err == bufio.ErrBufferFull {
				line, err = s.r.ReadSlice('\n')
				size += len(line)
				s.total += len(line)
				if size > maxEvent || s.total > maxStream {
					return nil, errInvalidSSE
				}
				prefix = append(prefix, line...)
			}
			line = prefix
		}
		if err != nil {
			if err == io.EOF && len(line) != 0 {
				return nil, errInvalidSSE // partial line, not a complete SSE event
			}
			return nil, err // never synthesize an event or [DONE] on EOF
		}
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			if parts > 0 {
				return event, nil
			}
			size = 0
		} else if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data, _ = bytes.CutPrefix(data, []byte(" "))
			if parts > 0 {
				event = append(event, '\n')
			}
			event = append(event, data...)
			parts++
		}
	}
}

func wrapFrame(data []byte) []byte {
	// Ordinary events are byte-preserving after the Python gateway's
	// canonical "data: " prefix, LF terminator and blank delimiter. Keep
	// each line's data prefix for a multi-line payload (valid native SSE).
	var out bytes.Buffer
	for _, line := range bytes.Split(data, []byte("\n")) {
		fmt.Fprintf(&out, "data: %s\n", line)
	}
	out.WriteByte('\n')
	return out.Bytes()
}
