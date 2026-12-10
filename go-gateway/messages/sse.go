package messages

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"unicode/utf8"
)

const (
	MaxEventBytes  = 1 << 16
	MaxStreamBytes = 16 << 20
)

// ParserError exposes a bounded diagnostic code without raw JSON or text.
type ParserError struct{ Code string }

func (e ParserError) Error() string { return e.Code }

// Frame is an intact iteration unit, including the blank line terminator.
// HasEvent is false for comments or other complete frames without data.
type Frame struct {
	Raw      []byte
	Event    string
	HasEvent bool
}

// SSEDecoder validates framing and updates Observer before yielding each
// frame. The gateway must finalize its ledger BEFORE it forwards a yielded
// message_stop, and never synthesize a terminal event on EOF.
type SSEDecoder struct {
	reader      *bufio.Reader
	observer    *Observer
	total       int
	terminated  bool
}

func NewSSEDecoder(r io.Reader, observer *Observer) *SSEDecoder {
	return &SSEDecoder{reader: bufio.NewReaderSize(r, MaxEventBytes+1), observer: observer}
}

func (d *SSEDecoder) fail(code string, invalid bool) (Frame, error) {
	d.observer.parserIssue(code)
	if invalid {
		d.observer.invalid = true
	}
	d.terminated = true
	return Frame{}, ParserError{Code: code}
}

// Next returns io.EOF after stop, error-event, or EOF at a complete line
// boundary. In the last case Diagnostic distinguishes truncation from a
// normal terminal frame. It never returns a partial frame.
func (d *SSEDecoder) Next() (Frame, error) {
	if d.terminated {
		return Frame{}, io.EOF
	}
	var frame, data []byte
	var event string
	eventSet, dataSet := false, false
	for {
		line, err := d.reader.ReadSlice('\n')
		if err != nil && err != io.EOF && err != bufio.ErrBufferFull {
			d.terminated = true
			return Frame{}, err
		}
		if len(line) == 0 && err == io.EOF {
			code := "eof_before_stop"
			if len(frame) != 0 {
				code = "partial_frame_eof"
			}
			d.observer.parserIssue(code)
			d.terminated = true
			return Frame{}, io.EOF
		}
		d.total += len(line)
		switch {
		case len(frame)+len(line) > MaxEventBytes:
			return d.fail("event_size_limit", false)
		case d.total > MaxStreamBytes:
			return d.fail("stream_size_limit", false)
		case !bytes.HasSuffix(line, []byte("\n")):
			return d.fail("partial_line", false)
		}
		frame = append(frame, line...)
		field := bytes.TrimRight(line, "\r\n")
		if len(field) == 0 {
			if !dataSet {
				return Frame{Raw: frame}, nil
			}
			data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
			if !utf8.Valid(data) || !json.Valid(data) {
				return d.fail("invalid_json", false)
			}
			payload, ok := jsonObject(data)
			if !ok {
				return d.fail("payload_not_object", true)
			}
			if !eventSet {
				return d.fail("event_name_missing", true)
			}
			var kind *string
			if json.Unmarshal(payload["type"], &kind) != nil || kind == nil || *kind != event {
				return d.fail("event_type_mismatch", true)
			}
			d.observer.event(event, payload)
			if event == "message_stop" || event == "error" {
				d.terminated = true
			}
			return Frame{Raw: frame, Event: event, HasEvent: true}, nil
		}
		name, value, ok := bytes.Cut(field, []byte(":"))
		if !ok {
			continue
		}
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(name) {
		case "event":
			for _, b := range value {
				if b > 0x7f {
					return d.fail("invalid_event_name_encoding", false)
				}
			}
			event, eventSet = string(value), true
		case "data":
			if dataSet {
				data = append(data, '\n')
			}
			data = append(data, value...)
			dataSet = true
		}
	}
}
