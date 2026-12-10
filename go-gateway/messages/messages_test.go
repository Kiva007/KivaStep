package messages

import (
	"errors"
	"io"
	"strings"
	"testing"
)

const (
	model = "step-5"
	start = `{"type":"message_start","message":{"type":"message","role":"assistant","model":"step-5","id":"synthetic-message","usage":{"input_tokens":12,"output_tokens":0,"cache_read_input_tokens":8,"cache_creation_input_tokens":0}}}`
	delta = `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":20,"output_tokens":2}}`
	stop  = `{"type":"message_stop"}`
)

func wire(event, data string) string {
	return "event: " + event + "\ndata: " + data + "\n\n"
}

func consumeAll(t *testing.T, d *SSEDecoder) {
	t.Helper()
	for {
		_, err := d.Next()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Fatalf("decoding fixture: %v", err)
		}
	}
}

func diagnosticValue(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func TestMessagesLosslessTerminalUsage(t *testing.T) {
	const comment = ": keepalive\r\n\r\n"
	rawStart := wire("message_start", start)
	const rawDelta = "event: message_delta\r\ndata: {\"type\":\"message_delta\",\r\ndata: \"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"input_tokens\":20,\"output_tokens\":2}}\r\n\r\n"
	rawStop := wire("message_stop", stop)
	o := NewObserver(model)
	o.SetRequestHeaderID("fixture-header:1")
	o.SetRequestHeaderID("not a valid header")
	if o.UpstreamID() != "fixture-header:1" {
		t.Fatal("transport ID validation failed")
	}
	s := NewSSEDecoder(strings.NewReader(comment+rawStart+rawDelta+rawStop+"unexpected trailer"), o)
	for index, raw := range []string{comment, rawStart, rawDelta, rawStop} {
		f, err := s.Next()
		if err != nil || string(f.Raw) != raw || f.HasEvent != (index != 0) {
			t.Fatalf("frame %d lost native bytes: %#v / %v", index, f, err)
		}
		u, complete := o.Result()
		if index != 3 {
			if complete {
				t.Fatal("usage became final before message_stop")
			}
		} else {
			count, priced := u.ChatCounts()
			if !complete || !priced || count != (ChatCounts{Input: 28, Output: 2, CachedInput: 8}) {
				t.Fatalf("wrong cumulative/cache accounting: usage=%+v counts=%+v", u, count)
			}
		}
	}
	if _, err := s.Next(); !errors.Is(err, io.EOF) {
		t.Fatal("read past terminal native event")
	}
	d := o.Diagnostic()
	if d.CompleteEvents != 3 || !d.ParserSawStop || !d.ObserverDone || d.Reason != nil ||
		o.UpstreamID() != "synthetic-message" {
		t.Fatalf("unexpected completion diagnostic: %+v", d)
	}
}

func TestMessagesRejectsCounterAndTerminalConflicts(t *testing.T) {
	const partial = `{"type":"message_delta","delta":{"stop_reason":null},"usage":{"input_tokens":13,"output_tokens":1}}`
	cases := []struct {
		name, body, reason, field string
		ordinal                   int
	}{
		{"early_input_growth", wire("message_delta", partial), "fixed_counter_changed", "input_tokens", 2},
		{"terminal_input_decreased", wire("message_delta", strings.Replace(delta, `"input_tokens":20`, `"input_tokens":11`, 1)), "counter_decrease", "input_tokens", 2},
		{"terminal_cache_changed", wire("message_delta", strings.Replace(delta, `"input_tokens":20`, `"cache_read_input_tokens":10`, 1)), "fixed_counter_changed", "cache_read_input_tokens", 2},
		{"duplicate_terminal", wire("message_delta", delta) + wire("message_delta", delta), "duplicate_terminal_delta", "", 3},
		{"terminal_output_missing", wire("message_delta", strings.Replace(delta, `,"output_tokens":2`, "", 1)), "terminal_output_missing", "output_tokens", 2},
		{"terminal_output_float", wire("message_delta", strings.Replace(delta, `"output_tokens":2`, `"output_tokens":2.0`, 1)), "invalid_counter", "output_tokens", 2},
		{"terminal_output_boolean", wire("message_delta", strings.Replace(delta, `"output_tokens":2`, `"output_tokens":true`, 1)), "invalid_counter", "output_tokens", 2},
		{"terminal_output_null", wire("message_delta", strings.Replace(delta, `"output_tokens":2`, `"output_tokens":null`, 1)), "invalid_counter", "output_tokens", 2},
		{"terminal_output_overflow", wire("message_delta", strings.Replace(delta, `"output_tokens":2`, `"output_tokens":2147483648`, 1)), "invalid_counter", "output_tokens", 2},
		{"unknown_event", wire("synthetic-text-not-for-logging", `{"type":"synthetic-text-not-for-logging"}`), "unknown_event", "", 2},
		{"stop_without_delta", "", "stop_without_terminal_delta", "", 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := NewObserver(model)
			s := NewSSEDecoder(strings.NewReader(wire("message_start", start)+c.body+wire("message_stop", stop)), o)
			consumeAll(t, s)
			_, ok := o.Result()
			d := o.Diagnostic()
			if ok || !o.Invalid() || diagnosticValue(d.Stage) != "observer" ||
				diagnosticValue(d.Reason) != c.reason || diagnosticValue(d.Field) != c.field ||
				d.EventOrdinal == nil || *d.EventOrdinal != c.ordinal || !d.ParserSawStop || d.ObserverDone {
				t.Fatalf("untrusted result or wrong diagnostic: %+v valid=%t", d, ok)
			}
			if c.name == "unknown_event" && diagnosticValue(d.Event) != "other" {
				t.Fatal("untrusted event text included in diagnostic")
			}
		})
	}
}

func TestMessagesCacheMissingAndCreationAreUnpriced(t *testing.T) {
	for _, c := range []struct {
		name, startFixture string
		read, create       OptionalCount
	}{
		{"missing_write", strings.Replace(start, `,"cache_creation_input_tokens":0`, "", 1), OptionalCount{8, true}, OptionalCount{}},
		{"missing_read", strings.Replace(start, `,"cache_read_input_tokens":8`, "", 1), OptionalCount{}, OptionalCount{0, true}},
		{"positive_write", strings.Replace(start, `"cache_creation_input_tokens":0`, `"cache_creation_input_tokens":3`, 1), OptionalCount{8, true}, OptionalCount{3, true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := NewObserver(model)
			s := NewSSEDecoder(strings.NewReader(wire("message_start", c.startFixture)+wire("message_delta", delta)+wire("message_stop", stop)), o)
			consumeAll(t, s)
			u, complete := o.Result()
			_, priced := u.ChatCounts()
			if !complete || priced || u.UncachedInput != 20 || u.Output != 2 ||
				u.CacheRead != c.read || u.CacheCreation != c.create {
				t.Fatalf("wrong observed/unpriced usage: %+v complete=%t priced=%t", u, complete, priced)
			}
		})
	}
}

func TestMessagesMalformedAndTruncatedFraming(t *testing.T) {
	for _, c := range []struct {
		name, suffix, reason string
		hardError            bool
	}{
		{"no_stop", "", "eof_before_stop", false},
		{"complete_line_in_open_frame", "event: message_stop\ndata: " + stop + "\n", "partial_frame_eof", false},
		{"partial_line", "event: message_stop\ndata: " + stop, "partial_line", true},
		{"missing_event", "data: " + stop + "\n\n", "event_name_missing", true},
		{"name_mismatch", wire("ping", stop), "event_type_mismatch", true},
		{"empty_name_missing_type", wire("", "{}"), "event_type_mismatch", true},
		{"nonobject", wire("message_stop", "[]"), "payload_not_object", true},
		{"bad_json", wire("message_stop", "{"), "invalid_json", true},
		{"bad_utf8", wire("message_stop", "{\"type\":\"message_stop\",\"x\":\"\xff\"}"), "invalid_json", true},
		{"bad_name_encoding", wire("messagé", stop), "invalid_event_name_encoding", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			o := NewObserver(model)
			s := NewSSEDecoder(strings.NewReader(wire("message_start", start)+wire("message_delta", delta)+c.suffix), o)
			for i := 0; i < 2; i++ {
				if _, err := s.Next(); err != nil {
					t.Fatal(err)
				}
			}
			f, err := s.Next()
			var parse ParserError
			if len(f.Raw) != 0 || c.hardError && (!errors.As(err, &parse) || parse.Code != c.reason) ||
				!c.hardError && !errors.Is(err, io.EOF) {
				t.Fatalf("bad frame or classification: %+v / %v", f, err)
			}
			_, ok := o.Result()
			d := o.Diagnostic()
			if ok || d.CompleteEvents != 2 || d.ParserSawStop || diagnosticValue(d.Stage) != "parser" ||
				diagnosticValue(d.Reason) != c.reason || d.EventOrdinal == nil || *d.EventOrdinal != 3 {
				t.Fatalf("truncation turned into completion or lost diagnostics: %+v", d)
			}
		})
	}
}

func TestMessagesErrorFrameEndsStreamUnsettled(t *testing.T) {
	o := NewObserver(model)
	f := wire("error", `{"type":"error","error":{"message":"not for diagnostics"}}`)
	s := NewSSEDecoder(strings.NewReader(f+wire("message_stop", stop)), o)
	frame, err := s.Next()
	if err != nil || !frame.HasEvent || frame.Event != "error" || string(frame.Raw) != f {
		t.Fatalf("native upstream error did not forward intact: %+v / %v", frame, err)
	}
	if _, err := s.Next(); !errors.Is(err, io.EOF) {
		t.Fatal("read past terminal upstream error")
	}
	if _, ok := o.Result(); ok || diagnosticValue(o.Diagnostic().Reason) != "upstream_error_event" {
		t.Fatal("upstream error became final accounting")
	}
}

func TestMessagesFrameAndStreamLimits(t *testing.T) {
	const exactSize = MaxEventBytes - 3 // ':' and the two newline bytes
	exact := ":" + strings.Repeat("x", exactSize) + "\n\n"
	o := NewObserver(model)
	s := NewSSEDecoder(strings.NewReader(strings.Repeat(exact, MaxStreamBytes/MaxEventBytes)+":\n\n"), o)
	for i := 0; i < MaxStreamBytes/MaxEventBytes; i++ {
		f, err := s.Next()
		if err != nil || len(f.Raw) != MaxEventBytes {
			t.Fatalf("exact limit rejected at frame %d: %v", i, err)
		}
	}
	if _, err := s.Next(); err == nil || err.Error() != "stream_size_limit" {
		t.Fatalf("stream limit: %v", err)
	}

	for _, bad := range []string{":" + strings.Repeat("x", exactSize+1) + "\n\n",
		":" + strings.Repeat("x", MaxEventBytes+1) + "\n\n"} {
		o := NewObserver(model)
		s := NewSSEDecoder(strings.NewReader(bad), o)
		if _, err := s.Next(); err == nil || err.Error() != "event_size_limit" {
			t.Fatalf("event size limit: %v", err)
		}
	}
}

func TestMessagesNonStreamingObservesOnlyCompleteResponse(t *testing.T) {
	const good = `{"type":"message","role":"assistant","model":"step-5","id":"nonstream-fixture","stop_reason":"tool_use","usage":{"input_tokens":7,"output_tokens":3,"cache_read_input_tokens":2,"cache_creation_input_tokens":0}}`
	o := NewObserver(model)
	if err := o.ObserveMessage([]byte(good)); err != nil {
		t.Fatal(err)
	}
	u, ok := o.Result()
	c, priced := u.ChatCounts()
	if !ok || !priced || c != (ChatCounts{Input: 9, Output: 3, CachedInput: 2}) || o.UpstreamID() != "nonstream-fixture" {
		t.Fatalf("wrong nonstream completion: %+v %+v", u, c)
	}

	o = NewObserver(model)
	if err := o.ObserveMessage([]byte(strings.Replace(good, `"tool_use"`, "null", 1))); err != nil || !o.Invalid() {
		t.Fatalf("non-terminal message accepted: %v", err)
	}
	d := o.Diagnostic()
	if diagnosticValue(d.Reason) != "unsupported_stop_reason" || d.Event != nil {
		t.Fatalf("nonstream diagnostics misattributed: %+v", d)
	}
	o = NewObserver(model)
	if err := o.ObserveMessage([]byte("[")); err == nil || err.Error() != "invalid_json" {
		t.Fatalf("malformed nonstream result: %v", err)
	}
}
