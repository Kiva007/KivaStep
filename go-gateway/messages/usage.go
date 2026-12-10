// Package messages observes the native Step Plan Messages protocol. It does
// not translate Chat completions, contact an upstream, or own a ledger.
package messages

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"
)

const MaxJSONBytes = 1 << 20

type OptionalCount struct {
	Value   int64
	Present bool
}

type Usage struct {
	UncachedInput int64
	Output        int64
	CacheRead     OptionalCount
	CacheCreation OptionalCount
}

// ChatCounts uses disjoint Anthropic input components. A missing cache
// counter or nonzero cache creation is observed but not priced by the
// current three-tier table. Never book it at zero.
type ChatCounts struct {
	Input, Output, CachedInput int64
}

func (u Usage) ChatCounts() (ChatCounts, bool) {
	if !u.CacheRead.Present || !u.CacheCreation.Present || u.CacheCreation.Value != 0 {
		return ChatCounts{}, false
	}
	return ChatCounts{
		Input:       u.UncachedInput + u.CacheRead.Value,
		Output:      u.Output,
		CachedInput: u.CacheRead.Value,
	}, true
}

type Diagnostic struct {
	Stage          *string `json:"stage"`
	Reason         *string `json:"reason"`
	EventOrdinal   *int    `json:"event_ordinal"`
	Event          *string `json:"event"`
	Field          *string `json:"field"`
	CompleteEvents int     `json:"complete_events"`
	ParserSawStop  bool    `json:"parser_saw_stop"`
	ObserverDone   bool    `json:"observer_done"`
}

const (
	inputIndex = iota
	outputIndex
	cacheReadIndex
	cacheCreationIndex
)

var usageFields = [...]string{
	"input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens",
}

type issue struct {
	stage, reason, event, field string
	ordinal                     int
}

type Observer struct {
	model, messageID, headerID string
	counts                    [len(usageFields)]OptionalCount
	started, terminal, done   bool
	invalid                   bool
	completeEvents            int
	parserSawStop              bool
	firstIssue                 issue
}

// NewObserver creates an observer for a single request.
func NewObserver(model string) *Observer { return &Observer{model: model} }

// SetRequestHeaderID stores a syntactically safe transport ID; once a valid
// message_start or complete non-stream message is seen, its ID takes priority.
func (o *Observer) SetRequestHeaderID(id string) {
	if len(id) == 0 || len(id) > 160 {
		return
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			c == '_' || c == '.' || c == ':' || c == '-') {
			return
		}
	}
	o.headerID = id
}

func (o *Observer) UpstreamID() string {
	if o.messageID != "" {
		return o.messageID
	}
	return o.headerID
}

func (o *Observer) Invalid() bool { return o.invalid }

func knownEvent(event string) bool {
	switch event {
	case "ping", "message_start", "message_delta", "message_stop", "content_block_start",
		"content_block_delta", "content_block_stop", "error":
		return true
	default:
		return false
	}
}

func (o *Observer) note(stage, reason, event, field string, ordinal int) {
	if o.firstIssue.reason != "" {
		return
	}
	if stage == "observer" && (event != "" || o.completeEvents > 0) && !knownEvent(event) {
		event = "other"
	}
	o.firstIssue = issue{stage, reason, event, field, ordinal}
}

func (o *Observer) reject(reason, event, field string) {
	o.note("observer", reason, event, field, o.completeEvents)
	o.invalid = true
}

func (o *Observer) parserIssue(reason string) {
	o.note("parser", reason, "", "", o.completeEvents+1)
}

func (o *Observer) Diagnostic() Diagnostic {
	d := Diagnostic{
		CompleteEvents: o.completeEvents,
		ParserSawStop:  o.parserSawStop,
		ObserverDone:   o.done,
	}
	i := o.firstIssue
	if i.reason != "" {
		d.Stage, d.Reason, d.EventOrdinal = &i.stage, &i.reason, &i.ordinal
		if i.event != "" {
			d.Event = &i.event
		}
		if i.field != "" {
			d.Field = &i.field
		}
	}
	return d
}

type object map[string]json.RawMessage

func jsonObject(raw []byte) (object, bool) {
	raw = bytes.TrimSpace(raw)
	var m object
	if len(raw) == 0 || raw[0] != '{' || json.Unmarshal(raw, &m) != nil {
		return nil, false
	}
	return m, true
}

func stringValue(raw []byte) string {
	var s string
	_ = json.Unmarshal(raw, &s)
	return s
}

func finalReason(raw []byte) bool {
	switch stringValue(raw) {
	case "end_turn", "stop_sequence", "tool_use", "max_tokens":
		return true
	default:
		return false
	}
}

func (o *Observer) identity(m object) bool {
	return stringValue(m["type"]) == "message" && stringValue(m["role"]) == "assistant" &&
		stringValue(m["model"]) == o.model && stringValue(m["id"]) != ""
}

func (o *Observer) update(usage object, event string, allowInputGrowth bool) {
	if usage == nil {
		o.reject("usage_not_object", event, "")
		return
	}
	for idx, name := range usageFields {
		raw, found := usage[name]
		if !found {
			continue
		}
		var v int64
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) ||
			json.Unmarshal(raw, &v) != nil || v < 0 || v > (1<<31)-1 {
			o.reject("invalid_counter", event, name)
			return
		}
		old := o.counts[idx]
		if old.Present && v < old.Value {
			o.reject("counter_decrease", event, name)
			return
		}
		if old.Present && v != old.Value && idx != outputIndex && !(allowInputGrowth && idx == inputIndex) {
			o.reject("fixed_counter_changed", event, name)
			return
		}
		o.counts[idx] = OptionalCount{Value: v, Present: true}
	}
}

// ObserveMessage accepts one complete non-stream response. The caller must
// also verify transport status/content and retain its whole-response deadline.
func (o *Observer) ObserveMessage(raw []byte) error {
	if len(raw) > MaxJSONBytes {
		return ParserError{Code: "response_size_limit"}
	}
	raw = bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return ParserError{Code: "invalid_json"}
	}
	m, ok := jsonObject(raw)
	if !ok {
		return ParserError{Code: "payload_not_object"}
	}
	if o.started || o.done || o.invalid || !o.identity(m) {
		o.reject("invalid_message_identity_or_state", "", "")
		return nil
	}
	o.messageID = stringValue(m["id"])
	if !finalReason(m["stop_reason"]) {
		o.reject("unsupported_stop_reason", "", "")
		return nil
	}
	u, _ := jsonObject(m["usage"])
	o.update(u, "", false)
	o.done = true
	return nil
}

func (o *Observer) event(event string, m object) {
	o.completeEvents++
	o.parserSawStop = o.parserSawStop || event == "message_stop"
	if o.invalid {
		return
	}
	if o.done {
		o.reject("event_after_stop", event, "")
		return
	}
	switch {
	case event == "ping":
	case event == "message_start":
		message, _ := jsonObject(m["message"])
		switch {
		case o.started:
			o.reject("duplicate_start", event, "")
		case message == nil || stringValue(message["type"]) != "message":
			o.reject("invalid_start_message", event, "")
		case stringValue(message["role"]) != "assistant":
			o.reject("invalid_start_role", event, "")
		case stringValue(message["model"]) != o.model:
			o.reject("start_model_mismatch", event, "")
		case stringValue(message["id"]) == "":
			o.reject("invalid_start_id", event, "")
		default:
			o.messageID = stringValue(message["id"])
			o.started = true
			u, _ := jsonObject(message["usage"])
			o.update(u, event, false)
		}
	case event == "error":
		o.reject("upstream_error_event", event, "")
	case !o.started:
		o.reject("event_before_start", event, "")
	case event == "message_delta":
		delta, _ := jsonObject(m["delta"])
		u, _ := jsonObject(m["usage"])
		if delta == nil {
			o.reject("delta_not_object", event, "")
			return
		}
		if u == nil {
			o.reject("usage_not_object", event, "")
			return
		}
		reason := delta["stop_reason"]
		if reason != nil && !bytes.Equal(bytes.TrimSpace(reason), []byte("null")) {
			switch {
			case !finalReason(reason):
				o.reject("unsupported_stop_reason", event, "")
				return
			case o.terminal:
				o.reject("duplicate_terminal_delta", event, "")
				return
			case u["output_tokens"] == nil:
				o.reject("terminal_output_missing", event, "output_tokens")
				return
			}
			o.terminal = true
		} else if o.terminal {
			o.reject("delta_after_terminal_delta", event, "")
			return
		}
		o.update(u, event, o.terminal)
	case event == "message_stop":
		o.done = o.terminal
		if !o.done {
			o.reject("stop_without_terminal_delta", event, "")
		}
	case event == "content_block_start" || event == "content_block_delta" || event == "content_block_stop":
		if o.terminal {
			o.reject("content_after_terminal_delta", event, "")
		}
	default:
		o.reject("unknown_event", event, "")
	}
}

// Result never infers final usage on EOF or from a terminal delta alone.
func (o *Observer) Result() (Usage, bool) {
	c := o.counts
	if o.invalid || !o.done || !c[inputIndex].Present || !c[outputIndex].Present {
		return Usage{}, false
	}
	return Usage{
		UncachedInput: c[inputIndex].Value,
		Output:        c[outputIndex].Value,
		CacheRead:     c[cacheReadIndex],
		CacheCreation: c[cacheCreationIndex],
	}, true
}
