package chat

import (
	"bytes"
	"encoding/json"
	"regexp"
)

type Usage struct {
	Input  int64  `json:"input"`
	Output int64  `json:"output"`
	Cached *int64 `json:"cached_input"`
}

var safeID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,160}$`)

type observation struct {
	requested, model, responseID, headerID string
	usage                                  *Usage
	lastKnownCached                        *int64
	conflict, zeroPending, done            bool
	frames, usageFrames, zeroPlaceholders  int
	firstIssue                             string
}

func (o *observation) issue(code string) {
	o.conflict = true
	if o.firstIssue == "" {
		o.firstIssue = code
	}
}

func obj(v json.RawMessage) (map[string]json.RawMessage, bool) {
	var m map[string]json.RawMessage
	err := json.Unmarshal(v, &m)
	return m, err == nil && m != nil
}

func null(v json.RawMessage) bool { return len(v) == 0 || bytes.Equal(v, []byte("null")) }

func stringValue(v json.RawMessage) string {
	var s string
	_ = json.Unmarshal(v, &s)
	return s
}

func counter(v json.RawMessage) (int64, bool) {
	if null(v) {
		return 0, false
	}
	var n int64
	err := json.Unmarshal(v, &n)
	return n, err == nil && n >= 0 && n <= (1<<31)-1
}

func parseUsage(v json.RawMessage) (*Usage, bool) {
	m, ok := obj(v)
	if !ok {
		return nil, false
	}
	p, pOK := counter(m["prompt_tokens"])
	c, cOK := counter(m["completion_tokens"])
	t, tOK := counter(m["total_tokens"])
	if !pOK || !cOK || !tOK || p+c != t {
		return nil, false
	}
	details, _ := obj(m["prompt_tokens_details"])
	var cached *int64
	for _, source := range []json.RawMessage{details["cached_tokens"], m["cached_tokens"]} {
		if null(source) {
			continue
		}
		count, ok := counter(source)
		if !ok || count > p || (cached != nil && count != *cached) {
			return nil, false
		}
		cached = &count
	}
	return &Usage{Input: p, Output: c, Cached: cached}, true
}

func falsey(v json.RawMessage) bool {
	// Matches Python bool() for valid JSON, including a numeric zero.
	var a any
	_ = json.Unmarshal(v, &a)
	switch v := a.(type) {
	case nil:
		return true
	case bool:
		return !v
	case float64:
		return v == 0
	case string:
		return v == ""
	case []any:
		return len(v) == 0
	case map[string]any:
		return len(v) == 0
	default:
		return false
	}
}

// consume observes all model events, even usage-only events hidden downstream.
func (o *observation) consume(data []byte) (usageOnly bool, _ error) {
	o.frames++
	if bytes.Equal(data, []byte("[DONE]")) {
		o.done = true
		return false, nil
	}
	if !json.Valid(data) {
		o.issue("invalid_frame")
		return false, errInvalidSSE
	}
	v, ok := obj(data)
	if !ok {
		o.issue("invalid_frame")
		return false, nil
	}
	usageOnly = !null(v["usage"]) && falsey(v["choices"])
	if !null(v["error"]) {
		o.issue("error_event")
		return usageOnly, nil
	}
	for _, u := range []struct {
		key, issue string
		dst        *string
	}{{"id", "id_change", &o.responseID}, {"model", "model_change", &o.model}} {
		if got := stringValue(v[u.key]); safeID.MatchString(got) {
			if *u.dst != "" && *u.dst != got {
				o.issue(u.issue)
			}
			*u.dst = got
		}
	}
	if null(v["usage"]) {
		return usageOnly, nil
	}
	o.usageFrames++
	got, ok := parseUsage(v["usage"])
	if !ok {
		o.issue("invalid_usage")
		return usageOnly, nil
	}

	if o.usage != nil && (got.Input < o.usage.Input || got.Output < o.usage.Output) {
		if o.requested == "step-5" && got.Input == 0 && got.Output == 0 &&
			got.Cached != nil && *got.Cached == 0 {
			o.zeroPending = true
			o.zeroPlaceholders++
			return usageOnly, nil // keep the old high-water mark, including cache
		}
		o.issue("usage_rollback")
	} else if o.zeroPending {
		o.zeroPending = false
	}
	if got.Cached != nil {
		if o.lastKnownCached != nil && *got.Cached < *o.lastKnownCached {
			o.issue("cached_rollback")
		}
		o.lastKnownCached = got.Cached
	}
	o.usage = got
	return usageOnly, nil
}

// Prices are integer hundredths of a Credit, like Python Decimal and with
// no peak surcharge for this Step Plan account. Quote is a demo preview; the
// eventual bridge deliberately leaves durable billing authority in Python.
type price struct{ input, cached, output int64 }

var prices = map[string]price{
	"step-5": {700, 70, 2000}, "step-5-preview": {700, 70, 2000},
	"step-3.7-flash": {135, 27, 810},
	"step-3.5-flash": {70, 14, 210}, "step-3.5-flash-2603": {70, 14, 210},
}

func quote(model string, u *Usage, explicit bool) (int64, bool) {
	p, ok := prices[model]
	if !ok || u == nil || (u.Cached == nil && (u.Input != 0 || explicit)) {
		return 0, false
	}
	var cache int64
	if u.Cached != nil {
		cache = *u.Cached
	}
	return (u.Input-cache)*p.input + cache*p.cached + u.Output*p.output, true
}
