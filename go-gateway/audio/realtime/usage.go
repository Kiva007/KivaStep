// Package realtime implements the isolated StepAudio manual-round event policy.
// It deliberately does not dial an origin, perform an HTTP upgrade, or enable
// a route. A caller must authenticate, own a slot and implement a durable
// ledger before integrating it with WebSocket transport.
package realtime

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"unicode/utf8"
)

const (
	Model = "stepaudio-2.5-realtime"
	maxUsage = int64(1<<31 - 1)
	maxMessage = 16 << 20
)

type object map[string]json.RawMessage

func decode(raw []byte) (object, bool) {
	if len(raw) == 0 || len(raw) > maxMessage || !utf8.Valid(raw) {
		return nil, false
	}
	var obj object
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, false
	}
	return obj, true
}

func str(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

func absent(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func integer(raw json.RawMessage, min, max int64) (int64, bool) {
	v, err := strconv.ParseInt(string(raw), 10, 64)
	return v, err == nil && v >= min && v <= max
}

// Counts describes a validated terminal usage, not audio bytes or a hold.
type Counts struct {
	Input, Output, Cached int64
}

func parseUsage(raw json.RawMessage) (Counts, bool) {
	obj, ok := decode(raw)
	if !ok {
		return Counts{}, false
	}
	i, iOK := integer(obj["input_tokens"], 0, maxUsage)
	o, oOK := integer(obj["output_tokens"], 0, maxUsage)
	t, tOK := integer(obj["total_tokens"], 0, maxUsage)
	if !iOK || !oOK || !tOK || i+o != t {
		return Counts{}, false
	}
	detail, _ := decode(obj["input_token_details"])
	var read int64
	present := false
	for _, v := range []json.RawMessage{detail["cached_tokens"], obj["cached_tokens"]} {
		if absent(v) {
			continue
		}
		n, valid := integer(v, 0, i)
		if !valid || (present && n != read) {
			return Counts{}, false
		}
		read, present = n, true
	}
	if !present && i != 0 {
		return Counts{}, false
	}
	return Counts{Input: i, Output: o, Cached: read}, true
}

// credits is exact, flat 13/3/90. Counts are bounded before multiplication.
func (c Counts) credits() int64 {
	return (c.Input-c.Cached)*13 + c.Cached*3 + c.Output*90
}

var providerID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,160}$`)

// payer-visible usage IDs should be further filtered against the provider Key
// at the transport boundary; this package has no Key and logs nothing.
func safeID(id string) string {
	if providerID.MatchString(id) {
		return id
	}
	return ""
}
