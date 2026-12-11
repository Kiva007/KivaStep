// Package probe measures aggregate Step Plan quota changes. It cannot
// attribute a change to a single request or decide a billing disposition.
package probe

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

type Status string

const (
	OK           Status = "ok"
	UsageError   Status = "usage_error"
	Stale        Status = "stale_snapshot"
	Unmeasurable Status = "unmeasurable"
)

var (
	ErrSnapshot = errors.New("invalid Step Plan quota snapshot")
	bucketType  = regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")
	amountSpec  = regexp.MustCompile("^[0-9]{1,28}([.][0-9]{1,12})?$")
)

type bucketKey struct {
	kind, total string
	expiry, reset int64 // -1 for absent/null, distinct from explicit 0
}

type bucket struct {
	key bucketKey
	remaining string
}

type Snapshot struct {
	ObservedAtMS int64
	Known        bool
	Allowed      bool
	buckets      []bucket
}

// Parse follows the billing oracle's nested quota.credit_buckets only.
// The top-level dashboard fallback does not provide billing evidence.
func Parse(raw []byte) (*Snapshot, error) {
	raw = bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf})
	if !utf8.Valid(raw) {
		return nil, ErrSnapshot
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(raw, &root) != nil || string(root["schema_version"]) != "1" {
		return nil, ErrSnapshot
	}
	var scope string
	if json.Unmarshal(root["scope"], &scope) != nil || scope != "personal_account" {
		return nil, ErrSnapshot
	}
	obs, ok := number(root["observed_at_ms"], false)
	if !ok {
		return nil, ErrSnapshot
	}
	s := &Snapshot{ObservedAtMS: obs}
	var quota map[string]json.RawMessage
	if json.Unmarshal(root["quota"], &quota) != nil {
		return s, nil
	}
	var state string
	_ = json.Unmarshal(quota["state"], &state)
	allowed := string(quota["allowed"])
	if state != "known" || (allowed != "true" && allowed != "false") {
		return s, nil
	}
	var buckets []map[string]json.RawMessage
	if json.Unmarshal(quota["credit_buckets"], &buckets) != nil || len(buckets) == 0 {
		return nil, ErrSnapshot
	}
	s.Known, s.Allowed = true, allowed == "true"
	for _, b := range buckets {
		var kind, total, remaining string
		if json.Unmarshal(b["type"], &kind) != nil || !bucketType.MatchString(kind) ||
			json.Unmarshal(b["total"], &total) != nil || !amountSpec.MatchString(total) ||
			json.Unmarshal(b["remaining"], &remaining) != nil || !amountSpec.MatchString(remaining) ||
			scaled(remaining).Cmp(scaled(total)) > 0 {
			return nil, ErrSnapshot
		}
		expiry, expiryOK := number(b["expires_at_ms"], true)
		reset, resetOK := number(b["resets_at_ms"], true)
		if !expiryOK || !resetOK {
			return nil, ErrSnapshot
		}
		s.buckets = append(s.buckets, bucket{bucketKey{kind, total, expiry, reset}, remaining})
	}
	return s, nil
}

func number(raw json.RawMessage, optional bool) (int64, bool) {
	s := string(raw)
	if optional && (s == "" || s == "null") {
		return -1, true
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && n >= 0
}

// Remaining preserves the Python integer-only summary, including rejection
// of a fractional spelling such as "12.0". Reject non-SQLite-safe sums.
func (s *Snapshot) Remaining() *int64 {
	if s == nil || !s.Known || len(s.buckets) == 0 {
		return nil
	}
	var sum big.Int
	for _, b := range s.buckets {
		if strings.Contains(b.remaining, ".") {
			return nil
		}
		n, _ := new(big.Int).SetString(b.remaining, 10)
		sum.Add(&sum, n)
	}
	if !sum.IsInt64() {
		return nil
	}
	n := sum.Int64()
	return &n
}

func scaled(raw string) *big.Int {
	whole, fraction, _ := strings.Cut(raw, ".")
	n, _ := new(big.Int).SetString(whole + fraction + strings.Repeat("0", 12-len(fraction)), 10)
	return n
}

type Result struct {
	Status Status
	PreRemaining, PostRemaining *int64
	PreObservedAtMS, PostObservedAtMS *int64
	Delta *int64 // legacy integer projection; may be 0 even with nonzero DeltaExact
	DeltaExact string // empty means unmeasured; exact decimal including fractions
}

// Assess compares two snapshots. A nil result means the pre-probe was not
// usable and no follow-up GET should have been issued. Result is evidence
// only, never a settlement instruction.
func Assess(before, after *Snapshot) *Result {
	pre := before.Remaining()
	if pre == nil {
		return nil
	}
	preMS := before.ObservedAtMS
	r := &Result{Status: UsageError, PreRemaining: pre, PreObservedAtMS: &preMS}
	if after == nil {
		return r
	}
	postMS := after.ObservedAtMS
	r.PostRemaining, r.PostObservedAtMS = after.Remaining(), &postMS
	if postMS <= preMS {
		r.Status = Stale
		return r
	}
	r.Status = Unmeasurable
	if !after.Known || len(before.buckets) != len(after.buckets) {
		return r
	}
	a, ok := index(before)
	if !ok {
		return r
	}
	b, ok := index(after)
	if !ok {
		return r
	}
	var delta big.Int
	for key, old := range a {
		next, exists := b[key]
		if !exists ||
			(preMS < key.expiry && key.expiry <= postMS) ||
			(preMS < key.reset && key.reset <= postMS) {
			return r
		}
		diff := new(big.Int).Sub(scaled(old), scaled(next))
		if diff.Sign() < 0 {
			return r
		}
		delta.Add(&delta, diff)
	}
	var units, fraction big.Int
	units.QuoRem(&delta, big.NewInt(1_000_000_000_000), &fraction)
	if !units.IsInt64() {
		return r
	}
	n := units.Int64()
	r.Status, r.Delta, r.DeltaExact = OK, &n, units.String()
	if fraction.Sign() != 0 {
		digits := fraction.String()
		r.DeltaExact += "." + strings.TrimRight(strings.Repeat("0", 12-len(digits))+digits, "0")
	}
	return r
}

func index(s *Snapshot) (map[bucketKey]string, bool) {
	out := make(map[bucketKey]string, len(s.buckets))
	for _, b := range s.buckets {
		if _, exists := out[b.key]; exists {
			return nil, false
		}
		out[b.key] = b.remaining
	}
	return out, true
}
