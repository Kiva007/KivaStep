package stateproof

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	stateRPCVersion = 1
	stateRPCMagic   = "kivastep/stateproof/offline-only/v1\n"
	stateRPCWireMax = 256 * 1024
	stateFrameMax   = 256
)

var stateRequestID = regexp.MustCompile(`^[a-f0-9]{32}$`)
var stateFixturePrincipal = regexp.MustCompile(`^member-[a-z0-9_-]{1,64}$`)

var errReservationClaimed = errors.New("operation ID already reserved; lookup only")
var errStateBinding = errors.New("state reservation binding failed")
var errStateProtocol = errors.New("invalid stateproof RPC message")
var errStateMissing = errors.New("reservation not found")
var errStateNoReplay = errors.New("mutation not applied; lookup only")

type stateRPC struct {
	state      *ledger
	sealKey    [32]byte
	timeout    time.Duration
	slots      chan struct{}
	afterApply func() // test-only crash injection, nil otherwise
}

func newStateRPC(l *ledger, syntheticSeal []byte, deadline time.Duration) (*stateRPC, error) {
	if l == nil || len(syntheticSeal) != 32 || deadline <= 0 || deadline > 10*time.Second {
		return nil, errInput
	}
	p := &stateRPC{state: l, timeout: deadline, slots: make(chan struct{}, 16)}
	copy(p.sealKey[:], syntheticSeal)
	return p, nil
}

type stateEnvelope struct {
	Version int             `json:"version"`
	Op      string          `json:"op"`
	Body    json.RawMessage `json:"body"`
}

type stateResponse struct {
	Version int        `json:"version"`
	Outcome string     `json:"outcome"`
	Code    string     `json:"code,omitempty"`
	Member  string     `json:"member,omitempty"`
	Lease   string     `json:"lease,omitempty"`
	State   *heldState `json:"state,omitempty"`
}

type reserveMessage struct {
	ID     string `json:"id"`
	Member string `json:"member"`
	Token  string `json:"token"`
	Model  string `json:"model"`
	Hold   int64  `json:"hold"`
}

type leaseMessage struct {
	ID    string `json:"id"`
	Lease string `json:"lease"`
}

type heldState struct {
	Status      string  `json:"status"`
	Hold        int64   `json:"hold"`
	Consumed    *int64  `json:"consumed"`
	Inbound     *int64  `json:"inbound_ms"`
	Outbound    *int64  `json:"outbound_ms"`
	ProbeStatus *string `json:"probe_status"`
	ProbeDelta  *int64  `json:"probe_delta"`
	HasSummary  bool    `json:"has_frame_summary"`
}

type finishMessage struct {
	leaseMessage
	Status     string   `json:"status"`
	Consumed   *int64   `json:"consumed"`
	Input      *int64   `json:"input_tokens"`
	Output     *int64   `json:"output_tokens"`
	Cached     *int64   `json:"cached_tokens"`
	Credits    *float64 `json:"display_credits"`
	Latency    *int64   `json:"latency_ms"`
	TTFT       *int64   `json:"ttft_ms"`
	Reason     *string  `json:"reason"`
	UpstreamID *string  `json:"upstream_request_id,omitempty"`
}

type timingMessage struct {
	leaseMessage
	Inbound  *int64 `json:"inbound_ms"`
	Outbound *int64 `json:"outbound_ms"`
}

type probeMessage struct {
	leaseMessage
	Pre    *int64   `json:"pre_remaining"`
	Post   *int64   `json:"post_remaining"`
	PreAt  *int64   `json:"pre_observed_at_ms"`
	PostAt *int64   `json:"post_observed_at_ms"`
	Delta  *int64   `json:"delta"`
	Other  *float64 `json:"other_credits"`
	Status string   `json:"status"`
}

type rpcFrame struct {
	No       int64   `json:"frame_no"`
	Kind     string  `json:"kind"`
	Input    *int64  `json:"input"`
	Output   *int64  `json:"output"`
	Total    *int64  `json:"total"`
	Cached   *int64  `json:"cached"`
	Conflict *string `json:"conflict"`
	At       int64   `json:"at_ms"`
}

type frameMessage struct {
	leaseMessage
	Frames  *[]rpcFrame `json:"frames"`
	Summary *rpcSummary `json:"summary"`
}

type rpcSummary struct {
	Text     *int64  `json:"text"`
	Usage    *int64  `json:"usage"`
	Frames   *int64  `json:"frames"`
	Skipped  *int64  `json:"text_skipped"`
	Done     bool    `json:"done"`
	Conflict *string `json:"conflict"`
}

// Strict framing and typed content. At most one value and bounded bytes.
// Protocol keys are canonical lower-case ASCII (including nested objects);
// duplicate fields are rejected, not last-value-wins.
func decodeState(data []byte, out any) error {
	if len(data) == 0 || !utf8.Valid(data) || data[0] != '{' {
		return errStateProtocol
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := stateShape(d, 0); err != nil {
		return errStateProtocol
	}
	if _, err := d.Token(); err != io.EOF {
		return errStateProtocol
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return errStateProtocol
	}
	return nil
}

func stateShape(d *json.Decoder, depth int) error {
	if depth > 8 {
		return errStateProtocol
	}
	t, err := d.Token()
	if err != nil {
		return err
	}
	switch t {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for d.More() {
			token, e := d.Token()
			name, ok := token.(string)
			if e != nil || !ok || name == "" || len(name) > 48 || seen[name] || len(seen) >= 24 {
				return errStateProtocol
			}
			for _, c := range name {
				if c != '_' && !(c >= 'a' && c <= 'z') {
					return errStateProtocol
				}
			}
			seen[name] = true
			if err = stateShape(d, depth+1); err != nil {
				return err
			}
		}
	case json.Delim('['):
		count := 0
		for d.More() {
			count++
			if count > stateFrameMax {
				return errStateProtocol
			}
			if err = stateShape(d, depth+1); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err = d.Token()
	return err
}

func stateRead(r io.Reader) ([]byte, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(n[:])
	if size == 0 || size > stateRPCWireMax {
		return nil, errStateProtocol
	}
	data := make([]byte, int(size))
	_, err := io.ReadFull(r, data)
	if err != nil {
		clear(data)
		return nil, err
	}
	return data, nil
}

func stateWrite(w io.Writer, data []byte) error {
	if len(data) == 0 || len(data) > stateRPCWireMax {
		return errStateProtocol
	}
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(data)))
	_, err := io.Copy(w, io.MultiReader(bytes.NewReader(n[:]), bytes.NewReader(data)))
	return err
}

// serve runs only after a private peer is verified by the test fixture or
// an injected net.Pipe. There is deliberately no listener in this module.
func (s *stateRPC) serve(conn net.Conn) {
	defer conn.Close()
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return
	}
	deadline := time.Now().Add(s.timeout)
	_ = conn.SetDeadline(deadline)
	hello := make([]byte, len(stateRPCMagic))
	if _, err := io.ReadFull(conn, hello); err != nil || string(hello) != stateRPCMagic {
		return
	}
	if _, err := io.WriteString(conn, stateRPCMagic); err != nil {
		return
	}
	request, err := stateRead(conn)
	if err != nil {
		return
	}
	defer clear(request)
	var envelope stateEnvelope
	if decodeState(request, &envelope) != nil || envelope.Version != stateRPCVersion {
		_ = stateWrite(conn, []byte(`{"version":1,"outcome":"error","code":"bad_request"}`))
		return
	}
	defer clear(envelope.Body)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	res, mutated, err := s.dispatch(ctx, envelope)
	if mutated && s.afterApply != nil {
		s.afterApply()
	}
	if err != nil {
		res = stateResponse{Outcome: "error", Code: stateErrorCode(err)}
	}
	res.Version = stateRPCVersion
	out, err := json.Marshal(res)
	if err == nil {
		_ = stateWrite(conn, out)
	}
}

func stateErrorCode(err error) string {
	var reason rejection
	switch {
	case errors.As(err, &reason):
		return reason.Code
	case errors.Is(err, errStateProtocol), errors.Is(err, errInput), errors.Is(err, errFrameConflict), errors.Is(err, errFrameKind):
		return "bad_request"
	case errors.Is(err, errReservationClaimed), errors.Is(err, errStateNoReplay), errors.Is(err, sqliteError(1555)):
		return "lookup_required"
	case errors.Is(err, errStateBinding):
		return "reservation_binding_failed"
	case errors.Is(err, errStateMissing):
		return "not_found"
	default:
		return "unavailable"
	}
}

func allowedFixtureKey(value string) bool {
	switch value {
	case "ksm_fixture_a", "ksm_fixture_b", "ksm_fixture_x", "ksm_fixture_zero",
		"ksm_fixture_disabled", "ksm_fixture_deleted":
		return true
	default:
		return false
	}
}

func verifyReserveMessage(r reserveMessage) error {
	if !stateRequestID.MatchString(r.ID) || !stateFixturePrincipal.MatchString(r.Member) ||
		r.Model != "step-5" || r.Hold < 1 || r.Hold > integerMax {
		return errStateProtocol
	}
	if !allowedFixtureKey(r.Token) {
		return denied
	}
	return nil
}

func (s *stateRPC) dispatch(ctx context.Context, e stateEnvelope) (stateResponse, bool, error) {
	r := stateResponse{}
	if err := ctx.Err(); err != nil {
		return r, false, err
	}
	switch e.Op {
	case "auth":
		var in struct {
			Token string `json:"token"`
		}
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		if !allowedFixtureKey(in.Token) {
			return r, false, denied
		}
		member, err := s.state.authenticate(ctx, in.Token)
		return stateResponse{Outcome: "authenticated", Member: member}, false, err
	case "reserve", "lookup":
		var in reserveMessage
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		if err := verifyReserveMessage(in); err != nil {
			return r, false, err
		}
		if e.Op == "lookup" {
			k, state, err := s.byOriginalKey(ctx, in)
			if err != nil {
				return r, false, err
			}
			return stateResponse{Outcome: "committed_no_dispatch", Lease: s.lease(in.ID, in.Member, k), State: &state}, false, nil
		}
		k, err := s.state.reserveIdentified(ctx, rsvRPC(in), in.ID, true)
		if err != nil {
			return r, false, err
		}
		return stateResponse{Outcome: "fresh_dispatch", Lease: s.lease(in.ID, in.Member, k)}, true, nil
	case "inspect":
		var in leaseMessage
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		state, err := s.byLease(ctx, in)
		return stateResponse{Outcome: "committed_no_dispatch", State: &state}, false, err
	case "finish":
		var in finishMessage
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		if _, err := s.byLease(ctx, in.leaseMessage); err != nil {
			return r, false, err
		}
		if (in.Reason != nil && !reasonPattern.MatchString(*in.Reason)) ||
			(in.UpstreamID != nil && !providerIDPattern.MatchString(*in.UpstreamID)) {
			return r, false, errStateProtocol
		}
		applied, err := s.state.finish(ctx, in.ID, final{status: in.Status, consumed: in.Consumed, prompt: in.Input, completion: in.Output,
			cached: in.Cached, credits: in.Credits, latencyMS: in.Latency, ttftMS: in.TTFT, reason: in.Reason, upstreamID: in.UpstreamID})
		return stateApplied(applied, err)
	case "timing":
		var in timingMessage
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		if _, err := s.byLease(ctx, in.leaseMessage); err != nil {
			return r, false, err
		}
		if (in.Inbound == nil && in.Outbound == nil) || negative(in.Inbound) || negative(in.Outbound) {
			return r, false, errStateProtocol
		}
		applied, err := s.state.writeTiming(ctx, in.ID, ioTiming{in.Inbound, in.Outbound}, true)
		return stateApplied(applied, err)
	case "probe":
		var in probeMessage
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		if _, err := s.byLease(ctx, in.leaseMessage); err != nil {
			return r, false, err
		}
		switch in.Status {
		case "ok", "usage_error", "stale_snapshot", "unmeasurable":
		default:
			return r, false, errStateProtocol
		}
		applied, err := s.state.writeProbe(ctx, in.ID, probeSnapshot{in.Pre, in.Post, in.PreAt, in.PostAt, in.Delta, in.Other, &in.Status}, true)
		return stateApplied(applied, err)
	case "frames":
		var in frameMessage
		if err := decodeState(e.Body, &in); err != nil {
			return r, false, err
		}
		if _, err := s.byLease(ctx, in.leaseMessage); err != nil {
			return r, false, err
		}
		if in.Frames == nil || in.Summary == nil {
			return r, false, errStateProtocol
		}
		rows := make([]frameEvidence, 0, len(*in.Frames))
		for _, f := range *in.Frames {
			if f.No <= 0 || f.At < 0 {
				return r, false, errStateProtocol
			}
			rows = append(rows, frameEvidence{frameNo: f.No, kind: f.Kind, input: f.Input, output: f.Output, total: f.Total,
				cached: f.Cached, conflict: f.Conflict, observedAtMS: &f.At})
		}
		u := in.Summary
		err := s.state.appendObservedFrames(ctx, in.ID, rows, evidenceSummary{u.Text, u.Usage, u.Frames, u.Skipped, u.Done, u.Conflict})
		return stateApplied(err == nil, err)
	default:
		return r, false, errStateProtocol
	}
}

func rsvRPC(in reserveMessage) reservation {
	return reservation{member: in.Member, token: in.Token, model: in.Model, credits: in.Hold}
}

func negative(v *int64) bool { return v != nil && *v < 0 }

func stateApplied(applied bool, err error) (stateResponse, bool, error) {
	if err != nil {
		return stateResponse{}, false, err
	}
	if !applied {
		return stateResponse{}, false, errStateNoReplay
	}
	return stateResponse{Outcome: "applied"}, true, nil
}

func (s *stateRPC) lease(id, member, key string) string {
	h := hmac.New(sha256.New, s.sealKey[:])
	// Length separated by adding JSON encoding on trusted durable IDs.
	binding, _ := json.Marshal([]string{stateRPCMagic, id, member, key})
	_, _ = h.Write(binding)
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

const heldColumns = `r.status,r.reserved,r.consumed,r.inbound_ms,r.outbound_ms,r.probe_status,r.probe_delta,
EXISTS(SELECT 1 FROM frame_observations f WHERE f.request_id=r.id AND f.frame_no=0)`

func heldTargets(state *heldState) []any {
	return []any{&state.Status, &state.Hold, &state.Consumed, &state.Inbound, &state.Outbound, &state.ProbeStatus, &state.ProbeDelta, &state.HasSummary}
}

func (s *stateRPC) byOriginalKey(ctx context.Context, in reserveMessage) (string, heldState, error) {
	var key string
	var state heldState
	const q = `SELECT r.key_id,` + heldColumns + ` FROM requests r
JOIN members m ON m.id=r.member_id JOIN member_keys k ON k.id=r.key_id AND k.member_id=m.id
WHERE r.id=? AND r.member_id=? AND r.model=? AND r.reserved=? AND r.client IS NULL AND r.reasoning_effort IS NULL
AND k.key_hash=? AND k.enabled=1 AND m.enabled=1 AND m.deleted=0`
	args := append([]any{&key}, heldTargets(&state)...)
	err := s.state.db.QueryRowContext(ctx, q, in.ID, in.Member, in.Model, in.Hold, hash(in.Token)).Scan(args...)
	if errors.Is(err, sql.ErrNoRows) {
		return "", heldState{}, errStateMissing
	}
	return key, state, err
}

func (s *stateRPC) byLease(ctx context.Context, in leaseMessage) (heldState, error) {
	var member string
	var key sql.NullString
	var state heldState
	if !stateRequestID.MatchString(in.ID) || len(in.Lease) != 43 || strings.ContainsAny(in.Lease, "\r\n") {
		return state, errStateBinding
	}
	const q = `SELECT r.member_id,r.key_id,` + heldColumns + ` FROM requests r WHERE r.id=?`
	args := append([]any{&member, &key}, heldTargets(&state)...)
	err := s.state.db.QueryRowContext(ctx, q, in.ID).Scan(args...)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (!key.Valid || !hmac.Equal([]byte(in.Lease), []byte(s.lease(in.ID, member, key.String)))) {
		return heldState{}, errStateBinding
	}
	return state, err
}
