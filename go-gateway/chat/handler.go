package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// Admission and Finalize are deliberately injected. The demo implementation
// is an in-memory fixture, not the eventual durable accounting authority.
type Admission interface {
	// Authenticate is a read-only preflight for membership and concurrency.
	// It does not authorize dispatch: Reserve must recheck the same member
	// and original token inside the transaction that creates the hold.
	Authenticate(context.Context, string) (AdmissionMember, error)
	Reserve(context.Context, AdmissionRequest) (string, error)
	Finalize(context.Context, string, Result) error
}

type AdmissionMember struct {
	ID               string
	ConcurrencyLimit int
}

type AdmissionRequest struct {
	MemberID    string
	MemberToken string
	Model       string
	Hold        int64
}

type Reject struct {
	Status int
	Code   string
}

func (r Reject) Error() string { return r.Code }

type Result struct {
	Status           string `json:"status"`
	Reason           string `json:"reason"`
	RequestedModel   string `json:"requested_model"`
	ActualModel      string `json:"actual_model,omitempty"`
	UpstreamID       string `json:"upstream_request_id,omitempty"`
	Usage            *Usage `json:"usage,omitempty"`
	CreditHundredths *int64 `json:"credit_hundredths,omitempty"`
	Consumed         *int64 `json:"consumed,omitempty"`
	HeadersMS        *int64 `json:"headers_ms"`
	FirstEventMS     *int64 `json:"first_event_ms"`
	TTFTMS           *int64 `json:"ttft_ms,omitempty"` // non-stream duration; no SSE first-event timestamp
	LatencyMS        int64  `json:"latency_ms"`
	SawDone          bool   `json:"saw_done"`
	Frames           int    `json:"frames"`
	UsageFrames      int    `json:"usage_frames"`
	ZeroPlaceholders int    `json:"zero_placeholders"`
	FirstIssue       string `json:"first_issue,omitempty"`
	UpstreamStatus   int    `json:"upstream_status,omitempty"`
}

const (
	maxBody       = 16 << 20
	maxReply      = 1 << 20
	maxHold       = 200000
	defaultOutput = 32000
)

// FixtureSpecialization may handle a model after common auth, slot and body
// admission. It must not read the request body again or reacquire the slot.
type FixtureSpecialization func(http.ResponseWriter, *http.Request, string, []byte, AdmissionMember, string, time.Time) bool

type Handler struct {
	Transport             *LocalTransport
	Ledger                Admission
	Slots                 *Slots           // share across sibling routes in one gateway
	localSlots            Slots            // standalone Chat demo default
	OutputLimits          map[string]int64 // optional parity fixture caps, not official specifications
	EnableNonstream       bool             // opt in only for isolated loopback fixtures
	FixtureSpecialization FixtureSpecialization
}

type prepared struct {
	model  string
	body   []byte
	hold   int64
	usage  bool
	stream bool
}

var functionName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func integer(v json.RawMessage) (int64, bool) {
	var n int64
	err := json.Unmarshal(v, &n)
	return n, err == nil && !null(v)
}

func validate(body []byte, limits map[string]int64) (prepared, Reject) {
	return validateChat(body, limits, false)
}

func validateChat(body []byte, limits map[string]int64, allowNonstream bool) (prepared, Reject) {
	m, err := pythonChatObject(body)
	if err != nil {
		return prepared{}, Reject{400, "invalid_json"}
	}
	return validateChatObject(m, limits, allowNonstream)
}

func validateChatObject(m map[string]json.RawMessage, limits map[string]int64, allowNonstream bool) (prepared, Reject) {
	var p prepared
	var err error
	p.model = stringValue(m["model"])
	pr, ok := prices[p.model]
	if !ok {
		return p, Reject{400, "unsupported_model"}
	}
	var messages []map[string]json.RawMessage
	if json.Unmarshal(m["messages"], &messages) != nil || len(messages) == 0 {
		return p, Reject{400, "invalid_messages"}
	}
	for _, msg := range messages {
		var role string
		if json.Unmarshal(msg["role"], &role) != nil || null(msg["role"]) {
			return p, Reject{400, "invalid_messages"}
		}
		content := msg["content"]
		if len(content) > 0 && content[0] == '[' {
			var parts []map[string]json.RawMessage
			if json.Unmarshal(content, &parts) != nil {
				return p, Reject{400, "invalid_content_part"}
			}
			for _, part := range parts {
				switch stringValue(part["type"]) {
				case "text":
				case "":
					return p, Reject{400, "invalid_content_part"}
				default:
					return p, Reject{400, "media_outside_demo_scope"}
				}
			}
		}
	}
	if v, ok := m["stream"]; ok && !bytes.Equal(v, []byte("true")) && !bytes.Equal(v, []byte("false")) {
		return p, Reject{400, "invalid_stream_option"}
	}
	p.stream = bytes.Equal(m["stream"], []byte("true"))
	if !p.stream && !allowNonstream {
		return p, Reject{400, "nonstream_outside_demo_scope"}
	}
	options := map[string]json.RawMessage{}
	if v, ok := m["stream_options"]; ok {
		options, err = pythonChatObject(v)
		if err != nil || options == nil {
			return p, Reject{400, "invalid_stream_option"}
		}
		if v, ok := options["include_usage"]; ok {
			if null(v) || json.Unmarshal(v, &p.usage) != nil {
				return p, Reject{400, "invalid_stream_option"}
			}
		}
	}
	var tools []map[string]json.RawMessage
	if v, ok := m["tools"]; ok {
		if null(v) || json.Unmarshal(v, &tools) != nil {
			return p, Reject{400, "invalid_tools"}
		}
		for _, tool := range tools {
			f, ok := obj(tool["function"])
			if !ok || stringValue(tool["type"]) != "function" || !functionName.MatchString(stringValue(f["name"])) {
				return p, Reject{400, "invalid_tools"}
			}
		}
	}
	limit, haveLimit := m["max_tokens"]
	alias, haveAlias := m["max_completion_tokens"]
	if haveLimit && haveAlias {
		return p, Reject{400, "conflicting_output_limits"}
	}
	if haveAlias {
		limit, haveLimit = alias, true
		delete(m, "max_completion_tokens")
	}
	n := limits[p.model]
	if haveLimit {
		n = 0
		if !null(limit) {
			var ok bool
			n, ok = integer(limit)
			// Python INT_MAX_BUDGET is much bigger than any supported
			// model. Bound admission arithmetic separately below.
			if !ok || n < 1 || n > 1_000_000_000_000 {
				return p, Reject{400, "invalid_output_limit"}
			}
		}
	}
	delete(m, "max_tokens")
	if n > 0 {
		m["max_tokens"] = []byte(fmt.Sprintf("%d", n))
	} else {
		n = defaultOutput
	}
	if v, ok := m["n"]; ok {
		if x, yes := integer(v); !yes || x != 1 {
			return p, Reject{400, "n_must_be_1"}
		}
	}
	// Reserve on the normalized client object, before the transport forces
	// usage. The presence of the original stream_options affects the hold.
	input := int64(rawChatObjectSize(m)+64) + 16*int64(len(messages)+len(tools))
	if n >= maxHold*100/pr.output {
		p.hold = maxHold
	} else {
		p.hold = min(maxHold, max(1, (input*pr.input+n*pr.output+99)/100))
	}
	// Only SSE forces usage. Non-stream responses supply terminal usage
	// naturally and forward the original stream_options (or its absence).
	if p.stream {
		options["include_usage"] = json.RawMessage("true")
		m["stream_options"] = rawChatObject(options)
	}
	p.body = rawChatObject(m)
	return p, Reject{}
}

func httpError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": code, "code": code}})
}

// rejectWithoutDraining does not drain an upload to preserve HTTP/1.x keep-alive.
// net/http otherwise may synchronously discard a small unread body before
// it writes the final error. HTTP/2 does not use this connection header.
func rejectWithoutDraining(w http.ResponseWriter, r *http.Request, status int, code string) {
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
	httpError(w, status, code)
}

func elapsed(at time.Time) *int64 {
	ms := time.Since(at).Milliseconds()
	return &ms
}

func transportReason(ctx context.Context, err error) string {
	var n net.Error
	switch {
	case errors.Is(err, errUpstreamTimeout), errors.As(err, &n) && n.Timeout():
		return "upstream_timeout"
	case errors.Is(ctx.Err(), context.Canceled):
		return "client_disconnect"
	case errors.Is(err, errInvalidSSE):
		return "upstream_bad_response"
	default:
		return "upstream_unavailable"
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{\"status\":\"ok\",\"mode\":\"isolated-go-demo\"}\n")
		return
	}
	if r.Method != http.MethodPost || (r.URL.Path != upstreamChatPath && r.URL.Path != "/v1/chat/completions") {
		httpError(w, 404, "not_found")
		return
	}
	start := time.Now()
	auth, valid := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !valid || auth == "" {
		rejectWithoutDraining(w, r, 401, "invalid_member_key")
		return
	}
	if h.Ledger == nil {
		rejectWithoutDraining(w, r, 503, "ledger_unavailable")
		return
	}
	member, err := h.Ledger.Authenticate(r.Context(), auth)
	if err != nil {
		var reject Reject
		if errors.As(err, &reject) {
			rejectWithoutDraining(w, r, reject.Status, reject.Code)
		} else {
			rejectWithoutDraining(w, r, 503, "ledger_unavailable")
		}
		return
	}
	if member.ID == "" || member.ConcurrencyLimit <= 0 {
		rejectWithoutDraining(w, r, 503, "ledger_unavailable")
		return
	}
	content, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || content != "application/json" {
		rejectWithoutDraining(w, r, 415, "expected_json")
		return
	}
	slots := h.Slots
	if slots == nil {
		slots = &h.localSlots
	}
	release := slots.TryAcquire(member)
	if release == nil {
		rejectWithoutDraining(w, r, 429, "concurrency_limit_exceeded")
		return
	}
	// Keep the slot across request body read, dispatch, streaming and the
	// settlement attempt. Every error path and disconnect releases it.
	defer release()
	// net/http removes a recognized Transfer-Encoding header from the
	// header map and exposes it as TransferEncoding. Do not read or reserve
	// for chunked requests; Python's Chat endpoint requires a positive CL.
	if len(r.TransferEncoding) != 0 || r.Header.Get("Transfer-Encoding") != "" {
		rejectWithoutDraining(w, r, 400, "transfer_encoding_unsupported")
		return
	}
	size := r.ContentLength
	switch {
	case size > maxBody:
		rejectWithoutDraining(w, r, 413, "body_too_large")
		return
	case size <= 0:
		rejectWithoutDraining(w, r, 400, "body_required")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, size))
	if err != nil || int64(len(body)) != size {
		rejectWithoutDraining(w, r, 400, "incomplete_body")
		return
	}
	object, err := pythonChatObject(body)
	if err != nil {
		httpError(w, 400, "invalid_json")
		return
	}
	if h.FixtureSpecialization != nil && h.FixtureSpecialization(w, r, stringValue(object["model"]), body, member, auth, start) {
		return
	}
	prep, rejection := validateChatObject(object, h.OutputLimits, h.EnableNonstream)
	if rejection.Status != 0 {
		httpError(w, rejection.Status, rejection.Code)
		return
	}
	id, err := h.Ledger.Reserve(r.Context(), AdmissionRequest{MemberID: member.ID, MemberToken: auth, Model: prep.model, Hold: prep.hold})
	if err != nil {
		var reject Reject
		if errors.As(err, &reject) {
			httpError(w, reject.Status, reject.Code)
		} else {
			httpError(w, 503, "ledger_unavailable")
		}
		return
	}
	w.Header().Set("X-Request-Id", id)
	if !prep.stream {
		h.serveNonstreamChat(w, r, id, prep)
		return
	}
	o := observation{requested: prep.model}
	res := Result{Status: "unknown", RequestedModel: prep.model}
	finished := false
	// All paths run in this handler goroutine. Cancellation wakes the read,
	// but never schedules a second settlement. The durable adapter must
	// still implement request-ID idempotency independently of this guard.
	finish := func(reason string) error {
		if finished {
			return nil
		}
		finished = true
		res.SawDone, res.LatencyMS = o.done, *elapsed(start)
		res.Frames, res.UsageFrames, res.ZeroPlaceholders = o.frames, o.usageFrames, o.zeroPlaceholders
		res.FirstIssue, res.ActualModel = o.firstIssue, o.model
		if o.responseID != "" {
			res.UpstreamID = safeProviderID(o.responseID, h.Transport.key)
		}
		if res.UpstreamID == "" {
			res.UpstreamID = o.headerID
		}
		res.Reason = reason
		if res.Status != "released" && !o.conflict && !o.zeroPending && (o.done || reason == "client_disconnect") {
			if price, ok := quote(o.model, o.usage, !o.done); ok {
				res.Status, res.Usage = "settled", o.usage
				consumed := (price + 99) / 100
				res.CreditHundredths, res.Consumed = &price, &consumed
				if o.done {
					res.Reason = "stream_done_usage"
				}
			}
		}
		if res.Reason == "" {
			switch {
			case o.conflict:
				res.Reason = "usage_conflict"
			case o.zeroPending:
				res.Reason = "zero_usage_unrecovered"
			case o.done:
				res.Reason = "done_no_usage"
			case res.FirstEventMS != nil:
				res.Reason = "stream_cut_no_usage"
			default:
				res.Reason = "no_frames_no_usage"
			}
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		defer cancel()
		return h.Ledger.Finalize(ctx, id, res)
	}
	defer func() { _ = finish("") }()

	gated := prep.model == "step-5" || prep.model == "step-5-preview"
	s, err := h.Transport.open(r.Context(), prep.body, gated)
	if err != nil {
		_ = finish(transportReason(r.Context(), err))
		httpError(w, 502, "upstream_unavailable")
		return
	}
	defer s.close()
	o.headerID = safeProviderID(s.resp.Header.Get("X-Request-Id"), h.Transport.key)
	res.HeadersMS, res.UpstreamStatus = elapsed(start), s.resp.StatusCode
	if s.resp.StatusCode >= 300 {
		raw := s.errorBody(maxReply)
		res.Status = "released"
		_ = finish(fmt.Sprintf("upstream_http_%d", s.resp.StatusCode))
		status := s.resp.StatusCode
		if status < 400 || status > 599 {
			status = 502
		}
		if len(raw) == 0 {
			httpError(w, status, "upstream_error")
		} else {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(raw)
		}
		return
	}
	if !s.sse() {
		_ = finish("upstream_bad_response")
		httpError(w, 502, "upstream_unavailable")
		return
	}

	downstream := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(200)
	if err := downstream.Flush(); err != nil {
		_ = finish("client_disconnect")
		return
	}
	frames := newEvents(sessionReader{s})
	for {
		data, err := frames.next()
		if err != nil {
			if r.Context().Err() != nil {
				_ = finish("client_disconnect")
			} else if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				_ = finish("")
			} else {
				_ = finish(transportReason(r.Context(), err))
			}
			return
		}
		if res.FirstEventMS == nil {
			if err := s.firstEvent(); err != nil {
				_ = finish("upstream_timeout")
				return
			}
			res.FirstEventMS = elapsed(start)
		}
		usageOnly, err := o.consume(data)
		if err != nil {
			_ = finish("upstream_bad_response")
			return
		}
		if o.done {
			if err := finish(""); err != nil {
				return // never emit a terminal success marker on sink failure
			}
		}
		if prep.usage || !usageOnly || o.done {
			// Start a per-write budget so a connected-but-stalled client
			// cannot hold the reservation indefinitely.
			_ = downstream.SetWriteDeadline(time.Now().Add(10 * time.Second))
			_, err := w.Write(wrapFrame(data))
			if err == nil {
				err = downstream.Flush()
			}
			_ = downstream.SetWriteDeadline(time.Time{})
			if err != nil {
				_ = finish("client_disconnect")
				return
			}
		}
		if o.done {
			return
		}
	}
}
