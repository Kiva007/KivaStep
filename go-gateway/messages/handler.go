package messages

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
	"syscall"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
	publicPath       = "/step_plan/v1/messages"
	localPath        = "/v1/messages"
	maxReply         = 1 << 20
	finalizeDeadline = 3 * time.Second
	writeDeadline    = 10 * time.Second
)

// Admission is the owner's accounting interface, not an implementation.
// Reserve must re-authenticate the member and original token inside the
// reservation transaction; Authenticate never grants dispatch.
type Admission interface {
	Authenticate(context.Context, string) (chat.AdmissionMember, error)
	Reserve(context.Context, chat.AdmissionRequest) (string, error)
	FinalizeMessages(context.Context, string, Result) error
}

// Result retains valid but unpriced usage, without synthesizing spend or
// absent cache counts. Diagnostic never includes a frame's text or JSON.
type Result struct {
	Status           string
	Reason           string
	Model            string
	UpstreamID       string
	UpstreamStatus   int
	LatencyMS        int64
	FirstFrameMS     *int64
	SawStop          bool // native SSE message_stop was received
	Nonstream        bool
	WholeResponse    bool // a complete non-stream JSON object was received
	Diagnostic       *Diagnostic
	Usage            *Usage
	Consumed         *int64
	CreditHundredths *int64
}

// Handler is an isolated Messages route. Its transport accepts only
// verified TLS loopback fixtures; it cannot make a provider request.
type Handler struct {
	Transport       *chat.LocalTransport
	Ledger          Admission
	Slots           *chat.Slots // share across routes when mounted in one gateway
	OutputLimits    map[string]int64
	EnableNonstream bool // isolated opt-in; existing stream-only users are unchanged
	localSlots      chat.Slots
}

func memberToken(h http.Header) (string, chat.Reject) {
	auth, api := h.Get("Authorization"), h.Get("X-Api-Key")
	if auth != "" {
		bearer, ok := strings.CutPrefix(auth, "Bearer ")
		if !ok {
			return "", chat.Reject{Status: 401, Code: "invalid_member_key"}
		}
		if bearer != "" && api != "" && bearer != api {
			return "", chat.Reject{Status: 400, Code: "conflicting_credentials"}
		}
		if bearer != "" {
			api = bearer
		}
	}
	if api == "" {
		return "", chat.Reject{Status: 401, Code: "invalid_member_key"}
	}
	return api, chat.Reject{}
}

func writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": code, "code": code}})
}

func rejectNoRead(w http.ResponseWriter, r *http.Request, rejection chat.Reject) {
	// Disallow HTTP/1 body draining on rejected nonempty uploads. The
	// net/http server may otherwise await a small rejected body before
	// returning its final status. This does not control edge buffering.
	if r.ProtoMajor == 1 && (r.ContentLength != 0 || len(r.TransferEncoding) != 0) {
		w.Header().Set("Connection", "close")
	}
	writeError(w, rejection.Status, rejection.Code)
}

func rejected(err error) chat.Reject {
	var special chat.Reject
	if errors.As(err, &special) {
		return special
	}
	return chat.Reject{Status: 503, Code: "ledger_unavailable"}
}

func readBody(r *http.Request) ([]byte, chat.Reject) {
	if len(r.TransferEncoding) != 0 || r.Header.Get("Transfer-Encoding") != "" {
		return nil, chat.Reject{Status: 400, Code: "transfer_encoding_unsupported"}
	}
	if r.ContentLength > maxBodyBytes {
		return nil, chat.Reject{Status: 413, Code: "body_too_large"}
	}
	if r.ContentLength <= 0 {
		return nil, chat.Reject{Status: 400, Code: "body_required"}
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, r.ContentLength))
	if err != nil || int64(len(raw)) != r.ContentLength {
		return nil, chat.Reject{Status: 400, Code: "incomplete_body"}
	}
	return raw, chat.Reject{}
}

func upstreamFailure(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.Canceled) {
		return "client_disconnect"
	}
	var parser ParserError
	var ne net.Error
	switch {
	case errors.As(err, &parser):
		return "upstream_bad_response"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne) && ne.Timeout():
		return "upstream_timeout"
	case errors.Is(err, syscall.ECONNRESET):
		return "connection_reset"
	default:
		return "upstream_unavailable"
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.Method != http.MethodPost || (r.URL.Path != publicPath && r.URL.Path != localPath) {
		rejectNoRead(w, r, chat.Reject{Status: 404, Code: "not_found"})
		return
	}
	token, rejection := memberToken(r.Header)
	if rejection.Status != 0 {
		rejectNoRead(w, r, rejection)
		return
	}
	if h.Ledger == nil {
		rejectNoRead(w, r, chat.Reject{Status: 503, Code: "ledger_unavailable"})
		return
	}
	member, err := h.Ledger.Authenticate(r.Context(), token)
	if err != nil {
		rejectNoRead(w, r, rejected(err))
		return
	}
	if member.ID == "" || member.ConcurrencyLimit <= 0 {
		rejectNoRead(w, r, chat.Reject{Status: 503, Code: "ledger_unavailable"})
		return
	}
	if media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || media != "application/json" {
		rejectNoRead(w, r, chat.Reject{Status: 415, Code: "expected_json"})
		return
	}
	slots := h.Slots
	if slots == nil {
		slots = &h.localSlots
	}
	release := slots.TryAcquire(member)
	if release == nil {
		rejectNoRead(w, r, chat.Reject{Status: 429, Code: "concurrency_limit_exceeded"})
		return
	}
	defer release()
	raw, rejection := readBody(r)
	if rejection.Status != 0 {
		rejectNoRead(w, r, rejection)
		return
	}
	p, rejection := prepareRequest(raw, h.OutputLimits, h.EnableNonstream)
	if rejection.Status != 0 {
		writeError(w, rejection.Status, rejection.Code)
		return
	}
	if h.Transport == nil {
		writeError(w, 503, "upstream_unavailable")
		return
	}
	rid, err := h.Ledger.Reserve(r.Context(), chat.AdmissionRequest{
		MemberID: member.ID, MemberToken: token, Model: p.model, Hold: p.hold,
	})
	if err != nil || rid == "" {
		rejection := rejected(err)
		writeError(w, rejection.Status, rejection.Code)
		return
	}
	w.Header().Set("X-Request-Id", rid)
	o := NewObserver(p.model)
	result := Result{Status: "unknown", Model: p.model, Nonstream: !p.stream}
	finished := false
	finish := func(complete bool, reason string) error {
		if finished {
			return nil
		}
		finished = true
		result.LatencyMS = time.Since(start).Milliseconds()
		result.Reason = reason
		result.UpstreamID = o.UpstreamID()
		if u, ok := o.Result(); complete && ok {
			result.Usage = &u
			counts, priced := u.ChatCounts()
			if priced {
				cents := u.UncachedInput*p.price.input + counts.CachedInput*p.price.read + counts.Output*p.price.output
				consumed := (cents + 99) / 100
				result.Status, result.Reason = "settled", "message_stop_usage"
				result.Consumed, result.CreditHundredths = &consumed, &cents
			} else {
				result.Reason = "cache_creation_unpriced"
			}
		} else if reason == "" {
			switch {
			case o.Invalid():
				result.Reason = "message_invalid"
			case !p.stream:
				result.Reason = "complete_no_usage"
			case result.SawStop:
				result.Reason = "message_stop_no_usage"
			case result.FirstFrameMS != nil:
				result.Reason = "stream_cut_no_usage"
			default:
				result.Reason = "no_frames_no_usage"
			}
		}
		if p.stream && result.Status == "unknown" && result.Usage == nil {
			diag := o.Diagnostic()
			if diag.Reason != nil {
				result.Diagnostic = &diag
			}
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), finalizeDeadline)
		defer cancel()
		return h.Ledger.FinalizeMessages(ctx, rid, result)
	}
	defer func() { _ = finish(false, "") }()

	if !p.stream {
		h.serveNonstream(w, r, p.body, o, &result, finish)
		return
	}

	status, headers, reader, err := h.Transport.OpenMessages(r.Context(), p.body)
	if err != nil {
		_ = finish(false, upstreamFailure(r.Context(), err))
		writeError(w, 502, "upstream_unavailable")
		return
	}
	defer reader.Close()
	result.UpstreamStatus = status
	if status >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(reader, maxReply))
		result.Status = "released"
		if err := finish(false, fmt.Sprintf("upstream_http_%d", status)); err != nil {
			writeError(w, 503, "ledger_unavailable")
			return
		}
		if status < 400 || status > 599 {
			status = 502
		}
		if len(raw) == 0 {
			writeError(w, status, "upstream_error")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_, _ = w.Write(raw)
		return
	}
	if media, _, err := mime.ParseMediaType(headers.Get("Content-Type")); err != nil || media != "text/event-stream" {
		_ = finish(false, "upstream_bad_response")
		writeError(w, 502, "upstream_unavailable")
		return
	}
	o.SetRequestHeaderID(headers.Get("X-Request-Id"))
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	downstream := http.NewResponseController(w)
	if err := downstream.Flush(); err != nil {
		_ = finish(false, "client_disconnect")
		return
	}

	s := NewSSEDecoder(reader, o)
	for {
		frame, err := s.Next()
		if err != nil {
			reason := ""
			if !errors.Is(err, io.EOF) || r.Context().Err() != nil {
				reason = upstreamFailure(r.Context(), err)
			}
			_ = finish(false, reason)
			return
		}
		if result.FirstFrameMS == nil {
			first := time.Since(start).Milliseconds()
			result.FirstFrameMS = &first
		}
		terminal := frame.HasEvent && (frame.Event == "message_stop" || frame.Event == "error")
		if terminal {
			result.SawStop = frame.Event == "message_stop"
			reason := ""
			if !result.SawStop {
				reason = "upstream_error_event"
			}
			// Don't send authority to close a turn if the accounting sink
			// hasn't acknowledged that state (no retry or synthetic stop).
			if err := finish(result.SawStop, reason); err != nil {
				return
			}
		}
		_ = downstream.SetWriteDeadline(time.Now().Add(writeDeadline))
		_, err = w.Write(frame.Raw)
		if err == nil {
			err = downstream.Flush()
		}
		_ = downstream.SetWriteDeadline(time.Time{})
		if err != nil {
			_ = finish(false, "client_disconnect")
			return
		}
		if terminal {
			return
		}
	}
}
