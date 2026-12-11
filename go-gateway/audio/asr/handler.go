package asr

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// Admission is route-specific, but reuses the gateway's identity/hold shape.
// ReserveASR must revalidate the token inside the transaction that reserves
// the full hold. FinalizeASR acknowledges a durable terminal transition.
type Admission interface {
	Authenticate(context.Context, string) (chat.AdmissionMember, error)
	ReserveASR(context.Context, chat.AdmissionRequest) (string, error)
	FinalizeASR(context.Context, string, Result) error
}

type Result struct {
	Status, Reason string
	Consumed, Credits *int64
	Samples, SecondsBilled int64
	LatencyMS, TTFTMS int64
	UpstreamStatus int
}

// Handler is not registered on any live route. Its only usable transport is
// the validated loopback fixture Client.
type Handler struct {
	Admission Admission
	Client *Client
	Slots *chat.Slots
	localSlots chat.Slots
}

var safeID = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,160}$")

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != Route {
		writeError(w, http.StatusNotFound, "not_found")
		return
	}
	if h == nil || h.Admission == nil {
		earlyError(w, http.StatusServiceUnavailable, "ledger_unavailable")
		return
	}
	token, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found || token == "" {
		earlyError(w, http.StatusUnauthorized, "invalid_member_key")
		return
	}
	member, err := h.Admission.Authenticate(r.Context(), token)
	if err != nil {
		status, code := rejected(err)
		earlyError(w, status, code)
		return
	}
	if member.ID == "" {
		earlyError(w, http.StatusUnauthorized, "invalid_member_key")
		return
	}
	kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || kind != "application/json" {
		earlyError(w, http.StatusUnsupportedMediaType, "expected_json")
		return
	}
	if len(r.TransferEncoding) != 0 || r.Header.Get("Transfer-Encoding") != "" {
		earlyError(w, http.StatusBadRequest, "transfer_encoding_unsupported")
		return
	}
	if r.ContentLength > maxBody {
		earlyError(w, http.StatusRequestEntityTooLarge, "body_too_large")
		return
	}
	if r.ContentLength <= 0 || r.Body == nil {
		earlyError(w, http.StatusBadRequest, "body_required")
		return
	}
	raw := make([]byte, int(r.ContentLength))
	if _, err := io.ReadFull(r.Body, raw); err != nil {
		earlyError(w, http.StatusBadRequest, "incomplete_body")
		return
	}
	prepared, code := makeRequest(raw)
	if code != "" {
		writeError(w, http.StatusBadRequest, code)
		return
	}
	slots := h.Slots
	if slots == nil {
		slots = &h.localSlots
	}
	if member.ConcurrencyLimit == 0 {
		member.ConcurrencyLimit = 8
	}
	release := slots.TryAcquire(member)
	if release == nil {
		writeError(w, http.StatusTooManyRequests, "concurrency_limit_exceeded")
		return
	}
	defer release()
	rid, err := h.Admission.ReserveASR(r.Context(), chat.AdmissionRequest{
		MemberID: member.ID, MemberToken: token, Model: Model, Hold: prepared.credits,
	})
	if err != nil {
		status, code := rejected(err)
		writeError(w, status, code)
		return
	}
	if rid == "" {
		writeError(w, http.StatusServiceUnavailable, "ledger_unavailable")
		return
	}
	if safeID.MatchString(rid) && !strings.Contains(rid, token) &&
		(h.Client == nil || h.Client.key == "" || !strings.Contains(rid, h.Client.key)) {
		w.Header().Set("X-Request-Id", rid)
	}

	started := time.Now()
	out := Result{Status: "unknown", Reason: "asr_incomplete_stream", Samples: prepared.samples, SecondsBilled: prepared.seconds}
	first := false
	once := false
	finish := func() error {
		if once {
			return nil
		}
		once = true
		out.LatencyMS = time.Since(started).Milliseconds()
		if !first {
			out.TTFTMS = out.LatencyMS
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		defer cancel()
		return h.Admission.FinalizeASR(ctx, rid, out)
	}
	defer func() { _ = finish() }()
	beforeHeadersError := func(status int, code string) {
		if finish() != nil {
			writeError(w, http.StatusServiceUnavailable, "ledger_unavailable")
			return
		}
		writeError(w, status, code)
	}

	resp, err := h.Client.open(r.Context(), prepared)
	if err != nil {
		out.Reason = failure(r.Context(), err)
		code := "upstream_unavailable"
		switch out.Reason {
		case "upstream_key_missing":
			out.Status, code = "released", "upstream_key_not_set"
		case "upstream_key_invalid":
			out.Status, code = "released", "upstream_key_invalid"
		}
		beforeHeadersError(http.StatusBadGateway, code)
		return
	}
	defer resp.Body.Close()
	out.UpstreamStatus = resp.StatusCode
	if resp.StatusCode >= 300 && resp.StatusCode <= 599 {
		// The pinned urllib opener treats these as explicit HTTP errors
		// (including refused redirects); never relay the response body.
		out.Status, out.Reason = "released", "upstream_http_" + strconv.Itoa(resp.StatusCode)
		status := resp.StatusCode
		if status < 400 {
			status = http.StatusBadGateway
		}
		beforeHeadersError(status, "upstream_error")
		return
	}
	kind, _, err = mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || err != nil || kind != "text/event-stream" {
		out.Reason = "asr_unexpected_response"
		beforeHeadersError(http.StatusBadGateway, "upstream_unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	flush := http.NewResponseController(w).Flush
	if err := flush(); err != nil {
		out.Reason = "client_disconnect"
		return
	}
	stream := readEvents(resp.Body, h.Client.key)
	for {
		ev, err := stream.next()
		if err != nil {
			out.Reason = failure(r.Context(), err)
			return
		}
		if !first {
			first = true
			out.TTFTMS = time.Since(started).Milliseconds()
		}
		if ev.kind == doneType {
			out.Status, out.Reason = "settled", "asr_complete"
			n := prepared.credits
			out.Consumed, out.Credits = &n, &n
			if finish() != nil {
				return // No terminal frame, never retry ambiguous Finish.
			}
			_, err := w.Write(ev.wire)
			if err == nil {
				_ = flush()
			}
			return
		}
		if _, err := w.Write(ev.wire); err != nil || flush() != nil {
			out.Reason = "client_disconnect"
			return
		}
	}
}

func rejected(err error) (int, string) {
	var e chat.Reject
	if errors.As(err, &e) && e.Status >= 400 && e.Status <= 599 {
		return e.Status, e.Code
	}
	return http.StatusServiceUnavailable, "ledger_unavailable"
}

func failure(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.Canceled) {
		return "client_disconnect"
	}
	var code codeError
	if errors.As(err, &code) {
		return string(code)
	}
	var timeout net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout()) {
		return "upstream_timeout"
	}
	return "upstream_unavailable"
}

func earlyError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Connection", "close")
	writeError(w, status, code)
}
func writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "message": code}})
}
