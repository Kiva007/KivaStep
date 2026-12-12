package audiochat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const Route = "/v1/chat/completions"

type Outcome struct {
	Status, Reason, UpstreamID string
	LatencyMS                  int64
	Usage                      *Usage
	Credits                    *int64
}

type Admission interface {
	Authenticate(context.Context, string) (chat.AdmissionMember, error)
	ReserveAudioChat(context.Context, chat.AdmissionRequest) (string, error)
	FinalizeAudioChat(context.Context, string, Outcome) error
}

// Handler is opt-in and fixture-only. Its LocalTransport cannot dial network
// hosts and its roster must be configured by the server, never a request.
type Handler struct {
	Enabled   bool
	Members   map[string]struct{}
	Slots     *chat.Slots
	Ledger    Admission
	Transport *chat.LocalTransport
}

func fail(w http.ResponseWriter, r *http.Request, status int, code string, beforeBody bool) {
	if beforeBody && r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]map[string]string{"error": {"code": code}})
}

func reject(w http.ResponseWriter, r *http.Request, err error, beforeBody bool) {
	var e chat.Reject
	if errors.As(err, &e) {
		fail(w, r, e.Status, e.Code, beforeBody)
		return
	}
	fail(w, r, 503, "ledger_unavailable", beforeBody)
}

var idPattern = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,160}$")

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.Enabled || r.Method != http.MethodPost || (r.URL.Path != Route && r.URL.Path != StepPlanPath) {
		fail(w, r, 404, "not_found", true)
		return
	}
	start := time.Now()
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || key == "" {
		fail(w, r, 401, "invalid_member_key", true)
		return
	}
	if h.Slots == nil || h.Ledger == nil || h.Transport == nil {
		fail(w, r, 503, "ledger_unavailable", true)
		return
	}
	member, err := h.Ledger.Authenticate(r.Context(), key)
	if err != nil {
		reject(w, r, err, true)
		return
	}
	if member.ID == "" || member.ConcurrencyLimit <= 0 {
		fail(w, r, 503, "ledger_unavailable", true)
		return
	}
	content, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || content != "application/json" {
		fail(w, r, 415, "expected_json", true)
		return
	}
	release := h.Slots.TryAcquire(member)
	if release == nil {
		fail(w, r, 429, "concurrency_limit_exceeded", true)
		return
	}
	defer release()
	switch {
	case len(r.TransferEncoding) > 0 || r.Header.Get("Transfer-Encoding") != "":
		fail(w, r, 400, "transfer_encoding_unsupported", true)
		return
	case r.ContentLength > MaxBodyBytes:
		fail(w, r, 413, "body_too_large", true)
		return
	case r.ContentLength <= 0:
		fail(w, r, 400, "body_required", true)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, r.ContentLength))
	if err != nil || int64(len(raw)) != r.ContentLength {
		fail(w, r, 400, "incomplete_body", true)
		return
	}
	h.ServeAdmitted(w, r, raw, member, key, start)
}

// ServeAdmitted shares the fixture Chat listener's existing auth, body
// admission and concurrency slot. The reservation still revalidates the
// original key inside the transaction before any provider dispatch.
func (h *Handler) ServeAdmitted(w http.ResponseWriter, r *http.Request, raw []byte, member chat.AdmissionMember, key string, start time.Time) {
	if !h.Enabled {
		fail(w, r, 404, "not_found", false)
		return
	}
	if h.Ledger == nil || h.Transport == nil || member.ID == "" || key == "" {
		fail(w, r, 503, "ledger_unavailable", false)
		return
	}
	if len(raw) == 0 || len(raw) > MaxBodyBytes {
		fail(w, r, 400, "audio_body_invalid", false)
		return
	}
	plan, err := Prepare(raw)
	if err != nil {
		fail(w, r, 400, err.Error(), false)
		return
	}
	if err := CheckMember(member.ID, h.Members); err != nil {
		fail(w, r, 403, err.Error(), false)
		return
	}
	id, err := h.Ledger.ReserveAudioChat(r.Context(), chat.AdmissionRequest{
		MemberID: member.ID, MemberToken: key, Model: Model, Hold: plan.Hold,
	})
	if err != nil {
		reject(w, r, err, false)
		return
	}
	if id == "" {
		fail(w, r, 503, "ledger_unavailable", false)
		return
	}
	w.Header().Set("X-Request-Id", id)

	entity, err := h.Transport.CompleteAudioChatEntity(r.Context(), plan.Wire)
	out := Outcome{Status: "unknown", Reason: "upstream_bad_response", UpstreamID: entity.UpstreamID,
		LatencyMS: time.Since(start).Milliseconds()}
	status, code := 502, "upstream_unavailable"
	switch {
	case errors.Is(r.Context().Err(), context.Canceled):
		out.Reason = "client_disconnect"
	case errors.Is(err, context.DeadlineExceeded):
		out.Reason = "upstream_timeout"
	case err != nil:
		// Transport failed, or a successful status lacked a whole body.
		// The provider may already have performed the request.
	case entity.Status < 200 || entity.Status >= 300:
		out.Status, out.Reason = "released", fmt.Sprintf("upstream_http_%d", entity.Status)
		if entity.Status >= 400 && entity.Status <= 599 {
			status = entity.Status
		}
		code = "upstream_error"
	default:
		mimeType, _, _ := mime.ParseMediaType(entity.Header.Get("Content-Type"))
		reply, ok := getObj(entity.Body)
		if mimeType == "application/json" && ok {
			if provider, _ := str(reply["id"]); idPattern.MatchString(provider) {
				out.UpstreamID = provider
			}
			status, code = 200, ""
			out.Reason = "complete_no_usage"
			if usage, cost, ok := ObserveComplete(entity.Body); ok {
				out.Status, out.Reason, out.Usage, out.Credits = "settled", "complete_usage", &usage, &cost
			}
		}
	}

	// A lost acknowledgement is not proof that the transaction failed.
	// Never release or retry the model POST; withhold the success body.
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer cancel()
	if err := h.Ledger.FinalizeAudioChat(finishCtx, id, out); err != nil {
		fail(w, r, 503, "ledger_unavailable", false)
		return
	}
	if status != 200 {
		fail(w, r, status, code, false)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(200)
	_, _ = w.Write(entity.Body)
}
