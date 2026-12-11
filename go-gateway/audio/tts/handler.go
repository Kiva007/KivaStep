// Package tts implements a Step Plan MP3 route for isolated TLS fixtures.
package tts

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
	Model = "stepaudio-2.5-tts"
	Route = "/v1/audio/speech"
	StepPlanPath = "/step_plan/v1/audio/speech"
	CreditsPerChar = 580
	maxChars = 1000
	maxBody = 65536
	maxAudio = 8 << 20
)

var voicePattern = regexp.MustCompile("^[A-Za-z0-9_.-]{1,128}$")

type speech struct {
	wire []byte
	chars int
	credits int64
}

func prepare(body []byte) (speech, string) {
	var result speech
	canonical, err := chat.CanonicalPythonObject(body)
	if err != nil {
		return result, "invalid_json"
	}
	var payload map[string]json.RawMessage
	if canonical != nil && json.Unmarshal(canonical, &payload) != nil {
		return result, "invalid_json"
	}
	if stringField(payload["model"]) != Model {
		return result, "tts_model_unsupported"
	}
	for field := range payload {
		switch field {
		case "model", "input", "voice", "language", "response_format":
		default:
			return result, "tts_mode_unsupported"
		}
	}
	if v, ok := payload["response_format"]; ok && stringField(v) != "mp3" {
		return result, "tts_mode_unsupported"
	}
	input := stringField(payload["input"])
	if strings.TrimSpace(input) == "" {
		return result, "tts_invalid_input"
	}
	for range input {
		result.chars++
	}
	if result.chars > maxChars {
		return result, "tts_invalid_input"
	}
	for _, c := range input {
		if c < '\u4e00' || c > '\u9fff' {
			return result, "tts_char_class_unverified"
		}
	}
	voice := stringField(payload["voice"])
	if !voicePattern.MatchString(voice) {
		return result, "tts_invalid_voice"
	}
	if v, ok := payload["language"]; ok && stringField(v) != "zh" {
		return result, "tts_language_unverified"
	}
	result.wire, err = json.Marshal(map[string]string{
		"model": Model, "input": input, "voice": voice, "language": "zh", "response_format": "mp3",
	})
	if err != nil {
		return speech{}, "invalid_json"
	}
	result.credits = int64(result.chars) * CreditsPerChar
	return result, ""
}

func stringField(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return s
}

// Reservation embeds the existing gateway admission contract. Hold is always
// the full exact character price, including requests above 200,000 Credits.
type Reservation struct {
	chat.AdmissionRequest
	ClientUA string
}

// Outcome has no text, audio, provider Key or token usage. Chars belongs in
// timing_json.tts_chars; when settled, Consumed and reporting Credits agree.
type Outcome struct {
	Status string
	Reason string
	Chars int
	Consumed *int64
	LatencyMS int64
	TTFTMS *int64
}

// ReserveTTS must recheck the original member Key in the hold transaction.
// A failed FinalizeTTS acknowledgement is ambiguous and must not be retried.
type Ledger interface {
	Authenticate(context.Context, string) (chat.AdmissionMember, error)
	ReserveTTS(context.Context, Reservation) (string, error)
	FinalizeTTS(context.Context, string, Outcome) error
}

// Handler must share Slots across APIs. LoadKey runs only after a reservation.
type Handler struct {
	Ledger Ledger
	Slots *chat.Slots
	Client *LocalClient
	LoadKey func(context.Context) string
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != Route {
		answerError(w, 404, "not_found")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		answerError(w, 405, "method_not_allowed")
		return
	}
	if h == nil || h.Ledger == nil || h.Slots == nil || h.Client == nil || h.Client.client == nil {
		answerError(w, 503, "tts_unavailable")
		return
	}
	// Python authenticates before MIME/body; it takes a slot after validation.
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 || !strings.HasPrefix(auth[0], "Bearer ") || len(auth[0]) == len("Bearer ") {
		earlyError(w, 401, "invalid_member_key")
		return
	}
	token := strings.TrimPrefix(auth[0], "Bearer ")
	member, err := h.Ledger.Authenticate(r.Context(), token)
	if err != nil {
		w.Header().Set("Connection", "close")
		writeRejection(w, err)
		return
	}
	if member.ID == "" {
		earlyError(w, 401, "invalid_member_key")
		return
	}
	ct, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || ct != "application/json" {
		earlyError(w, 415, "expected_json")
		return
	}
	if len(r.TransferEncoding) > 0 || r.Header.Get("Transfer-Encoding") != "" {
		earlyError(w, 400, "transfer_encoding_unsupported")
		return
	}
	if r.ContentLength > maxBody {
		earlyError(w, 413, "body_too_large")
		return
	}
	if r.ContentLength <= 0 || r.Body == nil {
		earlyError(w, 400, "body_required")
		return
	}
	raw := make([]byte, r.ContentLength)
	if _, err := io.ReadFull(r.Body, raw); err != nil {
		earlyError(w, 400, "incomplete_body")
		return
	}
	req, code := prepare(raw)
	if code != "" {
		answerError(w, 400, code)
		return
	}
	if member.ConcurrencyLimit == 0 {
		member.ConcurrencyLimit = 8
	}
	release := h.Slots.TryAcquire(member)
	if release == nil {
		answerError(w, 429, "concurrency_limit_exceeded")
		return
	}
	defer release()
	ua := strings.TrimSpace(r.UserAgent())
	if chars := []rune(ua); len(chars) > 512 {
		ua = string(chars[:512])
	}
	rid, err := h.Ledger.ReserveTTS(r.Context(), Reservation{
		AdmissionRequest: chat.AdmissionRequest{
			MemberID: member.ID, MemberToken: token, Model: Model, Hold: req.credits,
		},
		ClientUA: ua,
	})
	if err != nil {
		writeRejection(w, err)
		return
	}
	if rid == "" {
		answerError(w, 503, "ledger_unavailable")
		return
	}
	started := time.Now()
	var key string
	if h.LoadKey != nil {
		key = h.LoadKey(r.Context())
	}
	reply := h.Client.synthesize(r.Context(), req, key)
	reply.outcome.LatencyMS = time.Since(started).Milliseconds()
	if key == "" {
		reply.outcome.LatencyMS = 0
	} else {
		reply.outcome.TTFTMS = &reply.outcome.LatencyMS
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer cancel()
	// Lost ACK might already be durable. Never replay or write audio on error.
	if err := h.Ledger.FinalizeTTS(ctx, rid, reply.outcome); err != nil {
		answerError(w, 503, "ledger_unavailable")
		return
	}
	if reply.status != http.StatusOK {
		answerError(w, reply.status, reply.code)
		return
	}
	w.Header().Set("Content-Type", "audio/mpeg")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconv.Itoa(len(reply.audio)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(reply.audio)
}

func writeRejection(w http.ResponseWriter, err error) {
	var reject chat.Reject
	if errors.As(err, &reject) {
		switch reject.Status {
		case 401:
			answerError(w, 401, "invalid_member_key")
			return
		case 429:
			switch reject.Code {
			case "member_budget_exhausted", "key_budget_exhausted", "concurrency_limit_exceeded":
				answerError(w, 429, reject.Code)
				return
			}
		}
	}
	answerError(w, 503, "ledger_unavailable")
}

func earlyError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Connection", "close")
	answerError(w, code, message)
}

func answerError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{"message": message, "code": message},
	})
}
