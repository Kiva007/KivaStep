package messages

import (
	"bytes"
	"errors"
	"fmt"
	"mime"
	"net/http"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

func (h *Handler) serveNonstream(w http.ResponseWriter, r *http.Request, body []byte, o *Observer, result *Result, finish func(bool, string) error) {
	status, headers, raw, err := h.Transport.CompleteMessagesEntity(r.Context(), body, MaxJSONBytes)
	result.UpstreamStatus = status
	if status >= 200 && status < 300 {
		o.SetRequestHeaderID(headers.Get("X-Request-Id"))
	}
	if err != nil {
		reason := upstreamFailure(r.Context(), err)
		if errors.Is(err, chat.ErrIncompleteMessagesEntity) {
			reason = "upstream_bad_response"
		}
		if err := finish(false, reason); err != nil {
			writeError(w, 503, "ledger_unavailable")
			return
		}
		writeError(w, 502, "upstream_unavailable")
		return
	}
	if status < 200 || status >= 300 {
		result.Status = "released"
		if err := finish(false, fmt.Sprintf("upstream_http_%d", status)); err != nil {
			writeError(w, 503, "ledger_unavailable")
			return
		}
		if status < 400 || status > 599 {
			status = 502
		}
		writeError(w, status, "upstream_error")
		return
	}
	media, _, mediaErr := mime.ParseMediaType(headers.Get("Content-Type"))
	if mediaErr != nil || media != "application/json" || o.ObserveMessage(raw) != nil {
		if err := finish(false, "upstream_bad_response"); err != nil {
			writeError(w, 503, "ledger_unavailable")
			return
		}
		writeError(w, 502, "upstream_unavailable")
		return
	}
	result.WholeResponse = true
	if err := finish(true, ""); err != nil {
		// A lost ACK may mean the debit is already durable. Do not retry
		// the finish or replay the provider POST; withhold the payload.
		writeError(w, 503, "ledger_unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf}))
}
