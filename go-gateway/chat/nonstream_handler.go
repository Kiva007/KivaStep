package chat

import (
	"context"
	"net/http"
	"time"
)

// Route only after the shared admission transaction created a durable hold.
// No downstream response bytes are committed until the one terminal result
// (including releases or unknowns) has been acknowledged by the ledger.
func (h *Handler) serveNonstreamChat(w http.ResponseWriter, r *http.Request, id string, prep prepared) {
	out, upstreamErr := h.Transport.CompleteChat(r.Context(), prep.model, prep.body)
	if out.Result.Status != "released" {
		// Python non-stream TTFT is the full upstream elapsed time; it
		// does not have an SSE first-event milestone. This fixture has no
		// additional production probe/settlement timing yet.
		latency := out.Result.LatencyMS
		out.Result.TTFTMS = &latency
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
	defer cancel()
	if err := h.Ledger.Finalize(ctx, id, out.Result); err != nil {
		// An ambiguous acknowledgment might already have updated the
		// ledger. Neither repeat the write nor replay the model POST.
		httpError(w, http.StatusServiceUnavailable, "ledger_unavailable")
		return
	}
	if upstreamErr != nil {
		httpError(w, http.StatusBadGateway, "upstream_unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(out.HTTPStatus)
	_, _ = w.Write(out.Body)
}
