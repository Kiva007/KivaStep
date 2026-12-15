//go:build linux

package stateproof

import (
	"crypto/hmac"
	"encoding/json"
	"mime"
	"net/http"
	"regexp"
)

const manualDisposalPath = "/admin/disposition"

var manualDisposalID = regexp.MustCompile("^[A-Za-z0-9_-]{1,96}$")

// Private opt-in fixture action. The serving process already owns both
// writer leases; never reopen the ledger or accept operator-supplied prices.
func (h *syntheticPanelActions) manualDisposal(w http.ResponseWriter, r *http.Request) {
	panelReadHeaders(w)
	if !rtLoopback(r.RemoteAddr) || !panelFixtureHost.MatchString(r.Host) || r.URL.IsAbs() ||
		r.URL.RawQuery != "" || len(r.Header.Values("Forwarded")) != 0 ||
		len(r.Header.Values("X-Forwarded-Host")) != 0 || len(r.Header.Values("X-Forwarded-For")) != 0 ||
		len(r.Header.Values("X-Forwarded-Proto")) != 0 {
		panelReadError(w, 403, "local_host_required")
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		panelReadError(w, 405, "method_not_allowed")
		return
	}
	_, who, err := h.authenticate(r, true)
	if err != nil {
		panelActionError(w, err)
		return
	}
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"csrf": h.token(who)})
		return
	}
	ct := r.Header.Values("Content-Type")
	if len(ct) != 1 {
		panelReadError(w, 415, "expected_form")
		return
	}
	media, _, err := mime.ParseMediaType(ct[0])
	if err != nil || media != "application/x-www-form-urlencoded" {
		panelReadError(w, 415, "expected_form")
		return
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if origin := r.Header.Values("Origin"); len(origin) != 1 || origin[0] != scheme+"://"+r.Host {
		panelReadError(w, 403, "invalid_origin")
		return
	}
	if r.ContentLength > 1024 {
		panelReadError(w, 413, "body_too_large")
		return
	}
	form, err := panelActionForm(r)
	if err != nil {
		panelActionError(w, err)
		return
	}
	if len(form) != 2 || len(form["csrf"]) != 1 || len(form["request_id"]) != 1 ||
		!manualDisposalID.MatchString(form.Get("request_id")) {
		panelReadError(w, 400, "invalid_disposition_form")
		return
	}
	if !hmac.Equal([]byte(h.token(who)), []byte(form.Get("csrf"))) {
		panelReadError(w, 403, "invalid_csrf")
		return
	}
	out, err := h.panel.state.applyManualDisposal(r.Context(), form.Get("request_id"))
	if err != nil {
		panelActionError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if out.state == disposalReview {
		w.WriteHeader(http.StatusConflict)
	}
	_ = json.NewEncoder(w).Encode(struct {
		State   string `json:"state"`
		Reason  string `json:"reason"`
		Credits int64  `json:"credits,omitempty"`
	}{out.state, out.reason, out.credits})
}
