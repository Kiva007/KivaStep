//go:build linux

package stateproof

import (
	"crypto/sha256"
	"net/http"
	"strings"
	"unicode/utf8"
)

const releasePolicyHost = "api.kivaspace.com"

type releaseIdentityConfig struct {
	PublicHost string
	AdminPassword string
	AEAD []byte
}

type releaseIdentityPolicies struct {
	panel http.Handler
	memberInfo http.Handler
	hostPolicy func(http.Handler) http.Handler
	memberPolicy func(http.Handler) http.Handler
}

// These are reusable policy dependencies. No command wires them to a
// production listener. The activation owner still needs the fenced writer,
// vetted credentials, production transport and feature admission.
func newReleaseIdentityPolicies(l *ledger, c releaseIdentityConfig) (releaseIdentityPolicies, error) {
	if c.PublicHost != releasePolicyHost || !utf8.ValidString(c.AdminPassword) ||
		utf8.RuneCountInString(c.AdminPassword) < 20 || len(c.AdminPassword) > 200 ||
		strings.ContainsAny(c.AdminPassword, "\x00\r\n") || len(c.AEAD) != 32 {
		return releaseIdentityPolicies{}, errInput
	}
	access := panelRequestPolicy{publicHost: c.PublicHost}
	read, err := newPanelWithRequestPolicy(l, sha256.Sum256([]byte("admin:"+c.AdminPassword)), access)
	if err != nil {
		return releaseIdentityPolicies{}, err
	}
	proof, err := newAdminProof(l, c.AEAD)
	if err != nil {
		return releaseIdentityPolicies{}, err
	}
	p, err := newSyntheticPanelActions(read, proof)
	if err != nil {
		return releaseIdentityPolicies{}, err
	}
	memberInfo := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && len(r.Header.Values("Authorization")) != 1 {
			fixtureMemberInfoError(w, 401, "invalid_member_key")
			return
		}
		l.memberInfoUnderPolicy(w, r, func(token string) bool {
			return strings.HasPrefix(token, "ksm_") && utf8.ValidString(token) && utf8.RuneCountInString(token) <= 80
		})
	})
	hostGuard := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path := r.URL.EscapedPath()
			if path == manualDisposalPath {
				http.NotFound(w, r)
				return
			}
			if path == "/healthz" && panelFixtureHost.MatchString(r.Host) &&
				localProxyPeer(r.RemoteAddr) && (panelRequestPolicy{}).accepts(r) {
				next.ServeHTTP(w, r)
				return
			}
			if !access.accepts(r) {
				w.Header().Set("Connection", "close")
				panelReadError(w, 403, "public_host_required")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	// Business routes use their existing ledger-backed authenticate and
	// reserve methods. Their entry must not have a hardcoded test Key list
	// or a second admission mechanism that can succeed without the ledger.
	memberGuard := func(next http.Handler) http.Handler { return next }
	return releaseIdentityPolicies{
		panel: p, memberInfo: memberInfo,
		hostPolicy: hostGuard, memberPolicy: memberGuard,
	}, nil
}

