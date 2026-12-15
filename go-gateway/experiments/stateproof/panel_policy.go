package stateproof

import (
	"net"
	"net/http"
)

// panelRequestPolicy is explicitly selected by the owning entry, never by
// a Host or proxy-origin header supplied by a browser. The zero value keeps
// the private fixture behavior unchanged for existing tests and callers.
type panelRequestPolicy struct {
	publicHost string
}

func (p panelRequestPolicy) accepts(r *http.Request) bool {
	if r.URL.IsAbs() || len(r.Header.Values("X-Forwarded-Host")) != 0 {
		return false
	}
	if p.publicHost == "" {
		return panelFixtureHost.MatchString(r.Host)
	}
	return r.Host == p.publicHost && localProxyPeer(r.RemoteAddr) &&
		len(r.Header.Values("Forwarded")) == 0
}

func (p panelRequestPolicy) sameOrigin(r *http.Request) bool {
	origin := r.Header.Values("Origin")
	if len(origin) != 1 || !p.accepts(r) {
		return false
	}
	if p.publicHost != "" {
		// A reverse proxy terminates TLS. Require the configured fixed
		// browser origin; never derive it from X-Forwarded-Proto.
		return origin[0] == "https://"+p.publicHost
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return origin[0] == scheme+"://"+r.Host
}

func localProxyPeer(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	return err == nil && port != "" && net.ParseIP(host).IsLoopback()
}
