//go:build linux

package stateproof

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"time"
)

var errFixedOriginRehearsal = errors.New("fixed Step Plan rehearsal requires isolated loopback DNS and the fixture CA")

// Only the existing marked installed rehearsal can reach this check. Keep
// the exact fixed provider DNS/port/SNI in the serving adapters; only the
// disposable host's resolver and certificate trust differ. This check
// supplements, rather than replaces, the PrivateNetwork service boundary.
func fixtureFixedOriginSafe(ctx context.Context, stateDir string) error {
	if os.Getenv("SSL_CERT_FILE") != filepath.Join(stateDir, fixtureCertificate) {
		return errFixedOriginRehearsal
	}
	ifaces, err := net.Interfaces()
	if err != nil || len(ifaces) != 1 || ifaces[0].Name != "lo" || ifaces[0].Flags&net.FlagLoopback == 0 {
		return errFixedOriginRehearsal
	}
	window, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupIPAddr(window, "api.stepfun.com")
	if err != nil || len(ips) == 0 {
		return errFixedOriginRehearsal
	}
	for _, ip := range ips {
		if !ip.IP.Equal(net.IPv4(127,0,0,1)) || ip.Zone != "" {
			return errFixedOriginRehearsal
		}
	}
	return nil
}
