// Package teststepplan runs protocol tests on a real loopback TLS connection
// while still verifying the production endpoint name and certificate policy.
package teststepplan

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

const Host = "api.stepfun.com"

func Start(t *testing.T, handler http.Handler) (*x509.CertPool, func(context.Context, string, string) (net.Conn, error)) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{CommonName: Host},
		DNSNames: []string{Host},
		NotBefore: time.Now().Add(-time.Minute),
		NotAfter: time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	raw, err := x509.CreateCertificate(rand.Reader, cert, cert, public, private)
	if err != nil {
		t.Fatal(err)
	}
	root, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{raw}, PrivateKey: private}}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return roots, func(ctx context.Context, network, addr string) (net.Conn, error) {
		if network != "tcp" || addr != Host+":443" {
			t.Errorf("dial mismatch: %s %s", network, addr)
			return nil, &net.AddrError{Err: "unexpected dial", Addr: addr}
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
	}
}
