package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

func main() {
	bind := flag.String("listen", "127.0.0.1:18885", "literal loopback address for the isolated demo")
	upstream := flag.String("mock", "", "literal loopback HTTPS mock host:port")
	ca := flag.String("mock-ca", "", "local mock TLS CA PEM")
	flag.Parse()
	host, _, err := net.SplitHostPort(*bind)
	if err != nil || !net.ParseIP(host).IsLoopback() || *upstream == "" || *ca == "" {
		log.Fatal("literal loopback listen and mock addresses and a mock CA are required")
	}
	pem, err := os.ReadFile(*ca)
	if err != nil {
		log.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		log.Fatal("invalid mock CA PEM")
	}
	tr, err := chat.NewLocalTransport(chat.LocalTransportConfig{
		Authority: *upstream, MockKey: "kiva-mock-upstream-token",
		FirstEvent: 100 * time.Second, Idle: 15 * time.Second, Connect: 15 * time.Second,
		TLS: &tls.Config{RootCAs: roots},
	})
	if err != nil {
		log.Fatal(err)
	}
	ledger := chat.NewMemoryLedger("kiva-mock-member-token", 3_500_000_000)
	h := &chat.Handler{Transport: tr, Ledger: ledger, OutputLimits: map[string]int64{"step-5": 64000, "step-5-preview": 64000}}
	mux := http.NewServeMux()
	// Sanitized fixture-only evidence, never a production route. The
	// server binds loopback and uses synthetic data/keys only.
	mux.HandleFunc("GET /fixture/requests/{id}", func(w http.ResponseWriter, r *http.Request) {
		row, found := ledger.Row(r.PathValue("id"))
		if !found {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(row)
	})
	mux.Handle("/", h)
	s := http.Server{Addr: *bind, Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second}
	fmt.Printf("isolated KivaStep Go demo, http://%s/healthz (not production)\n", *bind)
	log.Fatal(s.ListenAndServe())
}
