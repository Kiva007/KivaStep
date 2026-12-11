package probe

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func raw(ms int, buckets string) string {
	return fmt.Sprintf("{\"schema_version\":1,\"scope\":\"personal_account\",\"observed_at_ms\":%d,\"quota\":{\"state\":\"known\",\"allowed\":true,\"credit_buckets\":[%s]}}", ms, buckets)
}

func b(kind, total, left, extra string) string {
	return fmt.Sprintf("{\"type\":%q,\"total\":%q,\"remaining\":%q%s}", kind, total, left, extra)
}

func mustParse(t *testing.T, raw string) *Snapshot {
	t.Helper()
	s, err := Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestQuotaProbeExactEvidence(t *testing.T) {
	base := b("daily","20","12","")
	before := mustParse(t, raw(10, base))
	for _, tc := range []struct {
		name, next, exact string
		ms int
		status Status
	}{
		{"zero", base,"0",11,OK},
		{"fraction", b("daily","20","11.999999999999",""),"0.000000000001",11,OK},
		{"stale", base,"",10,Stale},
		{"raw total spelling changed",b("daily","20.0","12",""),"",11,Unmeasurable},
		{"replenishment",b("daily","20","13",""),"",11,Unmeasurable},
		{"duplicate",base+","+base,"",11,Unmeasurable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := Assess(before, mustParse(t,raw(tc.ms,tc.next)))
			if got.Status != tc.status || got.DeltaExact != tc.exact || ((got.Delta != nil) != (tc.status == OK)) {
				t.Fatalf("measurement %+v", got)
			}
			if tc.name == "fraction" && (*got.Delta != 0 || got.PostRemaining != nil) {
				t.Fatalf("legacy projection delta=%v post=%v", got.Delta, got.PostRemaining)
			}
		})
	}
	if got := Assess(before, nil); got.Status != UsageError || got.Delta != nil {
		t.Fatalf("post failure %+v", got)
	}
	timed := b("daily","20","12",",\"expires_at_ms\":11,\"resets_at_ms\":null")
	if got := Assess(mustParse(t,raw(10,timed)),mustParse(t,raw(11,timed))); got.Status != Unmeasurable {
		t.Fatal("expiry at right edge must invalidate the result")
	}
	before = mustParse(t,raw(10,b("a","20","12","")+","+b("b","20","15","")))
	after := mustParse(t,raw(11,b("b","20","14.5","")+","+b("a","20","11.25","")))
	if got := Assess(before,after); got.Delta == nil || *got.Delta != 1 || got.DeltaExact != "1.25" {
		t.Fatalf("aggregate without early per-bucket truncation: %+v",got)
	}
}

func TestQuotaProbeStrictNestedSchema(t *testing.T) {
	outer := "{\"schema_version\":1,\"scope\":\"personal_account\",\"observed_at_ms\":0,\"credit_buckets\":[{\"type\":\"x\",\"total\":\"10\",\"remaining\":\"0\"}]}"
	if got := mustParse(t,outer); got.Known || got.Remaining() != nil {
		t.Fatal("top-level dashboard fallback became billing evidence")
	}
	known := raw(10,b("x","10","0",""))
	if got := mustParse(t,known).Remaining(); got == nil || *got != 0 {
		t.Fatal("explicit zero went missing")
	}
	for _, invalid := range []string{
		strings.Replace(known,"\"schema_version\":1","\"schema_version\":true",1),
		strings.Replace(known,"\"observed_at_ms\":10","\"observed_at_ms\":1e1",1),
		raw(10,""), raw(10,b("","10","0","")), raw(10,b("x","10","11","")),
		raw(10,b("x","10","0",",\"resets_at_ms\":false")),
	} {
		if _, err := Parse([]byte(invalid)); err == nil {
			t.Fatalf("invalid accepted: %s",invalid)
		}
	}
	if got := Assess(mustParse(t,raw(10,b("x","99","12.0",""))),nil); got != nil {
		t.Fatal("fractional pre-snapshot should skip follow-up")
	}
	if got := mustParse(t,raw(10,b("x","10000000000000000000","9223372036854775808",""))).Remaining(); got != nil {
		t.Fatal("out-of-range SQLite tally must not wrap")
	}
}

func TestQuotaProbeVerifiedLoopbackAndNoRedirect(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
		n := calls.Add(1)
		if r.Method != "GET" || r.URL.RequestURI() != UsagePath || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Errorf("wrong mock request method, target or auth")
			http.Error(w,"bad fixture",400)
			return
		}
		if n == 3 {
			http.Redirect(w,r,"/must-not-visit",http.StatusFound)
			return
		}
		fmt.Fprint(w,raw(int(n),b("daily","20","12","")))
	}))
	defer srv.Close()

	address := strings.TrimPrefix(srv.URL,"https://")
	roots := x509.NewCertPool()
	if _, err := NewLoopbackClient("192.0.2.1:443",roots); err == nil {
		t.Fatal("external origin allowed")
	}
	bad, err := NewLoopbackClient(address,roots)
	if err != nil { t.Fatal(err) }
	if _, err := bad.Fetch(context.Background(),"fixture"); err == nil || calls.Load() != 0 {
		t.Fatal("untrusted cert accepted")
	}
	roots.AddCert(srv.Certificate())
	client, err := NewLoopbackClient(address,roots)
	if err != nil { t.Fatal(err) }
	ctx := context.Background()
	if client.Finish(ctx,nil,"fixture") != nil || calls.Load() != 0 {
		t.Fatal("nil pre sent post")
	}
	pre := client.Start(ctx,"fixture")
	got := client.Finish(ctx,pre,"fixture")
	if pre == nil || got == nil || got.Status != OK || got.Delta == nil || *got.Delta != 0 || calls.Load() != 2 {
		t.Fatalf("bad measured window: %+v calls=%d",got,calls.Load())
	}
	if _, err := client.Fetch(ctx,"fixture"); err == nil || calls.Load() != 3 {
		t.Fatalf("redirect followed or accepted: %v calls=%d",err,calls.Load())
	}
}
