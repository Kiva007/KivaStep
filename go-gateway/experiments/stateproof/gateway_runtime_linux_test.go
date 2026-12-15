//go:build linux

package stateproof

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

func testGatewayRuntimeDependencyInjection(t *testing.T) {
	write := func(value string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(value)) })
	}
	gate := func(header string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(header) != "fixture-allow" {
					w.WriteHeader(403)
					return
				}
				next.ServeHTTP(w, r)
			})
		}
	}
	audio := audioAdmission{}
	base := gatewayRuntimeDependencies{
		mode: "runtime-assembly-test", transport: &chat.LocalTransport{},
		textAdmission: &probeRouteAdmission{},
		asrClient: &asr.Client{}, asrAdmission: audio,
		ttsClient: &tts.LocalClient{}, ttsAdmission: audio,
		loadTTSKey: func(context.Context) string { return "fixture-key-not-used" },
		panel: write("injected panel"), memberInfo: write("injected member info"),
		hostPolicy: gate("X-Test-Host"), memberPolicy: gate("X-Test-Member"),
	}
	serve := func(h http.Handler, path string, allowHost, allowMember bool, want int, contains string) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if allowHost {
			r.Header.Set("X-Test-Host", "fixture-allow")
		}
		if allowMember {
			r.Header.Set("X-Test-Member", "fixture-allow")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || !strings.Contains(w.Body.String(), contains) {
			t.Fatalf("%s: code=%d payload=%q", path, w.Code, w.Body.String())
		}
	}
	for _, corrupt := range []func(*gatewayRuntimeDependencies){
		func(d *gatewayRuntimeDependencies) { d.hostPolicy = nil },
		func(d *gatewayRuntimeDependencies) { d.memberPolicy = nil },
		func(d *gatewayRuntimeDependencies) { d.loadTTSKey = nil },
		func(d *gatewayRuntimeDependencies) { d.textAdmission = nil },
		func(d *gatewayRuntimeDependencies) { d.audioChatMembers = map[string]struct{}{"not-a-fixture-id": {}} },
		func(d *gatewayRuntimeDependencies) {
			d.realtime = func(*chat.Slots) (http.Handler, error) { return nil, nil }
		},
	} {
		bad := base
		corrupt(&bad)
		if route, err := assembleGatewayRuntime(bad); err == nil || route != nil {
			t.Fatal("incomplete dependency set reached routing")
		}
	}
	h, err := assembleGatewayRuntime(base)
	if err != nil {
		t.Fatal(err)
	}
	serve(h, "/admin", false, true, 403, "")
	serve(h, "/admin", true, false, 403, "")
	serve(h, "/admin", true, true, 200, "injected panel")
	serve(h, "/step_plan/v1/models", true, true, 200, "injected member info")
	serve(h, "/healthz", true, true, 200, "runtime-assembly-test")
	serve(h, "/step_plan/v1/realtime", true, true, 404, "")
	serve(h, manualDisposalPath, true, true, 404, "")
	serve(h, "/step_plan/v1/responses", true, true, 404, "")

	base.realtime = func(slots *chat.Slots) (http.Handler, error) {
		if slots == nil {
			t.Fatal("Realtime factory needs shared admission slots")
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(r.URL.Path + "?" + r.URL.RawQuery))
		}), nil
	}
	base.manual = write("injected local action")
	h, err = assembleGatewayRuntime(base)
	if err != nil {
		t.Fatal(err)
	}
	serve(h, "/step_plan/v1/realtime?model=mock", true, true, 200, "/v1/realtime?model=mock")
	serve(h, manualDisposalPath, true, true, 200, "injected local action")
}
