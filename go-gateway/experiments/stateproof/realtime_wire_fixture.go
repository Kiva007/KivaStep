package stateproof

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/realtime"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// This handler belongs only to the synthetic stateproof module; no production
// route instantiates it. A zero value is disabled, and even an enabled fixture
// admits only a specific synthetic member and credential from literal loopback.
type realtimeHTTPFixture struct {
	enabled     bool
	state       *ledger
	slots       *chat.Slots
	origin      *chat.RealtimeWireFixture
	afterCommit func() error
}

// realtimeRoute does not choose credentials, members, ingress policy, or
// origin dialer. Those are validated and supplied by the configured runtime.
type realtimeRoute struct {
	state          *ledger
	slots          *chat.Slots
	ingress        func(*http.Request) bool
	authenticate   func(context.Context, string) (chat.AdmissionMember, error)
	allowedMember  func(string) bool
	dial           func(context.Context) (net.Conn, error)
	originFrameOK  func([]byte) bool
	afterCommit    func() error
}

const rtFixturePath = "/v1/realtime"

func rtLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	return err == nil && net.ParseIP(host).IsLoopback()
}

func rtUpgradeHeader(req *http.Request) (string, bool) {
	hasUpgrade := false
	for _, value := range req.Header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			hasUpgrade = hasUpgrade || strings.EqualFold(strings.TrimSpace(token), "upgrade")
		}
	}
	keys := req.Header.Values("Sec-WebSocket-Key")
	if !hasUpgrade || len(keys) != 1 || len(req.Header.Values("Upgrade")) != 1 ||
		!strings.EqualFold(req.Header.Get("Upgrade"), "websocket") ||
		req.Header.Get("Sec-WebSocket-Version") != "13" ||
		len(req.Header.Values("Sec-WebSocket-Protocol"))+len(req.Header.Values("Sec-WebSocket-Extensions")) != 0 {
		return "", false
	}
	n, err := base64.StdEncoding.Strict().DecodeString(keys[0])
	if err != nil || len(n) != 16 {
		return "", false
	}
	d := sha1.Sum([]byte(keys[0] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(d[:]), true
}

func (h realtimeHTTPFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.enabled || h.state == nil || h.origin == nil {
		http.NotFound(w, r)
		return
	}
	route := newGatewayRealtimeRoute(h.state, h.slots, h.origin.Dial, FixtureProviderKey, realtimeFixtureIngress, func(key string) bool { return key == "ksm_fixture_b" }, map[string]struct{}{"member-a": {}})
	route.afterCommit = h.afterCommit
	route.ServeHTTP(w, r)
}

func (h realtimeRoute) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.state == nil || h.slots == nil || h.ingress == nil || h.authenticate == nil ||
		h.allowedMember == nil || h.dial == nil || h.originFrameOK == nil ||
		r.URL.Path != rtFixturePath || r.URL.Query().Get("model") != realtime.Model ||
		!h.ingress(r) {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(405)
		return
	}
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		w.WriteHeader(401)
		return
	}
	key, bearer := strings.CutPrefix(values[0], "Bearer ")
	if !bearer || key == "" || strings.ContainsAny(key, " \t\r\n,") {
		w.WriteHeader(401)
		return
	}
	member, err := h.authenticate(r.Context(), key)
	if err != nil || member.ID == "" || !h.allowedMember(member.ID) {
		w.WriteHeader(401)
		return
	}
	release := h.slots.TryAcquire(member)
	if release == nil {
		w.WriteHeader(429)
		return
	}
	defer release()
	accept, ok := rtUpgradeHeader(r)
	hj, can := w.(http.Hijacker)
	if !ok || !can {
		w.WriteHeader(400)
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	// HTTP ReadTimeout does not define a hijacked WebSocket's lifecycle.
	// The round and the gateway drain context bound its lifetime instead.
	_ = conn.SetDeadline(time.Time{})
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept); err != nil {
		return
	}
	if rw.Flush() != nil {
		return
	}
	peer := realtime.NewFixturePeer(conn, rw.Reader, false)
	var row string
	reserve := func(ctx context.Context, hold int64) error {
		id, err := h.state.reserveMode(ctx, reservation{
			member: member.ID, token: key, model: realtime.Model, credits: hold}, true)
		if err != nil {
			return err
		}
		permit, err := h.state.armDispatch(ctx, id)
		if err != nil {
			return err
		}
		if !permit.take(id) {
			return errDispatchPhase
		}
		row = id
		return nil
	}
	finish := func(ctx context.Context, d realtime.Decision) error {
		if row == "" || (d.State != "settled" && d.State != "unknown") {
			return errInput
		}
		f := final{status: d.State, reason: &d.Reason}
		if d.ResponseID != "" && h.originFrameOK([]byte(d.ResponseID)) {
			f.upstreamID = &d.ResponseID
		}
		if d.State == "settled" {
			if d.Credits == nil || d.Counts == nil || *d.Credits < 0 || *d.Credits > integerMax {
				return errInput
			}
			c := float64(*d.Credits)
			f.credits, f.consumed = &c, d.Credits
			f.prompt, f.completion, f.cached = &d.Counts.Input, &d.Counts.Output, &d.Counts.Cached
		}
		ok, err := h.state.finish(ctx, row, f)
		if err != nil {
			return err
		}
		if !ok {
			return errAudioNotInflight
		}
		if h.afterCommit != nil {
			return h.afterCommit()
		}
		return nil
	}
	_ = realtime.RunRound(r.Context(), peer, h.dial, reserve, finish, h.originFrameOK)
}
