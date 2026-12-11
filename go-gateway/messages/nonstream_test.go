package messages

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

const nonstreamFixture = `{"id":"msg-nonstream","type":"message","role":"assistant","model":"step-5","stop_reason":"end_turn","content":[{"type":"text","text":"fixture reply"}],"usage":{"input_tokens":20,"output_tokens":2,"cache_read_input_tokens":8,"cache_creation_input_tokens":0}}`

type messagesNonstreamWitness struct {
	*httptest.ResponseRecorder
	before func(int)
}

func (w messagesNonstreamWitness) WriteHeader(status int) {
	w.before(status)
	w.ResponseRecorder.WriteHeader(status)
}

func TestMessagesNonstreamRouteWholeResponse(t *testing.T) {
	withoutStream := strings.Replace(requestBody, `"stream":true,`, "", 1)
	explicitFalse := strings.Replace(requestBody, `"stream":true`, `"stream":false`, 1)
	for _, tc := range []struct {
		name, request, body, upstreamID, state, reason string
		noPayload, shortEntity, loseAck              bool
		upstreamStatus, clientStatus                  int
		hold                                         int64
	}{
		{name: "omitted_stream", request: withoutStream, body: nonstreamFixture, upstreamID: "msg-nonstream",
			state: "settled", reason: "message_stop_usage", upstreamStatus: 200, clientStatus: 200, hold: 1269},
		{name: "explicit_false", request: explicitFalse, body: nonstreamFixture, upstreamID: "msg-nonstream",
			state: "settled", reason: "message_stop_usage", upstreamStatus: 200, clientStatus: 200, hold: 1374},
		{name: "lost_finish_ack", request: explicitFalse, body: nonstreamFixture, upstreamID: "msg-nonstream",
			state: "settled", reason: "message_stop_usage", upstreamStatus: 200, clientStatus: 503, hold: 1374, noPayload: true, loseAck: true},
		{name: "complete_json_short_entity", request: withoutStream, body: nonstreamFixture, upstreamID: "fixture-http-id",
			state: "unknown", reason: "upstream_bad_response", upstreamStatus: 200, clientStatus: 502, hold: 1269, noPayload: true, shortEntity: true},
		{name: "truncated_json", request: withoutStream, body: strings.TrimSuffix(nonstreamFixture, "}"), upstreamID: "fixture-http-id",
			state: "unknown", reason: "upstream_bad_response", upstreamStatus: 200, clientStatus: 502, hold: 1269, noPayload: true},
		{name: "missing_usage", request: withoutStream, body: strings.Split(nonstreamFixture, `,"usage"`)[0] + "}", upstreamID: "msg-nonstream",
			state: "unknown", reason: "message_invalid", upstreamStatus: 200, clientStatus: 200, hold: 1269},
		{name: "missing_counter", request: withoutStream, body: strings.Replace(nonstreamFixture, `"output_tokens":2,`, "", 1), upstreamID: "msg-nonstream",
			state: "unknown", reason: "complete_no_usage", upstreamStatus: 200, clientStatus: 200, hold: 1269},
		{name: "unpriced_cache_creation", request: explicitFalse, body: strings.Replace(nonstreamFixture, `"cache_creation_input_tokens":0`, `"cache_creation_input_tokens":3`, 1),
			upstreamID: "msg-nonstream", state: "unknown", reason: "cache_creation_unpriced", upstreamStatus: 200, clientStatus: 200, hold: 1374},
		{name: "reject", request: withoutStream, body: "do not forward fixture error", state: "released", reason: "upstream_http_429",
			upstreamStatus: 429, clientStatus: 429, hold: 1269, noPayload: true},
		{name: "redirect", request: withoutStream, body: "do not forward fixture error", state: "released", reason: "upstream_http_307",
			upstreamStatus: 307, clientStatus: 502, hold: 1269, noPayload: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ledger := &routeLedger{budget: tc.hold}
			if tc.loseAck {
				ledger.finalErr = errors.New("synthetic lost finish acknowledgment")
			}
			tr, posts := fixtureTransport(t, 2*time.Second, func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				obj, ok := jsonObject(raw)
				_, streamPresent := obj["stream"]
				if err != nil || !ok || streamPresent != strings.Contains(tc.request, `"stream":false`) ||
					streamPresent && string(obj["stream"]) != "false" || obj["stream_options"] != nil {
					t.Error("the native non-stream wire was changed or treated as SSE")
				}
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.Header().Set("X-Request-Id", "fixture-http-id")
				if tc.shortEntity {
					w.Header().Set("Content-Length", strconv.Itoa(len(tc.body)+1))
				}
				if tc.upstreamStatus == 307 {
					w.Header().Set("Location", localPath)
				}
				w.WriteHeader(tc.upstreamStatus)
				_, _ = io.WriteString(w, tc.body)
			})
			h := &Handler{Transport: tr, Ledger: ledger, EnableNonstream: true}
			rec := httptest.NewRecorder()
			h.ServeHTTP(messagesNonstreamWitness{rec, func(int) {
				_, _, results := ledger.snapshot()
				if len(results) != 1 {
					t.Error("downstream headers preceded finalization")
				}
			}}, authorizedRequest(t, publicPath, tc.request))
			attempts, holds, results := ledger.snapshot()
			if rec.Code != tc.clientStatus || rec.Header().Get("Location") != "" || posts.Load() != 1 ||
				attempts != 1 || len(holds) != 1 || holds[0].Hold != tc.hold || len(results) != 1 {
				t.Fatalf("misrouted non-stream request: HTTP=%d posts=%d attempts=%d results=%+v", rec.Code, posts.Load(), attempts, results)
			}
			if !tc.noPayload && rec.Body.String() != tc.body || tc.noPayload && (strings.Contains(rec.Body.String(), "fixture reply") || strings.Contains(rec.Body.String(), "do not forward fixture error")) {
				t.Fatal("complete native response missing or unsafe payload forwarded")
			}
			got := results[0]
			if got.Status != tc.state || got.Reason != tc.reason || got.UpstreamID != tc.upstreamID ||
				!got.Nonstream || got.SawStop || got.Diagnostic != nil || got.FirstFrameMS != nil {
				t.Fatalf("invalid non-stream evidence: %+v", got)
			}
			if tc.state == "settled" {
				if !got.WholeResponse || got.Consumed == nil || *got.Consumed != 186 ||
					got.CreditHundredths == nil || *got.CreditHundredths != 18560 {
					t.Fatalf("invalid settlement: %+v", got)
				}
			} else if got.Consumed != nil || got.CreditHundredths != nil {
				t.Fatalf("inconclusive response charged: %+v", got)
			}
			if tc.name == "unpriced_cache_creation" && (got.Usage == nil || got.Usage.CacheCreation.Value != 3) {
				t.Fatal("unpriced usage not retained")
			}
		})
	}
}
