package chat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

const chatNonstreamBudget = 110 * time.Second

var errInvalidPreparedNonstreamChat = errors.New("invalid prepared non-streaming Chat request")

// NonstreamChatReply is a whole upstream result from the mock-only transport.
// The caller must handle reservation and exactly-once finalization before
// sending the downstream response. Timings measure only this transport call.
type NonstreamChatReply struct {
	HTTPStatus int
	Body       []byte // not ledger data: never log or persist this payload
	Result     Result
}

// CompleteChat sends an already admitted and prepared non-streaming text Chat
// request through the loopback-only transport. It cannot select a new origin,
// redirect, inherit a proxy, replay, substitute another model, or settle a row.
func (t *LocalTransport) CompleteChat(ctx context.Context, model string, body []byte) (NonstreamChatReply, error) {
	return t.completeChat(ctx, model, body, chatNonstreamBudget)
}

func (t *LocalTransport) completeChat(ctx context.Context, model string, body []byte, budget time.Duration) (out NonstreamChatReply, err error) {
	at := time.Now()
	out.HTTPStatus = http.StatusBadGateway
	out.Result = Result{Status: "unknown", RequestedModel: model}
	defer func() { out.Result.LatencyMS = time.Since(at).Milliseconds() }()

	// This guard prevents accidentally passing prepared SSE or audio Chat
	// through this fixture. The eventual handler still owns full validation.
	if t == nil || t.transport == nil || budget <= 0 || len(body) > maxBody || !utf8.Valid(body) {
		out.Result.Status, out.Result.Reason = "released", "invalid_prepared_nonstream_chat"
		return out, errInvalidPreparedNonstreamChat
	}
	request, valid := obj(body)
	stream, present := request["stream"]
	if _, supported := prices[model]; !valid || !supported || stringValue(request["model"]) != model ||
		(present && !bytes.Equal(stream, []byte("false"))) {
		out.Result.Status, out.Result.Reason = "released", "invalid_prepared_nonstream_chat"
		return out, errInvalidPreparedNonstreamChat
	}

	// The same timer covers connect, TLS, headers and the complete body.
	// Reuse the existing single fresh HTTP/1 connection and verified TLS.
	s, err := t.transport.openWithBudget(ctx, t.transport.endpoint, body, t.key, budget, budget, false)
	if err != nil {
		out.Result.Reason = nonstreamFailure(ctx, err)
		return out, err
	}
	defer s.close()
	out.Result.HeadersMS = elapsed(at)
	out.Result.UpstreamStatus = s.resp.StatusCode
	out.Result.UpstreamID = nonstreamSafeID(s.resp.Header.Get("X-Request-Id"), t.key)

	if status := s.resp.StatusCode; status < 200 || status >= 300 {
		// Once an explicit rejection is known, even a missing error body
		// does not make it billable. Never relay a redirect or Location.
		out.Result.Status = "released"
		out.Result.Reason = fmt.Sprintf("upstream_http_%d", status)
		if status >= 400 && status <= 599 {
			out.HTTPStatus = status
		}
		var raw []byte
		var readErr error
		// Never wait on an upgraded connection. A timer firing during
		// an ordinary error-body read leaves the rejection status known.
		if status != http.StatusSwitchingProtocols {
			raw, readErr = io.ReadAll(io.LimitReader(sessionReader{s}, maxReply))
		}
		if readErr == nil && len(raw) != 0 {
			if t.key != "" {
				for _, key := range []string{t.key, strings.ReplaceAll(t.key, "/", "\\/")} {
					raw = bytes.ReplaceAll(raw, []byte(key), []byte("[redacted]"))
				}
			}
			out.Body = raw[:min(len(raw), maxReply)]
		} else {
			out.Body = []byte(`{"error":{"message":"upstream_error","code":"upstream_error"}}`)
		}
		return out, nil
	}

	raw, err := s.nonstreamBody(maxReply)
	if err != nil {
		out.Result.Reason = nonstreamFailure(ctx, err)
		return out, err
	}
	reply, valid := obj(raw)
	if !valid || !utf8.Valid(raw) {
		out.Result.Reason = "upstream_bad_response"
		return out, errInvalidJSONWire
	}

	// A complete JSON success response is still delivered when usage is
	// missing or untrusted. Only exact-priced terminal usage may settle.
	out.HTTPStatus, out.Body = http.StatusOK, raw
	out.Result.Reason = "complete_no_usage"
	if !null(reply["error"]) {
		out.Result.Reason, out.Result.FirstIssue = "usage_conflict", "error_event"
		return out, nil
	}
	if id := nonstreamSafeID(stringValue(reply["id"]), t.key); id != "" {
		out.Result.UpstreamID = id
	}
	out.Result.ActualModel = nonstreamSafeID(stringValue(reply["model"]), t.key)
	if null(reply["usage"]) {
		return out, nil
	}
	usage, known := parseUsage(reply["usage"])
	if !known {
		out.Result.Reason, out.Result.FirstIssue = "usage_conflict", "invalid_usage"
		return out, nil
	}
	// Price the observed supported model, never guess the requested one.
	if estimate, known := quote(out.Result.ActualModel, usage, false); known {
		consumed := (estimate + 99) / 100
		out.Result.Status, out.Result.Reason = "settled", "complete_usage"
		out.Result.Usage = usage
		out.Result.CreditHundredths, out.Result.Consumed = &estimate, &consumed
	}
	return out, nil
}

func nonstreamSafeID(s, key string) string {
	if !safeID.MatchString(s) || (key != "" && strings.Contains(s, key)) {
		return ""
	}
	return s
}

func nonstreamFailure(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.Canceled) {
		return "client_disconnect"
	}
	return workerFailure(err)
}
