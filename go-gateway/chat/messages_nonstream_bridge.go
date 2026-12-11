package chat

import (
	"context"
	"errors"
	"net/http"
)

// ErrIncompleteMessagesEntity denotes a successful upstream status with an
// oversized or incompletely framed body. It does not imply zero usage.
var ErrIncompleteMessagesEntity = errors.New("invalid or incomplete Messages response entity")

// CompleteMessagesEntity posts once to the fixed Messages path on the
// verified loopback transport. Its deadline includes dial, TLS, headers and
// the complete entity; the SSE timer and idle reset are not used.
func (t *LocalTransport) CompleteMessagesEntity(ctx context.Context, body []byte, max int64) (int, http.Header, []byte, error) {
	if t == nil || t.transport == nil {
		return 0, nil, nil, errors.New("Messages fixture transport unavailable")
	}
	s, err := t.transport.openWithBudget(ctx, t.transport.messagesEndpoint, body, t.key, chatNonstreamBudget, chatNonstreamBudget, false)
	if err != nil {
		return 0, nil, nil, messagesBridgeError(err)
	}
	defer s.close()
	status, headers := s.resp.StatusCode, s.resp.Header
	if status < 200 || status >= 300 {
		// Preserve the status, but don't relay a Location or provider body.
		return status, headers, nil, nil
	}
	raw, err := s.nonstreamBody(max)
	if errors.Is(err, errInvalidJSONWire) {
		err = ErrIncompleteMessagesEntity
	}
	return status, headers, raw, messagesBridgeError(err)
}
