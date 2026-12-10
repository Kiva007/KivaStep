package chat

import (
	"context"
	"errors"
	"io"
	"net/http"
)

// CanonicalPythonObject exposes the existing compact JSON byte projection
// to sibling isolated route packages. Valid nonobjects return (nil, nil).
func CanonicalPythonObject(raw []byte) ([]byte, error) {
	obj, err := pythonChatObject(raw)
	if err != nil || obj == nil {
		return nil, err
	}
	return rawChatObject(obj), nil
}

// OpenMessages exposes the existing streaming Messages transport only on
// LocalTransport, whose constructor accepts verified loopback TLS fixtures.
// The caller owns the returned reader and must close it.
func (t *LocalTransport) OpenMessages(ctx context.Context, body []byte) (int, http.Header, io.ReadCloser, error) {
	if t == nil || t.transport == nil {
		return 0, nil, nil, errors.New("Messages fixture transport unavailable")
	}
	s, err := t.transport.openMessages(ctx, body, t.key, true)
	if err != nil {
		return 0, nil, nil, messagesBridgeError(err)
	}
	return s.resp.StatusCode, s.resp.Header, messagesBridgeReader{sessionReader{s}}, nil
}

type messagesBridgeReader struct{ sessionReader }

func (r messagesBridgeReader) Read(p []byte) (int, error) {
	n, err := r.sessionReader.Read(p)
	return n, messagesBridgeError(err)
}

func (r messagesBridgeReader) Close() error {
	r.s.close()
	return nil
}

func messagesBridgeError(err error) error {
	if errors.Is(err, errUpstreamTimeout) {
		return context.DeadlineExceeded
	}
	return err
}
