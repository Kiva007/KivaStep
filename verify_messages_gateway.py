"""Run on the candidate gateway checkout only; HTTP is restricted to loopback."""
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

import gateway
import stepfun_adapter

MEMBER_ROUTE = "/v1/messages"
PLAN_ROUTE = "/step_plan/v1/messages"
UPSTREAM_KEY = "loopback-placeholder-upstream-key"
MODEL = "step-3.7-flash"
REQUEST = {"model": MODEL, "max_tokens": 32,
           "messages": [{"role": "user", "content": "ping"}],
           "tools": [{"name": "fixture_tool", "input_schema": {"type": "object"}}],
           "system": "transport fixture"}
USAGE = {"input_tokens": 20, "output_tokens": 8,
         "cache_read_input_tokens": 8, "cache_creation_input_tokens": 0}
CHARGED = 94  # ceil(20*1.35 + 8*0.27 + 8*8.1)


def frame(kind, **fields):
    return f"event: {kind}\ndata: ".encode() + json.dumps(
        {"type": kind, **fields}, separators=(",", ":")).encode() + b"\n\n"


class MessagesGatewayContract(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.cut = False
        self.missing_cache = False
        self.reply = b""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        outer = self
        connect = socket.socket.connect

        def only_loopback(sock, address):
            if not isinstance(address, tuple) or address[0] not in {"127.0.0.1", "::1"}:
                raise AssertionError("contract test attempted a non-loopback connection")
            return connect(sock, address)

        self.enterContext(patch.object(socket.socket, "connect", only_loopback))

        class Upstream(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_POST(self):
                req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.calls.append((self.path, self.headers.get("Authorization"),
                                    self.headers.get("x-api-key"), req))
                counts = dict(USAGE)
                if outer.missing_cache:
                    counts.pop("cache_read_input_tokens")
                    counts.pop("cache_creation_input_tokens")
                msg = {"type": "message", "id": "msg_fixture", "role": "assistant",
                       "model": req["model"], "stop_reason": "end_turn", "content": [],
                       "usage": counts}
                if req.get("stream"):
                    out = (frame("message_start", message=dict(msg, stop_reason=None,
                                 usage=dict(counts, output_tokens=1)))
                           + frame("content_block_delta", index=0,
                                   delta={"type": "text_delta", "text": "OK"})
                           + frame("message_delta", delta={"stop_reason": "end_turn"},
                                   usage={"output_tokens": 8}))
                    if not outer.cut:
                        out += frame("message_stop")
                    ctype = "text/event-stream"
                else:
                    out, ctype = json.dumps(msg).encode(), "application/json"
                outer.reply = out
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.listen(upstream)
        self.enterContext(patch.object(stepfun_adapter, "ROOT",
                          f"http://127.0.0.1:{upstream.server_port}/step_plan/v1/"))
        self.enterContext(patch.object(gateway, "test_upstream", return_value=None))
        key_file = Path(tmp.name) / "mock.key"
        key_file.write_text(UPSTREAM_KEY)
        self.app = gateway.App(0, str(Path(tmp.name) / "ledger.sqlite"),
                               "placeholder-admin-password", key_file)
        self.listen(self.app)

    def listen(self, server):
        t = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
        t.start()
        self.addCleanup(t.join, 3)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

    def post(self, headers=None, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.app.server_port, timeout=3)
        self.addCleanup(conn.close)
        conn.request("POST", MEMBER_ROUTE, json.dumps(REQUEST if body is None else body),
                     {"Content-Type": "application/json", **(headers or {})})
        res = conn.getresponse()
        return res.status, res.read()

    def recent(self, member):
        return self.app.ledger.summary(member)["recent"]

    def test_native_json_and_key_separation(self):
        member, key = self.app.ledger.create("plain", 100_000)
        code, raw = self.post({"Authorization": "Bearer " + key})
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(raw)["type"], "message")
        self.assertEqual(self.calls, [(PLAN_ROUTE, "Bearer " + UPSTREAM_KEY, None, REQUEST)])
        self.assertEqual([(r["status"], r["consumed"]) for r in self.recent(member)],
                         [("settled", CHARGED)])

    def test_native_sse_with_x_api_key_and_exactly_once(self):
        member, key = self.app.ledger.create("stream", 100_000)
        code, raw = self.post({"x-api-key": key}, dict(REQUEST, stream=True))
        self.assertEqual(code, 200)
        self.assertEqual(raw, self.reply)
        self.assertIn(b"event: message_stop", raw)
        self.assertNotIn(b"[DONE]", raw)
        self.assertEqual([(r["status"], r["consumed"]) for r in self.recent(member)],
                         [("settled", CHARGED)])
        self.assertEqual(self.calls[0][0:3], (PLAN_ROUTE, "Bearer " + UPSTREAM_KEY, None))

    def test_invalid_key_never_reaches_upstream(self):
        self.assertEqual(self.post({"x-api-key": "invalid"})[0], 401)
        self.assertEqual(self.calls, [])

    def test_budget_refusal_never_reaches_upstream(self):
        member, key = self.app.ledger.create("tiny", 1)
        self.assertEqual(self.post({"x-api-key": key})[0], 429)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.recent(member), [])

    def test_incomplete_stream_and_missing_usage_are_not_free(self):
        for cut, missing in [(True, False), (False, True)]:
            with self.subTest(cut=cut, missing=missing):
                self.cut, self.missing_cache = cut, missing
                member, key = self.app.ledger.create(f"pending-{cut}", 100_000)
                code, raw = self.post({"x-api-key": key}, dict(REQUEST, stream=True))
                self.assertEqual(code, 200)
                self.assertEqual(b"event: message_stop" in raw, not cut)
                self.assertEqual([(r["status"], r["consumed"]) for r in self.recent(member)],
                                 [("unknown", None)])


if __name__ == "__main__":
    unittest.main()
