"""Realtime raw tunnel: paired Python WS/ledger results on local TLS only."""
import base64
from collections import Counter
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import gateway
import realtime_route as rt
import realtime_ws as ws
import stepfun_worker as sw
import test_go_chat_worker as fixtures

WORKER = os.getenv("KIVASTEP_TEST_GO_REALTIME_FIXTURE") or (fixtures.WORKER if fixtures.TCP_FIXTURE else None)
URI = "/step_plan/v1/realtime?model=stepaudio-2.5-realtime"
SESSION = {"type": "session.update", "session": {"turn_detection": None, "modalities": ["text", "audio"]}}
ITEM = {"type": "conversation.item.create", "item": {"type": "message", "content": "合成工具"}}
APPEND = {"type": "input_audio_buffer.append", "audio": base64.b64encode(bytes(336_384)).decode()}
COMMIT = {"type": "input_audio_buffer.commit"}
CREATE = {"type": "response.create", "response": {"max_output_tokens": 256}}
BOUNDED = {"type": "response.create", "max_output_tokens": 5}
CANCEL = {"type": "response.cancel"}
CREATED = {"type": "session.created", "session": {"id": "sess-fixture", "turn_detection": None}}
UPDATED = {"type": "session.updated", "session": {"turn_detection": None}}
RESPONSE = {"type": "response.created", "response": {"id": "resp-fixture"}}
AUDIO_DONE = {"type": "response.audio.done"}
CANCELLED = {"type": "response.cancelled"}
USAGE = {"total_tokens": 131, "input_tokens": 119, "output_tokens": 12,
         "input_token_details": {"cached_tokens": 112}}


def terminal(status="completed", usage=USAGE):
    return {"type": "response.done", "response": {"id": "resp-fixture", "status": status, "usage": usage}}


def wire(obj, mask=False):
    return ws.encode_frame(ws.OP_TEXT, json.dumps(obj, ensure_ascii=False).encode(), mask)


class LocalRealtime(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        self.close_connection = True
        origin = self.server
        variant = origin.variant
        origin.arrivals.append((self.path, self.headers.get("Authorization"),
                                self.headers.get("Host"), self.headers.get("User-Agent")))
        channel = ws.WSConnection(self.connection, mask_outgoing=False, recv_timeout=1.5)

        def incoming():
            while True:
                opcode, raw = channel._recv_frame(time.monotonic() + 1.5)[:2]
                if opcode == ws.OP_CLOSE:
                    with origin.lock:
                        origin.controls["client_close"] += 1
                    return None
                if opcode == ws.OP_PONG:
                    origin.controls[("pong", raw)] += 1
                    continue
                if opcode != ws.OP_TEXT:
                    origin.unexpected.append(opcode)
                    return None
                value = json.loads(raw)
                origin.messages.append(value)
                return value

        try:
            if variant == "silent-upgrade":
                origin.release.wait(1)
                return
            if variant == "redirect":
                channel._send_raw(b"HTTP/1.1 307 Redirect\r\nLocation: /v1/realtime\r\n\r\n")
                return
            if variant == "oversized-head":
                channel._send_raw(b"HTTP/1.1 101 Switching Protocols\r\nX-Big: " + b"a" * 66000 + b"\r\n\r\n")
                return
            accepted = ws.ws_accept_key(self.headers["Sec-WebSocket-Key"])
            if variant == "wrong-accept":
                accepted = "wrong-value"
            upgrade = "Upgrade: websocket\r\n" if variant != "missing-upgrade" else ""
            head = ("HTTP/1.1 101 Switching Protocols\r\n" + upgrade +
                    "Connection: Upgrade\r\nSec-WebSocket-Accept: " + accepted + "\r\n\r\n").encode()
            # Exercise preservation of frames read together with the HTTP header.
            channel._send_raw(head + wire(CREATED))
            if variant == "no-update":
                return
            while (msg := incoming()) is not None:
                event = msg["type"]
                if event == "session.update":
                    channel._send_raw(wire(UPDATED))
                if event == "response.cancel":
                    channel._send_raw(wire(CANCELLED) + wire(terminal()))
                    continue
                if event != "response.create":
                    continue
                if variant in {"cancel", "second-create", "wait-client-close", "late-vad", "wait-browser"}:
                    channel._send_raw(wire(RESPONSE) + wire(AUDIO_DONE))
                    continue
                if variant == "upstream-close":
                    channel._send_raw(wire(RESPONSE) + wire(AUDIO_DONE) + ws.encode_frame(ws.OP_CLOSE, b"\x03\xe8", False))
                    return
                if variant == "binary":
                    channel._send_raw(ws.encode_frame(ws.OP_BINARY, b"opaque", False))
                if variant == "masked-origin":
                    channel._send_raw(wire(RESPONSE, mask=True))
                    return
                if variant == "fragmented":
                    # Split through a UTF-8 codepoint, interleave control and half raw frames.
                    value = json.dumps({"type": "fixture.delta", "text": "中"}, ensure_ascii=False).encode()
                    ix = value.index("中".encode()) + 1
                    part = ws.encode_frame(ws.OP_TEXT, value[:ix], False, fin=False)
                    channel._send_raw(wire(RESPONSE) + part[:3])
                    time.sleep(.013)
                    channel._send_raw(part[3:] + ws.encode_frame(ws.OP_PING, b"probe", False) +
                                      ws.encode_frame(ws.OP_PONG, b"unasked", False) +
                                      ws.encode_frame(ws.OP_CONT, value[ix:], False))
                else:
                    channel._send_raw(wire(RESPONSE))
                answer = {"no-usage": terminal(usage=None),
                          "cancelled-done": terminal(status="cancelled"),
                          "bad-usage": terminal(usage={**USAGE, "total_tokens": 130}),
                          "no-cache": terminal(usage={"total_tokens": 131, "input_tokens": 119, "output_tokens": 12}),
                          }.get(variant, terminal())
                tail = wire(terminal(usage={**USAGE, "input_tokens": 120, "total_tokens": 132})) + wire(CANCELLED) if variant == "duplicate" else b""
                channel._send_raw(wire(AUDIO_DONE) + wire(answer) + tail)
        except (ws.WSError, OSError):
            pass
        finally:
            origin.closed.set()


@unittest.skipUnless(WORKER, "build the test-only v9 realtime worker")
class RealtimeTunnelParity(unittest.TestCase):
    setUpClass = classmethod(fixtures.GoWorkerParity.__dict__["setUpClass"].__func__)

    @contextmanager
    def lane(self, bridge_on, variant, *, budget=1_000_000, mode="v9", marker_on=True, key=fixtures.KEY):
        with tempfile.TemporaryDirectory(prefix="ks-rt-") as tmp:
            base = Path(tmp)
            marker, ready, keyfile, encryption = (base / name for name in ("marker", "ready", "key", "encryption"))
            sock = str(base / "worker.sock")
            keyfile.write_text(key)
            encryption.write_bytes(b"\x01" * 32)
            if marker_on:
                marker.touch(mode=0o600)
            upstream = ThreadingHTTPServer(("127.0.0.1", 0), LocalRealtime)
            server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_ctx.load_cert_chain(self.cert, self.key)
            upstream.socket = server_ctx.wrap_socket(upstream.socket, server_side=True)
            upstream.variant = variant
            upstream.arrivals, upstream.messages, upstream.unexpected = [], [], []
            upstream.closed, upstream.release, upstream.lock = threading.Event(), threading.Event(), threading.Lock()
            upstream.controls = Counter()
            authority = f"127.0.0.1:{upstream.server_port}"
            client_ctx = ssl.create_default_context(cafile=str(self.cert))
            actual_socket_connect, actual_worker, actual_marker = socket.socket.connect, sw._connect, sw._operator_enabled

            def guard(conn, addr):
                if addr != sock and (not isinstance(addr, tuple) or addr[0] != "127.0.0.1"):
                    raise AssertionError("external call attempted in realtime isolation")
                return actual_socket_connect(conn, addr)

            def bridge(path):
                if not fixtures.TCP_FIXTURE:
                    return actual_worker(path)
                host, port = ready.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("non-local realtime worker")
                return socket.create_connection((host, int(port)), timeout=3)

            def direct(url, key, *, timeout):
                self.assertEqual(url, rt.UPSTREAM_REALTIME_URL)
                with ExitStack() as resources:
                    plain = socket.create_connection(("127.0.0.1", upstream.server_port), timeout=.35)
                    resources.callback(plain.close)
                    tls = client_ctx.wrap_socket(plain, server_hostname="127.0.0.1")
                    resources.callback(tls.close)
                    upgraded = ws.client_handshake(tls, "127.0.0.1", URI,
                                                        {"Authorization": "Bearer " + key,
                                                         "User-Agent": "kivastep-rt-gateway/1.0"}, timeout=.35)
                    resources.pop_all()
                    return upgraded

            worker = None
            with (fixtures.running(upstream),
                  patch.object(socket.socket, "connect", guard),
                  patch.object(rt, "connect_upstream", side_effect=direct),
                  patch.object(sw, "_connect", side_effect=bridge),
                  patch.object(sw, "_operator_enabled", side_effect=lambda path: actual_marker(path, uid=os.geteuid()))):
                try:
                    if bridge_on:
                        entry = ("TestWireFixtureRealtimeWorkerProcess" if mode == "v9"
                                 else "TestWireFixtureAudioChatWorkerProcess")
                        env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=authority,
                                   KIVASTEP_WIRE_TEST_CA=str(self.cert), KIVASTEP_WIRE_TEST_READY=str(ready),
                                   KIVASTEP_WIRE_TEST_UNIX="" if fixtures.TCP_FIXTURE else sock)
                        worker = subprocess.Popen([WORKER, f"-test.run=^{entry}$"], env=env,
                                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        until = time.monotonic() + 3
                        while not ready.is_file():
                            if worker.poll() is not None:
                                raise AssertionError(worker.stderr.read().decode(errors="replace"))
                            if time.monotonic() > until:
                                raise AssertionError("realtime fixture bind timed out")
                            time.sleep(.005)
                    with fixtures.running(gateway.App(0, str(base / "state"), "fixture-admin",
                                                      keyfile, key_encryption_file=encryption)) as app:
                        mid, token = app.ledger.create("realtime fixture", budget, concurrency_limit=1)
                        if bridge_on:
                            app._go_worker_realtime_candidate = sw.GoRealtimeCandidate(mid, sock, str(marker))
                        yield app, mid, token, upstream, keyfile
                finally:
                    upstream.release.set()
                    if worker is not None:
                        worker.terminate()
                        try:
                            worker.wait(3)
                        except subprocess.TimeoutExpired:
                            worker.kill()
                            worker.wait(3)
                        worker.stderr.close()

    @contextmanager
    def client(self, app, token):
        with socket.create_connection(("127.0.0.1", app.server_port), timeout=3) as tcp:
            yield ws.client_handshake(tcp, "127.0.0.1", "/v1/realtime", {"Authorization": "Bearer " + token}, timeout=3)

    def send(self, wsconn, *msgs):
        wsconn._send_raw(b"".join(wire(m, mask=True) for m in msgs))

    def read(self, channel):
        op, raw = channel.recv_message()
        self.assertEqual(op, ws.OP_TEXT)
        return json.loads(raw)

    def finish(self, channel):
        out = []
        try:
            while True:
                out.append(self.read(channel))
        except ws.WSClosed:
            return out

    def wait_slot(self, app, mid):
        until = time.monotonic() + 1
        while (app.limiter.counts_for(mid) or app._go_worker_selected_active) and time.monotonic() < until:
            time.sleep(.005)
        self.assertEqual((app.limiter.counts_for(mid), app._go_worker_selected_active), (0, 0))

    def prepare(self, channel):
        self.send(channel, SESSION)
        self.assertEqual(self.read(channel), CREATED)
        self.assertEqual(self.read(channel), UPDATED)

    def check(self, bridge_on, variant):
        with self.lane(bridge_on, variant) as (app, mid, token, origin, _):
            with self.client(app, token) as c:
                self.prepare(c)
                self.send(c, ITEM, APPEND, COMMIT, CREATE)
                if variant == "cancel":
                    first = [self.read(c), self.read(c)]
                    self.assertEqual(first, [RESPONSE, AUDIO_DONE])
                    self.send(c, CANCEL)
                elif variant == "second-create":
                    first = [self.read(c), self.read(c)]
                    self.assertEqual(first, [RESPONSE, AUDIO_DONE])
                    self.send(c, CREATE)
                elif variant == "late-vad":
                    first = [self.read(c), self.read(c)]
                    self.send(c, {"type": "session.update", "session": {"turn_detection": {"type": "server_vad"}}})
                else:
                    first = []
                events = first + self.finish(c)
            self.wait_slot(app, mid)
            self.assertTrue(origin.closed.wait(2))
            self.assertEqual(origin.arrivals, [(URI, "Bearer " + fixtures.KEY, "127.0.0.1", "kivastep-rt-gateway/1.0")])
            expected = [SESSION, ITEM, APPEND, COMMIT, CREATE]
            if variant == "cancel":
                expected.append(CANCEL)
            self.assertEqual(origin.messages, expected)
            if variant == "fragmented":
                self.assertEqual(origin.controls[("pong", b"probe")], 1)
                self.assertIn({"type": "fixture.delta", "text": "中"}, events)
            self.assertFalse(origin.unexpected)
            row, = app.ledger.summary(mid)["recent"]
            self.assertEqual(row["reserved"], 28435)
            return events, (row["status"], row["settle_reason"], row["consumed"])

    def test_paired_realtime_terminal_and_control_sequences(self):
        for variant, state, reason, charge in (
            ("normal", "settled", "complete_usage", 1507),
            ("fragmented", "settled", "complete_usage", 1507),
            ("binary", "settled", "complete_usage", 1507),
            ("duplicate", "settled", "complete_usage", 1507),
            ("cancel", "unknown", "realtime_response_cancelled", None),
            ("cancelled-done", "unknown", "realtime_response_not_completed", None),
            ("no-usage", "unknown", "realtime_done_no_usage", None),
            ("bad-usage", "unknown", "realtime_usage_invalid", None),
            ("no-cache", "unknown", "realtime_usage_invalid", None),
            ("upstream-close", "unknown", "realtime_no_done", None),
            ("masked-origin", "unknown", "realtime_no_done", None),
            ("second-create", "unknown", "realtime_multi_round_unsupported", None),
            ("late-vad", "unknown", "realtime_vad_unsupported", None),
        ):
            with self.subTest(variant=variant):
                before, after = self.check(False, variant), self.check(True, variant)
                self.assertEqual(before, after)
                self.assertEqual(after[1], (state, reason, charge))
                downstream, _ = after
                self.assertEqual(sum(e["type"] == "realtime.settlement" for e in downstream), 1)
                if variant == "duplicate":
                    self.assertEqual(sum(e["type"] == "response.done" for e in downstream), 1)
                    self.assertNotIn(CANCELLED, downstream)
                if variant == "cancel":
                    self.assertNotIn(terminal(), downstream)

    def test_handshake_failures_never_create_a_row_or_send_model_events(self):
        for variant in ("wrong-accept", "redirect", "silent-upgrade"):
            for bridge in (False, True):
                with self.subTest(variant=variant, bridge=bridge), self.lane(bridge, variant) as (app, mid, token, origin, _):
                    with self.client(app, token) as c:
                        self.send(c, SESSION)
                        err, = self.finish(c)
                        self.assertEqual(err["error"]["code"], "realtime_upstream_unavailable")
                    self.assertEqual(len(origin.arrivals), 1)
                    self.assertEqual(origin.messages, [])
                    self.assertEqual(app.ledger.summary(mid)["recent"], [])
        for variant in ("missing-upgrade", "oversized-head"):
            with self.subTest(variant=variant), self.lane(True, variant) as (app, mid, token, origin, _):
                with self.client(app, token) as c:
                    self.send(c, SESSION)
                    err, = self.finish(c)
                    self.assertEqual(err["error"]["code"], "realtime_upstream_unavailable")
                self.assertEqual(len(origin.arrivals), 1)
                self.assertEqual(origin.messages, [])
                self.assertEqual(app.ledger.summary(mid)["recent"], [])

    def test_gates_refuse_wrong_peer_and_disallowed_key_without_dispatch(self):
        for mode, marker, key, expected in (("v8", False, fixtures.KEY, True),
                                             ("v8", True, fixtures.KEY, False),
                                             ("v9", True, "not-allowed-provider-key-fixture", False)):
            with self.subTest(mode=mode, marker=marker, key=key != fixtures.KEY), self.lane(
                    True, "normal", mode=mode, marker_on=marker, key=key) as (app, mid, token, origin, _):
                with patch.object(sw, "_socket_send", wraps=sw._socket_send) as sent, self.client(app, token) as c:
                    self.send(c, SESSION)
                    if expected:
                        self.assertEqual(self.read(c), CREATED)
                    else:
                        ev, = self.finish(c)
                        self.assertEqual(ev["error"]["code"], "realtime_upstream_unavailable")
                    self.assertEqual([x.args[1] for x in sent.call_args_list],
                                     [sw.HELLO] if mode == "v8" and marker else [])
                self.wait_slot(app, mid)
                self.assertEqual(len(origin.arrivals), int(expected))
                self.assertEqual(app.ledger.summary(mid)["recent"], [])

    def test_vad_limits_audio_and_denied_reservation_do_not_submit_buffers(self):
        vad = {"type": "session.update", "session": {"turn_detection": {"type": "server_vad"}}}
        scenarios = [
            ("realtime_vad_unsupported", (vad,), True),
            ("realtime_voice_output_unsupported", (APPEND, COMMIT, {"type": "response.create", "modalities": ["audio"]}), False),
            ("realtime_invalid_output_limit", (APPEND, COMMIT, {"type": "response.create", "max_output_tokens": 5,
                                                               "response": {"max_output_tokens": 6}}), False),
            ("realtime_empty_audio", (COMMIT,), False),
            ("realtime_invalid_audio", ({"type": "input_audio_buffer.append", "audio": ":="},), False),
            ("realtime_audio_too_large", ({"type": "input_audio_buffer.append", "audio": "A"*4_000_001},), False),
            ("realtime_audio_too_long", ({"type": "input_audio_buffer.append",
                                          "audio": base64.b64encode(bytes(2_880_002)).decode()},), False),
            ("member_budget_exhausted", (APPEND, COMMIT, CREATE), False),
        ]
        for expect, events, no_upstream in scenarios:
            with self.subTest(expect=expect), self.lane(True, "normal", budget=1 if expect == "member_budget_exhausted" else 1_000_000) as (app, mid, token, origin, _):
                with self.client(app, token) as c:
                    if not no_upstream:
                        self.prepare(c)
                    self.send(c, *events)
                    err, = self.finish(c)
                self.wait_slot(app, mid)
                if not no_upstream:
                    self.assertTrue(origin.closed.wait(2))
                self.assertEqual(err["error"]["code"], expect)
                self.assertEqual(len(origin.arrivals), 0 if no_upstream else 1)
                self.assertEqual(origin.messages, [] if no_upstream else [SESSION])
                self.assertEqual(app.ledger.summary(mid)["recent"], [])

    def test_done_delivery_failure_uses_same_finally_settlement(self):
        for bridge in (False, True):
            with self.subTest(bridge=bridge), self.lane(bridge, "normal") as (app, mid, token, origin, _):
                original = rt.RealtimeSession._send_client
                statuses = []

                def write(session, obj):
                    if obj["type"] in {"response.done", "realtime.settlement"}:
                        row, = app.ledger.summary(mid)["recent"]
                        statuses.append((obj["type"], row["status"], row["consumed"]))
                        # Model a broken downstream at the exact durable ordering edge.
                        raise ws.WSClosed()
                    return original(session, obj)

                with patch.object(rt.RealtimeSession, "_send_client", write), self.client(app, token) as c:
                    self.prepare(c)
                    self.send(c, APPEND, COMMIT, BOUNDED)
                    self.assertEqual(self.finish(c), [RESPONSE, AUDIO_DONE])
                self.wait_slot(app, mid)
                self.assertEqual(statuses, [("response.done", "inflight", None),
                                            ("realtime.settlement", "settled", 1507)])
                row, = app.ledger.summary(mid)["recent"]
                self.assertEqual((row["status"], row["consumed"]), ("settled", 1507))
                self.assertEqual(len(origin.arrivals), 1)
                self.assertEqual(origin.messages[-1], BOUNDED)

    def test_session_deadline_and_pre_upgrade_auth_keep_python_scope(self):
        for bridge in (False, True):
            with (self.subTest(bridge=bridge),
                  self.lane(bridge, "wait-browser") as (app, mid, token, origin, _),
                  patch.object(rt, "SESSION_TIMEOUT_S", .65)):
                with self.assertRaisesRegex(ws.WSError, "HTTP 401"):
                    with self.client(app, "invalid-member-key"):
                        self.fail("invalid member upgraded")
                self.assertEqual(origin.arrivals, [])
                with self.client(app, token) as c:
                    self.prepare(c)
                    self.send(c, APPEND, COMMIT, CREATE)
                    out = self.finish(c)
                self.wait_slot(app, mid)
                self.assertEqual([e["type"] for e in out],
                                 ["response.created", "response.audio.done", "realtime.settlement"])
                self.assertEqual(len(origin.arrivals), 1)
                row, = app.ledger.summary(mid)["recent"]
                self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                                 ("unknown", "realtime_session_timeout", None))

    def test_selected_atomic_key_snapshot_and_closed_client_releases_slot(self):
        with self.lane(True, "wait-client-close") as (app, mid, token, origin, keyfile):
            with self.client(app, token) as c:
                keyfile.write_text(fixtures.ROTATED_KEY)
                self.prepare(c)
                self.send(c, APPEND, COMMIT, CREATE)
                self.assertEqual(self.read(c), RESPONSE)
                self.assertEqual(self.read(c), AUDIO_DONE)
                c.close()
            self.wait_slot(app, mid)
            self.assertTrue(origin.closed.wait(1))
            row, = app.ledger.summary(mid)["recent"]
            self.assertEqual((row["status"], row["settle_reason"]), ("unknown", "realtime_client_disconnect"))
            origin.variant = "normal"
            with self.client(app, token) as c:
                self.prepare(c)
                self.send(c, APPEND, COMMIT, CREATE)
                self.assertEqual(self.finish(c)[-1]["credits"], 1507)
            self.wait_slot(app, mid)
            self.assertEqual([a[1] for a in origin.arrivals],
                             ["Bearer " + fixtures.KEY, "Bearer " + fixtures.ROTATED_KEY])
            self.assertEqual(len(app.ledger.summary(mid)["recent"]), 2)
