"""Zero-paid candidate v4/v5 fixture. Python still parses and settles Messages."""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import gateway
import stepfun_adapter
import stepfun_worker
import test_go_chat_worker as fixtures

WORKER = os.getenv("KIVASTEP_TEST_GO_MESSAGES_FIXTURE") or (fixtures.WORKER if fixtures.TCP_FIXTURE else None)
STREAM_HELLO = b"kivastep/step-plan/offline-test-only/messages_stream/v4"
NONSTREAM_HELLO = b"kivastep/step-plan/offline-test-only/messages_nonstream/v5"
ORIGIN_PATH = "/step_plan/v1/messages"
UPSTREAM_ID = "msg_fixture"
HEADER_ID = "fixture_messages_header"


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def frame(kind, payload, *, eol=b"\r\n"):
    return b"event: " + kind.encode() + eol + b"data: " + encode({"type": kind, **payload}) + eol * 2


def sse(model, scenario):
    initial_input = 0 if scenario == "zero" else 12
    terminal_input = 0 if scenario == "zero" else 20
    terminal_output = 0 if scenario == "zero" else 2
    start_usage = {"input_tokens": initial_input, "output_tokens": 0,
                   "cache_read_input_tokens": 0,
                   "cache_creation_input_tokens": 3 if scenario == "cache-create" else 0}
    if scenario == "cache-missing":
        del start_usage["cache_read_input_tokens"]
    if scenario == "cache-create-missing":
        del start_usage["cache_creation_input_tokens"]
    raw_start = frame("message_start", {"message": {"id": UPSTREAM_ID, "model": model,
                          "type": "message", "role": "assistant", "usage": start_usage}})
    stop = frame("message_stop", {})
    if scenario == "empty":
        return b"", b""
    if scenario == "comment-only":
        return b": no data\r\n\r\n", b""
    terminal = {"delta": {"stop_reason": "unsupported" if scenario == "bad-stop" else "end_turn"},
                "usage": {"input_tokens": terminal_input, "output_tokens": terminal_output}}
    tail = frame("message_delta", terminal, eol=b"\n") + stop
    if scenario == "byte-parity":
        # mixed CRLF/LF, comment, blank event, real multiline JSON, opaque
        # thinking and tool_use content. Go must neither interpret nor rewrap.
        raw_start = (b": keepalive\r\n\r\n\n" + raw_start +
                     frame("content_block_start", {"index": 0,
                           "content_block": {"type": "thinking", "thinking": "opaque", "signature": "signature"}}) +
                     frame("content_block_stop", {"index": 0}) +
                     frame("content_block_start", {"index": 1,
                           "content_block": {"type": "tool_use", "id": "tool_1", "name": "fixture_tool", "input": {}}}) +
                     frame("content_block_stop", {"index": 1}))
        tail = (b'event: message_delta\r\ndata: {"type":"message_delta","delta":{"stop_reason":"tool_use"},\r\n'
                b'data: "usage":{"input_tokens":20,"output_tokens":2}}\r\n\r\n' + stop)
    elif scenario == "early-growth":
        tail = frame("message_delta", {"delta": {}, "usage": {"input_tokens": 14}}) + tail
    elif scenario == "decrease":
        tail = frame("message_delta", {"delta": {"stop_reason": "end_turn"},
                                       "usage": {"input_tokens": 11, "output_tokens": 2}}) + stop
    elif scenario == "bad-json":
        tail = b"event: message_delta\n" + b'data: {"broken":\n\n' + stop
    elif scenario == "invalid-event-name":
        tail = b"event: \xff\r\ndata: {}\r\n\r\n" + stop
    elif scenario == "type-mismatch":
        tail = b'event: message_delta\r\ndata: {"type":"message_stop"}\r\n\r\n'
    elif scenario == "size-limit":
        tail = b"data: " + b"a" * (70 << 10) + b"\n\n"
    elif scenario == "half-frame":
        tail = frame("message_delta", terminal)[:-2]
    elif scenario == "half-line":
        tail = b"data: " + b'{"type":'
    elif scenario == "no-stop":
        tail = frame("message_delta", terminal)
    elif scenario == "stop-without-delta":
        tail = stop
    elif scenario == "error-event":
        tail = frame("error", {"error": {"message": "fixture error only"}})
    elif scenario == "disconnect":
        tail = frame("content_block_delta", {"index": 0, "delta": {"type": "text_delta",
                     "text": "x" * 800}}) * 1200 + tail
    return raw_start, tail


def regular(model, scenario):
    usage = {"input_tokens": 20, "output_tokens": 2,
             "cache_creation_input_tokens": 3 if scenario == "cache-create" else 0,
             "cache_read_input_tokens": 0}
    if scenario == "zero":
        usage.update(input_tokens=0, output_tokens=0)
    if scenario == "cache-missing":
        del usage["cache_read_input_tokens"]
    if scenario == "cache-create-missing":
        del usage["cache_creation_input_tokens"]
    msg = {"id": UPSTREAM_ID, "model": model, "type": "message", "role": "assistant",
           "stop_reason": "unsupported" if scenario == "bad-stop" else "end_turn", "usage": usage,
           "content": [{"type": "thinking", "thinking": "opaque nonstream test", "signature": "test"}]}
    return {"bad-json": b'{"wrong":', "not-object": b"[]"}.get(scenario, encode(msg))


class MessagesTLS(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.arrivals.append((self.path, self.headers.get("Authorization"), request))
        variant = self.server.variant
        streamed = request.get("stream") is True
        model = request["model"]
        if variant in ("combined-legacy-stages", "nonstream-combined"):
            time.sleep(.24 if streamed else .21)
        if variant == "header-timeout":
            self.server.release.wait(1.4)
        code = {"http-400": 400, "http-500": 500, "redirect": 307}.get(variant, 200)
        try:
            self.send_response(code)
            mime = "TeXT/EVeNT-STReAM; charset=utf-8" if streamed and variant != "bad-mime" else "application/json"
            self.send_header("Content-Type", mime)
            self.send_header("X-Request-Id", HEADER_ID)
            if variant == "redirect":
                self.send_header("Location", "/v1/messages")
            if variant == "short-json-framing":
                self.send_header("Content-Length", str(len(regular(model, variant)) + 25))
            self.end_headers()
            self.wfile.flush()
            if code != 200:
                self.wfile.write(b'{"type":"error","error":{"message":"fixture status"}}')
                return
            if not streamed:
                raw = regular(model, variant)
                if variant in ("nonstream-combined", "nonstream-wait"):
                    self.wfile.write(raw[:10])
                    self.wfile.flush()
                    self.server.body_started.set()
                    if variant == "nonstream-combined":
                        time.sleep(.21)
                    else:
                        self.server.release.wait(1)
                    self.wfile.write(raw[10:])
                else:
                    self.wfile.write(raw)
                return
            start, tail = sse(model, variant)
            if variant == "combined-legacy-stages":
                time.sleep(.24)
            if variant == "first-read-timeout":
                self.server.release.wait(1.4)
                return
            self.wfile.write(start)
            self.wfile.flush()
            if variant == "later-old-idle":
                time.sleep(.26)
            if variant in ("later-read-timeout", "disconnect"):
                self.server.body_started.set()
                self.server.release.wait(1.4)
            self.wfile.write(tail)
        except OSError:
            pass


@unittest.skipUnless(WORKER, "build the offline v4/v5 fixture binary")
class MessagesWorkerParity(unittest.TestCase):
    setUpClass = classmethod(fixtures.GoWorkerParity.__dict__["setUpClass"].__func__)

    @contextmanager
    def setup_lane(self, through_go, variant, *, mode=True, mark=True, old=False, probes=False):
        with tempfile.TemporaryDirectory(prefix="ks-messages-") as root:
            path = Path(root)
            bind_path = str(path / "worker.sock")
            ready = path / "fixture-ready"
            marker = path / ("stream-enabled" if mode else "nonstream-enabled")
            if mark:
                marker.touch(mode=0o600)
            auth_file, encryption_file = path / "key", path / "encryption"
            auth_file.write_text(fixtures.KEY)
            encryption_file.write_bytes(b"\x01" * 32)
            upstream = ThreadingHTTPServer(("127.0.0.1", 0), MessagesTLS)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(self.cert, self.key)
            upstream.socket = context.wrap_socket(upstream.socket, server_side=True)
            upstream.arrivals, upstream.variant = [], variant
            upstream.release, upstream.body_started = threading.Event(), threading.Event()
            authority = f"127.0.0.1:{upstream.server_port}"
            client_tls = ssl.create_default_context(cafile=str(self.cert))
            saved_connect = socket.socket.connect
            actual_connect = stepfun_worker._connect
            actual_marker = stepfun_worker._operator_enabled

            def local_only(conn, address):
                if address != bind_path and (not isinstance(address, tuple) or address[0] != "127.0.0.1"):
                    raise AssertionError("external request attempted in an offline Messages test")
                return saved_connect(conn, address)

            def worker_connect(socket_path):
                if not fixtures.TCP_FIXTURE:
                    return actual_connect(socket_path)
                host, port = ready.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("external Messages worker requested")
                return socket.create_connection((host, int(port)), timeout=3)

            with (fixtures.running(upstream),
                  patch.object(socket.socket, "connect", local_only),
                  patch.object(ssl, "_create_default_https_context", return_value=client_tls),
                  patch.object(stepfun_adapter, "ROOT", f"https://{authority}/step_plan/v1/"),
                  patch.object(stepfun_worker, "_connect", worker_connect),
                  patch.object(stepfun_worker, "_PROD_MESSAGES_STREAM_HELLO", STREAM_HELLO),
                  patch.object(stepfun_worker, "_PROD_MESSAGES_NONSTREAM_HELLO", NONSTREAM_HELLO),
                  patch.object(stepfun_worker, "_operator_enabled", side_effect=lambda p: actual_marker(p, uid=os.geteuid())),
                  patch.object(gateway, "FIRST_EVENT_TIMEOUT", .4),
                  patch.object(gateway, "UPSTREAM_TIMEOUT", .2),
                  patch.object(gateway, "NONSTREAM_TIMEOUT", .35),
                  patch.object(gateway, "NONSTREAM_DEADLINE", .35),
                  patch.object(gateway, "_probe_active", return_value=probes)):
                child = None
                try:
                    if through_go:
                        entry = "TestWireFixtureV3WorkerProcess" if old else "TestWireFixtureMessagesWorkerProcess"
                        env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=authority,
                                   KIVASTEP_WIRE_TEST_CA=str(self.cert), KIVASTEP_WIRE_TEST_READY=str(ready),
                                   KIVASTEP_WIRE_TEST_UNIX="" if fixtures.TCP_FIXTURE else bind_path)
                        child = subprocess.Popen([WORKER, f"-test.run=^{entry}$"], env=env,
                                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        deadline = time.monotonic() + 3
                        while not ready.exists():
                            if child.poll() is not None:
                                raise AssertionError("Messages fixture failed: " + child.stderr.read().decode(errors="replace"))
                            if time.monotonic() > deadline:
                                raise AssertionError("Messages fixture failed to bind")
                            time.sleep(.01)
                    with fixtures.running(gateway.App(0, str(path / "db.sqlite"), "fixture-admin", auth_file,
                                                       key_encryption_file=encryption_file)) as app:
                        member, token = app.ledger.create("isolated messages", 10_000_000, concurrency_limit=1)
                        if through_go and mode:
                            app._go_worker_messages_stream_candidate = stepfun_worker.GoMessagesStreamCandidate(
                                member, bind_path, str(marker))
                        elif through_go:
                            app._go_worker_messages_nonstream_candidate = stepfun_worker.GoMessagesNonstreamCandidate(
                                member, bind_path, str(marker))
                        yield app, member, token, upstream, auth_file
                finally:
                    upstream.release.set()
                    if child is not None:
                        child.terminate()
                        try:
                            child.wait(3)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait(3)
                        if child.stderr:
                            child.stderr.close()

    def request(self, app, token, streamed, model, *, reset=False):
        body = {"model": model, "stream": streamed, "max_tokens": 48,
                "messages": [{"role": "user", "content": "fixture 世界"}],
                "tools": [{"name": "fixture_tool", "input_schema": {"type": "object", "properties": {}}}],
                "thinking": {"type": "enabled", "budget_tokens": 10}}
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=4)
        if reset:
            conn.connect()
            conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        try:
            conn.request("POST", "/v1/messages", encode(body),
                         {"Content-Type": "application/json", "x-api-key": token,
                          "anthropic-version": "2023-06-01"})
            return body, conn, conn.getresponse()
        except BaseException:
            conn.close()
            raise

    def checked(self, through_go, variant, streamed, model="step-5"):
        with self.setup_lane(through_go, variant, mode=streamed) as (app, member, token, upstream, _):
            sent, conn, response = self.request(app, token, streamed, model)
            try:
                public = response.read()
            finally:
                conn.close()
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual(upstream.arrivals, [(ORIGIN_PATH, "Bearer " + fixtures.KEY, sent)])
            diag = json.loads(row["timing_json"] or "{}").get("msg_diag")
            return response.status, public, tuple(row[k] for k in (
                "status", "settle_reason", "consumed", "prompt_tokens", "completion_tokens",
                "cached_input_tokens", "cache_creation_tokens", "upstream_request_id")), diag, row["latency_ms"]

    def paired(self, variant, streamed, status, billing, model="step-5"):
        a, b = self.checked(False, variant, streamed, model), self.checked(True, variant, streamed, model)
        self.assertEqual(a[:4], b[:4])
        self.assertEqual(a[0], status)
        self.assertEqual(a[2][:3], billing)
        self.assertNotIn(b"data: [DONE]", a[1])
        return a, b

    def test_stream_byte_and_python_observer_parity(self):
        for variant, status, billing, diagnostic in (
            ("byte-parity", 200, ("settled", "message_stop_usage", 180), None),
            ("cache-create", 200, ("unknown", "cache_creation_unpriced", None), None),
            ("cache-create-missing", 200, ("unknown", "cache_creation_unpriced", None), None),
            ("cache-missing", 200, ("unknown", "cache_creation_unpriced", None), None),
            ("zero", 200, ("settled", "message_stop_usage", 0), None),
            ("early-growth", 200, ("unknown", "message_invalid", None), "fixed_counter_changed"),
            ("decrease", 200, ("unknown", "message_invalid", None), "counter_decrease"),
            ("bad-stop", 200, ("unknown", "message_invalid", None), "unsupported_stop_reason"),
            ("stop-without-delta", 200, ("unknown", "message_invalid", None), "stop_without_terminal_delta"),
            ("bad-json", 200, ("unknown", "upstream_bad_response", None), "invalid_json"),
            ("invalid-event-name", 200, ("unknown", "upstream_bad_response", None), "invalid_event_name_encoding"),
            ("type-mismatch", 200, ("unknown", "upstream_bad_response", None), "event_type_mismatch"),
            ("size-limit", 200, ("unknown", "upstream_bad_response", None), "event_size_limit"),
            ("half-frame", 200, ("unknown", "stream_cut_no_usage", None), "partial_frame_eof"),
            ("half-line", 200, ("unknown", "upstream_bad_response", None), "partial_line"),
            ("no-stop", 200, ("unknown", "stream_cut_no_usage", None), "eof_before_stop"),
            ("comment-only", 200, ("unknown", "stream_cut_no_usage", None), "eof_before_stop"),
            ("empty", 200, ("unknown", "no_frames_no_usage", None), "eof_before_stop"),
            ("bad-mime", 502, ("unknown", "upstream_bad_response", None), None),
            ("error-event", 200, ("unknown", "upstream_error_event", None), "upstream_error_event"),
        ):
            with self.subTest(variant=variant):
                a, _ = self.paired(variant, True, status, billing)
                self.assertEqual(a[3]["reason"] if a[3] else None, diagnostic)
                if variant == "byte-parity":
                    self.assertEqual(a[1], b"".join(sse("step-5", variant)))
                    self.assertEqual(a[2][3:7], (20, 2, 0, None))
                if variant == "cache-missing":
                    self.assertIsNone(a[2][5])
        self.paired("byte-parity", True, 200, ("settled", "message_stop_usage", 44), model="step-3.7-flash")

    def test_deployed_stream_timeout_scope_parity(self):
        for variant, code, billing in (
            ("combined-legacy-stages", 200, ("settled", "message_stop_usage", 180)),
            ("later-old-idle", 200, ("settled", "message_stop_usage", 180)),
            ("header-timeout", 502, ("unknown", "upstream_timeout", None)),
            ("first-read-timeout", 200, ("unknown", "upstream_timeout", None)),
            ("later-read-timeout", 200, ("unknown", "upstream_timeout", None)),
        ):
            with self.subTest(variant=variant):
                a, b = self.paired(variant, True, code, billing)
                if variant == "combined-legacy-stages":
                    self.assertGreater(a[4], 400)
                    self.assertGreater(b[4], 400)
                elif variant == "later-old-idle":
                    self.assertGreater(a[4], 200)
                    self.assertGreater(b[4], 200)

    def test_nonstream_keeps_python_validation_and_billing(self):
        for variant, code, billing in (
            ("normal", 200, ("settled", "message_stop_usage", 180)),
            ("cache-create", 200, ("unknown", "cache_creation_unpriced", None)),
            ("cache-missing", 200, ("unknown", "cache_creation_unpriced", None)),
            ("zero", 200, ("settled", "message_stop_usage", 0)),
            ("bad-json", 502, ("unknown", "upstream_bad_response", None)),
            ("not-object", 502, ("unknown", "upstream_bad_response", None)),
            ("bad-stop", 200, ("unknown", "message_invalid", None)),
            ("nonstream-combined", 502, ("unknown", "upstream_timeout", None)),
        ):
            with self.subTest(variant=variant):
                self.paired(variant, False, code, billing)

    def test_nonstream_short_declared_length_is_not_delivered_to_observer(self):
        from messages_usage import MessagesObservation
        seen = []
        observe = MessagesObservation.observe_message

        def record(observer, message):
            seen.append(message)
            return observe(observer, message)

        with patch.object(MessagesObservation, "observe_message", record):
            legacy = self.checked(False, "short-json-framing", False)
            self.assertEqual(len(seen), 1)
            seen.clear()
            candidate = self.checked(True, "short-json-framing", False)
            self.assertEqual(seen, [])
        self.assertEqual((legacy[0], legacy[2][:3]), (200, ("settled", "message_stop_usage", 180)))
        self.assertEqual((candidate[0], candidate[2][:3]), (502, ("unknown", "upstream_bad_response", None)))

    def test_nonstream_public_success_waits_for_complete_message_and_ledger(self):
        with self.setup_lane(True, "nonstream-wait", mode=False) as (app, member, token, upstream, _):
            sent, results = threading.Event(), []
            begin = gateway.Handler.begin

            def observed_begin(handler, status, *a, **kw):
                if status == 200 and handler.path == "/v1/messages":
                    row, = app.ledger.summary(member)["recent"]
                    self.assertEqual((row["status"], row["consumed"]), ("settled", 180))
                    sent.set()
                return begin(handler, status, *a, **kw)

            def request_one():
                _, conn, response = self.request(app, token, False, "step-5")
                try:
                    results.append((response.status, response.read()))
                finally:
                    conn.close()

            with patch.object(gateway.Handler, "begin", observed_begin):
                thread = threading.Thread(target=request_one, daemon=True)
                thread.start()
                self.assertTrue(upstream.body_started.wait(2))
                self.assertFalse(sent.is_set())
                row, = app.ledger.summary(member)["recent"]
                self.assertEqual(row["status"], "inflight")
                upstream.release.set()
                thread.join(2)
            self.assertTrue(sent.is_set())
            self.assertEqual(results[0][0], 200)
            self.assertEqual(len(upstream.arrivals), 1)

    def test_preview_is_not_in_messages_model_cohort(self):
        for mode in (True, False):
            with self.subTest(mode=mode):
                with self.setup_lane(True, "normal", mode=mode) as (app, member, token, upstream, _):
                    _, conn, response = self.request(app, token, mode, "step-5-preview")
                    try:
                        self.assertEqual(response.status, 400)
                        self.assertIn(b"unsupported_model", response.read())
                    finally:
                        conn.close()
                    self.assertEqual(upstream.arrivals, [])
                    self.assertEqual(app.ledger.summary(member)["recent"], [])

    def test_status_and_redirect_paths_do_not_replay(self):
        for mode in (True, False):
            for variant, code, reason in (("http-400", 400, "upstream_http_400"),
                                           ("http-500", 500, "upstream_http_500"),
                                           ("redirect", 502, "upstream_http_307")):
                with self.subTest(mode=mode, variant=variant):
                    self.paired(variant, mode, code, ("released", reason, None))

    def test_old_worker_fails_before_key_or_body_and_marker_off_stays_python(self):
        for mode in (True, False):
            for mark in (True, False):
                with self.subTest(mode=mode, enabled=mark):
                    with self.setup_lane(True, "normal", mode=mode, mark=mark, old=True) as (app, member, token, upstream, _):
                        _, conn, response = self.request(app, token, mode, "step-5")
                        try:
                            body = response.read()
                            self.assertNotIn(fixtures.KEY.encode(), body)
                        finally:
                            conn.close()
                        row, = app.ledger.summary(member)["recent"]
                        if mark:
                            self.assertEqual((response.status, row["status"], row["settle_reason"]),
                                             (502, "unknown", "go_worker_ipc_failure"))
                            self.assertEqual(upstream.arrivals, [])
                        else:
                            self.assertEqual((response.status, row["status"], row["consumed"]), (200, "settled", 180))
                            self.assertEqual(len(upstream.arrivals), 1)

    def test_messages_stream_disconnect_does_not_charge_or_redispatch(self):
        with self.setup_lane(True, "disconnect") as (app, member, token, upstream, _):
            _, conn, response = self.request(app, token, True, "step-5", reset=True)
            try:
                self.assertIn(b"message_start", response.readline())
                self.assertTrue(upstream.body_started.wait(1))
            finally:
                response.close()
                conn.close()
                upstream.release.set()
            until = time.monotonic() + 2
            while time.monotonic() < until:
                row, = app.ledger.summary(member)["recent"]
                if row["status"] != "inflight":
                    break
                time.sleep(.01)
            self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                             ("unknown", "client_disconnect", None))
            self.assertEqual(len(upstream.arrivals), 1)

    def test_key_rotation_bound_to_request_for_both_modes(self):
        for mode in (True, False):
            with self.subTest(mode=mode):
                with self.setup_lane(True, "normal", mode=mode, probes=True) as (app, member, token, upstream, auth_file):
                    used = []

                    def quota(key):
                        used.append(key)
                        seq = len(used)
                        if seq == 1:
                            auth_file.write_text(fixtures.ROTATED_KEY)
                        return {"state": "known", "observed_at_ms": seq,
                                "buckets": [{"type": "subscription", "total": "10000", "remaining": str(10000 - seq),
                                             "expires_at_ms": None, "resets_at_ms": None}]}

                    with patch.object(gateway, "_probe_quota_snapshot", side_effect=quota):
                        for _ in range(2):
                            _, conn, response = self.request(app, token, mode, "step-5")
                            try:
                                self.assertEqual(response.status, 200)
                                response.read()
                            finally:
                                conn.close()
                            deadline = time.monotonic() + 1
                            while app.limiter.counts_for(member) and time.monotonic() < deadline:
                                time.sleep(.005)
                    self.assertEqual(used, [fixtures.KEY, fixtures.KEY, fixtures.ROTATED_KEY, fixtures.ROTATED_KEY])
                    self.assertEqual([arrival[1] for arrival in upstream.arrivals],
                                     ["Bearer " + fixtures.KEY, "Bearer " + fixtures.ROTATED_KEY])
                    self.assertEqual([row["consumed"] for row in app.ledger.summary(member)["recent"]], [180, 180])


class MessagesNegotiationUnit(unittest.TestCase):
    def test_old_worker_ack_cannot_elicit_messages_credential(self):
        class WrongWorker:
            def __init__(self):
                stale = stepfun_worker._PROD_NONSTREAM_HELLO
                self.writes = []
                self.reply = bytearray(stepfun_worker._HEADER.pack(stepfun_worker.HELLO_ACK, len(stale)) + stale)

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def settimeout(self, _):
                pass

            def sendall(self, data):
                self.writes.append(data)

            def recv_into(self, view):
                n = min(len(view), len(self.reply))
                view[:n] = self.reply[:n]
                del self.reply[:n]
                return n

        for operation in ("messages_stream", "messages_nonstream"):
            with self.subTest(operation=operation):
                worker = WrongWorker()
                with patch.object(stepfun_worker, "_connect", return_value=worker):
                    with self.assertRaisesRegex(stepfun_worker.GoWorkerFailure, "^go_worker_ipc_failure$"):
                        with stepfun_worker.open_worker("/wrong", "step-5", {"prompt": "never sent"}, 1,
                                                         credential=fixtures.KEY, operation=operation):
                            self.fail("old worker would receive Messages request")
                self.assertEqual(len(worker.writes), 1)
                self.assertEqual(worker.writes[0][0], stepfun_worker.HELLO)
                self.assertNotIn(fixtures.KEY.encode(), worker.writes[0])
                self.assertNotIn(b"never sent", worker.writes[0])


if __name__ == "__main__":
    unittest.main()
