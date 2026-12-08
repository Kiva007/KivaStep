"""ASR native parser and ledger parity through a zero-paid v7 TLS fixture."""
import base64
from contextlib import contextmanager
import hashlib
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

import asr_adapter
import gateway
import stepfun_worker
import test_go_chat_worker as fixtures

WORKER = os.getenv("KIVASTEP_TEST_GO_ASR_FIXTURE") or (fixtures.WORKER if fixtures.TCP_FIXTURE else None)
ASR_HELLO = b"kivastep/step-plan/offline-test-only/asr/v7"
ORIGIN_PATH = "/step_plan/v1/audio/asr/sse"
DELTA = ('event: transcript.text.delta\r\ndata: {"type":"transcript.text.delta","delta":"测试"}\r\n\r\n').encode()
DONE = ('event: transcript.text.done\r\ndata: {"type":"transcript.text.done","text":"测试。",'
        '"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}\r\n\r\n').encode()
DONE_SECOND = b'event: transcript.text.done\ndata: {"type":"transcript.text.done","text":"second not sent"}\n\n'
MULTI = ('event: message\r\ndata: {"type":"transcript.text.delta",\r\n'
         'data: "delta":"测试"}\r\n\r\n').encode()
PRIVATE_ERROR = b"ASR fixture upstream error body never publicly shown"


def payload(samples, *, language="zh", fmt=None, encoded=None):
    # Nonsemantic synthetic PCM, not a human voice, always local.
    data = base64.b64encode(b"\x01\x00" * samples).decode() if encoded is None else encoded
    return {"audio": {"data": data, "input": {
        "format": dict(asr_adapter.PCM) if fmt is None else fmt,
        "transcription": {"model": asr_adapter.MODEL, "language": language},
    }}}


def wire(variant):
    return {
        "normal": DELTA + DONE,
        "multidata": b": hidden comment\r\n\r\n\r\n" + MULTI + DONE,
        "duplicate-terminal": DELTA + DONE + DONE_SECOND + b"data: not-json\n\n",
        "done-first": DONE,
        "invalid-done": DELTA + b'event: transcript.text.done\ndata: {"type":"transcript.text.done","text":null}\n\n' + DONE,
        "bad-json": DELTA + b"data: {bad\n\n" + DONE,
        "duplicate-key": DELTA + b'data: {"type":"transcript.text.done","text":"one","text":"two"}\n\n',
        "invalid-utf8": DELTA + b'data: {"type":"transcript.text.done","text":"\xff"}\n\n',
        "event-type-mismatch": DELTA + b'event: transcript.text.delta\ndata: {"type":"transcript.text.done","text":"x"}\n\n',
        "upstream-error-event": DELTA + b'event: error\ndata: {"type":"error","error":{}}\n\n',
        "clean-eof": DELTA,
        "empty": b"",
        "half-line": DELTA + DONE[:25],
        "half-frame": DELTA + DONE[:-2],
        "line-limit": b": " + b"a" * (128 << 10) + b"\n\n",
        "stream-limit": (b": " + b"a" * (126 << 10) + b"\n") * 17 + DONE,
    }.get(variant, DELTA + DONE)


class ASRTLS(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        trusted_raw = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.arrivals.append((self.path, self.headers.get("Authorization"), self.headers.get("Accept"),
                                     len(trusted_raw), hashlib.sha256(trusted_raw).hexdigest()))
        self.server.arrived.set()
        variant = self.server.variant
        try:
            if variant == "header-timeout":
                self.server.release.wait(1.5)
                return
            if variant == "drip-head":
                for part in (b"HTTP/1.0 200 OK\r\n", b"Content-Type: text/event-stream\r\n", b"\r\n"):
                    time.sleep(.17)
                    self.wfile.write(part)
                    self.wfile.flush()
                self.wfile.write(DELTA + DONE)
                return
            code = {"http-400": 400, "http-402": 402, "http-500": 500, "redirect": 307,
                    "unexpected-2xx": 201}.get(variant, 200)
            mode = "application/json" if code >= 300 or variant == "wrong-mime" else "text/event-stream"
            chunks = variant in ("chunked", "legacy-mixed-framing")
            if variant == "chunked":
                self.protocol_version = "HTTP/1.1"
                self.close_connection = True
            self.send_response(code)
            self.send_header("Content-Type", mode + "; charset=utf-8")
            if variant == "redirect":
                self.send_header("Location", "/v1/audio/asr/sse")
            if chunks:
                self.send_header("Transfer-Encoding", "chunked")
            if variant == "conflicting-lengths":
                self.send_header("Content-Length", str(len(DELTA + DONE)))
                self.send_header("Content-Length", str(len(DELTA + DONE) + 1))
            self.end_headers()
            self.wfile.flush()
            if code != 200:
                self.wfile.write(PRIVATE_ERROR)
            elif chunks:
                combined = DELTA + DONE
                for data in (combined[:29], combined[29:]):
                    self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
                self.wfile.write(b"0\r\n\r\n")
            elif variant == "drip-body":
                for index in range(3):
                    time.sleep(.17)
                    self.wfile.write(DELTA[index * len(DELTA)//3:(index + 1) * len(DELTA)//3])
                    self.wfile.flush()
                self.wfile.write(DONE)
            elif variant == "first-body-timeout":
                self.server.release.wait(1.5)
            elif variant in ("later-body-timeout", "wait-late", "disconnect"):
                self.wfile.write(DELTA)
                self.wfile.flush()
                self.server.sent_delta.set()
                self.server.release.wait(1.5)
                if variant == "disconnect":
                    self.wfile.write(DELTA * 1200)
                if variant != "later-body-timeout":
                    self.wfile.write(DONE)
            else:
                self.wfile.write(wire(variant))
        except OSError:
            pass


@unittest.skipUnless(WORKER, "build the isolated ASR v7 test binary")
class ASRWorkerParity(unittest.TestCase):
    setUpClass = classmethod(fixtures.GoWorkerParity.__dict__["setUpClass"].__func__)

    @contextmanager
    def lane(self, through_go, variant, *, mark=True, old=False, budget=1_000_000):
        with tempfile.TemporaryDirectory(prefix="ks-asr-") as tmp:
            path = Path(tmp)
            socket_path, ready, marker = str(path / "worker.sock"), path / "ready", path / "asr-on"
            if mark:
                marker.touch(mode=0o600)
            keyfile, encryption = path / "provider", path / "encryption"
            keyfile.write_text(fixtures.KEY)
            encryption.write_bytes(b"\x01" * 32)
            origin = ThreadingHTTPServer(("127.0.0.1", 0), ASRTLS)
            server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_tls.load_cert_chain(self.cert, self.key)
            origin.socket = server_tls.wrap_socket(origin.socket, server_side=True)
            origin.arrivals, origin.variant = [], variant
            origin.arrived, origin.release, origin.sent_delta = (threading.Event() for _ in range(3))
            authority = f"127.0.0.1:{origin.server_port}"
            client_tls = ssl.create_default_context(cafile=str(self.cert))
            native_peer, native_connect = stepfun_worker._connect, socket.socket.connect
            marker_check = stepfun_worker._operator_enabled

            def loopback_only(conn, address):
                if address != socket_path and (not isinstance(address, tuple) or address[0] != "127.0.0.1"):
                    raise AssertionError("external call in offline ASR test")
                return native_connect(conn, address)

            def bridge(path):
                if not fixtures.TCP_FIXTURE:
                    return native_peer(path)
                host, port = ready.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("external ASR test worker")
                return socket.create_connection((host, int(port)), timeout=3)

            def compressed(*a, **kw):
                return asr_adapter.open_stream(*a, **kw, timeout=.30)

            with (fixtures.running(origin),
                  patch.object(socket.socket, "connect", loopback_only),
                  patch.object(ssl, "_create_default_https_context", return_value=client_tls),
                  patch.object(asr_adapter, "ROUTE", f"https://{authority}{ORIGIN_PATH}"),
                  patch.object(gateway, "asr_open_stream", side_effect=compressed),
                  patch.object(stepfun_worker, "_connect", bridge),
                  patch.object(stepfun_worker, "_PROD_ASR_HELLO", ASR_HELLO),
                  patch.object(stepfun_worker, "_ASR_IPC_SLACK", .02),
                  patch.object(stepfun_worker, "_operator_enabled", side_effect=lambda p: marker_check(p, uid=os.geteuid()))):
                child = None
                try:
                    if through_go:
                        entry = "TestWireFixtureTTSWorkerProcess" if old else "TestWireFixtureASRWorkerProcess"
                        env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=authority,
                                   KIVASTEP_WIRE_TEST_CA=str(self.cert), KIVASTEP_WIRE_TEST_READY=str(ready),
                                   KIVASTEP_WIRE_TEST_UNIX="" if fixtures.TCP_FIXTURE else socket_path)
                        child = subprocess.Popen([WORKER, f"-test.run=^{entry}$"], env=env,
                                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        until = time.monotonic() + 3
                        while not ready.exists():
                            if child.poll() is not None:
                                raise AssertionError(child.stderr.read().decode(errors="replace"))
                            if time.monotonic() > until:
                                raise AssertionError("offline ASR worker didn't bind")
                            time.sleep(.01)
                    with fixtures.running(gateway.App(0, str(path / "ledger.sqlite"), "fixture-admin", keyfile,
                                                       key_encryption_file=encryption)) as app:
                        member, token = app.ledger.create("asr fixture", budget, concurrency_limit=1)
                        if through_go:
                            app._go_worker_asr_candidate = stepfun_worker.GoASRCandidate(member, socket_path, str(marker))
                        origin.worker = child
                        yield app, member, token, origin, keyfile
                finally:
                    origin.release.set()
                    if child is not None:
                        child.terminate()
                        try:
                            child.wait(3)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait(3)
                        if child.stderr:
                            child.stderr.close()

    def send(self, app, token, supplied=None, *, reset=False):
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=5)
        try:
            if reset:
                conn.connect()
                conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            supplied = payload(112001) if supplied is None else supplied
            data = supplied if isinstance(supplied, bytes) else json.dumps(supplied).encode()
            headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
            if len(data) > asr_adapter.MAX_BODY:
                # Server rejects solely on declared length; don't race a
                # 2.5MiB sendall against its intentional early 413/close.
                headers["Content-Length"] = str(len(data))
                data = None
            conn.request("POST", "/v1/audio/asr/sse", data, headers)
            return conn
        except BaseException:
            conn.close()
            raise

    def get(self, app, token, supplied=None):
        conn = self.send(app, token, supplied)
        try:
            response = conn.getresponse()
            return response.status, response.getheader("Content-Type"), response.read()
        finally:
            conn.close()

    def drain_slot(self, app, member):
        deadline = time.monotonic() + 1
        while (app.limiter.counts_for(member) or app._go_worker_selected_active) and time.monotonic() < deadline:
            time.sleep(.005)
        self.assertEqual(app.limiter.counts_for(member), 0)
        self.assertEqual(app._go_worker_selected_active, 0)

    def check(self, through_go, variant, samples=112001):
        with self.lane(through_go, variant) as (app, member, token, origin, _):
            data = payload(samples)
            public = self.get(app, token, data)
            self.assertNotIn(PRIVATE_ERROR, public[2])
            expected = asr_adapter.prepare(data).wire
            self.assertEqual(origin.arrivals, [(ORIGIN_PATH, "Bearer " + fixtures.KEY, "text/event-stream",
                                                len(expected), hashlib.sha256(expected).hexdigest())])
            self.drain_slot(app, member)
            row, = app.ledger.summary(member)["recent"]
            observed = tuple(row[k] for k in ("status", "settle_reason", "reserved", "consumed",
                                              "prompt_tokens", "completion_tokens", "cached_input_tokens"))
            return public, observed, json.loads(row["timing_json"]), row["latency_ms"]

    def test_parity_and_terminal_or_invalid_stop(self):
        for variant, code, reason in (
            ("normal", 200, "asr_complete"), ("multidata", 200, "asr_complete"),
            ("duplicate-terminal", 200, "asr_complete"), ("done-first", 200, "asr_complete"),
            ("chunked", 200, "asr_complete"), ("drip-head", 200, "asr_complete"),
            ("drip-body", 200, "asr_complete"), ("invalid-done", 200, "asr_invalid_event"),
            ("bad-json", 200, "asr_invalid_event"), ("duplicate-key", 200, "asr_invalid_event"),
            ("invalid-utf8", 200, "asr_invalid_event"), ("event-type-mismatch", 200, "asr_invalid_event"),
            ("upstream-error-event", 200, "asr_upstream_error"),
            ("clean-eof", 200, "asr_incomplete_stream"), ("empty", 200, "asr_incomplete_stream"),
            ("half-line", 200, "asr_incomplete_stream"), ("half-frame", 200, "asr_incomplete_stream"),
            ("line-limit", 200, "asr_response_too_large"), ("stream-limit", 200, "asr_response_too_large"),
            ("wrong-mime", 200, "asr_unexpected_response"), ("unexpected-2xx", 200, "asr_unexpected_response"),
            ("header-timeout", 502, "upstream_timeout"), ("first-body-timeout", 200, "upstream_timeout"),
            ("later-body-timeout", 200, "upstream_timeout"),
            ("http-400", 400, "upstream_http_400"), ("http-402", 402, "upstream_http_402"),
            ("http-500", 500, "upstream_http_500"), ("redirect", 502, "upstream_http_307"),
        ):
            with self.subTest(variant=variant):
                a, b = self.check(False, variant), self.check(True, variant)
                self.assertEqual(a[:3], b[:3])
                self.assertEqual(b[0][0], code)
                phase = "settled" if reason == "asr_complete" else "released" if reason.startswith("upstream_http_") else "unknown"
                self.assertEqual(b[1], (phase, reason, 1000, 1000 if phase == "settled" else None,
                                         None, None, None))
                self.assertEqual(b[2], {"asr_samples": 112001, "asr_seconds_billed": 8})
                self.assertNotIn(b"data: [DONE]", b[0][2])
                if variant in ("drip-head", "drip-body"):
                    self.assertGreater(a[3], 450)
                    self.assertGreater(b[3], 450)
                if variant == "multidata":
                    self.assertEqual(b[0][2], (MULTI + DONE).replace(b"\r\n", b"\n"))
                if variant == "duplicate-terminal":
                    self.assertEqual(b[0][2], (DELTA + DONE).replace(b"\r\n", b"\n"))
                if variant == "invalid-done":
                    self.assertEqual(b[0][2], DELTA.replace(b"\r\n", b"\n"))

    def test_sample_rounding_and_60s_payload_limit(self):
        for samples, seconds, credits in ((111999, 7, 875), (112000, 7, 875),
                                          (112001, 8, 1000), (960000, 60, 7500)):
            with self.subTest(samples=samples):
                old, go = self.check(False, "normal", samples), self.check(True, "normal", samples)
                self.assertEqual(old[:3], go[:3])
                self.assertEqual(go[1][:4], ("settled", "asr_complete", credits, credits))
                self.assertEqual(go[2], {"asr_samples": samples, "asr_seconds_billed": seconds})

    def test_validation_and_budget_before_upstream(self):
        for args, credits, code in (
            (payload(960001), 1_000_000, 400), (payload(0), 1_000_000, 400),
            (payload(1, encoded="AQB="), 1_000_000, 400),  # nonzero padding bits
            (payload(1, encoded="AQ=="), 1_000_000, 400),  # one PCM byte
            (payload(1, fmt=dict(asr_adapter.PCM, rate=16000.0)), 1_000_000, 400),
            (b"x" * (asr_adapter.MAX_BODY + 1), 1_000_000, 413), (payload(112001), 1, 429),
        ):
            with self.subTest(code=code):
                with self.lane(True, "normal", budget=credits) as (app, member, token, origin, _):
                    self.assertEqual(self.get(app, token, args)[0], code)
                    self.assertEqual(origin.arrivals, [])
                    self.assertEqual(app.ledger.summary(member)["recent"], [])

    def test_first_done_is_settled_before_attempting_its_write(self):
        with self.lane(True, "duplicate-terminal") as (app, member, token, origin, _):
            seen = []
            production_begin = gateway.Handler.begin

            def instrument(handler, *a, **kw):
                production_begin(handler, *a, **kw)
                if handler.path != "/v1/audio/asr/sse" or not kw.get("is_stream"):
                    return
                wfile = handler.wfile

                class FailDone:
                    def __getattr__(self, name):
                        return getattr(wfile, name)

                    def write(self, data):
                        if b"event: transcript.text.done" in data:
                            row, = app.ledger.summary(member)["recent"]
                            seen.append((row["status"], row["settle_reason"], row["consumed"]))
                            raise BrokenPipeError("synthetic downstream write failure")
                        return wfile.write(data)
                handler.wfile = FailDone()

            with patch.object(gateway.Handler, "begin", instrument):
                code, _, raw = self.get(app, token)
            self.drain_slot(app, member)
            self.assertEqual((code, raw), (200, DELTA.replace(b"\r\n", b"\n")))
            self.assertEqual(seen, [("settled", "asr_complete", 1000)])
            self.assertEqual(len(origin.arrivals), 1)
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["consumed"]), ("settled", 1000))

    def test_client_disconnect_and_worker_death_never_infer_completion(self):
        for worker_dies in (False, True):
            with self.subTest(worker_dies=worker_dies):
                with self.lane(True, "wait-late" if worker_dies else "disconnect") as (app, member, token, origin, _):
                    conn = self.send(app, token, reset=not worker_dies)
                    response = conn.getresponse()
                    try:
                        self.assertIn(b"transcript.text.delta", response.readline())
                        self.assertTrue(origin.sent_delta.wait(1))
                        if worker_dies:
                            origin.worker.kill()
                            origin.worker.wait(2)
                            self.assertNotIn(b"transcript.text.done", response.read())
                    finally:
                        response.close()
                        conn.close()
                        origin.release.set()
                    self.drain_slot(app, member)
                    row, = app.ledger.summary(member)["recent"]
                    self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                                     ("unknown", "go_worker_ipc_failure" if worker_dies else "client_disconnect", None))
                    self.assertEqual(len(origin.arrivals), 1)

    def test_rotated_key_applies_to_next_request_and_active_slot_is_released(self):
        with self.lane(True, "wait-late") as (app, member, token, origin, keyfile):
            first = self.send(app, token)
            stream = first.getresponse()
            try:
                self.assertIn(b"transcript.text.delta", stream.readline())
                self.assertTrue(origin.sent_delta.wait(1))
                self.assertEqual(self.get(app, token)[0], 429)
                keyfile.write_text(fixtures.ROTATED_KEY)
                origin.release.set()
                self.assertIn(b"transcript.text.done", stream.read())
            finally:
                stream.close()
                first.close()
            self.drain_slot(app, member)
            origin.variant = "normal"
            self.assertEqual(self.get(app, token)[0], 200)
            self.drain_slot(app, member)
            self.assertEqual([a[1] for a in origin.arrivals],
                             ["Bearer " + fixtures.KEY, "Bearer " + fixtures.ROTATED_KEY])
            self.assertEqual([row["consumed"] for row in app.ledger.summary(member)["recent"]], [1000, 1000])

    def test_old_worker_or_missing_provider_key_never_reaches_origin(self):
        for mode in ("old", "absent", "invalid", "marker-off"):
            with self.subTest(mode=mode):
                with self.lane(True, "normal", mark=mode != "marker-off", old=mode == "old") as (app, member, token, origin, key):
                    if mode == "absent":
                        key.unlink()
                    elif mode == "invalid":
                        key.write_text("#" * 32)
                    code, _, body = self.get(app, token)
                    self.assertNotIn(fixtures.KEY.encode(), body)
                    row, = app.ledger.summary(member)["recent"]
                    if mode == "marker-off":
                        self.assertEqual((code, row["status"], row["consumed"]), (200, "settled", 1000))
                        self.assertEqual(len(origin.arrivals), 1)
                    else:
                        expected = {"old": ("unknown", "go_worker_ipc_failure"),
                                    "absent": ("released", "upstream_key_missing"),
                                    "invalid": ("released", "upstream_key_invalid")}[mode]
                        self.assertEqual((row["status"], row["settle_reason"]), expected)
                        self.assertEqual(code, 502)
                        self.assertEqual(origin.arrivals, [])

    def test_invalid_http_framing_legacy_acceptance_is_not_candidate_billing(self):
        for variant in ("conflicting-lengths", "legacy-mixed-framing"):
            with self.subTest(variant=variant):
                old = self.check(False, variant)
                go = self.check(True, variant)
                self.assertEqual((old[0][0], old[1][:4]), (200, ("settled", "asr_complete", 1000, 1000)))
                self.assertEqual((go[0][0], go[1][:4]), (200, ("unknown", "upstream_unavailable", 1000, None)))
                self.assertEqual(go[0][2], b"")


class ASRNegotiation(unittest.TestCase):
    def test_stale_tts_worker_ack_never_receives_asr_key_or_pcm(self):
        class WrongWorker:
            def __init__(self):
                old = stepfun_worker._PROD_TTS_HELLO
                self.incoming = bytearray(stepfun_worker._HEADER.pack(stepfun_worker.HELLO_ACK, len(old)) + old)
                self.writes = []

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def settimeout(self, _):
                pass

            def sendall(self, message):
                self.writes.append(message)

            def recv_into(self, view):
                n = min(len(view), len(self.incoming))
                view[:n] = self.incoming[:n]
                del self.incoming[:n]
                return n

        peer, prepared = WrongWorker(), asr_adapter.prepare(payload(112001))
        with patch.object(stepfun_worker, "_connect", return_value=peer):
            with self.assertRaisesRegex(stepfun_worker.GoWorkerFailure, "^go_worker_ipc_failure$"):
                with stepfun_worker.open_worker("/wrong", asr_adapter.MODEL, prepared.wire,
                                                 1, credential=fixtures.KEY, operation="asr"):
                    self.fail("never pass the payload to an older worker")
        self.assertEqual(len(peer.writes), 1)
        self.assertEqual(peer.writes[0][0], stepfun_worker.HELLO)
        self.assertNotIn(fixtures.KEY.encode(), peer.writes[0])
        self.assertNotIn(prepared.wire, peer.writes[0])


if __name__ == "__main__":
    unittest.main()
