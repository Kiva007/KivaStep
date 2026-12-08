"""Byte and ledger parity through a synthetic TLS TTS upstream; no paid calls."""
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

import gateway
import stepfun_worker
import test_go_chat_worker as fixtures
import tts_adapter


WORKER = os.getenv("KIVASTEP_TEST_GO_TTS_FIXTURE") or (fixtures.WORKER if fixtures.TCP_FIXTURE else None)
TTS_HELLO = b"kivastep/step-plan/offline-test-only/tts/v6"
ORIGIN_PATH = "/step_plan/v1/audio/speech"
PAYLOAD = {"input": "今天天气好", "model": tts_adapter.MODEL, "voice": "livelybreezy-female"}
# An actual offline-generated 0.12s 440 Hz MP3, not a real provider recording.
# ffmpeg lavfi sine, 22050Hz, LAME 16kbps, no Xing header. Embedded for reproducibility.
MP3 = base64.b64decode(
    "SUQzBAAAAAAAIlRTU0UAAAAOAAADTGF2ZjYxLjcuMTAzAAAAAAAAAAAAAAD/8yDEAAgAPsUZQwACoSkuHAd3d/iO7gYG4fKKBB0HwfB8/lAxlwf/8E34nBBwmJe+PzJh//MixAcKuHqUAZo4AMMFscoMoEY4YL8EckhiMNCAcipQhByC38eGw24KhLwaEp34NP3jjJH/8yDEBAjoVlgB3QAAQILhsYChIAhOMFxeMkx4Pt1RMmhvKBAa8hKed/Y1Xs3/3q69Rjrx//MgxAcJ0EogAOf0QKerDkFjAGgBE12IdwCYo8KaDCqK2FhbV+//o/+////61cOZ15ewAf/zIMQGCfBWVAFeAAAYHQiAgMDgCYwTQeTCJApNAMPUwjAPASAuBgDy7b0Wcr1t/eGH6tD/8yLEBQkwfrwBmCgA4WHFySqVLfwRjsW6XgdBRStx4IEmVHDhbmRr/z7U/6GAQo1UmAiDAf/zIMQIB0haHAHDAAABNqAgJhQESIgqdEoag1klHhF578qqTEFNRTMuMTAwqqqqqqqqqqo="
)
MP3_SHA256 = "43fbda66e87d48c4e85f6ca99fbb258e3ae9070dbed3eb46b9f615b0fa033db7"
PRIVATE_BODY = b"never-expose-upstream-TTS-error-body"


class TTSTLS(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.arrivals.append((self.path, self.headers.get("Authorization"), self.headers.get("Accept"), body))
        self.server.arrived.set()
        variant = self.server.variant
        try:
            if variant == "header-timeout":
                self.server.release.wait(1.5)
                return
            if variant in ("body-pause", "disconnect-early-success", "disconnect-early-incomplete"):
                self.server.release.wait(1.5)
            status = {"http-400": 400, "http-402": 402, "http-500": 500, "redirect": 307,
                      "unexpected-2xx": 201}.get(variant, 200)
            if status >= 300:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(PRIVATE_BODY)))
                if status == 307:
                    self.send_header("Location", "/v1/audio/speech")
                self.end_headers()
                self.wfile.write(PRIVATE_BODY)
                return

            audio = MP3
            if variant in ("truncated-length", "disconnect-early-incomplete"):
                audio = MP3[:-10]
            elif variant == "bad-magic":
                audio = b"not-a-real-mp3"
            elif variant == "tiny-magic":
                audio = b"ID3"
            elif variant == "oversize-actual":
                audio = b"ID3" + b"X" * (8 << 20)
            elif variant == "empty":
                audio = b""
            media = "application/json" if variant == "wrong-mime" else "audio/mp3" if variant == "mp3-mime" else "audio/mpeg"
            declared = {
                "bad-length": "bogus", "length-zero": "0", "oversize-declared": str((8 << 20) + 1),
                "spaced-length": str(len(MP3)) + " ", "truncated-length": str(len(MP3)),
                "disconnect-early-incomplete": str(len(MP3)), "chunk-length-mismatch": str(len(MP3) + 7),
            }.get(variant, str(len(audio)))
            binary_chunks = variant in ("chunked", "chunk-truncated", "chunk-length-mismatch", "legacy-chunk-http10")
            if binary_chunks and variant != "legacy-chunk-http10":
                self.protocol_version = "HTTP/1.1"
                self.close_connection = True
            if variant == "drip-head":
                for part in (b"HTTP/1.0 200 OK\r\n", b"Content-Type: audio/mpeg\r\n",
                             f"Content-Length: {len(audio)}\r\n\r\n".encode()):
                    time.sleep(.17)
                    self.wfile.write(part)
                    self.wfile.flush()
                self.wfile.write(audio)
                return
            self.send_response(status)
            self.send_header("Content-Type", media)
            if binary_chunks:
                self.send_header("Transfer-Encoding", "chunked")
            if variant not in ("chunked", "chunk-truncated", "legacy-chunk-http10", "close-delimited", "oversize-actual", "empty"):
                self.send_header("Content-Length", declared)
            if variant == "conflicting-lengths":
                self.send_header("Content-Length", str(len(audio) + 1))
            self.end_headers()
            self.wfile.flush()
            if binary_chunks:
                self.wfile.write(f"{len(audio):x}\r\n".encode() + audio + b"\r\n")
                if variant != "chunk-truncated":
                    self.wfile.write(b"0\r\n\r\n")
            elif variant == "drip-body":
                for index in range(3):
                    time.sleep(.17)
                    self.wfile.write(audio[index * len(audio)//3:(index + 1) * len(audio)//3])
                    self.wfile.flush()
            elif variant == "body-timeout":
                self.wfile.write(audio[:12])
                self.wfile.flush()
                self.server.release.wait(1.5)
            else:
                self.wfile.write(audio)
        except OSError:
            pass


@unittest.skipUnless(WORKER, "build the isolated v6 fixture worker, never use a production binary")
class TTSWorkerParity(unittest.TestCase):
    setUpClass = classmethod(fixtures.GoWorkerParity.__dict__["setUpClass"].__func__)

    @contextmanager
    def lane(self, through_go, variant, *, mark=True, old=False, budget=10_000_000):
        with tempfile.TemporaryDirectory(prefix="ks-tts-") as root:
            path = Path(root)
            sock_path, ready = str(path / "worker.sock"), path / "fixture-ready"
            marker = path / "tts-enabled"
            if mark:
                marker.touch(mode=0o600)
            upkey, encryption = path / "upstream.key", path / "encryption"
            upkey.write_text(fixtures.KEY)
            encryption.write_bytes(b"\x01" * 32)
            upstream = ThreadingHTTPServer(("127.0.0.1", 0), TTSTLS)
            server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_tls.load_cert_chain(self.cert, self.key)
            upstream.socket = server_tls.wrap_socket(upstream.socket, server_side=True)
            upstream.arrivals, upstream.variant = [], variant
            upstream.arrived, upstream.release = threading.Event(), threading.Event()
            authority = f"127.0.0.1:{upstream.server_port}"
            client_tls = ssl.create_default_context(cafile=str(self.cert))
            saved_connect = socket.socket.connect
            connect_unix = stepfun_worker._connect
            original_marker = stepfun_worker._operator_enabled

            def no_network(conn, address):
                if address != sock_path and (not isinstance(address, tuple) or address[0] != "127.0.0.1"):
                    raise AssertionError("external connection attempted by offline TTS fixture")
                return saved_connect(conn, address)

            def bridge(socket_path):
                if not fixtures.TCP_FIXTURE:
                    return connect_unix(socket_path)
                host, port = ready.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("external test worker address")
                return socket.create_connection((host, int(port)), timeout=3)

            def shortened(*a, **kw):
                return tts_adapter.synthesize(*a, **kw, timeout=.30)

            with (fixtures.running(upstream),
                  patch.object(socket.socket, "connect", no_network),
                  patch.object(ssl, "_create_default_https_context", return_value=client_tls),
                  patch.object(tts_adapter, "ROUTE", f"https://{authority}{ORIGIN_PATH}"),
                  patch.object(gateway, "tts_synthesize", side_effect=shortened),
                  patch.object(stepfun_worker, "_connect", bridge),
                  patch.object(stepfun_worker, "_PROD_TTS_HELLO", TTS_HELLO),
                  patch.object(stepfun_worker, "_TTS_IPC_SLACK", .02),
                  patch.object(stepfun_worker, "_operator_enabled",
                               side_effect=lambda p: original_marker(p, uid=os.geteuid()))):
                child = None
                try:
                    if through_go:
                        entry = "TestWireFixtureMessagesWorkerProcess" if old else "TestWireFixtureTTSWorkerProcess"
                        env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=authority, KIVASTEP_WIRE_TEST_CA=str(self.cert),
                                   KIVASTEP_WIRE_TEST_READY=str(ready),
                                   KIVASTEP_WIRE_TEST_UNIX="" if fixtures.TCP_FIXTURE else sock_path)
                        child = subprocess.Popen([WORKER, f"-test.run=^{entry}$"], env=env,
                                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        until = time.monotonic() + 3
                        while not ready.exists():
                            if child.poll() is not None:
                                raise AssertionError(child.stderr.read().decode(errors="replace"))
                            if time.monotonic() > until:
                                raise AssertionError("offline TTS worker failed to bind")
                            time.sleep(.01)
                    with fixtures.running(gateway.App(0, str(path / "ledger.sqlite"), "fixture-admin",
                                                       upkey, key_encryption_file=encryption)) as app:
                        member, token = app.ledger.create("tts fixture", budget, concurrency_limit=1)
                        if through_go:
                            app._go_worker_tts_candidate = stepfun_worker.GoTTSCandidate(member, sock_path, str(marker))
                        upstream.worker = child
                        yield app, member, token, upstream, upkey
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

    def send(self, app, token, payload=None, *, reset=False):
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=5)
        try:
            if reset:
                conn.connect()
                conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            encoded = payload if isinstance(payload, bytes) else json.dumps(PAYLOAD if payload is None else payload).encode()
            conn.request("POST", "/v1/audio/speech", encoded,
                         {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            return conn
        except BaseException:
            conn.close()
            raise

    def get(self, app, token, payload=None):
        conn = self.send(app, token, payload)
        try:
            response = conn.getresponse()
            return response.status, response.getheader("Content-Type"), response.getheader("Content-Length"), response.read()
        finally:
            conn.close()

    def wait_slot(self, app, member):
        until = time.monotonic() + 1
        while (app.limiter.counts_for(member) or app._go_worker_selected_active) and time.monotonic() < until:
            time.sleep(.005)
        self.assertEqual(app.limiter.counts_for(member), 0)
        self.assertEqual(app._go_worker_selected_active, 0)

    def check(self, go, variant):
        with self.lane(go, variant) as (app, member, token, upstream, _):
            status, mime, length, public = self.get(app, token)
            self.assertNotIn(PRIVATE_BODY, public)
            self.assertEqual(upstream.arrivals, [(ORIGIN_PATH, "Bearer " + fixtures.KEY, "audio/mpeg",
                                                   tts_adapter.prepare(PAYLOAD).wire)])
            self.wait_slot(app, member)
            row, = app.ledger.summary(member)["recent"]
            evidence = tuple(row[k] for k in ("status", "settle_reason", "consumed", "reserved",
                                              "prompt_tokens", "completion_tokens", "cached_input_tokens"))
            return status, mime, length, public, evidence, json.loads(row["timing_json"]), row["latency_ms"]

    def test_paired_byte_identical_mp3_and_status_ledger(self):
        for variant, code, outcome, reason in (
            ("normal", 200, "settled", "tts_complete"),
            ("mp3-mime", 200, "settled", "tts_complete"),
            ("close-delimited", 200, "settled", "tts_complete"),
            ("chunked", 200, "settled", "tts_complete"),
            ("drip-head", 200, "settled", "tts_complete"),
            ("drip-body", 200, "settled", "tts_complete"),
            ("wrong-mime", 502, "unknown", "tts_unexpected_response"),
            ("unexpected-2xx", 502, "unknown", "tts_unexpected_response"),
            ("bad-length", 502, "unknown", "tts_invalid_length"),
            ("spaced-length", 502, "unknown", "tts_invalid_length"),
            ("length-zero", 502, "unknown", "tts_invalid_length"),
            ("oversize-declared", 502, "unknown", "tts_invalid_length"),
            ("oversize-actual", 502, "unknown", "tts_incomplete_audio"),
            ("truncated-length", 502, "unknown", "tts_incomplete_audio"),
            ("chunk-length-mismatch", 502, "unknown", "tts_incomplete_audio"),
            ("chunk-truncated", 502, "unknown", "tts_incomplete_audio"),
            ("empty", 502, "unknown", "tts_incomplete_audio"),
            ("bad-magic", 502, "unknown", "tts_invalid_audio"),
            ("tiny-magic", 502, "unknown", "tts_invalid_audio"),
            ("header-timeout", 502, "unknown", "upstream_timeout"),
            ("body-timeout", 502, "unknown", "upstream_timeout"),
            ("http-400", 400, "released", "upstream_http_400"),
            ("http-402", 402, "released", "upstream_http_402"),
            ("http-500", 500, "released", "upstream_http_500"),
            ("redirect", 502, "released", "upstream_http_307"),
        ):
            with self.subTest(variant=variant):
                direct, go = self.check(False, variant), self.check(True, variant)
                self.assertEqual(direct[:6], go[:6])
                self.assertEqual(go[0], code)
                self.assertEqual(go[4], (outcome, reason, 2900 if outcome == "settled" else None,
                                         2900, None, None, None))
                self.assertEqual(go[5], {"tts_chars": 5})
                if code == 200:
                    self.assertEqual(go[1:4], ("audio/mpeg", str(len(MP3)), MP3))
                    self.assertEqual(hashlib.sha256(go[3]).hexdigest(), MP3_SHA256)
                if variant in ("drip-head", "drip-body"):
                    self.assertGreater(direct[6], 450)
                    self.assertGreater(go[6], 450)

    def test_nonconforming_http_framing_has_explicit_conservative_delta(self):
        for variant, new_reason in (("conflicting-lengths", "tts_incomplete_audio"),
                                    ("legacy-chunk-http10", "tts_invalid_audio")):
            with self.subTest(variant=variant):
                direct, go = self.check(False, variant), self.check(True, variant)
                self.assertEqual((direct[0], direct[4][:3]), (200, ("settled", "tts_complete", 2900)))
                self.assertEqual((go[0], go[4][:3]), (502, ("unknown", new_reason, None)))

    def test_worker_death_after_dispatch_does_not_retry_or_debit(self):
        with self.lane(True, "body-pause") as (app, member, token, upstream, _):
            result = []
            thread = threading.Thread(target=lambda: result.append(self.get(app, token)), daemon=True)
            thread.start()
            self.assertTrue(upstream.arrived.wait(1))
            upstream.worker.kill()
            upstream.worker.wait(2)
            upstream.release.set()
            thread.join(2)
            self.assertFalse(thread.is_alive())
            self.assertEqual(result[0][0], 502)
            self.wait_slot(app, member)
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                             ("unknown", "go_worker_ipc_failure", None))
            self.assertEqual(len(upstream.arrivals), 1)

    def test_no_body_or_key_goes_to_old_worker_and_no_fallback(self):
        for marker in (True, False):
            with self.subTest(marker=marker):
                with self.lane(True, "normal", mark=marker, old=True) as (app, member, token, upstream, _):
                    status, _, _, body = self.get(app, token)
                    row, = app.ledger.summary(member)["recent"]
                    self.assertNotIn(fixtures.KEY.encode(), body)
                    if marker:
                        self.assertEqual((status, row["status"], row["settle_reason"], row["consumed"]),
                                         (502, "unknown", "go_worker_ipc_failure", None))
                        self.assertEqual(upstream.arrivals, [])
                    else:
                        self.assertEqual((status, row["status"], row["consumed"]), (200, "settled", 2900))
                        self.assertEqual(len(upstream.arrivals), 1)

    def test_member_auth_validation_and_budget_stop_before_any_dispatch(self):
        for budget, cause, code in ((10_000_000, "wrong-key", 401), (10_000_000, "invalid", 400),
                                    (10_000_000, "oversize", 413), (1, "quota", 429)):
            with self.subTest(cause=cause):
                with self.lane(True, "normal", budget=budget) as (app, member, token, upstream, _):
                    payload = ({"model": tts_adapter.MODEL, "voice": "test", "input": "nope"} if cause == "invalid"
                               else b"x" * (64 * 1024 + 1) if cause == "oversize" else None)
                    self.assertEqual(self.get(app, "bad" if cause == "wrong-key" else token, payload)[0], code)
                    self.assertEqual(upstream.arrivals, [])
                    self.assertEqual(app.ledger.summary(member)["recent"], [])

    def test_pre_dispatch_upstream_key_absent_or_invalid_releases(self):
        for variant in ("absent", "invalid"):
            with self.subTest(variant=variant):
                with self.lane(True, "normal") as (app, member, token, upstream, upkey):
                    if variant == "absent":
                        upkey.unlink()
                    else:
                        upkey.write_text("x#" * 16)
                    self.assertEqual(self.get(app, token)[0], 502)
                    row, = app.ledger.summary(member)["recent"]
                    self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                                     ("released", "upstream_key_missing" if variant == "absent" else "upstream_key_invalid", None))
                    self.assertEqual(upstream.arrivals, [])

    def test_large_char_hold_not_capped_and_slot_releases(self):
        with self.lane(True, "body-pause") as (app, member, token, upstream, _):
            results = []
            payload = dict(PAYLOAD, input="中" * 1000)
            running = threading.Thread(target=lambda: results.append(self.get(app, token, payload)), daemon=True)
            running.start()
            self.assertTrue(upstream.arrived.wait(1))
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["reserved"]), ("inflight", 580000))
            self.assertEqual(self.get(app, token)[0], 429)
            upstream.release.set()
            running.join(2)
            self.assertEqual(results[0][0], 200)
            self.wait_slot(app, member)
            self.assertEqual(len(upstream.arrivals), 1)
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["consumed"]), ("settled", 580000))

    def test_client_disconnect_before_upstream_completion_follows_python_rule(self):
        for through_go in (False, True):
            for complete in (False, True):
                with self.subTest(go=through_go, completed=complete):
                    scenario = "disconnect-early-success" if complete else "disconnect-early-incomplete"
                    with self.lane(through_go, scenario) as (app, member, token, upstream, _):
                        conn = self.send(app, token, reset=True)
                        self.assertTrue(upstream.arrived.wait(1))
                        conn.close()
                        upstream.release.set()
                        self.wait_slot(app, member)
                        row, = app.ledger.summary(member)["recent"]
                        expected = ("settled", "tts_complete", 2900) if complete else ("unknown", "tts_incomplete_audio", None)
                        self.assertEqual((row["status"], row["settle_reason"], row["consumed"]), expected)
                        self.assertEqual(len(upstream.arrivals), 1)

    def test_disconnect_on_output_write_preserves_already_settled_charge(self):
        for through_go in (False, True):
            with self.subTest(go=through_go):
                with self.lane(through_go, "normal") as (app, member, token, upstream, _):
                    observed = []
                    raw = gateway.Handler.raw

                    def attempted(handler, status, data, *a, **kw):
                        if handler.path == "/v1/audio/speech" and status == 200:
                            row, = app.ledger.summary(member)["recent"]
                            observed.append((row["status"], row["consumed"], hashlib.sha256(data).hexdigest()))
                            raise BrokenPipeError("fixture downstream write disconnect")
                        return raw(handler, status, data, *a, **kw)

                    with patch.object(gateway.Handler, "raw", attempted):
                        with self.assertRaises(http.client.RemoteDisconnected):
                            self.get(app, token)
                    self.wait_slot(app, member)
                    self.assertEqual(observed, [("settled", 2900, MP3_SHA256)])
                    row, = app.ledger.summary(member)["recent"]
                    self.assertEqual(row["settle_reason"], "tts_complete")
                    self.assertEqual(len(upstream.arrivals), 1)


class TTSNegotiationUnit(unittest.TestCase):
    def test_wrong_handshake_never_writes_key_or_prepared_tts_bytes(self):
        class WrongWorker:
            def __init__(self):
                stale = stepfun_worker._PROD_MESSAGES_NONSTREAM_HELLO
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

        worker = WrongWorker()
        prepared = tts_adapter.prepare(PAYLOAD)
        with patch.object(stepfun_worker, "_connect", return_value=worker):
            with self.assertRaisesRegex(stepfun_worker.GoWorkerFailure, "^go_worker_ipc_failure$"):
                with stepfun_worker.open_worker("/wrong", tts_adapter.MODEL, prepared.wire, 1,
                                                 credential=fixtures.KEY, operation="tts"):
                    self.fail("old worker would receive the TTS request")
        self.assertEqual(len(worker.writes), 1)
        self.assertEqual(worker.writes[0][0], stepfun_worker.HELLO)
        self.assertNotIn(fixtures.KEY.encode(), worker.writes[0])
        self.assertNotIn(prepared.wire, worker.writes[0])


if __name__ == "__main__":
    unittest.main()
