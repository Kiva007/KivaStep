"""Phase 3C: production-shaped HTTP/accounting with an offline v8 TLS origin."""
import base64
from contextlib import ExitStack, contextmanager
import hashlib
import http.client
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

import audio_chat
import gateway
import stepfun_adapter
import stepfun_worker
import test_go_chat_worker as fixtures

WORKER = os.getenv("KIVASTEP_TEST_GO_AUDIO_CHAT_FIXTURE") or (fixtures.WORKER if fixtures.TCP_FIXTURE else None)
MODEL = audio_chat.MODEL
CACHE_MISSING = {"prompt_tokens": 143, "completion_tokens": 7, "total_tokens": 150}
# MPEG1 Layer III, 128kbps at 48kHz: exact 384-byte frame, 24ms each.
FRAME = bytes.fromhex("fffb9400") + bytes(380)


def audio_payload(frames=292, *, contents=None, **changes):
    sample = base64.b64encode(FRAME * frames).decode()
    part = {"type": "input_audio", "input_audio": {"data": sample, "format": "mp3"}}
    return {"model": MODEL, "messages": [{"role": "user", "content": [
        {"type": "text", "text": "纯合成 fixture 🧪"},
        part if contents is None else contents,
    ]}], "max_completion_tokens": 64, "modalities": ["text"], **changes}


def response_body(variant):
    usage = {**CACHE_MISSING, "prompt_tokens_details": {"cached_tokens": 0}}
    if variant == "cached":
        usage["prompt_tokens_details"]["cached_tokens"] = 16
    elif variant == "cache-missing":
        usage = CACHE_MISSING
    elif variant == "zero-input-cache-missing":
        usage = {"prompt_tokens": 0, "completion_tokens": 7, "total_tokens": 7}
    elif variant == "conflicting-cache":
        usage["cached_tokens"] = 1
    elif variant == "bad-total":
        usage["total_tokens"] = 149
    elif variant == "no-usage":
        usage = None
    value = {"id": "chatcmpl-audio-chat-fixture", "model": MODEL,
             "choices": [{"message": {"role": "assistant", "content": "合成结果"},
                          "finish_reason": None}], "usage": usage}
    return json.dumps(value, ensure_ascii=False).encode()


class LocalAudioChat(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.server.arrivals.append((self.path, self.headers.get("Authorization"),
                                     self.headers.get("Accept"), len(body), hashlib.sha256(body).hexdigest()))
        variant = self.server.variant
        try:
            if variant == "slow-header":
                time.sleep(.09)
            elif variant == "header-timeout":
                self.server.resume.wait(1.3)
            status = {"http-402": 402, "http-429": 429, "http-500": 500, "redirect": 307}.get(variant, 200)
            full = response_body(variant)
            raw = {"array": b"[]", "bad-json": b'{"bad"',
                   "truncated-json": full[:-19], "twice": full + full,
                   "too-large": b" " * (1 << 20) + full}.get(variant, full)
            if status != 200:
                raw = b'{"error":{"message":"fixture upstream error"}}'
            self.send_response(status)
            self.send_header("Content-Type", "application/octet-stream")  # Python legacy ignores MIME.
            self.send_header("X-Request-Id", "fixture-audio-chat-transport")
            self.send_header("Content-Length", str(len(raw) + (19 if variant == "short-framing" else 0)))
            if variant == "redirect":
                self.send_header("Location", "/v1/chat/completions")
            self.end_headers()
            if variant in ("slow-body", "timeout-body", "wait-body"):
                self.wfile.write(raw[:25])
                self.wfile.flush()
                self.server.sent.set()
                if variant == "slow-body":
                    time.sleep(.09)
                else:
                    self.server.resume.wait(1.3)
                raw = raw[25:]
            self.wfile.write(raw)
        except OSError:
            pass


@unittest.skipUnless(WORKER, "build the test-only v8 audio chat worker")
class AudioChatParity(unittest.TestCase):
    setUpClass = classmethod(fixtures.GoWorkerParity.__dict__["setUpClass"].__func__)

    @contextmanager
    def lane(self, bridge_on, variant, *, marker_on=True, mode="v8", budget=1_000_000, key=fixtures.KEY):
        with tempfile.TemporaryDirectory(prefix="ks-audiochat-") as tmp:
            path = Path(tmp)
            marker, ready, keyfile, encryption = (path / n for n in ("enable", "ready", "key", "enc"))
            sock = str(path / "worker.sock")
            keyfile.write_text(key)
            encryption.write_bytes(b"\x01" * 32)
            if marker_on:
                marker.touch(mode=0o600)
            origin = ThreadingHTTPServer(("127.0.0.1", 0), LocalAudioChat)
            origin.variant, origin.arrivals = variant, []
            origin.resume, origin.sent = threading.Event(), threading.Event()
            tls_srv = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls_srv.load_cert_chain(self.cert, self.key)
            origin.socket = tls_srv.wrap_socket(origin.socket, server_side=True)
            authority = f"127.0.0.1:{origin.server_port}"
            tls_cli = ssl.create_default_context(cafile=str(self.cert))
            real_connect, real_peer, real_marker = socket.socket.connect, stepfun_worker._connect, stepfun_worker._operator_enabled
            child = None

            def guarded_connect(conn, addr):
                if addr != sock and (not isinstance(addr, tuple) or addr[0] != "127.0.0.1"):
                    raise AssertionError("offline Audio Chat test attempted external connection")
                return real_connect(conn, addr)

            def local_worker(socket_path):
                if not fixtures.TCP_FIXTURE:
                    return real_peer(socket_path)
                host, port = ready.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("offline Audio Chat test attempted external worker")
                return socket.create_connection((host, int(port)), timeout=3)

            with ExitStack() as scope:
                scope.enter_context(fixtures.running(origin))
                scope.enter_context(patch.object(socket.socket, "connect", guarded_connect))
                scope.enter_context(patch.object(ssl, "_create_default_https_context", return_value=tls_cli))
                scope.enter_context(patch.object(stepfun_adapter, "ROOT", f"https://{authority}/step_plan/v1/"))
                scope.enter_context(patch.object(stepfun_worker, "_connect", local_worker))
                scope.enter_context(patch.object(stepfun_worker, "_operator_enabled",
                                                  side_effect=lambda p: real_marker(p, uid=os.geteuid())))
                scope.enter_context(patch.object(gateway, "NONSTREAM_TIMEOUT", .35))
                scope.enter_context(patch.object(gateway, "NONSTREAM_DEADLINE", .35))
                scope.enter_context(patch.object(gateway, "_probe_active", return_value=False))
                try:
                    if bridge_on and mode != "missing":
                        entry = "TestWireFixtureAudioChatWorkerProcess" if mode == "v8" else "TestWireFixtureV3WorkerProcess"
                        env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=authority,
                                   KIVASTEP_WIRE_TEST_CA=str(self.cert), KIVASTEP_WIRE_TEST_READY=str(ready),
                                   KIVASTEP_WIRE_TEST_UNIX="" if fixtures.TCP_FIXTURE else sock)
                        child = subprocess.Popen([WORKER, f"-test.run=^{entry}$"], env=env,
                                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        end = time.monotonic() + 3
                        while not ready.exists():
                            if child.poll() is not None:
                                raise AssertionError(child.stderr.read().decode(errors="replace"))
                            if time.monotonic() >= end:
                                raise AssertionError("fixture bind timed out")
                            time.sleep(.008)
                    # Ensure the absent worker behaves as a closed/unavailable socket, including in TCP fixture.
                    if mode == "missing":
                        scope.enter_context(patch.object(stepfun_worker, "_connect",
                                                          side_effect=FileNotFoundError("fixture missing")))
                    with fixtures.running(gateway.App(0, str(path / "state"), "fixture-admin",
                                                          keyfile, key_encryption_file=encryption)) as app:
                        mid, token = app.ledger.create("audio gray fixture", budget, concurrency_limit=1)
                        wrong, wrong_token = app.ledger.create("audio other fixture", budget)
                        scope.enter_context(patch.object(gateway, "AUDIO_CHAT_MEMBER_IDS", frozenset({mid})))
                        if bridge_on:
                            app._go_worker_audio_chat_candidate = stepfun_worker.GoAudioChatCandidate(mid, sock, str(marker))
                        yield app, (mid, token), (wrong, wrong_token), origin, keyfile
                finally:
                    origin.resume.set()
                    if child is not None:
                        child.terminate()
                        try:
                            child.wait(3)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait(3)
                        child.stderr.close()

    def request(self, app, token, payload=None):
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=4)
        try:
            conn.request("POST", "/v1/chat/completions", json.dumps(audio_payload() if payload is None else payload),
                         {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            res = conn.getresponse()
            return res.status, res.read()
        finally:
            conn.close()

    def check(self, bridge_on, variant, payload=None):
        if payload is None:
            payload = audio_payload()
        with self.lane(bridge_on, variant) as (app, (mid, token), _, origin, _):
            req, bound, _ = gateway.validated(json.dumps(payload).encode())
            body = json.dumps(req, allow_nan=False, separators=(",", ":")).encode()
            status, result = self.request(app, token, payload)
            self.assertEqual(origin.arrivals, [(fixtures.ORIGIN_PATH, "Bearer " + fixtures.KEY,
                               "application/json, text/event-stream", len(body), hashlib.sha256(body).hexdigest())])
            row, = app.ledger.summary(mid)["recent"]
            self.assertEqual(row["reserved"], bound)
            if row["status"] != "released":
                timing = json.loads(row["timing_json"])
                self.assertEqual(timing.get("chat_transport"), "go_stepplan_audio_chat_v8" if bridge_on else None)
                self.assertIsNone(timing["first_event_ms"])
            return status, result, (row["status"], row["settle_reason"], row["consumed"]), row["upstream_request_id"]

    def test_paired_complete_usage_pricing_and_preserved_wire(self):
        for variant, state, reason, debit in (
            ("normal", "settled", "complete_usage", 2083),
            ("cached", "settled", "complete_usage", 1923),
            ("cache-missing", "unknown", "complete_no_usage", None),
            ("zero-input-cache-missing", "settled", "complete_usage", 224),
            ("conflicting-cache", "unknown", "usage_conflict", None),
            ("bad-total", "unknown", "usage_conflict", None),
            ("no-usage", "unknown", "complete_no_usage", None),
        ):
            with self.subTest(variant=variant):
                old, go = self.check(False, variant), self.check(True, variant)
                self.assertEqual(old, go)
                self.assertEqual((go[0], go[2]), (200, (state, reason, debit)))
                self.assertEqual(go[3], "chatcmpl-audio-chat-fixture")
                self.assertIsNone(json.loads(go[1])["choices"][0]["finish_reason"])

    def test_paired_status_deadlines_and_plain_parse_rejection(self):
        for variant, http, state, reason, debit in (
            ("slow-header", 200, "settled", "complete_usage", 2083),
            ("slow-body", 200, "settled", "complete_usage", 2083),
            ("header-timeout", 502, "unknown", "upstream_timeout", None),
            ("timeout-body", 502, "unknown", "upstream_timeout", None),
            ("http-402", 402, "released", "upstream_http_402", None),
            ("http-429", 429, "released", "upstream_http_429", None),
            ("http-500", 500, "released", "upstream_http_500", None),
            ("redirect", 502, "released", "upstream_http_307", None),
            ("truncated-json", 502, "unknown", "upstream_bad_response", None),
            ("bad-json", 502, "unknown", "upstream_bad_response", None),
            ("array", 502, "unknown", "upstream_bad_response", None),
            ("too-large", 502, "unknown", "upstream_bad_response", None),
            ("twice", 502, "unknown", "upstream_bad_response", None),
        ):
            with self.subTest(variant=variant):
                old, go = self.check(False, variant), self.check(True, variant)
                self.assertEqual(old, go)
                self.assertEqual((go[0], go[2]), (http, (state, reason, debit)))

    def test_duplicate_complete_object_cannot_cause_two_settlements_and_short_framing(self):
        seen = []
        original = stepfun_adapter.Observation.event

        def observe(instance, value, **kw):
            seen.append(value)
            return original(instance, value, **kw)

        with patch.object(stepfun_adapter.Observation, "event", observe):
            self.assertEqual(self.check(True, "twice")[2], ("unknown", "upstream_bad_response", None))
            self.assertEqual(seen, [])
            self.assertEqual(self.check(True, "normal")[2], ("settled", "complete_usage", 2083))
            self.assertEqual(len(seen), 1)
            seen.clear()
            self.assertEqual(self.check(False, "short-framing")[0], 200)
            self.assertEqual(len(seen), 1)
            seen.clear()
            self.assertEqual(self.check(True, "short-framing")[2], ("unknown", "upstream_bad_response", None))
            self.assertEqual(seen, [])

    def test_gray_auth_scope_limits_and_budget_rejected_before_dispatch(self):
        problems = [
            (audio_payload(stream=True), "audio_stream_unsupported"),
            (audio_payload(modalities=["audio"]), "audio_output_unsupported"),
            (audio_payload(audio={}), "audio_output_unsupported"),
            ({k: v for k, v in audio_payload().items() if k != "max_completion_tokens"}, "audio_output_limit_required"),
            (audio_payload(max_completion_tokens=0), "invalid_output_limit"),
            (audio_payload(max_tokens=4), "conflicting_output_limits"),
            (audio_payload(frames=2501), "audio_too_long"),
            (audio_payload(contents={"type":"input_audio", "input_audio":{"format":"wav","data":"aGVsbG8="}}), "audio_format_unsupported"),
            (audio_payload(contents={"type":"input_audio", "input_audio":{"format":"mp3","data":"%%%%"}}), "invalid_audio"),
            (audio_payload(contents={"type":"input_audio", "input_audio":{"format":"mp3","data":"aGVsbG8="}}), "invalid_audio"),
            (audio_payload(contents={"type":"input_audio", "input_audio":{"format":"mp3","data":"A"*4_000_001}}), "audio_too_large"),
        ]
        with self.lane(True, "normal") as (app, (mid, token), (wrong, wrong_token), origin, _):
            self.assertEqual(self.request(app, "not a fixture member key")[0], 401)
            rc, raw = self.request(app, wrong_token)
            self.assertEqual(rc, 403)
            self.assertIn(b"audio_member_not_enabled", raw)
            for payload, code in problems:
                with self.subTest(code=code):
                    status, body = self.request(app, token, payload)
                    self.assertEqual(status, 400)
                    self.assertIn(code.encode(), body)
            self.assertEqual(origin.arrivals, [])
            self.assertEqual(app.ledger.summary(mid)["recent"], [])
            self.assertEqual(app.ledger.summary(wrong)["recent"], [])
        with self.lane(True, "normal", budget=1) as (app, (mid, token), _, origin, _):
            self.assertEqual(self.request(app, token)[0], 429)
            self.assertEqual(origin.arrivals, [])
            self.assertEqual(app.ledger.summary(mid)["recent"], [])

    def test_duration_limit_and_explicit_null_existing_behavior(self):
        for req in (audio_payload(frames=2500), audio_payload(max_completion_tokens=None)):
            with self.subTest(frames=len(req["messages"][0]["content"][1]["input_audio"]["data"])):
                a, b = self.check(False, "normal", req), self.check(True, "normal", req)
                self.assertEqual(a, b)
                self.assertEqual(b[0], 200)
        defaulted, _, _ = gateway.validated(json.dumps(audio_payload(max_completion_tokens=None)).encode())
        self.assertNotIn("max_tokens", defaulted)

    def test_fixture_gate_wrong_version_no_secret_nonfixture_not_connected(self):
        with self.lane(True, "normal", marker_on=False, mode="v3") as (app, (mid, token), _, origin, _):
            self.assertEqual(self.request(app, token)[0], 200)
            self.assertEqual(len(origin.arrivals), 1)
            row, = app.ledger.summary(mid)["recent"]
            self.assertNotIn("chat_transport", json.loads(row["timing_json"]))
        with self.lane(True, "normal", mode="v3") as (app, (mid, token), _, origin, _):
            with patch.object(stepfun_worker, "_socket_send", wraps=stepfun_worker._socket_send) as wire:
                status, body = self.request(app, token)
                self.assertEqual([call.args[1] for call in wire.call_args_list], [stepfun_worker.HELLO])
                self.assertNotIn(fixtures.KEY.encode(), wire.call_args.args[2])
            self.assertEqual(status, 502)
            self.assertNotIn(fixtures.KEY.encode(), body)
            self.assertEqual(origin.arrivals, [])
            row, = app.ledger.summary(mid)["recent"]
            self.assertEqual(row["settle_reason"], "go_worker_ipc_failure")
        for mode, key in (("missing", fixtures.KEY), ("v8", "not-the-allowed-fixture-credential")):
            with self.lane(True, "normal", mode=mode, key=key) as (app, (mid, token), _, origin, _):
                with patch.object(stepfun_worker, "_connect", wraps=stepfun_worker._connect) as connect:
                    self.assertEqual(self.request(app, token)[0], 502)
                    self.assertEqual(connect.call_count, 1 if mode == "missing" else 0)
                row, = app.ledger.summary(mid)["recent"]
                self.assertEqual((row["status"], row["settle_reason"]), ("unknown", "go_worker_ipc_failure"))
                self.assertEqual(origin.arrivals, [])

    def test_key_rotation_uses_same_request_key_for_probe_and_origin(self):
        with self.lane(True, "normal") as (app, (mid, token), _, origin, keyfile):
            probe_keys = []

            def quota(key):
                probe_keys.append(key)
                n = len(probe_keys)
                if n == 1:
                    keyfile.write_text(fixtures.ROTATED_KEY)
                return {"state": "known", "observed_at_ms": n, "buckets": [
                    {"type": "subscription", "total": "100000", "remaining": str(100000 - n * 2083),
                     "expires_at_ms": None, "resets_at_ms": None}]}
            with (patch.object(gateway, "_probe_active", return_value=True),
                  patch.object(gateway, "_probe_quota_snapshot", side_effect=quota)):
                self.assertEqual(self.request(app, token)[0], 200)
                self.assertEqual(self.request(app, token)[0], 200)
            self.assertEqual(probe_keys, [fixtures.KEY, fixtures.KEY, fixtures.ROTATED_KEY, fixtures.ROTATED_KEY])
            self.assertEqual([row[1] for row in origin.arrivals],
                             ["Bearer " + fixtures.KEY, "Bearer " + fixtures.ROTATED_KEY])
            rows = app.ledger.summary(mid)["recent"]
            self.assertEqual(len({r["id"] for r in rows}), 2)
            self.assertEqual([r["consumed"] for r in rows], [2083, 2083])

    def test_one_reservation_before_output_disconnect_does_not_undo(self):
        with self.lane(True, "wait-body") as (app, (mid, token), _, origin, _):
            original_raw = gateway.Handler.raw
            results = []

            def simulate_disconnect(handler, code, data, *args, **kwargs):
                if code == 200 and handler.path == "/v1/chat/completions":
                    row, = app.ledger.summary(mid)["recent"]
                    self.assertEqual((row["status"], row["consumed"]), ("settled", 2083))
                    raise BrokenPipeError()
                return original_raw(handler, code, data, *args, **kwargs)

            def send():
                try:
                    self.request(app, token)
                except http.client.RemoteDisconnected:
                    results.append("disconnected")

            with patch.object(gateway.Handler, "raw", simulate_disconnect):
                thread = threading.Thread(target=send, daemon=True)
                thread.start()
                self.assertTrue(origin.sent.wait(2))
                row, = app.ledger.summary(mid)["recent"]
                self.assertEqual(row["status"], "inflight")
                self.assertEqual(self.request(app, token)[0], 429)
                self.assertEqual(len(origin.arrivals), 1)
                origin.resume.set()
                thread.join(2)
                self.assertFalse(thread.is_alive())
            until = time.monotonic() + .75
            while (app.limiter.counts_for(mid) or app._go_worker_selected_active) and time.monotonic() < until:
                time.sleep(.005)
            self.assertEqual((app.limiter.counts_for(mid), app._go_worker_selected_active), (0, 0))
            self.assertEqual(results, ["disconnected"])
            row, = app.ledger.summary(mid)["recent"]
            self.assertEqual((row["status"], row["consumed"]), ("settled", 2083))
            self.assertEqual(len(origin.arrivals), 1)
