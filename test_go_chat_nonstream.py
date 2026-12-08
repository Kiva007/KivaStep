"""Phase 2A: real Python HTTP/ledger ↔ Go v3 operation ↔ local verified TLS."""
from contextlib import contextmanager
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

import gateway
import stepfun_adapter
import stepfun_worker
import test_go_chat_worker as fixtures


WORKER = fixtures.V3_WORKER or (fixtures.WORKER if fixtures.TCP_FIXTURE else None)
NS_BODY = {"id": "chatcmpl-nonstream-fixture", "model": "step-5",
           "choices": [{"message": {"role": "assistant", "content": "中文 fixture"}}],
           "usage": fixtures.USAGE["usage"]}
RAW = json.dumps(NS_BODY, ensure_ascii=False).encode()
NO_USAGE = json.dumps({**NS_BODY, "usage": None}, ensure_ascii=False).encode()


class LocalNonstream(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.arrivals.append((self.path, self.headers.get("Authorization"), body))
        try:
            variant = self.server.variant
            if variant == "slow-header":
                time.sleep(.10)
            if variant == "combined-deadline":
                time.sleep(.21)
            if variant == "header-timeout":
                self.server.release.wait(1.5)
            code = {"http-400": 400, "http-500": 500, "redirect": 307}.get(variant, 200)
            raw = {
                "normal": RAW, "bad-json": b'{"content":', "array": b'[]',
                "no-usage": NO_USAGE, "http-400": b'{"error":{"message":"fixture 400"}}',
                "http-500": b'{"error":{"message":"fixture 500"}}',
                "redirect": b'{"error":{"message":"fixture redirect"}}',
                "known-oversize": b'a' * ((1 << 20) + 1),
                "close-delimited-oversize": b'b' * ((1 << 20) + 1),
                "eof-partial-json": RAW[:43],
            }.get(variant, RAW)
            self.send_response(code)
            # Deliberately unusual: legacy _json does not check MIME.
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("X-Request-Id", "fixture-nonstream-transport")
            if variant == "redirect":
                self.send_header("Location", "/v1/chat/completions")
            if variant == "eof-chunk":
                self.send_header("Transfer-Encoding", "chunked")
            elif variant not in ("close-delimited-oversize", "eof-partial-json"):
                self.send_header("Content-Length", str(len(raw) + (25 if variant == "eof-framing" else 0)))
            self.end_headers()
            self.wfile.flush()
            if variant == "eof-chunk":
                self.wfile.write(("%x\r\n" % len(raw)).encode() + raw + b"\r\n")
                return  # missing terminal chunk/CRLF; never bill the JSON prefix
            if variant in ("slow-body", "body-timeout", "body-drip", "wait-body", "combined-deadline"):
                self.wfile.write(raw[:20])
                self.wfile.flush()
                self.server.started_body.set()
                if variant == "slow-body":
                    time.sleep(.10)
                elif variant == "combined-deadline":
                    time.sleep(.21)
                elif variant == "body-drip":
                    tail = raw[20:]
                    for i in range(0, len(tail), 30):
                        time.sleep(.08)
                        self.wfile.write(tail[i:i+30])
                        self.wfile.flush()
                    return
                else:
                    self.server.release.wait(1.5)
                self.wfile.write(raw[20:])
            else:
                self.wfile.write(raw)
        except OSError:
            pass


@unittest.skipUnless(WORKER, "build the offline v3 fixture; never use the production worker")
class ChatNonstreamParity(unittest.TestCase):
    setUpClass = classmethod(fixtures.GoWorkerParity.__dict__["setUpClass"].__func__)

    @contextmanager
    def fixture(self, through_go, variant, *, marker_on=True, old_worker=False, probes=False):
        with tempfile.TemporaryDirectory(prefix="ks-ns-") as root:
            path = Path(root)
            sock_path = str(path / "ns.sock")
            start_path = path / "fixture-ready"
            marker = path / "nonstream-enabled"
            if marker_on:
                marker.touch(mode=0o600)
            actual_marker = stepfun_worker._operator_enabled
            python_connect = stepfun_worker._connect
            saved_connect = socket.socket.connect
            encryption_file = path / "encryption.key"
            encryption_file.write_bytes(b"\x01" * 32)
            auth_file = path / "upstream.key"
            auth_file.write_text(fixtures.KEY)
            upstream = ThreadingHTTPServer(("127.0.0.1", 0), LocalNonstream)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(self.cert, self.key)
            upstream.socket = context.wrap_socket(upstream.socket, server_side=True)
            upstream.variant = variant
            upstream.arrivals = []
            upstream.release, upstream.started_body = threading.Event(), threading.Event()
            python_ctx = ssl.create_default_context(cafile=str(self.cert))
            authority = f"127.0.0.1:{upstream.server_port}"

            def local_connect(conn, address):
                if address != sock_path and (not isinstance(address, tuple) or address[0] != "127.0.0.1"):
                    raise AssertionError("external connection attempted by offline parity test")
                return saved_connect(conn, address)

            def worker_connect(socket_path):
                if not fixtures.TCP_FIXTURE:
                    return python_connect(socket_path)
                host, port = start_path.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("external worker requested")
                return socket.create_connection((host, int(port)), timeout=3)

            with (fixtures.running(upstream),
                  patch.object(socket.socket, "connect", local_connect),
                  patch.object(ssl, "_create_default_https_context", return_value=python_ctx),
                  patch.object(stepfun_adapter, "ROOT", f"https://{authority}/step_plan/v1/"),
                  patch.object(stepfun_worker, "_connect", worker_connect),
                  patch.object(stepfun_worker, "_PROD_NONSTREAM_HELLO", fixtures.FIXTURE_V3_HELLO),
                  patch.object(stepfun_worker, "_operator_enabled",
                               side_effect=lambda path: actual_marker(path, uid=os.geteuid())),
                  patch.object(gateway, "_probe_active", return_value=probes),
                  patch.object(gateway, "NONSTREAM_TIMEOUT", .35),
                  patch.object(gateway, "NONSTREAM_DEADLINE", .35)):
                child = None
                try:
                    if through_go:
                        entry = "TestWireFixtureV2WorkerProcess" if old_worker else "TestWireFixtureV3WorkerProcess"
                        env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=authority,
                                   KIVASTEP_WIRE_TEST_CA=str(self.cert),
                                   KIVASTEP_WIRE_TEST_READY=str(start_path),
                                   KIVASTEP_WIRE_TEST_UNIX="" if fixtures.TCP_FIXTURE else sock_path)
                        child = subprocess.Popen([WORKER, f"-test.run=^{entry}$"], env=env,
                                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        deadline = time.monotonic() + 3
                        while not start_path.exists():
                            if child.poll() is not None:
                                raise AssertionError("offline fixture did not bind: " +
                                                     child.stderr.read().decode(errors="replace"))
                            if time.monotonic() > deadline:
                                raise AssertionError("offline fixture bind timed out")
                            time.sleep(.01)
                    with fixtures.running(gateway.App(0, str(path / "state.sqlite"), "fixture-admin",
                                                      auth_file, key_encryption_file=encryption_file)) as app:
                        member, token = app.ledger.create("isolated nonstream", 1_000_000, concurrency_limit=1)
                        if through_go:
                            app._go_worker_nonstream_candidate = stepfun_worker.GoNonstreamCanary(
                                member, sock_path, str(marker))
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

    def request(self, app, token, model="step-5"):
        body = {"model": model, "max_completion_tokens": 23,
                "messages": [{"role": "user", "content": "synthetic only"}]}
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=4)
        try:
            conn.request("POST", "/v1/chat/completions", json.dumps(body),
                         {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            resp = conn.getresponse()
            return resp.status, resp.read()
        finally:
            conn.close()

    def check(self, through_go, variant):
        with self.fixture(through_go, variant) as (app, member, token, upstream, _):
            status, body = self.request(app, token)
            self.assertEqual(len(upstream.arrivals), 1)
            path, auth, actual_body = upstream.arrivals[0]
            self.assertEqual((path, auth), (fixtures.ORIGIN_PATH, "Bearer " + fixtures.KEY))
            self.assertNotIn("max_completion_tokens", actual_body)
            self.assertNotIn("stream_options", actual_body)
            self.assertEqual(actual_body["max_tokens"], 23)
            row, = app.ledger.summary(member)["recent"]
            if row["status"] == "released":
                self.assertIsNone(row["timing_json"])  # existing release_once behavior
            else:
                timings = json.loads(row["timing_json"])
                self.assertEqual(timings.get("chat_transport"), "go_stepplan_nonstream_v3" if through_go else None)
                self.assertIsNone(timings["first_event_ms"])
                if variant == "header-timeout":
                    self.assertIsNone(timings["headers_ms"])
                else:
                    self.assertIsNotNone(timings["headers_ms"])
            return status, body, (row["status"], row["settle_reason"], row["consumed"])

    def test_paired_http_tls_and_python_ledger(self):
        for variant, status, settling in (
            ("normal", 200, ("settled", "complete_usage", 394)),
            ("slow-header", 200, ("settled", "complete_usage", 394)),
            ("slow-body", 200, ("settled", "complete_usage", 394)),
            ("header-timeout", 502, ("unknown", "upstream_timeout", None)),
            ("body-timeout", 502, ("unknown", "upstream_timeout", None)),
            ("body-drip", 502, ("unknown", "upstream_timeout", None)),
            ("combined-deadline", 502, ("unknown", "upstream_timeout", None)),
            ("bad-json", 502, ("unknown", "upstream_bad_response", None)),
            ("array", 502, ("unknown", "upstream_bad_response", None)),
            ("no-usage", 200, ("unknown", "complete_no_usage", None)),
            ("known-oversize", 502, ("unknown", "upstream_bad_response", None)),
            ("close-delimited-oversize", 502, ("unknown", "upstream_bad_response", None)),
            ("eof-partial-json", 502, ("unknown", "upstream_bad_response", None)),
            ("eof-chunk", 502, ("unknown", "upstream_bad_response", None)),
            ("http-400", 400, ("released", "upstream_http_400", None)),
            ("http-500", 500, ("released", "upstream_http_500", None)),
            ("redirect", 502, ("released", "upstream_http_307", None)),
        ):
            with self.subTest(variant=variant):
                a, b = self.check(False, variant), self.check(True, variant)
                self.assertEqual((a[0], a[2]), (status, settling))
                self.assertEqual((b[0], b[2]), (status, settling))
                self.assertEqual(a[1], b[1])

    def test_declared_content_length_mismatch_is_not_billable(self):
        # Legacy http.client.read(amt) accepts bytes despite framing mismatch.
        # The opt-in Go pathway deliberately refuses to book a partial HTTP entity.
        seen = []
        existing_observer = stepfun_adapter.Observation.event

        def record_event(observer, value, **kwargs):
            seen.append(value)
            return existing_observer(observer, value, **kwargs)

        with patch.object(stepfun_adapter.Observation, "event", record_event):
            legacy = self.check(False, "eof-framing")
            self.assertEqual(seen, [NS_BODY])
            seen.clear()
            new = self.check(True, "eof-framing")
            self.assertEqual(seen, [], "Go must not deliver a partial HTTP entity to Python's observer")
        self.assertEqual((legacy[0], legacy[2]), (200, ("settled", "complete_usage", 394)))
        self.assertEqual((new[0], new[2]), (502, ("unknown", "upstream_bad_response", None)))

    def test_previous_v2_worker_refuses_v3_before_dispatch(self):
        with self.fixture(True, "normal", old_worker=True) as (app, member, token, upstream, _):
            status, body = self.request(app, token)
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((status, row["status"], row["settle_reason"]),
                             (502, "unknown", "go_worker_ipc_failure"))
            self.assertNotIn(fixtures.KEY.encode(), body)
            self.assertEqual(upstream.arrivals, [])

    def test_separate_marker_off_uses_direct_python(self):
        with self.fixture(True, "normal", marker_on=False, old_worker=True) as (app, member, token, upstream, _):
            status, _ = self.request(app, token)
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((status, row["status"], row["consumed"]), (200, "settled", 394))
            self.assertNotIn("chat_transport", json.loads(row["timing_json"]))
            self.assertEqual(len(upstream.arrivals), 1)

    def test_python_settles_before_public_headers_and_releases_slots(self):
        with self.fixture(True, "wait-body") as (app, member, token, upstream, _):
            sent = threading.Event()
            finished = []
            original_begin = gateway.Handler.begin

            def observed_begin(handler, code, *a, **kw):
                if code == 200 and handler.path == "/v1/chat/completions":
                    row = next(row for row in app.ledger.summary(member)["recent"] if row["id"] == kw["rid"])
                    self.assertEqual((row["status"], row["consumed"]), ("settled", 394))
                    sent.set()
                return original_begin(handler, code, *a, **kw)

            def wait_slots():
                deadline = time.monotonic() + .7
                while time.monotonic() < deadline and (app._go_worker_selected_active or app.limiter.counts_for(member)):
                    time.sleep(.005)
                self.assertEqual(app._go_worker_selected_active, 0)
                self.assertEqual(app.limiter.counts_for(member), 0)

            with patch.object(gateway.Handler, "begin", observed_begin):
                thread = threading.Thread(target=lambda: finished.append(self.request(app, token)), daemon=True)
                thread.start()
                self.assertTrue(upstream.started_body.wait(2))
                self.assertFalse(sent.is_set())
                self.assertEqual(app._go_worker_selected_active, 1)
                row, = app.ledger.summary(member)["recent"]
                self.assertEqual(row["status"], "inflight")
                self.assertEqual(self.request(app, token)[0], 429)
                self.assertEqual(len(upstream.arrivals), 1)
                upstream.release.set()
                thread.join(2)
                self.assertFalse(thread.is_alive())
                self.assertTrue(sent.is_set())
                self.assertEqual(finished[0][0], 200)
                wait_slots()
                upstream.variant = "header-timeout"
                upstream.release.clear()
                self.assertEqual(self.request(app, token)[0], 502)
                wait_slots()
                upstream.variant = "normal"
                self.assertEqual(self.request(app, token)[0], 200)
                wait_slots()
                self.assertEqual(len(upstream.arrivals), 3)
                self.assertEqual(len(app.ledger.summary(member)["recent"]), 3)

    def test_rotated_key_remains_bound_to_each_nonstream_request(self):
        with self.fixture(True, "normal", probes=True) as (app, member, token, upstream, auth_file):
            probe_keys = []

            def quota(key):
                probe_keys.append(key)
                seq = len(probe_keys)
                if seq == 1:
                    auth_file.write_text(fixtures.ROTATED_KEY)
                return {"state": "known", "observed_at_ms": seq,
                        "buckets": [{"type": "subscription", "total": "10000", "remaining": str(10000 - seq),
                                     "expires_at_ms": None, "resets_at_ms": None}]}

            with patch.object(gateway, "_probe_quota_snapshot", side_effect=quota):
                self.assertEqual(self.request(app, token)[0], 200)
                self.assertEqual(self.request(app, token)[0], 200)
            self.assertEqual(probe_keys, [fixtures.KEY, fixtures.KEY, fixtures.ROTATED_KEY, fixtures.ROTATED_KEY])
            self.assertEqual([old[1] for old in upstream.arrivals],
                             ["Bearer " + fixtures.KEY, "Bearer " + fixtures.ROTATED_KEY])
            self.assertEqual([r["consumed"] for r in app.ledger.summary(member)["recent"]], [394, 394])


if __name__ == "__main__":
    unittest.main()
