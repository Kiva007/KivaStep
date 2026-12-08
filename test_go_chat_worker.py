"""Zero-paid Python→Unix→Go→HTTPS contract test.

Build the worker, then set KIVASTEP_TEST_GO_WORKER to the binary's absolute
path. Without this opt-in, the Python-only default test suite skips this file.
"""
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

WORKER = os.getenv("KIVASTEP_TEST_GO_WORKER")
TCP_FIXTURE = os.getenv("KIVASTEP_TEST_GO_IPC") == "tcp-fixture"
KEY = "synthetic-provider-fixture-not-a-secret"
AUTH_FOR_WORKER = "kiva-mock-upstream-token"
ORIGIN_PATH = "/step_plan/v1/chat/completions"
TEXT = {"id": "chatcmpl-fixture", "model": "step-5", "choices": [{"delta": {"content": "fixture"}}]}
USAGE = {"id": "chatcmpl-fixture", "model": "step-5", "choices": [], "usage": {
    "prompt_tokens": 69, "completion_tokens": 5, "total_tokens": 74,
    "prompt_tokens_details": {"cached_tokens": 30},
}}
ZERO = {"id": "chatcmpl-fixture", "model": "step-5", "choices": [], "usage": {
    "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cached_tokens": 0,
}}


def encoded(value):
    return value if isinstance(value, bytes) else json.dumps(value, separators=(",", ":")).encode()


def packed(value):
    return b"data: " + encoded(value) + b"\n\n"


class LocalTLS(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        self.server.arrivals.append((self.path, self.headers.get("Authorization"),
                                     json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
        self.server.started.set()
        try:
            scenario = self.server.scenario
            if scenario == "slow-head":
                self.server.resume.wait(1.2)
            if scenario in ("http-500", "redirect"):
                self.send_response(500 if scenario == "http-500" else 307)
                self.send_header("Location", "/v1/chat/completions")
                self.end_headers()
                self.wfile.write(b'{"error":{"message":"fixture"}}')
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("X-Request-Id", "fixture-transport-id")
            self.end_headers()
            if scenario == "slow-frame":
                self.wfile.write(b": comment\n\n" + packed(TEXT)[:-1])
                self.wfile.flush()
                self.server.resume.wait(1.2)
                return
            if scenario in ("worker-death", "cancel", "idle"):
                self.wfile.write(packed(USAGE))
                self.wfile.flush()
                self.server.pause_reached.set()
                self.server.resume.wait(1.2)
                if scenario == "cancel":
                    self.wfile.write(packed(TEXT) * 3000)
                return
            self.wfile.write(packed(TEXT))
            self.wfile.write(packed(USAGE))
            if scenario == "zero-recovers":
                self.wfile.write(packed(ZERO))
                self.wfile.write(packed(USAGE))
            elif scenario == "bad-json":
                self.wfile.write(packed(b"{"))
                return
            elif scenario == "eof":
                return
            self.wfile.write(packed(b"[DONE]"))
        except OSError:
            pass


@contextmanager
def running(server):
    t = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
    t.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        t.join(3)


@unittest.skipUnless(WORKER, "build worker and set KIVASTEP_TEST_GO_WORKER for local TLS parity")
class GoWorkerParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(prefix="ks-cert-")
        cls.addClassCleanup(tmp.cleanup)
        cls.cert, cls.key = Path(tmp.name) / "cert.pem", Path(tmp.name) / "key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", str(cls.key), "-out", str(cls.cert), "-days", "1",
                        "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"],
                       check=True, capture_output=True)

    @contextmanager
    def phase(self, use_worker, scenario, *, fixture_budget=1_000_000):
        with tempfile.TemporaryDirectory(prefix="ks-wire-") as root:
            path = Path(root)
            worker_sock = str(path / "go.sock")
            ready_file = path / "fixture-listen.txt"

            def fixture_connect(_):
                host, port = ready_file.read_text().split(":")
                if host != "127.0.0.1":
                    raise AssertionError("non-loopback fixture IPC")
                conn = socket.socket()
                conn.settimeout(3)
                try:
                    conn.connect((host, int(port)))
                    return conn
                except BaseException:
                    conn.close()
                    raise
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(self.cert, self.key)
            upstream = ThreadingHTTPServer(("127.0.0.1", 0), LocalTLS)
            upstream.socket = context.wrap_socket(upstream.socket, server_side=True)
            upstream.arrivals = []
            upstream.scenario = scenario
            upstream.started, upstream.resume, upstream.pause_reached = (threading.Event() for _ in range(3))
            upstream_authority = f"127.0.0.1:{upstream.server_port}"
            upstream_root = f"https://{upstream_authority}/step_plan/v1/"
            saved_connect = socket.socket.connect

            def guarded_connect(conn, address):
                if address != worker_sock and (not isinstance(address, tuple) or address[0] != "127.0.0.1"):
                    raise AssertionError("non-loopback connection during offline Go test")
                return saved_connect(conn, address)

            python_ctx = ssl.create_default_context(cafile=str(self.cert))
            encryption_file = path / "encryption.key"
            encryption_file.write_bytes(b"\x01" * 32)
            auth_file = path / "upstream.key"
            auth_file.write_text(KEY)
            with (running(upstream),
                  patch.object(socket.socket, "connect", guarded_connect),
                  patch.object(ssl, "_create_default_https_context", return_value=python_ctx),
                  patch.object(stepfun_adapter, "ROOT", upstream_root),
                  patch.object(stepfun_worker, "_connect",
                               fixture_connect if TCP_FIXTURE else stepfun_worker._connect),
                  patch.object(gateway, "_probe_active", return_value=False),
                  patch.object(gateway, "FIRST_EVENT_TIMEOUT", 0.30),
                  patch.object(gateway, "UPSTREAM_TIMEOUT", 0.20)):
                worker = None
                try:
                    if use_worker:
                        if TCP_FIXTURE:
                            argv = [WORKER, "-test.run=^TestWireFixtureWorkerProcess$"]
                            env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=upstream_authority,
                                       KIVASTEP_WIRE_TEST_CA=str(self.cert),
                                       KIVASTEP_WIRE_TEST_READY=str(ready_file))
                            bound_path = ready_file
                        else:
                            argv = [WORKER, "-socket", worker_sock, "-mock", upstream_authority,
                                    "-mock-ca", str(self.cert), "-first-event", "300ms",
                                    "-read-idle", "200ms", "-connect", "200ms"]
                            env, bound_path = None, Path(worker_sock)
                        worker = subprocess.Popen(argv, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                        deadline = time.monotonic() + 3
                        while not bound_path.exists():
                            if worker.poll() is not None:
                                raise AssertionError("isolated worker did not bind: " +
                                                     worker.stderr.read().decode(errors="replace").strip())
                            if time.monotonic() > deadline:
                                raise AssertionError("isolated worker bind timed out")
                            time.sleep(.015)
                    with running(gateway.App(0, str(path / "ledger.sqlite"), "fixture-admin",
                                             auth_file, output_limits={"step-5": 64000},
                                             key_encryption_file=encryption_file)) as app:
                        member, token = app.ledger.create("fixture", fixture_budget)
                        if use_worker:
                            app.go_worker_demo = (worker_sock, member)
                        yield app, member, token, upstream, worker
                finally:
                    upstream.resume.set()
                    if worker is not None:
                        worker.terminate()
                        try:
                            worker.wait(3)
                        except subprocess.TimeoutExpired:
                            worker.kill()
                            worker.wait(3)
                        if worker.stderr:
                            worker.stderr.close()

    def post(self, app, token, *, include_usage=False, model="step-5", reset_on_close=False):
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=4)
        if reset_on_close:
            conn.connect()
            conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        body = {"model": model, "stream": True, "max_completion_tokens": 32,
                "messages": [{"role": "user", "content": "synthetic"}],
                "stream_options": {"include_usage": include_usage}}
        conn.request("POST", "/v1/chat/completions", json.dumps(body),
                     {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        return conn, conn.getresponse()

    def check(self, via_go, scenario, include_usage=False):
        with self.phase(via_go, scenario) as (app, member, token, upstream, worker):
            conn, response = self.post(app, token, include_usage=include_usage)
            try:
                body = response.read()
                status = response.status
            finally:
                conn.close()
            rows = app.ledger.summary(member)["recent"]
            self.assertEqual(len(rows), 1)
            self.assertEqual(len(upstream.arrivals), 1, "never replay an admitted POST")
            path, auth, request = upstream.arrivals[0]
            self.assertEqual(path, ORIGIN_PATH)
            self.assertEqual(auth, "Bearer " + (AUTH_FOR_WORKER if via_go else KEY))
            self.assertEqual(request["stream_options"]["include_usage"], True)
            self.assertEqual(request["max_tokens"], 32)
            self.assertNotIn("max_completion_tokens", request)
            row = rows[0]
            stable = tuple(row[k] for k in ("status", "settle_reason", "reserved", "consumed",
                                            "prompt_tokens", "completion_tokens", "cached_input_tokens",
                                            "upstream_request_id"))
            if scenario == "slow-head":
                self.assertEqual((status, row["settle_reason"], row["ttft_ms"]), (502, "upstream_timeout", None))
            if scenario == "slow-frame":
                self.assertEqual((status, row["settle_reason"], row["ttft_ms"]), (200, "upstream_timeout", None))
            return status, body, stable

    def test_wire_response_and_real_python_ledger_match(self):
        for scenario, usage in (("normal", False), ("normal", True),
                                 ("zero-recovers", False), ("eof", False),
                                 ("bad-json", False), ("http-500", False),
                                 ("redirect", False), ("slow-head", False),
                                 ("slow-frame", False)):
            with self.subTest(scenario=scenario, usage=usage):
                a, b = self.check(False, scenario, usage), self.check(True, scenario, usage)
                if scenario == "slow-head":
                    # Gateway-generated JSON embeds its own random request id.
                    self.assertEqual(a[0], b[0])
                    self.assertEqual(a[2], b[2])
                else:
                    self.assertEqual(a, b)
                if scenario in ("normal", "zero-recovers"):
                    self.assertEqual(a[2][:2], ("settled", "stream_done_usage"))
                    self.assertEqual(a[2][3], 394)
                    self.assertEqual(a[1].count(b"data: [DONE]"), 1)

    def test_worker_kill_after_first_event_is_not_client_disconnect(self):
        with self.phase(True, "worker-death") as (app, member, token, upstream, worker):
            conn, response = self.post(app, token, include_usage=True)
            try:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.readline(), packed(USAGE).splitlines(keepends=True)[0])
                self.assertTrue(upstream.pause_reached.wait(1))
                worker.kill()
                worker.wait(2)
                self.assertNotIn(b"[DONE]", response.read())
            finally:
                conn.close()
            rows = app.ledger.summary(member)["recent"]
            self.assertEqual(len(rows), 1)
            row = rows[0]
            self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                             ("unknown", "go_worker_ipc_failure", None))
            self.assertEqual(len(upstream.arrivals), 1, "no fallback after worker dispatch")

    def test_worker_absent_before_delivery_does_not_fallback(self):
        with self.phase(True, "normal") as (app, member, token, upstream, worker):
            worker.terminate()
            worker.wait(2)
            conn, response = self.post(app, token)
            try:
                self.assertEqual(response.status, 502)
                response.read()
            finally:
                conn.close()
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                             ("unknown", "go_worker_ipc_failure", None))
            self.assertEqual(len(upstream.arrivals), 0)

    def test_real_client_reset_settles_once_from_last_usage(self):
        with self.phase(True, "cancel") as (app, member, token, upstream, worker):
            conn, response = self.post(app, token, include_usage=True, reset_on_close=True)
            try:
                self.assertIn(b'"total_tokens":74', response.readline())
            finally:
                response.close()
                conn.close()
                upstream.resume.set()
            until = time.monotonic() + 2
            while time.monotonic() < until:
                row, = app.ledger.summary(member)["recent"]
                if row["status"] != "inflight":
                    break
                time.sleep(.01)
            self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                             ("settled", "client_disconnect", 394))
            self.assertEqual(len(upstream.arrivals), 1)

    def test_done_is_settled_before_downstream_write(self):
        with self.phase(True, "normal") as (app, member, token, upstream, worker):
            production_begin = gateway.Handler.begin
            seen = threading.Event()
            ledger_seen = []

            def installed_begin(handler, *args, **kwargs):
                production_begin(handler, *args, **kwargs)
                if not kwargs.get("is_stream"):
                    return
                wfile = handler.wfile

                class DownstreamWriter:
                    def __getattr__(self, name):
                        return getattr(wfile, name)

                    def write(self, wire):
                        if wire == b"data: [DONE]\n\n":
                            row, = app.ledger.summary(member)["recent"]
                            ledger_seen.append((row["status"], row["settle_reason"], row["consumed"]))
                            seen.set()
                            raise BrokenPipeError("fixture terminal delivery error")
                        return wfile.write(wire)

                handler.wfile = DownstreamWriter()
            with patch.object(gateway.Handler, "begin", installed_begin):
                conn, response = self.post(app, token)
                try:
                    self.assertEqual(response.status, 200)
                    self.assertNotIn(b"[DONE]", response.read())
                    self.assertTrue(seen.wait(1))
                finally:
                    conn.close()
            self.assertEqual(ledger_seen, [("settled", "stream_done_usage", 394)])
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                             ("settled", "stream_done_usage", 394))
            self.assertEqual(len(upstream.arrivals), 1)

    def test_gateway_budget_rejects_before_ipc(self):
        with self.phase(True, "normal", fixture_budget=1) as (app, member, token, upstream, worker):
            conn, response = self.post(app, token)
            try:
                self.assertEqual(response.status, 429)
                response.read()
            finally:
                conn.close()
            self.assertEqual(app.ledger.summary(member)["recent"], [])
            self.assertEqual(len(upstream.arrivals), 0)

    def test_only_the_fixture_member_enters_worker(self):
        with self.phase(True, "normal") as (app, member, token, upstream, worker):
            other, other_token = app.ledger.create("other fixture", 1_000_000)
            for member_id, member_token, expect in ((other, other_token, KEY), (member, token, AUTH_FOR_WORKER)):
                conn, response = self.post(app, member_token)
                try:
                    self.assertEqual(response.status, 200)
                    self.assertIn(b"[DONE]", response.read())
                finally:
                    conn.close()
                row, = app.ledger.summary(member_id)["recent"]
                self.assertEqual((row["status"], row["consumed"]), ("settled", 394))
                self.assertEqual(upstream.arrivals[-1][1], "Bearer " + expect)
            self.assertEqual(len(upstream.arrivals), 2)


if __name__ == "__main__":
    unittest.main()
