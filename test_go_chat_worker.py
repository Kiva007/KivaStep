"""Zero-paid Python→Unix→Go→HTTPS contract test.

Build the worker, then set KIVASTEP_TEST_GO_WORKER to the binary's absolute
path. Without this opt-in, the Python-only default test suite skips this file.
"""
from contextlib import contextmanager, redirect_stderr
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
from threading import Lock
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
V2_WORKER = os.getenv("KIVASTEP_TEST_GO_V2_FIXTURE")
TCP_FIXTURE = os.getenv("KIVASTEP_TEST_GO_IPC") == "tcp-fixture"
KEY = "synthetic-provider-fixture-not-a-secret"
ROTATED_KEY = "rotated-provider-fixture-not-a-secret"
FIXTURE_V2_HELLO = b"kivastep/step-plan/offline-test-only/chat/v2"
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
            if scenario == "slow-head" or (scenario == "gated-inflight"
                    and self.headers.get("Authorization") == "Bearer " + ROTATED_KEY):
                self.server.resume.wait(2)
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
    def phase(self, use_worker, scenario, *, fixture_budget=1_000_000, v2=False, marker_on=True,
              fake_v1=False, patch_probes=False):
        with tempfile.TemporaryDirectory(prefix="ks-wire-") as root:
            path = Path(root)
            worker_sock = str(path / "go.sock")
            marker = path / "enabled"
            if marker_on:
                marker.touch(mode=0o600)
            actual_marker_check = stepfun_worker._operator_enabled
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
                  patch.object(stepfun_worker, "_PROD_HELLO",
                               FIXTURE_V2_HELLO if v2 else stepfun_worker._PROD_HELLO),
                  patch.object(stepfun_worker, "_operator_enabled",
                               side_effect=lambda path: actual_marker_check(path, uid=os.geteuid())),
                  patch.object(gateway, "_probe_active", return_value=patch_probes),
                  patch.object(gateway, "FIRST_EVENT_TIMEOUT", 0.30),
                  patch.object(gateway, "UPSTREAM_TIMEOUT", 0.20)):
                worker = None
                try:
                    if use_worker:
                        if TCP_FIXTURE or v2:
                            worker_binary = (V2_WORKER or WORKER) if v2 else WORKER
                            argv = [worker_binary, ("-test.run=^TestWireFixtureV2WorkerProcess$"
                                             if v2 and not fake_v1 else "-test.run=^TestWireFixtureWorkerProcess$")]
                            env = dict(os.environ, KIVASTEP_WIRE_TEST_ORIGIN=upstream_authority,
                                       KIVASTEP_WIRE_TEST_CA=str(self.cert),
                                       KIVASTEP_WIRE_TEST_READY=str(ready_file),
                                       KIVASTEP_WIRE_TEST_UNIX="" if TCP_FIXTURE else worker_sock)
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
                            if v2:
                                app._go_worker_canary = stepfun_worker.GoWorkerCanary(member, worker_sock, str(marker))
                            else:
                                app.go_worker_demo = (worker_sock, member)
                        upstream.marker = marker
                        upstream.auth_file = auth_file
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

    def post(self, app, token, *, include_usage=False, model="step-5", reset_on_close=False,
             body_override=None):
        conn = http.client.HTTPConnection("127.0.0.1", app.server_port, timeout=4)
        if reset_on_close:
            conn.connect()
            conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        body = {"model": model, "stream": True, "max_completion_tokens": 32,
                "messages": [{"role": "user", "content": "synthetic"}],
                "stream_options": {"include_usage": include_usage}}
        conn.request("POST", "/v1/chat/completions", json.dumps(body) if body_override is None else body_override,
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




def publish_fixture_roster(path, data):
    temporary = path.with_name("cohort.next")
    temporary.write_bytes(data)
    temporary.chmod(0o444)
    temporary.replace(path)



class CanaryGateUnit(unittest.TestCase):
    def test_default_and_marker_fail_closed(self):
        self.assertIsNone(gateway.App.__init__.__kwdefaults__["go_worker_canary"])
        member = "a" * 16
        with tempfile.TemporaryDirectory() as d:
            marker = Path(d) / "enabled"
            policy = stepfun_worker.GoWorkerCanary(member, str(Path(d) / "chat.sock"), str(marker))
            for invalid_id in ("", "a" * 15, member + "," + member):
                with self.assertRaises(ValueError):
                    stepfun_worker.GoWorkerCanary(invalid_id)
            self.assertFalse(policy.choose(member, {"stream": True, "model": "step-5"}))
            marker.touch(mode=0o600)
            self.assertTrue(stepfun_worker._operator_enabled(str(marker), uid=os.geteuid()))
            marker.chmod(0o666)
            self.assertFalse(stepfun_worker._operator_enabled(str(marker), uid=os.geteuid()))
            marker.unlink()
            (Path(d) / "target").touch(mode=0o600)
            marker.symlink_to(Path(d) / "target")
            self.assertFalse(stepfun_worker._operator_enabled(str(marker), uid=os.geteuid()))

    def test_member_cohort_environment_is_strict_and_keeps_legacy_setting(self):
        singular = "KIVASTEP_GO_CHAT_CANARY_MEMBER_ID"
        plural = "KIVASTEP_GO_CHAT_CANARY_MEMBER_IDS"
        a, b = "a" * 16, "b" * 16
        select = stepfun_worker.GoWorkerCanary.from_env
        for env in ({}, {singular: "", plural: ""}, {singular: " \t"}):
            self.assertIsNone(select(env))
        payload = {"stream": True, "model": "step-5"}
        with patch.object(stepfun_worker, "_operator_enabled", return_value=True):
            self.assertTrue(select({singular: " " + a + " ", plural: ""}).choose(a, payload))
            self.assertTrue(select({singular: "", plural: a}).choose(a, payload))
        bad = [{singular: a, plural: b}, {singular: " ", plural: b}, {singular: a + "," + b}]
        bad += [{plural: v} for v in (a + "," + a, a + ",", "," + a, a + ",," + b,
                                       a + ", " + b, " " + a, a + "\n", " ", a.upper(), "all", "*", b[:-1])]
        for env in bad:
            with self.assertRaises(ValueError) as err:
                select(env)
            self.assertNotIn(a, str(err.exception))
            self.assertNotIn(b, str(err.exception))

    def test_cohort_admission_scope_and_global_marker_drains_both(self):
        a, b, outsider = "a" * 16, "b" * 16, "c" * 16
        app = object.__new__(gateway.App)
        app._go_worker_canary = stepfun_worker.GoWorkerCanary.from_env(
            {"KIVASTEP_GO_CHAT_CANARY_MEMBER_IDS": a + "," + b})
        app._go_worker_lock = Lock()
        app._go_worker_selected_active = 0
        guarded = {"stream": True, "model": "step-5"}
        preview = {"stream": True, "model": "step-5-preview"}
        with patch.object(stepfun_worker, "_operator_enabled", return_value=True) as marker:
            with app.go_worker_admission(outsider, {**guarded, "member_id": a}) as selected:
                self.assertIsNone(selected)
            for payload in ({"model": "step-5", "stream": False},
                            {"model": "step-5", "stream": 1},
                            {"model": "step-3.7-flash", "stream": True}):
                with app.go_worker_admission(a, payload) as selected:
                    self.assertIsNone(selected)
            self.assertEqual(app._go_worker_selected_active, 0)
            with app.go_worker_admission(a, guarded) as first:
                with app.go_worker_admission(b, preview) as second:
                    self.assertEqual(first, app._go_worker_canary.socket_path)
                    self.assertEqual(second, first)
                    self.assertEqual(app._go_worker_selected_active, 2)
                    marker.return_value = False
                    for member in (a, b):
                        with app.go_worker_admission(member, guarded) as selected:
                            self.assertIsNone(selected)
                    self.assertEqual(app._go_worker_selected_active, 2)
                self.assertEqual(app._go_worker_selected_active, 1)
            self.assertEqual(app._go_worker_selected_active, 0)

    def test_hot_roster_mode_requires_an_explicit_unambiguous_opt_in(self):
        factory = stepfun_worker.GoWorkerCanary.from_env
        hot = "KIVASTEP_GO_CHAT_CANARY_HOT_ROSTER"
        singular = "KIVASTEP_GO_CHAT_CANARY_MEMBER_ID"
        plural = "KIVASTEP_GO_CHAT_CANARY_MEMBER_IDS"
        self.assertIsNone(factory({hot: ""}))
        self.assertIsInstance(factory({hot: "1", singular: "", plural: ""}),
                              stepfun_worker.HotGoWorkerCanary)
        for env in ({hot: v} for v in ("0", " 1", "1 ", "true")):
            with self.assertRaises(ValueError):
                factory(env)
        for source in (singular, plural):
            for value in ("a" * 16, " "):
                with self.assertRaises(ValueError):
                    factory({hot: "1", source: value})

    def test_hot_roster_validation_and_audit_deduplication(self):
        a, b, c = ("a" * 16, "b" * 16, "c" * 16)
        body = {"stream": True, "model": "step-5"}
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as d, redirect_stderr(out):
            roster = Path(d) / "cohort.ids"
            policy = stepfun_worker.HotGoWorkerCanary(roster_path=roster, operator_uid=os.geteuid())
            with patch.object(stepfun_worker, "_operator_enabled", return_value=True):
                self.assertFalse(policy.choose(a, body))
                self.assertFalse(policy.choose(a, body))
                publish_fixture_roster(roster, f"{a},{b}\n".encode())
                self.assertTrue(policy.choose(a, body))
                self.assertTrue(policy.choose(b, body))
                publish_fixture_roster(roster, f"{b},{c}\n".encode())  # same cardinality, new membership
                self.assertFalse(policy.choose(a, body))
                self.assertTrue(policy.choose(c, body))
                for broken in (b"", b"\n", b"\xff", b"x" * 4353, f"{a},\n".encode(),
                               f"{a},{a}".encode(), f" {b},{c}".encode(), f"{b},{c}\r\n".encode(),
                               f"{b},{c}\n\n".encode()):
                    publish_fixture_roster(roster, broken)
                    self.assertFalse(policy.choose(c, body))
                publish_fixture_roster(roster, b.encode())
                self.assertTrue(policy.choose(b, body))
                roster.unlink()
                self.assertFalse(policy.choose(b, body))
        self.assertEqual(out.getvalue().splitlines(), [
            "go_chat_hot_roster revision=1 state=missing members=0",
            "go_chat_hot_roster revision=2 state=valid members=2",
            "go_chat_hot_roster revision=3 state=valid members=2",
            "go_chat_hot_roster revision=4 state=invalid members=0",
            "go_chat_hot_roster revision=5 state=valid members=1",
            "go_chat_hot_roster revision=6 state=missing members=0",
        ])

    def test_hot_roster_rejects_untrusted_objects_without_blocking(self):
        a = "a" * 16
        with tempfile.TemporaryDirectory() as d:
            directory = Path(d) / "operator"
            directory.mkdir(mode=0o755)
            roster = directory / "cohort.ids"
            uid = os.geteuid()
            snapshot = stepfun_worker._roster_snapshot
            publish_fixture_roster(roster, a.encode())
            self.assertEqual(snapshot(roster, uid), ("valid", frozenset({a})))
            self.assertEqual(snapshot(roster, uid + 1), ("unsafe", frozenset()))
            roster.chmod(0o644)  # owner write bit alone is unsafe in roster file mode
            self.assertEqual(snapshot(roster, uid), ("unsafe", frozenset()))
            roster.chmod(0o444)
            alias = directory / "other-link"
            os.link(roster, alias)
            self.assertEqual(snapshot(roster, uid), ("unsafe", frozenset()))
            alias.unlink()
            directory.chmod(0o777)
            self.assertEqual(snapshot(roster, uid), ("unsafe", frozenset()))
            directory.chmod(0o755)
            dir_symlink = Path(d) / "dir-symlink"
            dir_symlink.symlink_to(directory, target_is_directory=True)
            self.assertEqual(snapshot(dir_symlink / roster.name, uid), ("unavailable", frozenset()))
            roster.replace(alias)
            roster.symlink_to(alias)
            self.assertEqual(snapshot(roster, uid), ("unavailable", frozenset()))
            roster.unlink()
            os.mkfifo(roster, 0o444)  # no writer; open must never wait for one
            self.assertEqual(snapshot(roster, uid), ("unsafe", frozenset()))

    def test_hot_roster_marker_and_selection_accounting(self):
        a, b = ("a" * 16, "b" * 16)
        payload = {"stream": True, "model": "step-5-preview"}
        with tempfile.TemporaryDirectory() as d, redirect_stderr(io.StringIO()):
            roster = Path(d) / "cohort.ids"
            marker = Path(d) / "enabled"
            app = object.__new__(gateway.App)
            app._go_worker_canary = stepfun_worker.HotGoWorkerCanary(
                roster_path=roster, marker_path=marker, operator_uid=os.geteuid())
            app._go_worker_lock = Lock()
            app._go_worker_selected_active = 0
            actual_marker = stepfun_worker._operator_enabled
            with patch.object(stepfun_worker, "_operator_enabled",
                              side_effect=lambda path: actual_marker(path, uid=os.geteuid())):
                publish_fixture_roster(roster, a.encode())
                with app.go_worker_admission(a, payload) as closed:
                    self.assertIsNone(closed)
                marker.touch(mode=0o444)
                with app.go_worker_admission(a, payload) as pinned:
                    self.assertIsNotNone(pinned)
                    publish_fixture_roster(roster, b.encode())
                    with app.go_worker_admission(a, payload) as removed:
                        self.assertIsNone(removed)
                    with app.go_worker_admission(b, payload) as added:
                        self.assertEqual(added, pinned)
                        self.assertEqual(app._go_worker_selected_active, 2)
                        marker.unlink()
                        for member in (a, b):
                            with app.go_worker_admission(member, payload) as closed:
                                self.assertIsNone(closed)
                        self.assertEqual(app._go_worker_selected_active, 2)
                    self.assertEqual(app._go_worker_selected_active, 1)
                self.assertEqual(app._go_worker_selected_active, 0)

    def test_v2_challenge_failure_does_not_send_credential_or_prompt(self):
        class WrongPeer:
            def __init__(self):
                self.writes = []
                self.reply = bytearray(stepfun_worker._HEADER.pack(stepfun_worker.HELLO_ACK, 5) + b"wrong")

            def __enter__(self):
                return self

            def __exit__(self, *exc):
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

        peer = WrongPeer()
        with patch.object(stepfun_worker, "_connect", return_value=peer):
            with self.assertRaisesRegex(stepfun_worker.GoWorkerFailure, "^go_worker_ipc_failure$"):
                with stepfun_worker.open_worker("/wrong", "step-5", {"prompt": "never sent"},
                                                 1, credential=KEY):
                    self.fail("wrong worker must not enter stream")
        self.assertEqual(len(peer.writes), 1)
        self.assertNotIn(KEY.encode(), peer.writes[0])
        self.assertNotIn(b"never sent", peer.writes[0])

    def test_start_wire_malformed_json_and_near_limit(self):
        with self.assertRaises(stepfun_worker.GoWorkerFailure):
            stepfun_worker._start_wire("step-5", {"unexpected": float("inf")}, KEY)
        payload = {"messages": [{"role": "user", "content": "界" * ((16 * 1024 * 1024 - 200) // 3)}]}
        wire = stepfun_worker._start_wire("step-5", payload, KEY)
        self.assertLess(len(wire), stepfun_worker._MAX_START)
        self.assertEqual(json.loads(wire)["body"], payload)
        self.assertNotIn(b"\\u754c", wire[:1024])


@unittest.skipUnless(V2_WORKER or (WORKER and TCP_FIXTURE),
                     "build test-only v2 fixture binary (separate handshake)")
class CanaryV2Parity(unittest.TestCase):
    setUpClass = classmethod(GoWorkerParity.__dict__["setUpClass"].__func__)
    phase = GoWorkerParity.phase
    post = GoWorkerParity.post

    def request_complete(self, app, token, *, raw=None):
        conn, response = self.post(app, token, body_override=raw)
        try:
            return response.status, response.read()
        finally:
            conn.close()

    def test_two_member_cohort_keeps_member_rows_and_outsider_separate(self):
        with self.phase(True, "normal", v2=True) as (app, member, token, upstream, _):
            other, other_token = app.ledger.create("second selected fixture", 1_000_000)
            outsider, outsider_token = app.ledger.create("not selected fixture", 1_000_000)
            prior = app._go_worker_canary
            app._go_worker_canary = stepfun_worker.GoWorkerCanary(
                socket_path=prior.socket_path, marker_path=prior.marker_path, member_ids=(member, other))
            seen = set()
            for who, key, selected in ((member, token, True), (other, other_token, True),
                                       (outsider, outsider_token, False)):
                self.assertEqual(app.ledger.summary(who)["recent"], [])
                status, body = self.request_complete(app, key)
                self.assertEqual(status, 200)
                self.assertIn(b"[DONE]", body)
                row, = app.ledger.summary(who)["recent"]
                self.assertNotIn(row["id"], seen)
                seen.add(row["id"])
                self.assertEqual((row["status"], row["consumed"]), ("settled", 394))
                self.assertEqual(json.loads(row["timing_json"]).get("chat_transport"),
                                 "go_stepplan_v2" if selected else None)
            self.assertEqual(len(upstream.arrivals), 3)
            self.assertEqual(app._go_worker_selected_active, 0)

    def test_current_request_key_is_shared_for_probe_before_after_and_inference(self):
        with self.phase(True, "normal", v2=True, patch_probes=True) as (app, member, token, upstream, _):
            probe_keys = []
            lock = Lock()

            def snapshot(key):
                with lock:
                    probe_keys.append(key)
                    count = len(probe_keys)
                    if count == 1:
                        # Rotation while this request is already admitted
                        # and before its upstream inference is dispatched.
                        upstream.auth_file.write_text(ROTATED_KEY)
                return {"state": "known", "observed_at_ms": count,
                        "buckets": [{"type": "subscription", "remaining": str(1000 - count),
                                     "total": "1000", "expires_at_ms": None, "resets_at_ms": None}]}

            with patch.object(gateway, "_probe_quota_snapshot", side_effect=snapshot):
                self.assertEqual(self.request_complete(app, token)[0], 200)
                self.assertEqual(self.request_complete(app, token)[0], 200)
            self.assertEqual(probe_keys, [KEY, KEY, ROTATED_KEY, ROTATED_KEY])
            self.assertEqual([arrival[1] for arrival in upstream.arrivals],
                             ["Bearer " + KEY, "Bearer " + ROTATED_KEY])
            rows = app.ledger.summary(member)["recent"]
            self.assertEqual(len(rows), 2)
            self.assertEqual([(row["status"], row["consumed"]) for row in rows], [("settled", 394)] * 2)
            self.assertTrue(all(json.loads(row["timing_json"])["chat_transport"] == "go_stepplan_v2"
                                for row in rows))

    def test_gate_off_uses_python_and_never_contacts_worker(self):
        with self.phase(True, "normal", v2=True, marker_on=False, fake_v1=True) as (app, member, token, upstream, _):
            self.assertEqual(self.request_complete(app, token)[0], 200)
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["consumed"]), ("settled", 394))
            self.assertNotIn("chat_transport", json.loads(row["timing_json"]))
            self.assertEqual(len(upstream.arrivals), 1)

    def test_kill_switch_does_not_change_inflight_route(self):
        with self.phase(True, "gated-inflight", v2=True) as (app, member, token, upstream, _):
            upstream.auth_file.write_text(ROTATED_KEY)
            first = []

            def complete_first():
                first.append(self.request_complete(app, token))

            run = threading.Thread(target=complete_first, daemon=True)
            run.start()
            self.assertTrue(upstream.started.wait(1))
            self.assertEqual(app._go_worker_selected_active, 1)
            upstream.marker.unlink()
            upstream.auth_file.write_text(KEY)
            self.assertEqual(self.request_complete(app, token)[0], 200)
            self.assertEqual(app._go_worker_selected_active, 1)
            upstream.resume.set()
            run.join(2)
            self.assertFalse(run.is_alive())
            self.assertEqual(first[0][0], 200)
            self.assertEqual(app._go_worker_selected_active, 0)
            rows = app.ledger.summary(member)["recent"]
            self.assertEqual(len(rows), 2)
            transports = [json.loads(row["timing_json"]).get("chat_transport") for row in rows]
            self.assertCountEqual(transports, [None, "go_stepplan_v2"])
            self.assertEqual(len(upstream.arrivals), 2)

    def test_hot_roster_swap_in_one_gateway_preserves_active_http_and_one_settlement(self):
        with self.phase(True, "gated-inflight", v2=True) as (app, member, token, upstream, _):
            newcomer, newcomer_token = app.ledger.create("hot-entry-fixture", 1_000_000)
            old = app._go_worker_canary
            roster = upstream.marker.with_name("cohort.ids")
            app._go_worker_canary = stepfun_worker.HotGoWorkerCanary(
                roster_path=roster, marker_path=upstream.marker, socket_path=old.socket_path,
                operator_uid=os.geteuid())
            first = []
            with redirect_stderr(io.StringIO()):
                # Missing starts on Python. Valid publication keeps the same process.
                self.assertEqual(self.request_complete(app, token)[0], 200)
                upstream.started.clear()
                publish_fixture_roster(roster, member.encode())
                upstream.auth_file.write_text(ROTATED_KEY)
                run = threading.Thread(target=lambda: first.append(self.request_complete(app, token)), daemon=True)
                run.start()
                try:
                    self.assertTrue(upstream.started.wait(1))
                    self.assertEqual(app._go_worker_selected_active, 1)
                    publish_fixture_roster(roster, newcomer.encode())
                    upstream.auth_file.write_text(KEY)
                    for key in (token, newcomer_token):
                        status, body = self.request_complete(app, key)
                        self.assertEqual(status, 200)
                        self.assertIn(b"[DONE]", body)
                    self.assertEqual(app._go_worker_selected_active, 1)
                finally:
                    upstream.resume.set()
                    run.join(2)
                publish_fixture_roster(roster, f"{newcomer},{newcomer}".encode())
                self.assertEqual(self.request_complete(app, newcomer_token)[0], 200)
                publish_fixture_roster(roster, newcomer.encode())
                self.assertEqual(self.request_complete(app, newcomer_token)[0], 200)
            self.assertFalse(run.is_alive())
            self.assertEqual(first[0][0], 200)
            self.assertIn(b"[DONE]", first[0][1])
            self.assertEqual(app._go_worker_selected_active, 0)
            rows = [app.ledger.summary(who)["recent"] for who in (member, newcomer)]
            self.assertEqual([len(group) for group in rows], [3, 3])
            self.assertCountEqual([json.loads(r["timing_json"]).get("chat_transport") for r in rows[0]],
                                  [None, "go_stepplan_v2", None])
            self.assertCountEqual([json.loads(r["timing_json"]).get("chat_transport") for r in rows[1]],
                                  ["go_stepplan_v2", None, "go_stepplan_v2"])
            self.assertEqual(len(upstream.arrivals), 6)
            self.assertEqual(len({r["id"] for group in rows for r in group}), 6)
            self.assertTrue(all((r["status"], r["consumed"]) == ("settled", 394)
                                for group in rows for r in group))

    def test_wrong_worker_or_missing_after_selection_never_falls_back(self):
        for missing in (False, True):
            with self.subTest(missing=missing):
                with self.phase(True, "normal", v2=True, fake_v1=True) as (app, member, token, upstream, worker):
                    if missing:
                        worker.terminate()
                        worker.wait(2)
                    status, body = self.request_complete(app, token)
                    self.assertEqual(status, 502)
                    self.assertNotIn(KEY.encode(), body)
                    self.assertEqual(len(upstream.arrivals), 0)
                    row, = app.ledger.summary(member)["recent"]
                    self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                                     ("unknown", "go_worker_ipc_failure", None))

    def test_public_near_16_mib_cjk_passes_v2_without_expansion(self):
        payload = {"model": "step-5", "stream": True, "max_tokens": 32,
                   "messages": [{"role": "user", "content": "界" * ((16 * 1024 * 1024 - 200) // 3)}]}
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
        self.assertLess(len(raw), 16 * 1024 * 1024)
        self.assertGreater(len(raw), 16 * 1024 * 1024 - 200)
        with self.phase(True, "normal", v2=True) as (app, member, token, upstream, _):
            status, body = self.request_complete(app, token, raw=raw)
            self.assertEqual(status, 200)
            self.assertIn(b"[DONE]", body)
            self.assertEqual(len(upstream.arrivals), 1)
            self.assertEqual(upstream.arrivals[0][2]["messages"], payload["messages"])
            row, = app.ledger.summary(member)["recent"]
            self.assertEqual((row["status"], row["consumed"]), ("settled", 394))


if __name__ == "__main__":
    unittest.main()
