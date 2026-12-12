"""Stage 1 only: the actual legacy executable, ephemeral synthetic credentials, no egress."""
import contextlib
import fcntl
import http.client
import http.server
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import socketserver
import sqlite3
import ssl
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

base, nginx, legacy, outer_net = sys.argv[1:]
base, legacy = Path(base).resolve(strict=True), Path(legacy).resolve(strict=True)
assert base.name.startswith("kivastep-stateproof-") and stat.S_IMODE(base.stat().st_mode) == 0o700
assert os.getuid() != 0 and Path("/proc/1/comm").read_text().strip() == "systemd"
assert os.readlink("/proc/self/ns/net") != outer_net
assert sorted(n for _, n in socket.if_nameindex()) == ["lo"]
assert "NoNewPrivs:\t1" in Path("/proc/self/status").read_text()
assert not Path("/etc/kivastep-prod").exists() and not Path("/var/lib/kivastep-prod").exists()
sys.path.insert(0, str(legacy))
from ledger import Ledger

state, ready = base / "state.sqlite", base / "ready"
enc, admin, upstream = base / "fixture-aead", base / "fixture-admin", base / "fixture-upstream"
enc.write_bytes(secrets.token_bytes(32))
admin.write_text(secrets.token_hex(24))
upstream.write_text("mock-" + secrets.token_hex(20))
assert all(stat.S_IMODE(f.stat().st_mode) == 0o600 for f in (enc, admin, upstream))
assert not state.exists()
member, token = Ledger(state, enc).create("synthetic-stage-member", 1000000)
db_identity = (state.stat().st_dev, state.stat().st_ino)
cert, priv = base / "mock-ca.pem", base / "mock-ca.key"
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", "/CN=api.stepfun.com", "-addext", "subjectAltName=DNS:api.stepfun.com",
                "-keyout", str(priv), "-out", str(cert)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain(cert, priv)
lock = threading.Lock()
posts, mistakes = [], []
release = threading.Event()
saw_first = threading.Event()


class Origin(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        assert self.path == "/step_plan/v1/chat/completions"
        assert self.headers.get("Authorization") == "Bearer " + upstream.read_text()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert body["model"] == "step-5" and body["stream"] is True and body["stream_options"]["include_usage"] is True
        with lock:
            posts.append(self.path)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("X-Request-ID", "fixture-stage-one")
        self.end_headers()
        frame = dict(id="fixture-stage-one", model="step-5", choices=[{"index": 0, "delta": {"content": "fixture-first"}}])
        self.wfile.write(b"data: " + json.dumps(frame).encode() + b"\n\n")
        self.wfile.flush()
        assert release.wait(20)
        frame.update(choices=[], usage=dict(prompt_tokens=42, completion_tokens=5, total_tokens=47, cached_tokens=0))
        self.wfile.write(b"data: " + json.dumps(frame).encode() + b"\n\ndata: [DONE]\n\n")
        self.wfile.flush()


class LocalOnlyConnect(socketserver.BaseRequestHandler):
    # Terminate a synthetic CONNECT tunnel here; never dial anything on its behalf.
    def handle(self):
        try:
            self.request.settimeout(25)
            with self.request.makefile("rb") as fh:
                assert fh.readline(512).split()[:2] == [b"CONNECT", b"api.stepfun.com:443"]
                while True:
                    line = fh.readline(4096)
                    if line == b"\r\n":
                        break
                    if not line or len(line) == 4096:
                        raise ValueError("bad synthetic tunnel header")
            self.request.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            with tls.wrap_socket(self.request, server_side=True) as sock:
                Origin(sock, self.client_address, self.server)
        except Exception as exc:
            mistakes.append(type(exc).__name__)


def request(port, method, path, payload=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=25)
    try:
        conn.request(method, path, payload, headers or {})
        with conn.getresponse() as resp:
            return resp.status, resp.read()
    finally:
        conn.close()


def wait_for(predicate, why):
    end = time.monotonic() + 7
    while time.monotonic() < end:
        try:
            if predicate():
                return
        except (OSError, ValueError):
            pass
        time.sleep(0.05)
    raise RuntimeError(why)


def one_stream(payload, headers):
    conn = http.client.HTTPConnection("127.0.0.1", 19091, timeout=25)
    try:
        conn.request("POST", "/step_plan/v1/chat/completions", payload, headers)
        with conn.getresponse() as resp:
            assert resp.status == 200, resp.status
            first = resp.readline()
            assert b"fixture-first" in first, first[:100]
            saw_first.set()
            data = first + resp.read(65536)
            assert data.count(b"data: [DONE]") == 1, "missing/duplicate terminal frame"
    finally:
        conn.close()


def rows():
    with contextlib.closing(sqlite3.connect(state.as_uri() + "?mode=ro", uri=True)) as c:
        return c.execute("SELECT status,consumed,settle_reason FROM requests ORDER BY rowid").fetchall()


conf = base / "stage-nginx.conf"
def write_config(port, closed):
    admission = "return 503;" if closed else f"proxy_buffering off; proxy_pass http://127.0.0.1:{port}/v1/chat/completions;"
    cfg = f"""daemon off;
pid {base}/nginx.pid;
error_log stderr error;
events {{ worker_connections 64; }}
http {{
  access_log off;
  client_body_temp_path {base}/client; proxy_temp_path {base}/proxy;
  fastcgi_temp_path {base}/fastcgi; uwsgi_temp_path {base}/uwsgi; scgi_temp_path {base}/scgi;
  server {{ listen 127.0.0.1:19091;
    location = /mode {{ return {202 if closed else 204}; }}
    location = /step_plan/v1/chat/completions {{ client_max_body_size 16m;
      proxy_read_timeout 300s; proxy_send_timeout 300s; proxy_request_buffering on;
      proxy_next_upstream off; {admission} }}
    location / {{ return 404; }}
  }}
}}
"""
    conf.write_text(cfg)


with socketserver.ThreadingTCPServer(("127.0.0.1", 0), LocalOnlyConnect) as mock:
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    env = {"PATH":"/usr/bin:/bin", "LANG":"C.UTF-8", "HOME": str(base), "TZ": "UTC",
           "SSL_CERT_FILE":str(cert), "https_proxy":f"http://127.0.0.1:{mock.server_address[1]}", "no_proxy":"127.0.0.1"}
    args = ["/usr/bin/python3", "-B", str(legacy / "gateway.py"), "--port", "0", "--state", str(state),
            "--upstream-key-file", str(upstream), "--admin-password-file", str(admin),
            "--key-encryption-file", str(enc), "--ready-file", str(ready)]
    with subprocess.Popen(args, env=env, cwd=base) as gateway:
        try:
            wait_for(lambda: ready.exists() and int(ready.read_text()) > 0, "real Python entry did not boot")
            port = int(ready.read_text())
            assert request(port, "GET", "/healthz")[0] == 200 and gateway.poll() is None
            with Path(str(state) + ".lock").open("a") as lf:
                try:
                    fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    raise AssertionError("real gateway did not own legacy lock")
            write_config(port, False)
            with subprocess.Popen([nginx, "-p", str(base), "-c", str(conf), "-e", "stderr"]) as proxy:
                try:
                    wait_for(lambda: request(19091, "GET", "/mode")[0] == 204, "nginx not ready")
                    payload = json.dumps(dict(model="step-5", stream=True, max_tokens=16,
                                              messages=[dict(role="user", content="synthetic")]))
                    headers = {"Authorization":"Bearer " + token, "Content-Type":"application/json"}
                    assert request(19091, "POST", "/step_plan/v1/chat/completions", payload,
                                   {"Content-Type":"application/json"})[0] == 401 and rows() == [] and not posts
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        future = pool.submit(one_stream, payload, headers)
                        try:
                            assert saw_first.wait(7), "first SSE frame not delivered"
                            assert [r[0] for r in rows()] == ["inflight"] and len(posts) == 1
                            write_config(port, True)
                            proxy.send_signal(signal.SIGHUP)
                            wait_for(lambda: request(19091, "GET", "/mode")[0] == 202, "graceful maintenance reload")
                            assert request(19091, "POST", "/step_plan/v1/chat/completions", payload, headers)[0] == 503
                            assert len(posts) == 1 and [r[0] for r in rows()] == ["inflight"]
                        finally:
                            release.set()
                        future.result(timeout=8)
                    assert rows() == [("settled", 394, "stream_done_usage")], rows()
                    assert len(posts) == 1 and not mistakes, mistakes
                finally:
                    release.set()
                    proxy.terminate()
                    proxy.wait(timeout=6)
        finally:
            release.set()
            if gateway.poll() is None:
                gateway.terminate()
            gateway.wait(timeout=6)
        with Path(str(state) + ".lock").open("a") as lf:
            fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert rows() == [("settled", 394, "stream_done_usage")]
        assert db_identity == (state.stat().st_dev, state.stat().st_ino)
print(json.dumps({"legacy":"085e09a","actual_gateway_entry":True,"systemd_uid":os.getuid(),"egress":"lo-only",
                  "tls":"verified ephemeral CA","nginx":"graceful reload","bad_auth":401,"maintenance":503,
                  "posts":len(posts),"held_sse_drained":True,"done_frames":1,"settled":394,
                  "inflight_after":0,"same_db_inode":True,"legacy_lock_released":True,
                  "scope":"Python side only; no Go takeover, WS, timers, real quota, or production target"}))
