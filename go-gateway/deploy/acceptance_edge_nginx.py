#!/usr/bin/env python3
"""Optional hot cohort native Unix + Nginx SSE edge proof; no real routes."""
import argparse
from contextlib import ExitStack, contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

CANDIDATE = "085e09a14892805db2cdd11abee9fe71d68c1d9a"
PUBLIC = "/step_plan/v1/chat/completions"
KEY = "synthetic-provider-fixture-not-a-secret"
HELLO = b"kivastep/step-plan/offline-test-only/chat/v2"
FIRST_DELAY, SECOND_GAP, FINISH_GAP = 75, 4, 5
VISIBLE = (b"edge-first", b"edge-second")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


class Origin(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        origin = self.server
        origin.posts += 1
        if self.path != PUBLIC or origin.posts != 1 or self.headers.get("Authorization") != "Bearer " + KEY:
            self.send_error(400)
            return
        model = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if (model.get("model"), model.get("stream")) != ("step-5", True):
            self.send_error(400)
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("X-Request-Id", "fixture-edge-request")
            self.end_headers()
            self.wfile.flush()
            origin.sent["headers"] = time.monotonic()
            for delay, marker in zip((FIRST_DELAY, SECOND_GAP), VISIBLE):
                time.sleep(delay)
                value = {"id": "chatcmpl-edge", "model": "step-5",
                         "choices": [{"delta": {"content": marker.decode()}}]}
                origin.sent[marker] = time.monotonic()
                self.wfile.write(b"data: " + json.dumps(value).encode() + b"\n\n")
                self.wfile.flush()
            time.sleep(FINISH_GAP)
            origin.sent["terminal"] = time.monotonic()
            value = {"id": "chatcmpl-edge", "model": "step-5", "choices": [],
                     "usage": {"prompt_tokens": 69, "completion_tokens": 5, "total_tokens": 74,
                               "prompt_tokens_details": {"cached_tokens": 30}}}
            self.wfile.write(b"data: " + json.dumps(value).encode() + b"\n\n" + b"data: [DONE]\n\n")
            self.wfile.flush()
        except OSError:
            origin.transport_error = True


def build_worker(checkout, root, env):
    test = checkout / "go-gateway/chat/worker_linux_test.go"
    short = "FirstEvent: 300 * time.Millisecond, Idle: 200 * time.Millisecond, Connect: 200 * time.Millisecond,"
    full = "FirstEvent: 100 * time.Second, Idle: 15 * time.Second, Connect: 15 * time.Second,"
    source = test.read_text()
    require(source.count(short) == 1, "fixed fixture deadline substitution does not match")
    overlay_go = root / "worker_linux_test.go"
    overlay_go.write_text(source.replace(short, full))
    overlay = root / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(test): str(overlay_go)}}))
    worker = root / "fixture"
    subprocess.run(["go", "test", "-c", "-overlay", str(overlay), "-o", str(worker), "./chat"],
                   cwd=checkout / "go-gateway", env=env, check=True, timeout=300)
    return worker


@contextmanager
def process(argv, env, log):
    with log.open("wb") as fd:
        proc = subprocess.Popen(argv, env=env, stdout=fd, stderr=fd)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(3)


def read_frame(response):
    line = response.readline(4096)
    require(line.startswith(b"data: ") and line.endswith(b"\n"), "truncated or unexpected SSE line")
    require(response.readline(4096) == b"\n", "missing SSE event delimiter")
    return line[6:-1]


def sample(app, origin, port, tls, member, token, name, expected_transport):
    origin.posts, origin.sent, origin.transport_error = 0, {}, False
    conn = http.client.HTTPSConnection("127.0.0.1", port, timeout=110, context=tls)
    try:
        conn.request("POST", PUBLIC, json.dumps({"model": "step-5", "max_tokens": 32, "stream": True,
                     "messages": [{"role": "user", "content": "synthetic edge proof"}]}),
                     {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        response = conn.getresponse()
        require(response.status == 200 and response.headers.get_content_type() == "text/event-stream",
                f"{name}: edge did not return SSE; HTTP {response.status}")
        received = []
        for marker in VISIBLE:
            frame = json.loads(read_frame(response))
            received.append(time.monotonic())
            require(frame["choices"][0]["delta"]["content"].encode() == marker, "unexpected visible SSE")
            row, = app.ledger.summary(member)["recent"]
            require(row["status"] == "inflight", "request settled before visible frame reached client")
        require(read_frame(response) == b"[DONE]", "unexpected usage payload or missing [DONE]")
        finished = time.monotonic()
        require(response.read(1) == b"", "unexpected extra bytes after [DONE]")
    finally:
        conn.close()
    sent = origin.sent
    require(origin.posts == 1 and not origin.transport_error, "not exactly one uninterrupted fixture POST")
    require(0 <= sent[VISIBLE[0]]-sent["headers"]-FIRST_DELAY < 5, "mock did not enforce ~75s body silence")
    require(sent[VISIBLE[0]] <= received[0] < sent[VISIBLE[1]] <= received[1] < sent["terminal"] <= finished,
            "Nginx/Python buffered one or both visible frames until later upstream writes")
    row, = app.ledger.summary(member)["recent"]
    require((row["status"], row["settle_reason"], row["consumed"]) ==
            ("settled", "stream_done_usage", 394), "settlement not exactly once at fixture price")
    require(json.loads(row["timing_json"]).get("chat_transport") == expected_transport,
            "wrong selected transport or hidden fallback")
    print(json.dumps({"path": name, "fixture_posts": origin.posts, "settled_rows": 1, "credits": 394,
                       "origin_headers_to_visible_s": [round(t-sent["headers"], 3) for t in received],
                       "tail_s": round(finished-sent["headers"], 3), "transport": expected_transport}),
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout", type=Path, required=True)
    parser.add_argument("--proxy-read-seconds", type=int, required=True)
    parser.add_argument("--proxy-send-seconds", type=int, required=True)
    parser.add_argument("--proxy-buffering", choices=("on", "off"), required=True)
    parser.add_argument("--proxy-request-buffering", choices=("on", "off"), required=True)
    args = parser.parse_args()
    require(sys.platform == "linux" and os.geteuid() != 0, "use a non-root account on a separate Linux VM")
    for runtime in ("/run/kivastep-go/chat.sock", "/run/kivastep-go-switch/enabled"):
        require(not os.path.lexists(runtime), "production socket/marker detected; not a fixture host")
    checkout = args.checkout.resolve(strict=True)
    path = os.environ["PATH"]
    env = {"PATH": path, "LANG": "C.UTF-8", "GOTOOLCHAIN": "local", "GOPROXY": "off",
           "GOENV": "off", "GOWORK": "off", "GOFLAGS": "-mod=readonly",
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    require(all(shutil.which(bin, path=path) for bin in ("nginx", "go", "git", "openssl")),
            "isolated host needs preinstalled nginx, Go, Git and OpenSSL")
    require(subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=checkout, env=env,
                                   text=True).strip() == CANDIDATE, "wrong candidate SHA")
    require(not subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=all"],
                                        cwd=checkout, env=env), "candidate checkout is not clean")
    require(all(1 <= v <= 3600 for v in (args.proxy_read_seconds, args.proxy_send_seconds)),
            "invalid reviewed proxy timeouts")
    sys.path.insert(0, str(checkout))
    import gateway
    import stepfun_adapter
    import stepfun_worker
    from test_go_chat_worker import running

    require((gateway.FIRST_EVENT_TIMEOUT, gateway.UPSTREAM_TIMEOUT) == (100, 15),
            "not the expected Python candidate timeouts")
    with tempfile.TemporaryDirectory(prefix="ks-edge-", dir="/tmp") as tmp, ExitStack() as stack:
        root = Path(tmp)
        env |= {"HOME": tmp, "GOCACHE": str(root / "cache"), "GOPATH": str(root / "gopath")}
        cert, key = root / "cert.pem", root / "key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", str(key), "-out", str(cert), "-days", "1", "-subj", "/CN=127.0.0.1",
                        "-addext", "subjectAltName=IP:127.0.0.1"], env=env, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=10)
        tls = ssl.create_default_context(cafile=str(cert))
        origin = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_tls.load_cert_chain(cert, key)
        origin.socket = server_tls.wrap_socket(origin.socket, server_side=True)
        stack.enter_context(running(origin))
        authority = f"127.0.0.1:{origin.server_port}"

        worker = build_worker(checkout, root, env)
        unix, ready = root / "fixture.sock", root / "ready"
        wenv = env | dict(KIVASTEP_WIRE_TEST_ORIGIN=authority, KIVASTEP_WIRE_TEST_CA=str(cert),
                         KIVASTEP_WIRE_TEST_UNIX=str(unix), KIVASTEP_WIRE_TEST_READY=str(ready))
        log = root / "worker.log"
        proc = stack.enter_context(process([str(worker), "-test.run=^TestWireFixtureV2WorkerProcess$"],
                                           wenv, log))
        deadline = time.monotonic() + 5
        while not ready.exists():
            if proc.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError("native Unix fixture did not bind: " + log.read_text()[-1500:])
            time.sleep(.01)
        require(ready.read_text() == str(unix), "fixture was not using native Unix")
        with stepfun_worker._connect(str(unix)):
            pass

        connect = socket.socket.connect
        def loopback_only(sock, address):
            require(address == str(unix) or (isinstance(address, tuple) and address[0] == "127.0.0.1"),
                    "non-fixture connection rejected")
            return connect(sock, address)

        auth, encryption, marker = root / "upstream.key", root / "encrypt.key", root / "enabled"
        auth.write_text(KEY)
        encryption.write_bytes(b"\1" * 32)
        marker.touch(mode=0o600)
        stack.enter_context(patch.object(socket.socket, "connect", loopback_only))
        stack.enter_context(patch.object(ssl, "_create_default_https_context", return_value=tls))
        stack.enter_context(patch.object(stepfun_adapter, "ROOT", f"https://{authority}/step_plan/v1/"))
        stack.enter_context(patch.object(stepfun_worker, "_PROD_HELLO", HELLO))
        owns_marker = stepfun_worker._operator_enabled
        stack.enter_context(patch.object(stepfun_worker, "_operator_enabled",
                                         side_effect=lambda p: owns_marker(p, uid=os.geteuid())))
        stack.enter_context(patch.object(gateway, "_probe_active", return_value=False))
        app = stack.enter_context(running(gateway.App(0, str(root / "ledger.sqlite"), "fixture-admin",
                                                      auth, output_limits={"step-5": 64000},
                                                      key_encryption_file=encryption)))
        require(app.server_address[0] == "127.0.0.1", "candidate ingress is not loopback")
        direct, direct_token = app.ledger.create("edge native Python", 1_000_000)
        selected, selected_token = app.ledger.create("edge native Go", 1_000_000)
        roster = root / "cohort.ids"
        staged = root / "cohort.next"
        staged.write_text(selected + "\n", encoding="ascii")
        staged.chmod(0o444)
        staged.replace(roster)
        app._go_worker_canary = stepfun_worker.HotGoWorkerCanary(
            roster_path=roster, socket_path=str(unix), marker_path=marker,
            operator_uid=os.geteuid())
        with socket.socket() as pick:
            pick.bind(("127.0.0.1", 0))
            port = pick.getsockname()[1]
        config = root / "nginx.conf"
        config.write_text(f"""pid "{root}/nginx.pid";
error_log stderr info;
events {{}}
http {{
  access_log off;
  client_body_temp_path "{root}/client";
  proxy_temp_path "{root}/proxy";
  fastcgi_temp_path "{root}/fastcgi";
  uwsgi_temp_path "{root}/uwsgi";
  scgi_temp_path "{root}/scgi";
  server {{
    listen 127.0.0.1:{port} ssl;
    ssl_certificate "{cert}";
    ssl_certificate_key "{key}";
    location = {PUBLIC} {{
      proxy_pass http://127.0.0.1:{app.server_port}/v1/chat/completions;
      proxy_http_version 1.1;
      proxy_next_upstream off;
      proxy_read_timeout {args.proxy_read_seconds}s;
      proxy_send_timeout {args.proxy_send_seconds}s;
      proxy_buffering {args.proxy_buffering};
      proxy_request_buffering {args.proxy_request_buffering};
    }}
    location / {{ return 404; }}
  }}
}}
""")
        nginx = [shutil.which("nginx"), "-p", str(root), "-c", str(config),
                 "-g", "daemon off; master_process off;"]
        subprocess.run(nginx + ["-t"], env=env, check=True, timeout=10)
        edge_log = root / "nginx.log"
        edge = stack.enter_context(process(nginx, env, edge_log))
        deadline = time.monotonic() + 5
        while True:
            conn = http.client.HTTPSConnection("127.0.0.1", port, timeout=1, context=tls)
            try:
                conn.request("GET", "/not-the-gateway")
                require(conn.getresponse().status == 404, "unexpected edge readiness response")
                break
            except ConnectionRefusedError:
                if edge.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("isolated Nginx did not start: " + edge_log.read_text()[-1500:])
                time.sleep(.02)
            finally:
                conn.close()
        print(json.dumps({"candidate": CANDIDATE, "nginx": shutil.which("nginx"), "settings": {
            k: v for k, v in vars(args).items() if k != "checkout"}}), flush=True)
        try:
            sample(app, origin, port, tls, direct, direct_token, "python through nginx", None)
            sample(app, origin, port, tls, selected, selected_token, "go v2 through nginx", "go_stepplan_v2")
        except Exception:
            print("Fixture only, Nginx log:\n" + edge_log.read_text()[-3000:], file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
