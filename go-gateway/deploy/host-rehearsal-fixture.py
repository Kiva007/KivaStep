"""Non-production systemd child: test only the environment and persistent synthetic file."""
import contextlib
import http.server
import json
import os
from pathlib import Path
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

stage, directory, nginx, outer_net = sys.argv[1:]
root = Path(directory).resolve(strict=True)
assert stage in ("start", "resume") and root.name.startswith("kivastep-hostcheck.")
assert os.getuid() != 0 and stat.S_IMODE(root.stat().st_mode) == 0o700
assert Path("/proc/1/comm").read_text().strip() == "systemd"
assert os.readlink("/proc/self/ns/net") != outer_net
assert sorted(os.listdir("/sys/class/net")) == ["lo"] or sorted(n for _, n in socket.if_nameindex()) == ["lo"]
assert sorted(n for _, n in socket.if_nameindex()) == ["lo"]
assert "NoNewPrivs:\t1" in Path("/proc/self/status").read_text()
db = root / "hostcheck.sqlite"
identity = root / "identity"
if stage == "start":
    assert not db.exists()
    with contextlib.closing(sqlite3.connect(db)) as c:
        c.execute("CREATE TABLE probe(value TEXT NOT NULL)")
        c.execute("INSERT INTO probe VALUES ('temporary-only')")
        c.commit()
    s = db.stat()
    identity.write_text(f"{s.st_dev}:{s.st_ino}")
else:
    s = db.stat()
    assert identity.read_text() == f"{s.st_dev}:{s.st_ino}"

class Stub(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path != "/fixture":
            self.send_error(404)
            return
        with contextlib.closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as c:
            val, = c.execute("select value from probe").fetchone()
        body = val.encode("ascii")
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

with http.server.HTTPServer(("127.0.0.1", 0), Stub) as origin:
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    with tempfile.TemporaryDirectory(dir=root) as scratch:
        work = Path(scratch)
        conf = work / "nginx.conf"
        conf.write_text(f"""pid {work}/nginx.pid;
error_log stderr warn;
daemon off;
master_process off;
events {{ worker_connections 16; }}
http {{
    access_log off;
    client_body_temp_path {work}/client;
    proxy_temp_path {work}/proxy;
    fastcgi_temp_path {work}/fastcgi;
    uwsgi_temp_path {work}/uwsgi;
    scgi_temp_path {work}/scgi;
    server {{
        listen 127.0.0.1:19091;
        location = /fixture {{ proxy_buffering off; proxy_pass http://127.0.0.1:{origin.server_port}; }}
        location / {{ return 404; }}
    }}
}}
""")
        args = [nginx, "-p", str(work), "-c", str(conf), "-e", "stderr"]
        with subprocess.Popen(args) as child:
            try:
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                deadline = time.monotonic() + 8
                while True:
                    if child.poll() is not None:
                        raise RuntimeError(f"nginx exited {child.returncode}")
                    try:
                        with opener.open("http://127.0.0.1:19091/fixture", timeout=1) as result:
                            assert result.read() == b"temporary-only"
                            break
                    except urllib.error.URLError:
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.05)
            finally:
                if child.poll() is None:
                    child.terminate()
                child.wait(timeout=5)
print(json.dumps(dict(stage=stage, pid1="systemd", uid=os.getuid(), net="loopback-only",
                      nginx_proxy=200, same_synthetic_db=(stage == "resume"))), flush=True)
