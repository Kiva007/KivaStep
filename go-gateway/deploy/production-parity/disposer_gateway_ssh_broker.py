#!/usr/bin/env python3
"""One-run disposable loopback OpenSSH broker for the disposer/gateway test."""
import contextlib
import crypt
import json
import os
from pathlib import Path
import pwd
import select
import signal
import socket
import socketserver
import stat
import struct
import subprocess as sp
import sys
import tempfile
import threading
import time

BLOCKED_PATHS = ("/etc/kivastep-prod", "/var/lib/kivastep-prod", "/opt/kivastep-prod",
                 "/run/kivastep-go-switch", "/opt/kivastep-go/bin/kivastep-stepplan-worker")
COMMANDS = {b"detach\n", b"status\n", b"callback\n"}


def run(*args, **kwargs):
    return sp.run(args, check=True, text=True, capture_output=True, timeout=15, **kwargs)


def wait_for(check, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(.03)
    raise RuntimeError("SSH broker fixture barrier timed out")


def main(uid, gid, gateway, legacy):
    # This test-only broker runs sshd inside the private namespace from the
    # guarded wrapper. Neither gateway nor disposer runs as root.
    assert os.geteuid() == 0 and uid > 0 and gid > 0 and __debug__
    assert Path("/proc/1/comm").read_text().strip() == "systemd"
    assert {name for _, name in socket.if_nameindex()} == {"lo"}
    assert not any(os.path.lexists(path) for path in BLOCKED_PATHS)
    os.umask(0o077)
    nested = Path(__file__).with_name("disposer_actual_gateway.py").resolve(strict=True)
    lower = ["/usr/bin/setpriv", "--reuid", str(uid), "--regid", str(gid), "--clear-groups",
             "--no-new-privs", "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all",
             "/usr/bin/env", "-i", "PATH=/usr/sbin:/usr/bin:/bin", "LANG=C.UTF-8", "TZ=UTC",
             "/usr/bin/python3", "-IB", str(nested)]
    with tempfile.TemporaryDirectory(prefix="kivastep-disposer-ssh-", dir="/run") as shared, \
            tempfile.TemporaryDirectory(prefix="kivastep-stateproof-disposer-", dir="/tmp") as dbdir, \
            tempfile.TemporaryDirectory(prefix="kivastep-disposer-ssh-client-", dir="/tmp") as clientdir:
        public, state, client = map(Path, (shared, dbdir, clientdir))
        public.chmod(0o711)
        os.chown(state, uid, gid)
        service = public / "private"
        service.mkdir()
        hostkey, clientkey = service / "ssh-host", client / "ssh-client"
        for key in (hostkey, clientkey):
            run("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key))
        user = "ksd" + os.urandom(5).hex()
        try:
            pwd.getpwnam(user)
        except KeyError:
            pass
        else:
            raise RuntimeError("disposable account collided")
        run("useradd", "--system", "-U", "-M", "-d", "/", "-s", "/bin/sh", user)
        sshd = server = None
        pidfd = None
        started = False
        fd_dir = os.open(state, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        def state_text(name):
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd_dir)
            with os.fdopen(fd, "rb") as f:
                info = os.fstat(f.fileno())
                assert stat.S_ISREG(info.st_mode) and info.st_uid == uid and info.st_nlink == 1
                data = f.read(513)
            assert len(data) <= 512
            return data.decode("ascii")
        def open_writer():
            pid = json.loads(state_text("descendant-ready"))["pid"]
            assert type(pid) is int and pid > 1
            fd = os.pidfd_open(pid)
            try:
                proc = Path("/proc") / str(pid)
                owner = next(line for line in (proc / "status").read_text().splitlines() if line.startswith("Uid:"))
                assert [int(value) for value in owner.split()[1:]] == [uid] * 4
                assert (proc / "ns/net").readlink() == Path("/proc/self/ns/net").readlink()
                actual = (proc / "cmdline").read_bytes().split(b"\0")[1:5]
                assert actual == [b"-IB", os.fsencode(nested), b"descendant", os.fsencode(state)]
                return fd
            except BaseException:
                os.close(fd)
                raise
        job_lock = threading.Lock()
        try:
            info = pwd.getpwnam(user)
            # Allow public-key login while disabling password auth entirely in
            # this daemon. The random password is never used by the fixture.
            run("usermod", "-p", crypt.crypt(os.urandom(24).hex(),
                crypt.mksalt(crypt.METHOD_SHA512)), user)
            broker = public / "control"
            forced = public / "forced.py"
            forced.write_text(
                "import json,os,socket,sys\n"
                "name=os.environ.get('SSH_ORIGINAL_COMMAND','')\n"
                "if name not in ('detach','status','callback'): sys.exit(126)\n"
                "with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as s:\n"
                " s.settimeout(45); s.connect(sys.argv[1]); s.sendall((name+'\\n').encode())\n"
                " r=json.loads(s.makefile('rb').readline(65536)); print(json.dumps(r))\n"
                " sys.exit(r['exit'])\n")
            forced.chmod(0o644)
            keys = public / "authorized"
            keys.write_text('restrict,command="/usr/bin/python3 -I ' + str(forced)
                            + ' ' + str(broker) + '" ' + clientkey.with_suffix(".pub").read_text())
            keys.chmod(0o644)
            assert sp.run(["runuser", "-u", user, "--", "sudo", "-n", "/usr/bin/python3", "--version"],
                          capture_output=True, timeout=5).returncode != 0
            assert sp.run(["runuser", "-u", user, "--", "test", "-w", dbdir],
                          capture_output=True, timeout=5).returncode != 0

            class Broker(socketserver.StreamRequestHandler):
                def handle(self):
                    nonlocal pidfd, started
                    peer = struct.unpack("3i", self.request.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
                    command = self.rfile.readline(32)
                    if peer[1] != info.pw_uid or command not in COMMANDS:
                        return
                    result = {"exit": 75, "state": "internal-error"}
                    try:
                        if command == b"status\n":
                            with job_lock:
                                # Terminal means the kernel reports the tracked
                                # child exited, not merely that a launcher ended.
                                running = pidfd is not None and not select.select([pidfd], [], [], 0)[0]
                                status = "missing" if pidfd is None else ("running" if running else "terminated")
                            result = {"exit": 0, "state": status}
                        elif command == b"detach\n":
                            with job_lock:
                                assert not started, "only one held dispatch is allowed"
                                started = True
                                run(*lower, "detach", dbdir)
                                ready = state / "descendant-ready"
                                wait_for(ready.is_file, 8)
                                pidfd = open_writer()
                            assert select.select([pidfd], [], [], 35)[0], "remote child did not stop"
                            result = {"exit": int(state_text("descendant-result")), "state": "terminated"}
                        else:
                            finished = sp.run(lower + ["callback", dbdir], capture_output=True, text=True, timeout=12)
                            result = {"exit": finished.returncode, "state": "completed"}
                            if finished.returncode not in (0,73,74):
                                raise RuntimeError("guarded callback failed: " + finished.stderr)
                    except Exception as exc:
                        print("fixture broker error:", exc, file=sys.stderr, flush=True)
                    with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                        self.wfile.write((json.dumps(result)+"\n").encode())

            class Supervisor(socketserver.ThreadingUnixStreamServer):
                daemon_threads = True
            server = Supervisor(str(broker), Broker)
            os.chown(broker, 0, info.pw_gid)
            broker.chmod(0o660)
            threading.Thread(target=server.serve_forever, daemon=True).start()

            with socket.socket() as s:
                s.bind(("127.0.0.1",0))
                port = s.getsockname()[1]
            config = service / "sshd.conf"
            config.write_text(f"Port {port}\nListenAddress 127.0.0.1\nHostKey {hostkey}\n"
                f"PidFile {service}/sshd.pid\nAllowUsers {user}\nAuthorizedKeysFile {keys}\n"
                "StrictModes yes\nPasswordAuthentication no\nKbdInteractiveAuthentication no\n"
                "PubkeyAuthentication yes\nAuthenticationMethods publickey\nUsePAM no\n"
                "DisableForwarding yes\nPermitTTY no\nPermitRootLogin no\n")
            run("/usr/sbin/sshd", "-t", "-f", str(config))
            sshd = sp.Popen(["/usr/sbin/sshd", "-D", "-e", "-f", str(config)], start_new_session=True)
            known = client / "known"
            known.write_text(f"[127.0.0.1]:{port} "+hostkey.with_suffix(".pub").read_text())
            client_conf = client / "ssh-config"
            client_conf.write_text(
                f"Host disposition\nHostName 127.0.0.1\nPort {port}\nUser {user}\n"
                f"IdentityFile {clientkey}\nUserKnownHostsFile {known}\nGlobalKnownHostsFile /dev/null\n"
                "IdentityAgent none\nIdentitiesOnly yes\nBatchMode yes\nStrictHostKeyChecking yes\n"
                "ConnectTimeout 2\n")
            for p in (known, client_conf, clientkey, client):
                os.chown(p, uid, gid)
            def ready():
                assert sshd.poll() is None, "disposable OpenSSH exited"
                try:
                    with socket.create_connection(("127.0.0.1",port), timeout=.2):
                        return True
                except OSError:
                    return False
            wait_for(ready, 8)
            sp.run(lower + ["test-ssh", gateway, legacy, str(client_conf), dbdir], check=True, timeout=95)
        finally:
            if sshd:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(sshd.pid, signal.SIGTERM)
                sshd.wait(timeout=5)
            if server:
                server.shutdown()
                server.server_close()
            if pidfd is not None:
                with contextlib.suppress(ProcessLookupError):
                    signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                assert select.select([pidfd], [], [], 5)[0]
                os.close(pidfd)
            os.close(fd_dir)
            run("userdel", user)

if __name__ == "__main__":
    assert len(sys.argv) == 5
    main(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4])
