"""Disposable SSH/lease acceptance fixture. No production inputs or paths."""
import contextlib
import fcntl
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import signal
import socket
import socketserver
import sqlite3
import subprocess as sp
import sys
import tempfile
import threading
import time

operations = {"hold", "status", "legacy", "manual", "wait"}
token = re.compile(r"[a-f0-9]{16}")

def invoke(*args, **kwargs):
    return sp.run(args, check=True, text=True, capture_output=True, timeout=15, **kwargs)

def until(test):
    end = time.monotonic() + 12
    while time.monotonic() < end:
        result = test()
        if result:
            return result
        time.sleep(.05)
    raise RuntimeError("fixture condition timed out")

def mutate(db, job):
    with sqlite3.connect(db) as c:
        c.execute("INSERT OR IGNORE INTO charges VALUES(?, 127)", (job,))

def main(helper):
    assert os.getuid() == 0 and os.environ.get("SUDO_UID", "0") != "0"
    assert Path("/proc/1/comm").read_text().strip() == "systemd"
    assert not any(Path(p).exists() or Path(p).is_symlink() for p in (
        "/etc/kivastep-prod", "/var/lib/kivastep-prod", "/opt/kivastep-prod",
        "/run/kivastep-go-switch", "/opt/kivastep-go/bin/kivastep-stepplan-worker"))
    with tempfile.TemporaryDirectory(prefix="kivastep-ssh-fixture-", dir="/run") as raw:
        d = Path(raw)
        d.chmod(0o711)
        private = d / "private"
        private.mkdir(mode=0o700)
        db = private / "synthetic.sqlite"
        lock = private / "writer.lock"
        lock.touch(mode=0o600)
        with sqlite3.connect(db) as c:
            c.execute("CREATE TABLE charges(job TEXT PRIMARY KEY, consumed INTEGER)")
        def ledger():
            with sqlite3.connect(db) as c:
                return c.execute("SELECT job,consumed FROM charges ORDER BY job").fetchall()
        client = private / "client"
        host = private / "host"
        for key in [client, host]:
            invoke("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key))
        user = "ksf" + os.urandom(5).hex()
        try:
            pwd.getpwnam(user)
        except KeyError:
            pass
        else:
            raise RuntimeError("temporary user unexpectedly exists")
        invoke("useradd", "--system", "-U", "-M", "-d", "/", "-s", "/bin/sh", user)
        jobs = {}
        supervisor = None
        sshd = None
        held_go = None
        waiter = None
        try:
            who = pwd.getpwnam(user)
            # Password auth is disabled; only the temporary fixture key is accepted.
            # An unlocked random hash makes key auth independent of PAM defaults.
            import crypt
            invoke("usermod", "-p", crypt.crypt(os.urandom(24).hex(), crypt.mksalt(crypt.METHOD_SHA512)), user)
            sock = d / "control.sock"
            launcher = d / "forced.py"
            launcher.write_text(
                "import os,re,socket,sys\n"
                "cmd=os.environ.get('SSH_ORIGINAL_COMMAND','')\n"
                "if not re.fullmatch(r'(hold|status|legacy|manual|wait) [a-f0-9]{16}',cmd): sys.exit(126)\n"
                "with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as s:\n"
                " s.connect(sys.argv[1]); s.sendall((cmd+'\\n').encode())\n"
                " sys.stdout.write(s.makefile().read())\n")
            launcher.chmod(0o644)
            keys = d / "authorized"
            keys.write_text('restrict,command="/usr/bin/python3 -I ' + str(launcher)
                            + ' ' + str(sock) + '" ' + client.with_suffix(".pub").read_text())
            keys.chmod(0o644)
            mutex = threading.Lock()
            class Handler(socketserver.StreamRequestHandler):
                def handle(self):
                    raw = self.rfile.readline(128).decode("ascii").strip().split(" ")
                    if len(raw) != 2 or raw[0] not in operations or not token.fullmatch(raw[1]):
                        return
                    cmd, job = raw
                    process = None
                    with mutex:
                        record = jobs.get(job)
                        if cmd in {"hold","legacy"} and record is None:
                            fd = os.open(lock, os.O_RDWR | os.O_NOFOLLOW)
                            try:
                                try:
                                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                                except BlockingIOError:
                                    state = "blocked"
                                else:
                                    if cmd == "hold":
                                        process = sp.Popen(["sleep","30"], pass_fds=(fd,))
                                        jobs[job] = process
                                        state = "running"
                                    else:
                                        mutate(db,job)
                                        state = "completed"
                            finally:
                                os.close(fd)
                        elif cmd in {"status","wait"} and record is not None:
                            process = record
                            state = "running" if process.poll() is None else "terminated"
                        elif cmd == "manual" and held_go is not None and held_go.poll() is None:
                            # Operator RPC for this fixture only; not the Go gateway API.
                            mutate(db,job)
                            state = "completed"
                        else:
                            state = "blocked"
                    if cmd == "wait" and process is not None:
                        process.wait(timeout=32)
                        state = "terminated"
                    try:
                        self.wfile.write((json.dumps({"job":job,"state":state,
                            "exit":process.poll() if process is not None else None})+"\n").encode())
                    except BrokenPipeError:
                        pass
            class Supervisor(socketserver.ThreadingUnixStreamServer):
                daemon_threads = True
            supervisor = Supervisor(str(sock), Handler)
            os.chown(sock, 0, who.pw_gid)
            sock.chmod(0o660)
            thread = threading.Thread(target=supervisor.serve_forever, daemon=True)
            thread.start()
            with socket.socket() as port_sock:
                port_sock.bind(("127.0.0.1",0))
                port = port_sock.getsockname()[1]
            config = private/"sshd.conf"
            config.write_text(f"Port {port}\nListenAddress 127.0.0.1\nHostKey {host}\n"
                f"PidFile {private}/sshd.pid\nAllowUsers {user}\nAuthorizedKeysFile {keys}\n"
                "StrictModes yes\nPasswordAuthentication no\nKbdInteractiveAuthentication no\n"
                "PubkeyAuthentication yes\nAuthenticationMethods publickey\nUsePAM no\n"
                "DisableForwarding yes\nPermitTTY no\nPermitRootLogin no\n")
            invoke("/usr/sbin/sshd", "-t", "-f", str(config))
            sshd = sp.Popen(["/usr/sbin/sshd","-D","-e","-f",str(config)], start_new_session=True)
            known = private/"known"
            known.write_text(f"[127.0.0.1]:{port} "+host.with_suffix(".pub").read_text())
            ssh = ["ssh","-F","/dev/null","-oBatchMode=yes","-oIdentitiesOnly=yes",
                "-oStrictHostKeyChecking=yes",f"-oUserKnownHostsFile={known}",
                "-oConnectTimeout=2","-i",str(client),"-p",str(port),f"{user}@127.0.0.1"]
            def call(cmd):
                return json.loads(invoke(*ssh, cmd).stdout)
            def ready():
                r = sp.run(ssh + ["status 0000000000000000"], capture_output=True, timeout=3)
                return r.returncode == 0
            until(ready)
            assert call("hold 0000000000000001")["state"] == "running"
            waiter = sp.Popen(ssh + ["wait 0000000000000001"], stdout=sp.DEVNULL)
            time.sleep(.25)
            assert waiter.poll() is None
            waiter.kill()
            waiter.wait(timeout=3)
            assert call("status 0000000000000001")["state"] == "running"
            assert sp.run([helper,str(lock)],input="",text=True,timeout=3).returncode == 73
            assert ledger() == []
            jobs["0000000000000001"].send_signal(signal.SIGTERM)
            until(lambda: call("status 0000000000000001")["exit"] == -signal.SIGTERM)
            held_go = sp.Popen([helper,str(lock)],stdin=sp.PIPE,stdout=sp.PIPE,text=True)
            assert held_go.stdout.readline().strip() == "ready"
            assert sp.run(ssh + ["sudo -n python3"],capture_output=True,timeout=5).returncode == 126
            assert sp.run(["runuser","-u",user,"--","sudo","-n","/usr/bin/python3","--version"],
                          capture_output=True,timeout=5).returncode != 0
            assert sp.run(["runuser","-u",user,"--","test","-w",str(db)],
                          capture_output=True,timeout=5).returncode != 0
            assert call("legacy 0000000000000002")["state"] == "blocked"
            assert ledger() == []
            for _ in range(2):
                assert call("manual 0000000000000003")["state"] == "completed"
            assert ledger() == [("0000000000000003",127)]
            held_go.communicate(input="",timeout=5)
            assert held_go.returncode == 0
            assert call("legacy 0000000000000004")["state"] == "completed"
            assert ledger() == [("0000000000000003",127),("0000000000000004",127)]
            print(json.dumps({"real_ssh":True,"dead_client_remote_running":True,
                "go_lease_contender_blocked_then_acquired":True,"old_ssh_command_denied":True,
                "direct_sudo_denied":True,"delayed_legacy_no_write":True,
                "synthetic_operator_exactly_once":True,"scope":"synthetic job and Go lease helper, not gateway or live permissions"}))
        finally:
            for proc in [waiter,held_go,*jobs.values()]:
                if proc is not None and proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
            if sshd is not None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(sshd.pid, signal.SIGTERM)
                sshd.wait(timeout=5)
            if supervisor is not None:
                supervisor.shutdown()
                supervisor.server_close()
            invoke("userdel",user)

if __name__ == "__main__":
    assert len(sys.argv) == 2 and Path(sys.argv[1]).is_absolute()
    main(sys.argv[1])
