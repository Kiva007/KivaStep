"""Run ONLY inside the disposable bubblewrap /run and no-network sandbox."""
import os
from pathlib import Path
import queue
import signal
import socket
import stat
import struct
import subprocess
import sys
import threading
import time

# Prove our runtime is private before starting the fixed-path production binary.
assert Path("/run/kivastep-go/.kivastep-acceptance-sentinel").read_bytes() == b"fixture\n"
if str(os.stat("/proc/self/ns/net").st_ino) == sys.argv[2]:
    raise SystemExit("refusing to start worker in caller's network namespace")
path = Path("/run/kivastep-go/chat.sock")
assert not path.exists()
lines = queue.Queue()
with subprocess.Popen([sys.argv[1]], stderr=subprocess.PIPE, text=True) as process:
    def read():
        for line in process.stderr:
            lines.put(line.strip())

    threading.Thread(target=read, daemon=True).start()

    def expect(fragment, seconds=3):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                line = lines.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                break
            if line.endswith(fragment):
                return
        raise AssertionError("worker did not emit expected diagnostic " + fragment)

    def report():
        process.send_signal(signal.SIGUSR1)
        return next_worker_count()

    def next_worker_count():
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            try:
                line = lines.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                break
            if "worker sessions_active=" in line:
                return int(line.rsplit("=", 1)[1])
        raise AssertionError("missing exact-binary SIGUSR1 drain diagnostic")

    try:
        expect("worker ready")
        assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
        assert path.parent.stat().st_uid == os.geteuid()
        assert stat.S_ISSOCK(path.stat().st_mode) and stat.S_IMODE(path.stat().st_mode) == 0o600
        assert path.stat().st_uid == os.geteuid()
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(2)
            conn.connect(str(path))
            assert struct.unpack("3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[1] == os.geteuid()
            # Wait for acceptance deterministically using the actual production
            # hello, which has no credential, body or dispatch. Then held open.
            hello = b"kivastep/step-plan/production/chat/v2"
            conn.sendall(struct.pack("!BI", 8, len(hello)) + hello)
            if conn.recv(1, socket.MSG_PEEK) != bytes([9]):
                raise AssertionError("production worker did not accept the credential-free hello")
            assert report() == 1
        deadline = time.monotonic() + 2
        while report() != 0:
            if time.monotonic() >= deadline:
                raise AssertionError("worker did not drain closed session")
            time.sleep(.05)
        time.sleep(.1)
        assert report() == 0
        process.terminate()
        expect("worker drained")
        assert process.wait(timeout=3) == 0
        print("PASS binary private socket/peer, SIGUSR1 1→0→0, SIGTERM drained; no Start sent")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=3)
