"""Disposable same-artifact scheduled caller witness, with no external network."""
import contextlib
import fcntl
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time


def cli(go, sock, cycle, page, pages):
    return [str(go), "-scheduler-socket", str(sock), "-scheduler-cycle", cycle,
            "-scheduler-page-size", str(page), "-scheduler-max-pages", str(pages)]


def lost_receipt(go, base, backend, env):
    # Do not change the opened state directory metadata. The Go loader
    # deliberately fences parent-directory link/inode changes during serving.
    with tempfile.TemporaryDirectory(prefix="ks-scheduler-relay-", dir="/tmp") as directory:
        return lost_receipt_at(go, Path(directory) / "scheduler.sock", backend, env)


def lost_receipt_at(go, path, backend, env):
    seen, errors = [], []
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as relay:
        relay.bind(str(path))
        os.chmod(path, 0o600)
        relay.listen(4)
        relay.settimeout(4)
        def forward():
            try:
                for i in range(5):
                    client, _ = relay.accept()
                    with client, client.makefile("rb") as source, socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as upstream:
                        client.settimeout(4)
                        upstream.settimeout(4)
                        body = source.readline(1024)
                        seen.append(json.loads(body))
                        if i == 2:
                            continue  # command was lost before reaching the serving process
                        upstream.connect(str(backend))
                        upstream.sendall(body)
                        with upstream.makefile("rb") as response:
                            reply = response.readline(2048)
                        if i == 0:
                            assert json.loads(reply)["state"] == "completed", (reply, os.geteuid())
                        else:
                            client.sendall(reply)
            except BaseException as ex:
                errors.append(repr(ex))
            finally:
                relay.close()
        worker = threading.Thread(target=forward, daemon=True)
        worker.start()
        try:
            out = subprocess.run(cli(go,path,"nginx-caller",1,4),env=env,capture_output=True,timeout=40)
        except subprocess.TimeoutExpired as ex:
            raise AssertionError(("scheduled caller timed out",seen,errors,ex.stderr)) from ex
        worker.join(timeout=8)
        assert not worker.is_alive() and not errors and out.returncode==0, (seen,errors,out.stderr)
    assert [x["op"] for x in seen]==["submit","query","submit","query","submit"], seen
    assert seen[0]["job_id"]==seen[1]["job_id"] and seen[2]["job_id"]!=seen[0]["job_id"]
    assert seen[2]["job_id"]==seen[3]["job_id"]==seen[4]["job_id"]
    report = json.loads(out.stdout)
    assert report["done"] and report["pages"]==2 and report["settled"]==1 and report["recovered_receipts"]==2, report
    repeat = subprocess.run(cli(go,backend,"nginx-caller",1,4),env=env,check=True,capture_output=True,timeout=10)
    repeated = json.loads(repeat.stdout)
    assert dict(report,recovered_receipts=0)==repeated
    return report


def scheduled_drain(go, db, sock, daemon, job_lock, member, env):
    row_id = "fixture-scheduled-drain"
    with sqlite3.connect(db) as c:
        c.execute("""INSERT INTO requests
(id,member_id,period,model,reserved,status,at,settle_reason)
VALUES (?,?,'2001-01','step-5',99,'unknown','2001-01-01T00:00:30+00:00','no_frames_no_usage')""", (row_id,member))
    def accepted():
        server_fds = set()
        for entry in Path(f"/proc/{daemon.pid}/fd").iterdir():
            try:
                server_fds.add(os.readlink(entry))
            except FileNotFoundError:
                pass
        with open(f"/proc/{daemon.pid}/net/unix",encoding="ascii") as rows:
            return any(len(c)>=8 and c[5]=="03" and c[7]==str(sock) and f"socket:[{c[6]}]" in server_fds
                       for c in (line.split() for line in rows))
    def held(path):
        with path.open("rb") as f:
            try:
                fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            return False

    with contextlib.closing(sqlite3.connect(db, timeout=3)) as blocker:
        blocker.execute("BEGIN IMMEDIATE")
        with subprocess.Popen(cli(go,sock,"nginx-drain",2,2),env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE) as caller:
            try:
                deadline=time.monotonic()+3
                while not accepted():
                    assert time.monotonic()<deadline and caller.poll() is None, "scheduler was not admitted"
                    time.sleep(.01)
                daemon.terminate()
                time.sleep(.12)
                assert caller.poll() is None and daemon.poll() is None
                assert held(Path(str(db)+".lock")) and held(job_lock)
                assert blocker.execute("SELECT status FROM requests WHERE id=?", (row_id,)).fetchone()==("unknown",)
                blocker.rollback()
                out,err=caller.communicate(timeout=8)
                assert caller.returncode==0, err
            finally:
                blocker.rollback()
                if caller.poll() is None:
                    caller.kill()
                    caller.wait(timeout=3)
    report=json.loads(out)
    assert report["done"] and report["pages"]==1 and report["released"]==1,report
    with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as c:
        assert c.execute("SELECT status,consumed FROM requests WHERE id=?", (row_id,)).fetchone()==("released",None)
    return report
