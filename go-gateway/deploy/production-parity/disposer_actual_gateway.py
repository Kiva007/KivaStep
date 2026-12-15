#!/usr/bin/env python3
"""Synthetic-only contention between the actual staged Go gateway and legacy callback."""
import contextlib
import fcntl
import hashlib
import http.client
import json
import os
from pathlib import Path
import select
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
SOURCE_HASH = "b22176c58fd8f22f48cc7af0b5b71aa607a14a9c0dc9a5a4c02ab3dce21ebad4"
BASE_HASH = "42ce041a282d0d4a1686c727aad8fb277d5da5cbb896745f9765376e00a32256"
LEDGER_HASH = "5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492"
GATEWAY_HASH = "5e1c14361570c1f16b4ec689ebbb518878d25b46"
MARKER = b"KivaStep stateproof database (synthetic only)\n"
LOCKS = ("state.sqlite.lock", ".kivastep-stateproof.writer.lock")
JOB_LOCKS = LOCKS[1:]  # Python daemon owns the first; Go owns both.
LEGACY_GATEWAY_HASH = "a4626eb4d01b26759e7244ee30a80e47e001c43024222b3e03a03625c349921a"
BUSY = 73
AMBIGUOUS = 74


def sha(data):
    return hashlib.sha256(data).hexdigest()


def check_isolation():
    if (not __debug__ or os.getuid() == 0 or os.geteuid() != os.getuid()
            or {name for _, name in socket.if_nameindex()} != {"lo"}
            or any(Path(path).exists() or Path(path).is_symlink() for path in (
                    "/etc/kivastep-prod", "/var/lib/kivastep-prod", "/opt/kivastep-prod",
                    "/run/kivastep-go-switch", "/opt/kivastep-go/bin/kivastep-stepplan-worker"))):
        raise SystemExit("refused: requires assertions, non-root and disposable loopback-only namespace")
    os.umask(0o077)


def inode(info):
    return [info.st_dev, info.st_ino]


def check_state(state):
    assert state.parent == Path("/tmp") and state.name.startswith("kivastep-stateproof-disposer-")
    assert state.resolve(strict=True) == state
    info = state.stat()
    assert info.st_uid == os.getuid() and stat.S_IMODE(info.st_mode) == 0o700
    assert (state / ".kivastep-stateproof").read_bytes() == MARKER
    for name in ("state.sqlite", "legacy-redacted.py"):
        info = (state / name).lstat()
        assert stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid() and info.st_nlink == 1
        assert stat.S_IMODE(info.st_mode) == 0o600


@contextlib.contextmanager
def owned_locks(state):
    check_state(state)
    with contextlib.ExitStack() as closer:
        fds = []
        for name in JOB_LOCKS:  # shared job fence acquired second by withFixtureGatewayWriter
            p = state / name
            fd = os.open(p, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
            closer.callback(os.close, fd)
            s = os.fstat(fd)
            assert stat.S_ISREG(s.st_mode) and s.st_uid == os.getuid() and s.st_nlink == 1
            assert stat.S_IMODE(s.st_mode) == 0o600 and s.st_size == 0
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fds.append(fd)
        verify_fds(state, fds)
        yield fds


def verify_fds(state, fds):
    hashes = [inode(os.fstat(fd)) for fd in fds]
    assert hashes == [inode((state / name).lstat()) for name in JOB_LOCKS]
    return hashes


def open_db(state, mode):
    return contextlib.closing(sqlite3.connect((state / "state.sqlite").as_uri() + "?mode=" + mode, uri=True))


def evidence(state):
    db = state / "state.sqlite"
    with open_db(state, "ro") as conn:
        return (inode(db.stat()), conn.execute(
            "SELECT id, status, reserved, consumed, credits, prompt_tokens, completion_tokens FROM requests ORDER BY id"
        ).fetchall(), conn.execute("SELECT * FROM audit ORDER BY rowid").fetchall(),
            conn.execute("SELECT * FROM request_cache ORDER BY request_id").fetchall(),
            sorted(p.name for p in (state / "backup").glob("*")))


def callback(state):
    check_state(state)
    db = state / "state.sqlite"
    with open_db(state, "ro") as conn:
        dispatch = conn.execute("SELECT 1 FROM sqlite_schema WHERE name='go_dispatch'").fetchone()
        if dispatch and conn.execute(
                "SELECT 1 FROM go_dispatch WHERE phase='send_intent' LIMIT 1").fetchone():
            return AMBIGUOUS
    source = (state / "legacy-redacted.py").read_bytes()
    assert sha(source) == SOURCE_HASH
    sys.argv[:] = ["synthetic-disposer", str(db)]
    ns = {"__name__": "synthetic_disposer"}
    exec(compile(source, "redacted-legacy-disposer", "exec"), ns)
    assert ns["DB"] == str(db)
    ns["BACKUP_DIR"] = str(state / "backup")
    return ns["main"]()


def wait_for(check, seconds=12):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(.04)
    raise RuntimeError("fixture barrier timed out")


def worker(state, mode, args):
    if mode == "descendant":
        fds = [int(n) for n in args]
        check_state(state)
        check = verify_fds(state, fds)
        # Verify inherited descriptors really hold the locks via an independent open.
        try:
            with owned_locks(state):
                raise AssertionError("descendant should have inherited an active lease")
        except BlockingIOError:
            pass
        (state / "descendant-ready.next").write_text(json.dumps({"pid": os.getpid(), "locks": check}))
        (state / "descendant-ready.next").rename(state / "descendant-ready")
        wait_for(lambda: (state / "complete").is_file())
        result = callback(state)
        (state / "descendant-result").write_text(str(result))
        return result
    try:
        with owned_locks(state) as fds:
            if mode == "detach":
                with (state / "descendant.log").open("xb") as log:
                    subprocess.Popen(
                        [sys.executable, "-IB", __file__, "descendant", str(state), *(str(fd) for fd in fds)],
                        pass_fds=fds, start_new_session=True, stdin=subprocess.DEVNULL,
                        stdout=log, stderr=subprocess.STDOUT)
                return 0
            assert mode == "callback"
            return callback(state)
    except BlockingIOError:
        return BUSY


def run(argv, **kwargs):
    return subprocess.run(argv, timeout=20, check=True, text=True, **kwargs)


def prepare(state, legacy, deployment=False):
    base = ROOT / "auto_dispose_unknown.py"
    assert sha(base.read_bytes()) == BASE_HASH
    patch = ROOT / "go-gateway/experiments/stateproof/testdata/live_disposer_d4e1ba16.patch"
    red = subprocess.check_output(["patch", "--batch", "--fuzz=0", "-s", "-o", "-", str(base), str(patch)], timeout=10)
    assert sha(red) == SOURCE_HASH
    if not deployment:
        g = ROOT / "go-gateway/experiments/stateproof/cmd/kivastep-go-fixture/main.go"
        gdata = g.read_bytes()
        assert hashlib.sha1(f"blob {len(gdata)}\0".encode()+gdata).hexdigest() == GATEWAY_HASH
    (state / "legacy-redacted.py").write_bytes(red)
    (state / ".kivastep-stateproof").write_bytes(MARKER)
    for name in LOCKS:
        (state / name).touch(mode=0o600, exist_ok=False)
    assert sha((legacy / "ledger.py").read_bytes()) == LEDGER_HASH
    sys.path.insert(0, str(legacy))
    from ledger import Ledger
    keyfile = state / "fixture-enc"
    keyfile.write_bytes(bytes([1])*32)
    ledger = Ledger(state / "state.sqlite", keyfile)
    member, key = ledger.create("private-synthetic-member", 1000000)
    req = ledger.reserve(member, key, "step-5", 200000)
    ledger.finish(req, "unknown", latency_ms=1000, settle_reason="upstream_timeout")
    with open_db(state, "rw") as c, c:
        c.execute("""UPDATE requests SET probe_delta=127, probe_status='ok',
          probe_pre_remaining=9000, probe_post_remaining=8873, probe_other_credits=0 WHERE id=?""", (req,))
        c.execute("""INSERT INTO frame_observations
          (request_id,kind,frame_no,usage_input,usage_output,usage_cached,observed_at_ms)
          VALUES (?, 'usage', 1, 200, 1, 0, 1)""", (req,))
    run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
         "-days", "1", "-out", str(state/"mock-ca.pem"), "-keyout", str(state/"mock.pem")],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return ledger, member, key, req


def health(port, mode=None):
    rpc = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        rpc.request("GET", "/healthz")
        response = rpc.getresponse()
        assert response.status == 200
        body = json.load(response)
        if mode is not None:
            assert body["mode"] == mode
    finally:
        rpc.close()


@contextlib.contextmanager
def legacy_serving(legacy, state):
    for name, contents in [("fixture-upstream", "synthetic-provider-fixture-not-a-secret"),
                           ("fixture-admin", "legacy-disposition-fixture-password")]:
        (state / name).write_text(contents)
    assert sha((legacy / "gateway.py").read_bytes()) == LEGACY_GATEWAY_HASH
    ready = state / "legacy-ready"
    ready.unlink(missing_ok=True)
    env = dict(PATH="/usr/bin:/bin", HOME=str(state), LANG="C.UTF-8", TZ="UTC")
    args = [sys.executable, "-B", str(legacy / "gateway.py"), "--port", "0",
            "--state", str(state / "state.sqlite"), "--upstream-key-file", str(state / "fixture-upstream"),
            "--admin-password-file", str(state / "fixture-admin"), "--key-encryption-file",
            str(state / "fixture-enc"), "--ready-file", str(ready)]
    with (state / "legacy-process.log").open("ab") as log:
        proc = subprocess.Popen(args, cwd=state, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            def port():
                assert proc.poll() is None, (state / "legacy-process.log").read_text()
                value = ready.read_text().strip() if ready.exists() else ""
                return int(value) if value.isdecimal() else None
            health(wait_for(port))
            with (state / LOCKS[0]).open("r+b") as lock, contextlib.suppress(BlockingIOError):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                raise AssertionError("pinned Python gateway does not own the daemon lock")
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                raise


def test(gateway, legacy, ssh_config=None, state_override=None):
    workspace = (contextlib.nullcontext(state_override) if ssh_config else
                 tempfile.TemporaryDirectory(prefix="kivastep-stateproof-disposer-", dir="/tmp"))
    with workspace as raw:
        state = Path(raw)
        deployment = gateway.name == "kivastep-gateway"
        ledger, member, key, req = prepare(state, legacy, deployment=deployment)
        start = evidence(state)
        locks = [inode((state/name).stat()) for name in LOCKS]
        if deployment:
            cfg = state / "gateway-deployment.json"
            fd = os.open(cfg, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as out:
                json.dump({"mode":"isolated-fixture","listen":"127.0.0.1:0",
                           "isolated_state_dir":raw,"isolated_tls_mock":"127.0.0.1:1"}, out)
            go = [str(gateway), "-config", str(cfg)]
        else:
            go = [str(gateway), "-state-dir", raw, "-listen", "127.0.0.1:0", "-mock", "127.0.0.1:1"]
        if ssh_config:
            ssh = ["ssh", "-F", ssh_config, "disposition"]
            rejected = subprocess.run(ssh + ["sudo -n python3"], text=True, capture_output=True, timeout=5)
            assert rejected.returncode == 126, rejected
            invoke = lambda mode: ssh + [mode]
            def remote_state():
                return json.loads(run(ssh + ["status"], stdout=subprocess.PIPE).stdout)["state"]
        else:
            invoke = lambda mode: [sys.executable, "-IB", __file__, mode, raw]
        ready = state / "descendant-ready"
        with legacy_serving(legacy, state) as old:
            if ssh_config:
                client = subprocess.Popen(invoke("detach"), stdout=subprocess.DEVNULL)
                try:
                    wait_for(lambda: remote_state() == "running")
                    assert client.poll() is None
                    # This is the original submission channel, not a separate waiter.
                    client.kill()
                    assert client.wait(timeout=5) == -signal.SIGKILL
                    assert remote_state() == "running"
                finally:
                    if client.poll() is None:
                        client.kill()
                        client.wait(timeout=5)
            else:
                run(invoke("detach"))
            wait_for(lambda: ready.is_file() and ready.stat().st_size > 0)
            child = json.loads(ready.read_text())
            assert child["locks"] == locks[1:]
            assert old.poll() is None and evidence(state) == start
        pidfd = os.pidfd_open(child["pid"])
        with contextlib.ExitStack() as close:
            close.callback(os.close, pidfd)
            def stop_orphan():
                if not select.select([pidfd], [], [], 0)[0]:
                    with contextlib.suppress(ProcessLookupError):
                        signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                    assert select.select([pidfd], [], [], 5)[0]
            close.callback(stop_orphan)
            assert not select.select([pidfd], [], [], 0)[0]
            with (state / LOCKS[0]).open("r+b") as available:
                fcntl.flock(available, fcntl.LOCK_EX | fcntl.LOCK_NB)
            blocked = subprocess.run(go, text=True, capture_output=True, timeout=10, check=False)
            assert blocked.returncode == 1 and blocked.stdout == "", blocked
            assert "synthetic SQLite writer already active" in blocked.stderr, blocked
            assert evidence(state) == start
            with legacy_serving(legacy, state) as old:
                (state / "complete").touch()
                assert select.select([pidfd], [], [], 15)[0], "orphan writer process has not terminated"
                assert (state / "descendant-result").read_text() == "0"
                if ssh_config:
                    assert remote_state() == "terminated"
                assert old.poll() is None
        settled = evidence(state)
        assert (settled[0] == start[0] and settled[1] == [(req,"settled",200000,127,127.0,None,None)]
                and settled[2:4] == start[2:4] and len(settled[4]) == 1), settled
        proc = subprocess.Popen(go, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            assert select.select([proc.stdout], [], [], 12)[0], "Go readiness timed out"
            line = proc.stdout.readline().strip()
            assert line.startswith("READY http://127.0.0.1:"), (line, proc.poll())
            port = int(line.rsplit(":", 1)[-1])
            rpc = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
            try:
                rpc.request("GET", "/healthz")
                response = rpc.getresponse()
                assert response.status == 200 and json.load(response)["mode"] == "synthetic-go-fixture"
            finally:
                rpc.close()
            process_locks = []
            for fd in Path(f"/proc/{proc.pid}/fd").iterdir():
                try:
                    process_locks.append(inode(fd.stat()))
                except FileNotFoundError:
                    continue
            assert all(lock in process_locks for lock in locks), (locks, process_locks)
            blocked = subprocess.run(invoke("callback"), timeout=10, check=False)
            assert blocked.returncode == BUSY and evidence(state) == settled, blocked
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
            try:
                _, errors = proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.communicate()
                raise
        assert proc.returncode == 0, errors
        run(invoke("callback"), stdout=subprocess.DEVNULL)
        assert evidence(state) == settled  # a clean repeated invocation cannot settle twice
        rid = ledger.reserve(member, key, "step-5", 200000)
        ledger.finish(rid, "unknown", settle_reason="restart")
        with open_db(state, "rw") as conn, conn:
            # The gateway is already stopped. Model a committed ambiguity only;
            # this deliberately does not simulate an upstream delivery or replay.
            conn.execute("CREATE TABLE IF NOT EXISTS go_dispatch(request_id TEXT PRIMARY KEY, phase TEXT)")
            have = {r[1] for r in conn.execute("PRAGMA table_info(go_dispatch)")}
            assert have >= {"request_id", "phase"}
            conn.execute("INSERT INTO go_dispatch(request_id,phase) VALUES (?, 'send_intent')", (rid,))
        ambiguous = evidence(state)
        blocked = subprocess.run(invoke("callback"), timeout=10, check=False)
        assert blocked.returncode == AMBIGUOUS and evidence(state) == ambiguous
        assert [inode((state/name).stat()) for name in LOCKS] == locks
        print(json.dumps({"actual_go_gateway_healthz":200,"gateway_stable_lock_dev_inodes":locks,
            "shared_job_lock_dev_inode":locks[1],"legacy_daemon_and_guarded_disposer_coexisted":True,
            "launcher_exited_child_held_lease":True,"orphan_termination_confirmed_pidfd":True,
            "go_blocked_before_ready":True,"legacy_blocked_no_mutation_while_go_active":True,
            "legacy_redacted_settled_once":127,"same_database_inode":True,
            "ambiguous_dispatched_hold_unchanged":True,"legacy_exact_source":False,
            "real_ssh_in_this_test":bool(ssh_config),"original_ssh_client_killed_before_writer_exit":bool(ssh_config),
            "legacy_privileged_ssh_command_rejected":bool(ssh_config),"deployment_config_entry":deployment, "gateway_sha256":sha(gateway.read_bytes()), "production_cutover":False}))


if __name__ == "__main__":
    check_isolation()
    mode, *args = sys.argv[1:]
    if mode == "test":
        assert len(args) == 2
        test(Path(args[0]).resolve(strict=True), Path(args[1]).resolve(strict=True))
    elif mode == "test-ssh":
        assert len(args) == 4
        test(Path(args[0]).resolve(strict=True), Path(args[1]).resolve(strict=True), args[2], args[3])
    else:
        assert mode in {"callback", "detach", "descendant"}
        raise SystemExit(worker(Path(args[0]), mode, args[1:]))
