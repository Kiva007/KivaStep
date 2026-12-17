"""Part of the isolated synthetic rehearsal. Not a production management utility."""
import contextlib
import fcntl
import http.client
import http.server
import json
import os
from pathlib import Path
import signal
import runpy
import sqlite3
import ssl
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
import threading


def run_handoff(g, local):
    base, go, db = g["base"], g["go_bin"], g["state"]
    release_rehearsal = g["release_rehearsal"]
    assert base == Path("/var/lib/kivastep-prod") if release_rehearsal else (base.parent == Path("/tmp") and base.name.startswith("kivastep-stateproof-"))
    assert go.is_file() and not go.is_symlink()
    rows, req, wait = g["rows"], g["request"], g["wait_for"]
    def rows():
        with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as c:
            return c.execute("SELECT status,consumed,settle_reason FROM requests WHERE model='step-5' AND (settle_reason='stream_done_usage' OR status='inflight') ORDER BY rowid").fetchall()
    def dispatch_schema():
        with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as c:
            return c.execute("SELECT sql FROM sqlite_schema WHERE name='go_dispatch'").fetchone()

    stopped, first = g["release"], g["saw_first"]
    posts, probes = g["posts"], g["quota_reads"]
    py_args, env = local["args"], local["env"]
    old, edge = local["gateway"], local["proxy"]
    payload, headers = local["payload"], local["headers"]
    settled = ("settled", 394, "stream_done_usage")
    assert rows() == [settled] and old.poll() is None and dispatch_schema() is None
    assert req(19091, "GET", "/mode")[0] == 202
    observed_audio_intent = set()
    audio_routes = {
        "/step_plan/v1/audio/asr/sse": "stepaudio-2.5-asr",
        "/step_plan/v1/audio/speech": "stepaudio-2.5-tts",
    }

    class DispatchOrigin(g["Origin"]):
        def do_GET(self):
            assert self.headers.get("Host") == "api.stepfun.com"
            return super().do_GET()

        def do_POST(self):
            assert self.headers.get("Host") == "api.stepfun.com"
            if self.path in audio_routes:
                model = audio_routes[self.path]
                with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as c:
                    states = c.execute(
                        "SELECT r.status,d.phase FROM requests r JOIN go_dispatch d ON r.id=d.request_id "
                        "WHERE r.model=? ORDER BY r.rowid",
                        (model,),
                    ).fetchall()
                assert states == [("inflight", "send_intent")], (model, states)
                observed_audio_intent.add(model)
            return super().do_POST()

    assert {x[4][0] for x in socket.getaddrinfo("api.stepfun.com", 443, family=socket.AF_UNSPEC,
                                               type=socket.SOCK_STREAM)} == {"127.0.0.1"}
    fixed_sni = []
    fixed_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    fixed_tls.load_cert_chain(g["cert"], g["priv"])
    def inspect_sni(_, name, _context):
        if name != "api.stepfun.com":
            return ssl.ALERT_DESCRIPTION_UNRECOGNIZED_NAME
        fixed_sni.append(name)
        return None
    fixed_tls.set_servername_callback(inspect_sni)
    direct = http.server.ThreadingHTTPServer(("127.0.0.1", 443), DispatchOrigin)
    direct.socket = fixed_tls.wrap_socket(direct.socket, server_side=True)
    threading.Thread(target=direct.serve_forever, daemon=True).start()
    config = base / "deployment-fixture.json"
    credential_dir = Path("/etc/kivastep-prod") if release_rehearsal else base / "credentials"
    if not release_rehearsal:
        credential_dir.mkdir(mode=0o700)
    for basename, value in {"stepfun.key":g["upstream"].read_text().strip().encode()+b"\n",
                            "admin.password":g["http_proof"]["ADMIN"].strip().encode()+b"\n",
                            "key-encryption.key":g["enc"].read_bytes()}.items():
        secret = credential_dir / basename
        secret.write_bytes(value)
        assert secret.stat().st_mode & 0o777 == 0o600
    release_config = {"mode":"release","listen":"127.0.0.1:8775","release":{
        "enable_production":True,"state_directory":str(base),"credentials_directory":str(credential_dir),
        "public_host":g["RELEASE_HOST"],"admin_password_file":str(credential_dir/"admin.password"),
        "operator_uid":os.geteuid(),"operator_gid":os.getegid(),"audio_member_ids":[g["member"]]}}
    config.write_text(json.dumps(release_config if release_rehearsal else {"mode":"isolated-installed","listen":"127.0.0.1:0",
        "isolated_installed":{"state_root":str(base),"mock_tls":f"127.0.0.1:{direct.server_port}",
                              "rehearse_release_identity":True,"rehearse_fixed_origin":True,"rehearse_scheduler":True,"audio_member_ids":[g["member"]]},
        "isolated_audio_chat":True,"isolated_realtime":True}))
    assert config.stat().st_mode & 0o777 == 0o600
    jobs = Path("/run/kivastep-release/operator") if release_rehearsal else base / "scheduled-operator"
    if not release_rehearsal:
        jobs.mkdir(mode=0o700)
    manual_sock = jobs / "disposition.sock"
    manual_id = "fixture-manual-no-usage"
    job_lock = base / ".kivastep-stateproof.writer.lock"
    job_lock.touch(mode=0o600, exist_ok=False)
    sock = jobs / "scheduler.sock"
    row_id = "fixture-scheduled-no-usage"
    caller_proof = runpy.run_path(str(Path(__file__).resolve().parent / "scheduler-caller-proof.py"))
    def private_call(body, target):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(6)
            conn.connect(str(target))
            conn.sendall(json.dumps(body).encode()+b"\n")
            with conn.makefile("rb") as data:
                return json.loads(data.readline(2048))
    def scheduled_witness():
        with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as c:
            row = c.execute("SELECT status,consumed FROM requests WHERE id=?", (row_id,)).fetchone()
            audits = c.execute("SELECT count(*) FROM audit WHERE action='auto_settle' AND member_id=?", (g["member"],)).fetchone()[0]
            receipts = c.execute("SELECT count(*) FROM go_disposition_jobs").fetchone()[0]
            return row, audits, receipts

    go_args = [str(go), "-config", str(config)]
    go_env = {"PATH":"/usr/bin:/bin", "HOME":str(base), "TZ":"UTC", "LANG":"C.UTF-8",
              "GODEBUG":"netdns=go", "SSL_CERT_FILE":str(g["cert"])}
    try:
        # Run only against a pin whose common-lock and startup refusals passed preflight.
        # New contender MUST refuse before boot, while the old Python still owns .lock.
        busy = subprocess.run(go_args, env=go_env, cwd=base, timeout=5, capture_output=True)
        assert busy.returncode != 0 and b"READY" not in busy.stdout
        assert b"release writer exclusion is not established" in busy.stderr, busy.stderr[-500:]
        assert rows() == [settled] and len(posts) == 1 and not probes and dispatch_schema() is None
        old.terminate()
        old.wait(timeout=6)
        # Synthetic-only pre-activation seed with the old gateway stopped.
        assert (release_rehearsal or base.name.startswith("kivastep-stateproof-")) and not sock.exists() and not manual_sock.exists()
        with contextlib.closing(sqlite3.connect(db)) as c:
            with c:
                c.execute("""INSERT INTO requests
(id,member_id,period,model,reserved,status,at,settle_reason,probe_delta,probe_status,probe_pre_remaining,probe_post_remaining)
VALUES (?,?,'2001-01','step-5',192,'unknown','2001-01-01T00:00:01+00:00','upstream_timeout',127,'ok',800001,799874)""",
                          (row_id,g["member"]))
                if release_rehearsal:
                    c.execute("""INSERT INTO requests
(id,member_id,period,model,reserved,status,at,settle_reason,probe_delta,probe_status,probe_pre_remaining,probe_post_remaining)
VALUES (?, ?, '2001-01', 'step-5', 192, 'unknown', '2001-01-01T00:00:02+00:00','upstream_timeout',129,'ok',720001,719872)""",(manual_id,g["member"]))

        def guarded_db_lock():
            with Path(str(db)+".lock").open("a") as f:
                try:
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return True
                return False

        release_port = None
        def edge_mode(port, closed):
            gate = base / "admission.closed"
            if closed:
                gate.touch(exist_ok=False)
            else:
                assert gate.exists() and ("inflight" not in [r[0] for r in rows()])
                # New-worker readiness alone does not retire the old accept socket.
                # All generations see the same per-request gate. Keep it closed until
                # every previously accepting worker has exited, not merely until one
                # probe happens to hit a worker with the new backend.
                children = Path(f"/proc/{edge.pid}/task/{edge.pid}/children")
                prior = set(children.read_text().split())
                assert prior
                g["write_config"](port, False, identity_rehearsal=(port == release_port))
                edge.send_signal(signal.SIGHUP)
                def fresh_generation():
                    current = set(children.read_text().split())
                    return bool(current) and current.isdisjoint(prior)
                wait(fresh_generation, "old Nginx worker still active; gate stays closed")
                assert req(19091, "GET", "/mode")[0] == 202
                gate.unlink()
            wait(lambda: req(19091, "GET", "/mode")[0] == (202 if closed else 204), "edge did not switch")

        def drain_request(port, index, daemon, stop_during):
            assert rows() == [settled] * index and len(posts) == index
            stopped.clear()
            first.clear()
            edge_mode(port, False)
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(g["one_stream"], payload, headers)
                try:
                    if not first.wait(8):
                        print("missing first SSE", index+1, "rows", rows(), "model_posts", len(posts),
                              "probes", len(probes), "mock_errors", g["mistakes"], flush=True)
                        if pending.done():
                            pending.result()
                        raise AssertionError(f"first SSE not visible in phase {index+1}")
                    assert [r[0] for r in rows()] == ["settled"] * index + ["inflight"]
                    edge_mode(port, True)
                    assert req(19091, "POST", "/step_plan/v1/chat/completions", payload, headers)[0] == 503
                    assert daemon.poll() is None and len(posts) == index+1 and guarded_db_lock()
                    if stop_during:
                        daemon.terminate()
                        time.sleep(0.12)
                        assert daemon.poll() is None and guarded_db_lock(), "Go dropped the write lock before finishing"
                finally:
                    stopped.set()
                pending.result(timeout=10)
            if stop_during:
                assert daemon.wait(timeout=10) == 0
            assert rows() == [settled] * (index+1)
            assert len(posts) == index+1
            assert (db.stat().st_dev, db.stat().st_ino) == g["db_identity"]

        assert not guarded_db_lock()
        lockfd = os.open(job_lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        with os.fdopen(lockfd, "rb+") as job:
            fcntl.flock(job, fcntl.LOCK_EX | fcntl.LOCK_NB)
            busy = subprocess.run(go_args, env=go_env, cwd=base, timeout=5, capture_output=True)
            assert busy.returncode != 0 and b"READY" not in busy.stdout
            assert b"release writer exclusion is not established" in busy.stderr, busy.stderr[-500:]
            assert dispatch_schema() is None and not guarded_db_lock()
            assert rows() == [settled] and len(posts) == 1 and not probes
        gout = base / "go-ready"
        gerr = base / "go-stderr"
        with gout.open("wb") as out, gerr.open("wb") as err, subprocess.Popen(go_args, stdout=out, stderr=err,
                                                                              cwd=base, env=go_env) as daemon:
            try:
                try:
                    wait(lambda: gout.read_text().strip().startswith("READY http://127.0.0.1:"), "Go readiness failed")
                except RuntimeError:
                    raise RuntimeError("Go readiness: " + gerr.read_text()[-500:])
                port = int(gout.read_text().strip().split(":")[-1])
                release_port = port
                assert json.loads(req(port, "GET", "/healthz")[1])["mode"] == ("prod-real" if release_rehearsal else "isolated-release-fixed-origin")
                assert guarded_db_lock() and rows() == [settled]
                migrated = dispatch_schema()
                assert migrated and "REFERENCES requests(id)" in migrated[0]
                with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as c:
                    assert c.execute("SELECT count(*) FROM go_dispatch").fetchone()[0] == 0
                assert (sock.stat().st_mode & 0o777) == 0o600 and guarded_db_lock()
                if release_rehearsal:
                    assert manual_sock.stat().st_mode & 0o777 == 0o600
                    cmd = {"op":"manual","request_id":manual_id}
                    assert private_call(cmd, manual_sock)["credits"] == 129
                    assert private_call(cmd, manual_sock)["state"] == "unchanged"
                assert scheduled_witness() == (("unknown",None),0,0)
                caller_report = caller_proof["lost_receipt"](go, base, sock, go_env)
                assert scheduled_witness() == (("settled",127),1,2)
                assert req(port, "GET", "/scheduler")[0] != 200
                # Confirm old Python also refuses before Ledger startup or migration.
                other_ready = base/"refused-ready"
                conflict = subprocess.run(py_args[:-1]+[str(other_ready)], env=env, cwd=base, timeout=6, capture_output=True)
                assert conflict.returncode != 0 and not other_ready.exists()
                assert b"another gateway owns this state" in conflict.stderr
                assert rows() == [settled] and not probes and len(posts) == 1
                if release_rehearsal:
                    edge_mode(port, False)
                    model_path = "/step_plan/v1/chat/completions"
                    provider_file = credential_dir/"stepfun.key"
                    provider_file.rename(credential_dir/"stepfun.key.offline")
                    assert req(19091, "POST", model_path, payload, headers)[0] == 503
                    assert len(posts) == 1 and not probes and rows() == [settled]
                    candidate_key = credential_dir/"stepfun.key.next"
                    candidate_key.write_text("synthetic-provider-after-rotation-not-real\n")
                    candidate_key.rename(provider_file)
                    (credential_dir/"stepfun.key.offline").unlink()
                    g["upstream"].write_text(provider_file.read_text().strip())
                    edge_mode(port, True)
                drain_request(port, 1, daemon, False)
                edge_mode(port, False)
                asr_trials = [g["http_proof"]["large_unauthorized_asr"](g) for _ in range(6)]
                go_large_asr = asr_trials[0]
                assert all(v == go_large_asr and v["http_status"] == 401 and
                           v["upstream_delta"] == v["ledger_delta"] == 0 for v in asr_trials), asr_trials
                extra_receipts = g["http_proof"]["extra_http"](g, headers)
                assert req(19091, "GET", "/step_plan/v1/models", headers={**headers, "Host":"alternate.invalid"})[0] == 403
                assert req(19091, "GET", "/step_plan/v1/models", headers={**headers, "X-Forwarded-Host":g["RELEASE_HOST"]})[0] == 403
                assert req(port, "GET", "/admin/disposition")[0] == 404
                assert not g["token"].startswith("ksm_fixture_")
                edge_mode(port, True)
                stop_go = daemon.terminate
                drain_report = {}
                def drain_with_scheduled_job():
                    daemon.terminate = stop_go
                    drain_report.update(caller_proof["scheduled_drain"](go, db, sock, daemon, job_lock, g["member"], go_env))
                daemon.terminate = drain_with_scheduled_job
                try:
                    g["ws"]["roundtrip"](g["ws_state"], port, edge_mode, daemon, guarded_db_lock, g["token"], g["RELEASE_HOST"])
                finally:
                    daemon.terminate = stop_go
                assert drain_report.get("released")==1
            finally:
                stopped.set()
                if daemon.poll() is None:
                    daemon.terminate()
                    daemon.wait(timeout=8)
        assert not guarded_db_lock() and len(probes) == 6 and not sock.exists()
        assert scheduled_witness() == (("settled",127),1,3)
        assert req(19091, "GET", "/mode")[0] == 202
        # No copy, restore or replacement between these commands.
        back_ready = base/"python-back-ready"
        with subprocess.Popen(py_args[:-1]+[str(back_ready)], env=env, cwd=base) as back:
            try:
                wait(lambda: back_ready.exists() and int(back_ready.read_text()) > 0, "legacy rollback boot")
                port = int(back_ready.read_text())
                assert req(port, "GET", "/healthz")[0] == 200 and guarded_db_lock()
                assert rows() == [settled]*2 and len(posts)==2
                drain_request(port, 2, back, False)
            finally:
                stopped.set()
                if back.poll() is None:
                    back.terminate()
                back.wait(timeout=8)
        assert not guarded_db_lock()
        with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as c:
            distinct, count, total = c.execute("SELECT COUNT(DISTINCT id),COUNT(*),sum(consumed) FROM requests WHERE id NOT IN ('fixture-scheduled-no-usage','fixture-manual-no-usage','fixture-scheduled-drain')").fetchone()
            assert (distinct,count,total)==(8,8,6538), (distinct,count,total)
            assert c.execute("SELECT COUNT(*) FROM requests WHERE status != 'settled' AND id != 'fixture-scheduled-drain'").fetchone()[0] == 0
            assert g["ws_state"].witness()==[("settled",1507,"finalized")]
            go_rows = c.execute("SELECT count(*) FROM requests r JOIN go_dispatch d ON r.id=d.request_id "
                                "WHERE d.phase='finalized' AND r.probe_delta=394 AND r.probe_status='ok'").fetchone()[0]
            assert go_rows == 1
            assert observed_audio_intent == set(audio_routes.values())
            final_audio = c.execute(
                "SELECT r.model,r.status,d.phase,r.consumed FROM requests r JOIN go_dispatch d ON r.id=d.request_id "
                "WHERE r.model IN (?,?) ORDER BY r.model",
                tuple(audio_routes.values()),
            ).fetchall()
            assert final_audio == [("stepaudio-2.5-asr","settled","finalized",1000),
                                   ("stepaudio-2.5-tts","settled","finalized",580)], final_audio
        assert (db.stat().st_dev, db.stat().st_ino) == g["db_identity"]
        assert dispatch_schema() == migrated
        assert scheduled_witness() == (("settled",127),1,3) and not sock.exists()
        assert not manual_sock.exists()
        if release_rehearsal:
            with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as c:
                assert c.execute("SELECT status,consumed FROM requests WHERE id=?",(manual_id,)).fetchone() == ("settled",129)
                assert c.execute("SELECT count(*) FROM audit WHERE action='manual_settle'").fetchone()[0] == 1
        assert not g["mistakes"]
        assert len(fixed_sni) == 12, fixed_sni
        print(json.dumps({"sequence":["python","go-config-entry","python"],"gateway_sha256":g["gateway_digest"],"db_inode_unchanged":True,
                          "edge_pid_unchanged":edge.poll() is None,"model_post_counts":[1,1,1],
                          "settled_credits":[394,394,394],"row_ids_distinct":8,"extra_http_credits":extra_receipts,
                          "large_unauthorized_asr":{"python":local["python_large_asr"],"go":go_large_asr},"go_large_unauthorized_asr_repeat":len(asr_trials),"ws_upgrades":1,"ws_response_create":1,"ws_charge":1507,"new_upgrade_during_drain":503,"go_quota_gets":6,
                          "go_finalized_probe":394,"installed_config_entry":True,"release_identity_via_nginx":True,"real_release_entry":release_rehearsal,"release_private_manual":release_rehearsal,"fixed_step_plan_served_via_mock_tls":True,"scheduler_same_runtime_sqlite":True,"scheduled_debit":127,"scheduled_caller_pages":caller_report["pages"],"scheduled_caller_lost_receipt_recovered":True,"scheduled_job_drained_before_rollback":True,"scheduler_removed_before_rollback":True,"audio_dispatch_intent_and_finalized":True,"additive_dispatch_migration_under_both_locks":True,"bidirectional_conflicting_start":"refused before work",
                          "local_disposer":"not started","authority":"isolated CI, not production"}))
    finally:
        stopped.set()
        direct.shutdown()
        direct.server_close()
