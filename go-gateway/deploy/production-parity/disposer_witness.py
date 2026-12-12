"""Offline characterization only. No external database or backup path is accepted."""
import argparse
import ast
import contextlib
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

BASE = "42ce041a282d0d4a1686c727aad8fb277d5da5cbb896745f9765376e00a32256"
EXACT = "d4e1ba16b05566586ba962112ea7b26f0104750fc3477b79718048acf8b65fb3"
REDACTED = "b22176c58fd8f22f48cc7af0b5b71aa607a14a9c0dc9a5a4c02ab3dce21ebad4"
def sha(b):
    return hashlib.sha256(b).hexdigest()
def canon(b):
    t = ast.parse(b)
    assert ast.get_docstring(t)
    del t.body[0]
    return ast.dump(t, include_attributes=False)
def experiment(source):
    # Minimal schema deliberately includes Go dispatch evidence the legacy reader ignores.
    with tempfile.TemporaryDirectory(prefix="ks-offline-") as d:
        root = Path(d)
        db = root / "synthetic.sqlite"
        backup = root / "backup"
        with contextlib.closing(sqlite3.connect(db)) as c:
            c.executescript("""
CREATE TABLE requests(id TEXT PRIMARY KEY, at, member_id, model, reserved, settle_reason, probe_delta, probe_status, upstream_request_id, probe_pre_remaining, probe_post_remaining, latency_ms, probe_other_credits, status, consumed, prompt_tokens, completion_tokens, credits);
CREATE TABLE frame_observations(request_id, kind, frame_no, usage_input, usage_output, usage_cached, conflict_code);
CREATE TABLE audit(at, action, member_id);
CREATE TABLE request_cache(request_id, cached);
CREATE TABLE go_dispatch(request_id, phase);
INSERT INTO requests(id,at,member_id,model,reserved,settle_reason,status) VALUES('ambiguous','2000-01-01T00:01:00+00:00','synthetic','step-5',200000,'restart','unknown');
INSERT INTO go_dispatch VALUES('ambiguous','send_intent');
INSERT INTO requests(id,at,member_id,model,reserved,settle_reason,probe_delta,probe_status,probe_pre_remaining,probe_post_remaining,latency_ms,probe_other_credits,status) VALUES('exclusive','2000-01-01T00:02:00+00:00','synthetic','step-5',200000,'upstream_timeout',127,'ok',9000,8873,1000,0,'unknown');
INSERT INTO frame_observations VALUES('exclusive','usage',1,200,1,0,NULL);
""")
        argv = sys.argv[:]
        try:
            sys.argv[:] = ["isolated-oracle", str(db)]
            ns = {"__name__": "fixture"}
            exec(compile(source, "pinned-oracle", "exec"), ns)
            assert ns["DB"] == str(db)
            ns["BACKUP_DIR"] = str(backup)
            with contextlib.redirect_stdout(io.StringIO()):
                assert ns["main"]() == 0
                assert ns["main"]() == 0
        finally:
            sys.argv[:] = argv
        with contextlib.closing(sqlite3.connect(db)) as c:
            assert c.execute("SELECT id,status,consumed,prompt_tokens,completion_tokens FROM requests ORDER BY id").fetchall() == [
                ("ambiguous","released",None,None,None), ("exclusive","settled",127,None,None)]
            assert c.execute("SELECT action FROM audit").fetchall() == [("release",)]
            assert c.execute("SELECT count(*) FROM request_cache").fetchone() == (0,)
        assert len(list(backup.glob("state.sqlite.before-*"))) == 1
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--exact-stdin", action="store_true", help="read privately held source bytes on stdin; no file path accepted")
    args = p.parse_args()
    if not __debug__:
        raise SystemExit("Python assertions required")
    repo = Path(__file__).resolve().parents[3]
    base = repo / "auto_dispose_unknown.py"
    patch = repo / "go-gateway/experiments/stateproof/testdata/live_disposer_d4e1ba16.patch"
    assert sha(base.read_bytes()) == BASE
    red = subprocess.run(["patch","--batch","--fuzz=0","-s","-o","-",str(base),str(patch)],check=True,capture_output=True).stdout
    assert sha(red) == REDACTED
    source = sys.stdin.buffer.read(100000) if args.exact_stdin else red
    assert sha(source) == (EXACT if args.exact_stdin else REDACTED)
    assert canon(source) == canon(red)
    experiment(source)
    print(json.dumps({"source_sha256":sha(source),"exact":args.exact_stdin,"exclusive_timeout_settled":127,"unfenced_ambiguous_released":True,"production_cutover":False}))
if __name__ == "__main__":
    main()
