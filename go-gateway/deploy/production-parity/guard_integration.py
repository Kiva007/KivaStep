"""Offline timer guard integration. Must run as an unprivileged user with loopback only."""
import contextlib, hashlib, json, os, socket, sqlite3, stat, subprocess, sys, tempfile
from pathlib import Path
import importlib.util
spec=importlib.util.spec_from_file_location('disposer_witness',Path(__file__).resolve().with_name('disposer_witness.py'))
wit=importlib.util.module_from_spec(spec)
spec.loader.exec_module(wit)
if not __debug__ or os.getuid()==0 or sorted(n for _,n in socket.if_nameindex())!=["lo"]:
    raise SystemExit("requires assertions, non-root and a loopback-only namespace")
for forbidden in ("/etc/kivastep-prod","/var/lib/kivastep-prod"):
    if Path(forbidden).exists():
        raise SystemExit("refuses production host")
HERE=Path(__file__).resolve().parent
ORIGINAL=HERE/"guarded-job-fixture.pinned.py"
original=ORIGINAL.read_bytes()
assert wit.sha(original)=="7fe57f85d0476e93d84939639938644c4dde310f1b6a4069edc7b067a03202ee"
# Preserve the entire original preamble, lock, authority and ambiguous-intent
# guard byte for byte; change only the synthetic payload beyond admission.
boundary=b'    if not (d/"first-entered").exists():'
assert original.count(boundary)==1
wrapper=original.split(boundary,1)[0]+b"""
    source=sys.stdin.buffer.read(100000)
    import hashlib
    assert hashlib.sha256(source).hexdigest() in (
        'd4e1ba16b05566586ba962112ea7b26f0104750fc3477b79718048acf8b65fb3',
        'b22176c58fd8f22f48cc7af0b5b71aa607a14a9c0dc9a5a4c02ab3dce21ebad4')
    sys.argv=['fixture-legacy',str(db)]
    ns={'__name__':'fixture'}
    exec(compile(source,'legacy-source','exec'),ns)
    assert ns['DB']==str(db)
    ns['BACKUP_DIR']=str(d/'backup')
    (d/'actual-entry').touch(exist_ok=False)
    sys.exit(ns['main']())
else:
    raise RuntimeError('legacy test only')
"""
repo=HERE.parents[2]
base=repo/"auto_dispose_unknown.py"
patch=repo/"go-gateway/experiments/stateproof/testdata/live_disposer_d4e1ba16.patch"
assert wit.sha(base.read_bytes())==wit.BASE
red=subprocess.check_output(["patch","--batch","--fuzz=0","-s","-o","-",str(base),str(patch)])
assert wit.sha(red)==wit.REDACTED
assert sys.argv[1:] in ([],["--exact-stdin"])
exact=bool(sys.argv[1:])
source=sys.stdin.buffer.read(100000) if exact else red
assert wit.sha(source)==(wit.EXACT if exact else wit.REDACTED) and wit.canon(source)==wit.canon(red)
with tempfile.TemporaryDirectory(prefix="kivastep-stateproof-timer-",dir="/tmp") as temp:
    d=Path(temp)
    assert stat.S_IMODE(d.stat().st_mode)==0o700
    db=d/"state.sqlite"
    (d/"authority").write_text("legacy")
    (d/"handoff.lock").touch(mode=0o600,exist_ok=False)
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
    def evidence():
        with contextlib.closing(sqlite3.connect(db)) as c:
            return c.execute("select id,status,consumed from requests order by id").fetchall(),c.execute("select * from audit").fetchall()
    def tick():
        subprocess.run([sys.executable,"-IB","-c",wrapper.decode(),"legacy",str(d)],input=source,check=True,stdout=subprocess.DEVNULL,timeout=10)
    initial=evidence()
    tick()
    assert (d/"ambiguous-refusal").is_file() and evidence()==initial and not (d/"actual-entry").exists() and not (d/"backup").exists()
    # Simulate an already-adjudicated ambiguous request; never just remove its
    # dispatch evidence to let the timer decide. No accounting proof is claimed here.
    with contextlib.closing(sqlite3.connect(db)) as c,c:
        c.execute("update requests set status='released' where id='ambiguous'")
        c.execute("update go_dispatch set phase='finalized' where request_id='ambiguous'")
    (d/"authority").write_text("go")
    tick()
    assert (d/"role-refusal").is_file() and not (d/"actual-entry").exists()
    (d/"authority").write_text("legacy")
    tick()
    assert (d/"actual-entry").is_file() and evidence()==([("ambiguous","released",None),("exclusive","settled",127)],[])
    assert len(list((d/"backup").glob("state.sqlite.before-*")))==1
    print(json.dumps({"ambiguous_blocked":True,"go_owner_blocked":True,"clean_legacy_settled":127,"same_sqlite_inode":db.stat().st_ino,"exact":exact,"source_sha256":wit.sha(source)}))
