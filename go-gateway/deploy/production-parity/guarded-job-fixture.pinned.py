"""Synthetic-only timer takeover proof. Never launch this against an existing gateway."""
import contextlib, fcntl, json, os, signal, sqlite3, ssl, stat, subprocess, sys, time
from pathlib import Path

mode, raw, *args = sys.argv[1:]
d = Path(raw)
assert os.getuid() != 0 and d.parent == Path("/tmp") and d.name.startswith("kivastep-stateproof-timer-")
assert d == d.resolve(strict=True) and (d.stat().st_uid,stat.S_IMODE(d.stat().st_mode)) == (os.getuid(),0o700)
assert not Path("/etc/kivastep-prod").exists() and not Path("/var/lib/kivastep-prod").exists()
db = d/"state.sqlite"
def connect(ro=False):
    assert db.is_file() and not db.is_symlink()
    return sqlite3.connect(db.as_uri()+("?mode=ro" if ro else "?mode=rw"),uri=True)
def guard():
    p = d/"handoff.lock"
    fd=os.open(p,os.O_RDWR|os.O_NOFOLLOW)
    try:
        st=os.fstat(fd)
        assert stat.S_ISREG(st.st_mode) and st.st_nlink==1 and st.st_uid==os.getuid() and stat.S_IMODE(st.st_mode)==0o600
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return fd
    except:
        os.close(fd)
        raise
if mode == "seed":
    assert not db.exists()
    sys.path.insert(0,args[0])
    from ledger import Ledger
    (d/"fixture-enc").write_bytes(bytes([1])*32)
    ledger=Ledger(db,d/"fixture-enc")
    member,key=ledger.create("private-synthetic-member",1000000)
    row=ledger.reserve(member,key,"step-5",200000)
    ledger.finish(row,"unknown",settle_reason="upstream_timeout")
    (d/"target").write_text(row)
    (d/".kivastep-stateproof").write_text("KivaStep stateproof database (synthetic only)\n")
    (d/"handoff.lock").touch(mode=0o600,exist_ok=False)
    (d/"authority").write_text("legacy")
    subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-subj","/CN=localhost","-days","1","-out",str(d/"mock-ca.pem"),"-keyout",str(d/"fixture.pem")],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
elif mode == "legacy":
    import socket
    assert sorted(n for _,n in socket.if_nameindex()) == ["lo"]
    try: fd=guard()
    except BlockingIOError:
        (d/"busy-refusal").touch();sys.exit(0)
    # Synthetic stand-in for the legacy timer. A stale service invocation may
    # arrive even after its timer has been stopped; check durable intents first.
    if (d/"authority").read_text()!="legacy":
        (d/"role-refusal").touch();sys.exit(0)
    with contextlib.closing(connect(True)) as c:
        exists=c.execute("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='go_dispatch'").fetchone()[0]
        if exists and c.execute("SELECT EXISTS(SELECT 1 FROM go_dispatch WHERE phase='send_intent')").fetchone()[0]:
            (d/"ambiguous-refusal").touch();sys.exit(0)
    if not (d/"first-entered").exists():
        (d/"first-entered").touch()
        for _ in range(400):
            if (d/"allow-exit").is_file():break
            time.sleep(.05)
        else: raise RuntimeError("fixture barrier timed out")
        (d/"first-finished").touch()
    else:
        # Sensitivity: if the compatibility guard accidentally admitted this
        # synthetic second job, the witness below WOULD change the ledger.
        with contextlib.closing(connect()) as c, c:
            c.execute("UPDATE requests SET status='released' WHERE id=? AND status='unknown'",((d/"target").read_text(),))
            c.execute("INSERT INTO audit VALUES ('fixture','UNEXPECTED_TIMER_MUTATION','fixture')")
elif mode=="go":
    import socket
    assert sorted(n for _,n in socket.if_nameindex()) == ["lo"]
    fd=guard()
    assert (d/"authority").read_text()=="go" and (d/"first-finished").exists()
    # Keep ownership across exec, independently of Go's own stable + Python locks.
    os.set_inheritable(fd,True)
    os.execv(args[0],[args[0],"-state-dir",str(d),"-mock","127.0.0.1:19449","-listen","127.0.0.1:19448"])
elif mode=="switch":
    fd=guard()
    nxt=d/"authority.next";nxt.write_text(args[0]);nxt.replace(d/"authority")
elif mode=="witness":
    with contextlib.closing(connect(True)) as c:
        print(json.dumps([db.stat().st_dev,db.stat().st_ino,c.execute("SELECT id,status,consumed,credits,reserved FROM requests").fetchall(),c.execute("SELECT count(*) FROM audit").fetchone()[0]]))
elif mode=="intent":
    # Inject the committed shape of an interrupted dispatch, not a real
    # inference or process crash. Never write concurrently with a gateway.
    fd=guard()
    assert (d/"authority").read_text()=="go"
    with contextlib.closing(connect()) as c, c:
        c.execute("CREATE TABLE IF NOT EXISTS go_dispatch(request_id TEXT NOT NULL PRIMARY KEY REFERENCES requests(id),phase TEXT NOT NULL CHECK(phase IN ('reserved','send_intent','finalized')))")
        c.execute("INSERT INTO go_dispatch VALUES(?,'send_intent')",((d/"target").read_text(),))
else:raise ValueError("unsupported mode")
