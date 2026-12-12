"""Pinned Python ledger and HTTP boundary, only generated fixture accounts/keys."""
import hashlib, importlib.util, json, os, sys, tempfile
from pathlib import Path
if not __debug__ or len(sys.argv)!=2:raise SystemExit("use isolated Python with pinned ledger.py")
source=Path(sys.argv[1])
if hashlib.sha256(source.read_bytes()).hexdigest()!="5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492":raise SystemExit("unexpected Python ledger")
spec=importlib.util.spec_from_file_location("fixture_legacy",source);legacy=importlib.util.module_from_spec(spec);spec.loader.exec_module(legacy)
with tempfile.TemporaryDirectory(prefix="ks-key-oracle-") as raw:
    d=Path(raw); enc=d/"fixture-enc";enc.write_bytes(os.urandom(32));enc.chmod(0o600)
    ledger=legacy.Ledger(d/"fixture.sqlite",enc)
    owner,key=ledger.create("synthetic A",1000);peer,other=ledger.create("synthetic B",1000)
    with ledger.connection() as c:kid=c.execute("SELECT id FROM member_keys WHERE member_id=?",(owner,)).fetchone()[0]
    assert ledger.get_key(kid,owner)==key and ledger.get_key(kid,None)==key
    for k,m,status,why in ((kid,peer,403,"key_not_owned"),("000000000000ffff",peer,404,"key_not_found")):
        try: ledger.get_key(k,m)
        except legacy.Rejected as e: assert (e.code,e.error)==(status,why)
        else: raise AssertionError("unexpected disclosure")
    with ledger.connection(write=True) as c:
        assert c.execute("select count(*) from member_keys where key_plain is not null").fetchone()[0]==0
        c.execute("update member_keys set key_cipher=NULL where id=?",(kid,))
    assert ledger.get_key(kid,owner) is None
print(json.dumps({"authorized_copy":True,"python_foreign":403,"python_missing":404,"no_stored_plaintext":True,"python_no_cipher":"None->HTTP404"}))
