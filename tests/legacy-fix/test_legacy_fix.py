"""Isolated verification for the legacy-Key resurrection fix (Dot 18:22).

Drives the real Ledger class from a given directory against a temp DB.
"Restart" = re-instantiating Ledger on the same DB file (Ledger.__init__
runs the startup migration every time, exactly like a gateway restart).

Scenarios:
  T1  deleted member, initial Key deleted, member soft-deleted -> restart
      must NOT resurrect the legacy row (the bug; fixed version only).
  T2  pre-account-model member (members row only, no member_keys row)
      -> restart creates exactly one legacy row, still one after 2nd restart,
      and the old token authenticates.
  T3  delete a non-initial Key -> restart -> live Key list unchanged.
  T4  LIVING member deletes its initial Key -> restart: does the legacy row
      come back live? (related case, reported only, NOT fixed by this change)

Usage: python3 test_legacy_fix.py <ledger_dir> <db_dir>
Exit 0 only if T1/T2/T3 pass. T4 is reported, never fails the run.
No network, no upstream, zero paid requests.
"""
import sqlite3
import sys
import tempfile
from pathlib import Path

ledger_dir = Path(sys.argv[1]).resolve()
db_dir = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(ledger_dir))
import ledger as L  # noqa: E402


def fresh_db(name):
    p = db_dir / name
    if p.exists():
        p.unlink()
    return p


def keys(db_path, member_id=None):
    c = sqlite3.connect(db_path)
    c.row_factory = sqlite3.Row
    if member_id:
        rows = c.execute(
            "SELECT id, member_id, label, enabled FROM member_keys WHERE member_id=?",
            (member_id,)).fetchall()
    else:
        rows = c.execute("SELECT id, member_id, label, enabled FROM member_keys").fetchall()
    c.close()
    return [dict(r) for r in rows]


def live_keys(db_path, member_id):
    return [k for k in keys(db_path, member_id) if k["enabled"] == 1]


def restart(db_path):
    """Simulate a gateway restart: fresh Ledger on the same DB file."""
    return L.Ledger(db_path)


results = {}


def check(name, ok, detail):
    results[name] = ok
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")


# ---------- T1: deleted member must not resurrect ----------
db = fresh_db("t1.sqlite")
led = L.Ledger(db)
mid1, tok1 = led.create("t1-del", 100000)
init_keys = [k for k in keys(db, mid1)]
led.delete_key(init_keys[0]["id"])
assert keys(db, mid1) == [], "initial key should be gone before delete_member"
led.delete_member(mid1)
restart(db)
rows = keys(db, mid1)
check("T1_deleted_member_no_resurrect", rows == [],
      f"legacy rows after restart: {rows} (want none)")

# ---------- T2: old member keeps exactly one legacy row ----------
db = fresh_db("t2.sqlite")
led = L.Ledger(db)
old_token = "ksm_" + "t2oldtoken0123456789"
old_id = "t2oldmember0001"
c = sqlite3.connect(db)
c.execute(
    "INSERT INTO members (id,name,budget,enabled,key_hash,login,password_hash,"
    "concurrency_limit,deleted) VALUES (?,?,?,?,?,?,?,?,?)",
    (old_id, "t2-old", 100000, 1, L.digest(old_token), None, None, 8, 0))
c.commit()
c.close()
restart(db)
rows = [k for k in keys(db, old_id) if k["id"] == "legacy-" + old_id]
ok_created = len(rows) == 1 and rows[0]["enabled"] == 1 and rows[0]["label"] == "初始 Key"
restart(db)
rows2 = [k for k in keys(db, old_id) if k["id"] == "legacy-" + old_id]
ok_once = len(rows2) == 1
try:
    auth = L.Ledger(db).authenticate(old_token)
    ok_auth = (auth == old_id)
except L.Rejected:
    ok_auth = False
check("T2_old_member_legacy_kept", ok_created and ok_once and ok_auth,
      f"created={ok_created} still-one-after-2nd-restart={ok_once} "
      f"old-token-authenticates={ok_auth}")

# ---------- T3: delete non-initial key, restart, live list unchanged ----------
db = fresh_db("t3.sqlite")
led = L.Ledger(db)
mid3, tok3 = led.create("t3-live", 100000)
led.create_key(mid3, "second-key")
before = sorted(k["id"] for k in live_keys(db, mid3))
assert len(before) == 2, f"want 2 live keys before delete, got {before}"
second = [k for k in keys(db, mid3) if k["label"] == "second-key"][0]
led.delete_key(second["id"])
mid_list = sorted(k["id"] for k in live_keys(db, mid3))
restart(db)
after = sorted(k["id"] for k in live_keys(db, mid3))
check("T3_live_list_unchanged_after_restart", mid_list == after and len(after) == 1,
      f"live before restart: {mid_list}; live after restart: {after}")

# ---------- T4: LIVING member deletes initial Key -> restart (report only) ----------
db = fresh_db("t4.sqlite")
led = L.Ledger(db)
mid4, tok4 = led.create("t4-living", 100000)
init_keys = [k for k in keys(db, mid4)]
led.delete_key(init_keys[0]["id"])
assert keys(db, mid4) == []
restart(db)
rows = [k for k in keys(db, mid4) if k["id"] == "legacy-" + mid4]
resurrected_live = len(rows) == 1 and rows[0]["enabled"] == 1
try:
    auth = L.Ledger(db).authenticate(tok4)
    auth_ok = (auth == mid4)
except L.Rejected:
    auth_ok = False
print(f"[INFO] T4_living_member_initial_key: legacy row after restart: {rows}; "
      f"old token still authenticates: {auth_ok}")
print(f"[INFO] T4 conclusion: {'RESURRECTS LIVE (gap, same mechanism)' if resurrected_live and auth_ok else 'does NOT resurrect'}")

core = ["T1_deleted_member_no_resurrect", "T2_old_member_legacy_kept",
        "T3_live_list_unchanged_after_restart"]
print()
print("CORE:", "ALL PASS" if all(results[k] for k in core) else "FAILURES PRESENT")
sys.exit(0 if all(results[k] for k in core) else 1)
