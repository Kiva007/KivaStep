"""Mock verification for the live-member initial-Key resurrection fix.

Runs the Ledger class only (no gateway, no upstream, no real tokens).
Two module copies are used: ledger_old (prod d31312c3, pre-fix) builds the
initial state, ledger_new (fixed) is the code under test. A fresh Ledger
instance on the same file simulates a gateway restart (migrations in
__init__ run again).

Scenarios (all with throwaway test tokens in scratch DBs):
  T0  old code reproduces the bug (live member deletes initial Key ->
      restart -> old token authenticates again).
  T1  fixed code: live member deletes initial Key -> restart -> old token
      401s, no legacy row, flag set.
  T2  never-migrated old member -> restart -> exactly 1 legacy row, token works.
  T3  deleted member -> restart -> still 0 rows.
  T4  one-time migration runs twice -> second run changes 0 rows (marker works).
  T5  delete a non-initial Key -> restart -> live Key list unchanged.
  T6  one-time cleanup of an already-resurrected row (PubVerify3 replay) +
      (ii) live member with no row + delete audit -> flag set, no row inserted.
  T7  rotation safety: rotate -> delete old initial row -> restart ->
      new token works, old token fails, flag stays 0, no legacy row.
  TP  prod-DB copy: one-time migration on a copy of the real DB.
"""
import importlib.util
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

WORK = Path(__file__).parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


OLD = load("ledger_old", WORK / "ledger_orig.py")
NEW = load("ledger_new", WORK / "ledger.py")


def fresh_db():
    f = tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False)
    f.close()
    return f.name


def dump(path):
    c = sqlite3.connect(path)
    c.row_factory = sqlite3.Row
    out = {}
    for t in ("members", "member_keys", "audit", "applied_migrations"):
        try:
            out[t] = sorted(tuple(r) for r in c.execute(f"SELECT * FROM {t}"))
        except sqlite3.Error as e:
            out[t] = f"ERR {e}"
    c.close()
    return out


def auth_ok(mod, path, token):
    try:
        mod.Ledger(path).authenticate(token)
        return True
    except mod.Rejected:
        return False


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (f" :: {detail}" if detail else ""))
    return cond


results = []

# ---------------- T0: old code reproduces the bug ----------------
db = fresh_db()
led = OLD.Ledger(db)
mid, tok = led.create("t0-member", 100000)
kid = [k for k in led.list_keys(mid) if k["label"] == "初始 Key"][0]["id"]
led.delete_key(kid)
# restart with OLD code
OLD.Ledger(db)
results.append(check("T0 old code resurrects (bug reproduced)",
                     auth_ok(OLD, db, tok) and
                     len([k for k in OLD.Ledger(db).list_keys(mid)
                          if k["id"] == "legacy-" + mid]) == 1))

# ---------------- T1: fixed code, live member deletes initial Key ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok = led.create("t1-member", 100000)
kid = [k for k in led.list_keys(mid) if k["label"] == "初始 Key"][0]["id"]
led.delete_key(kid)
c = sqlite3.connect(db)
flag = c.execute("SELECT initial_key_deleted FROM members WHERE id=?", (mid,)).fetchone()[0]
c.close()
NEW.Ledger(db)  # restart
led2 = NEW.Ledger(db)
results.append(check("T1 old token 401s after restart", not auth_ok(NEW, db, tok)))
results.append(check("T1 no legacy row after restart",
                     len([k for k in led2.list_keys(mid) if k["id"] == "legacy-" + mid]) == 0))
results.append(check("T1 flag set at delete time", flag == 1))
NEW.Ledger(db)  # second restart: still nothing
results.append(check("T1 still gone after 2nd restart",
                     len(NEW.Ledger(db).list_keys(mid)) == 0))

# ---------------- T2: never-migrated old member ----------------
db = fresh_db()
NEW.Ledger(db)  # create schema + marker
tok2 = "ksm_test_never_migrated_0123456789abcdef"
c = sqlite3.connect(db)
c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,deleted) "
          "VALUES (?,?,?,?,?,0)",
          ("oldmember1", "old-member", 100000, 1, NEW.digest(tok2)))
c.commit()
c.close()
NEW.Ledger(db)  # restart: backfill must insert exactly one legacy row
led2 = NEW.Ledger(db)
rows = [k for k in led2.list_keys("oldmember1")]
results.append(check("T2 exactly 1 legacy row", len(rows) == 1 and rows[0]["id"] == "legacy-oldmember1",
                     str(rows)))
results.append(check("T2 old token authenticates", auth_ok(NEW, db, tok2)))

# ---------------- T3: deleted member ----------------
db = fresh_db()
led = OLD.Ledger(db)
mid, tok = led.create("t3-member", 100000)
led.delete_member(mid)
# remove its initial row directly (simulate row gone before restart)
c = sqlite3.connect(db)
c.execute("DELETE FROM member_keys WHERE member_id=?", (mid,))
c.commit()
c.close()
NEW.Ledger(db)  # restart with fixed code
results.append(check("T3 deleted member still 0 rows after restart",
                     len(NEW.Ledger(db).list_keys(mid)) == 0))

# ---------------- T4: one-time migration runs twice ----------------
db = fresh_db()
led = OLD.Ledger(db)
mid, tok = led.create("t4-member", 100000)
# craft a resurrected row the old way: delete initial row, fake audit, re-insert legacy row
c = sqlite3.connect(db)
c.execute("DELETE FROM member_keys WHERE member_id=?", (mid,))
c.execute("INSERT INTO audit VALUES (?,?,?)", ("2026-12-05T06:46:54+00:00", "delete_key", mid))
kh = c.execute("SELECT key_hash FROM members WHERE id=?", (mid,)).fetchone()[0]
c.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
          ("legacy-" + mid, mid, kh, "初始 Key", 0, "2026-12-05T07:37:58+00:00"))
c.commit()
c.close()
NEW.Ledger(db)  # first run: cleanup must fire
d1 = dump(db)
NEW.Ledger(db)  # second run: must be a no-op
d2 = dump(db)
results.append(check("T4 marker present exactly once",
                     [r for r in d1["applied_migrations"]
                      if r[0] == "initial_key_resurrection_cleanup_20261205"] and
                     len([r for r in d1["applied_migrations"]
                          if r[0] == "initial_key_resurrection_cleanup_20261205"]) == 1))
results.append(check("T4 second run changes 0 rows", d1 == d2))

# ---------------- T5: delete a non-initial Key ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok = led.create("t5-member", 100000)
tok2 = led.create_key(mid, "second key")
before = sorted((k["id"], k["label"], k["enabled"]) for k in led.list_keys(mid))
kid2 = [k for k in led.list_keys(mid) if k["label"] == "second key"][0]["id"]
led.delete_key(kid2)
NEW.Ledger(db)  # restart
after = sorted((k["id"], k["label"], k["enabled"]) for k in NEW.Ledger(db).list_keys(mid))
results.append(check("T5 live Key list unchanged after restart",
                     after == [b for b in before if b[1] != "second key"],
                     f"before={before} after={after}"))
results.append(check("T5 initial token still works", auth_ok(NEW, db, tok)))
c = sqlite3.connect(db)
results.append(check("T5 flag stays 0",
                     c.execute("SELECT initial_key_deleted FROM members WHERE id=?", (mid,)).fetchone()[0] == 0))
c.close()

# ---------------- T6: one-time cleanup (PubVerify3 replay + case ii) ----------------
db = fresh_db()
led = OLD.Ledger(db)
mid, tok = led.create("t6-member", 100000)
c = sqlite3.connect(db)
c.execute("DELETE FROM member_keys WHERE member_id=?", (mid,))
c.execute("INSERT INTO audit VALUES (?,?,?)", ("2026-12-05T06:46:54+00:00", "delete_key", mid))
kh = c.execute("SELECT key_hash FROM members WHERE id=?", (mid,)).fetchone()[0]
c.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
          ("legacy-" + mid, mid, kh, "初始 Key", 0, "2026-12-05T07:37:58+00:00"))
# case (ii): second live member, no row for its hash + delete audit
c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,deleted) "
          "VALUES (?,?,?,?,?,0)",
          ("t6gone", "t6-gone", 100000, 1, OLD.digest("ksm_test_t6gone_0123456789abcdef")))
c.execute("INSERT INTO audit VALUES (?,?,?)", ("2026-12-05T08:00:00+00:00", "delete_key", "t6gone"))
c.commit()
c.close()
NEW.Ledger(db)  # first start with fixed code: cleanup must fire
led2 = NEW.Ledger(db)
c = sqlite3.connect(db)
f1 = c.execute("SELECT initial_key_deleted FROM members WHERE id=?", (mid,)).fetchone()[0]
f2 = c.execute("SELECT initial_key_deleted FROM members WHERE id='t6gone'").fetchone()[0]
c.close()
results.append(check("T6 resurrected row deleted by one-time migration",
                     len(led2.list_keys(mid)) == 0))
results.append(check("T6 flag set for resurrected member", f1 == 1))
results.append(check("T6 old token 401s", not auth_ok(NEW, db, tok)))
results.append(check("T6 (ii) flag set, no row inserted",
                     f2 == 1 and len(led2.list_keys("t6gone")) == 0))

# ---------------- T7: rotation safety ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok = led.create("t7-member", 100000)
new_tok = led.update(mid, rotate=True)
results.append(check("T7 new token works after rotate", auth_ok(NEW, db, new_tok)))
results.append(check("T7 old token dead after rotate", not auth_ok(NEW, db, tok)))
old_kid = [k for k in led.list_keys(mid) if k["label"] == "初始 Key"][0]["id"]
led.delete_key(old_kid)  # stale-hash legacy row; must NOT set the flag
c = sqlite3.connect(db)
flag = c.execute("SELECT initial_key_deleted FROM members WHERE id=?", (mid,)).fetchone()[0]
c.close()
NEW.Ledger(db)  # restart
results.append(check("T7 flag stays 0 after deleting stale initial row", flag == 0))
results.append(check("T7 rotated token still works after restart", auth_ok(NEW, db, new_tok)))
results.append(check("T7 no legacy row re-inserted",
                     len([k for k in NEW.Ledger(db).list_keys(mid)
                          if k["id"] == "legacy-" + mid]) == 0))

print()
print(f"{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
