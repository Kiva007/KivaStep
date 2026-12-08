"""Dot 19:05 acceptance (1/2): delete-after-rotation matrix.

Runs the fixed Ledger only (no gateway, no upstream, no real tokens).
NEW = fixed ledger.py (prod c0a1a185); OLD = pre-live-fix ledger_orig.py
(prod d31312c3) used for the R2 control that proves the flag is what
stops a rotated Key from resurrecting. A fresh Ledger instance on the
same file simulates a gateway restart.

Scenarios (throwaway test tokens in scratch DBs):
  R1  rotate -> delete old initial row -> 2 restarts
  R2  rotate -> delete the rotated (current) Key -> restart -> create_key
      + OLD-code control: same steps on OLD resurrect the rotated Key
  R3  rotate twice -> delete first rotated Key (stale hash, disabled)
  R4  rotate twice -> delete the current Key
  R5  rotate -> delete initial -> restart -> rotate again -> delete
      first rotated Key -> restart
  R6  delete initial Key (flag=1) -> rotate -> 2 restarts
  R7  delete initial Key -> rotate -> delete rotated Key -> restart ->
      create_key -> restart
  R8  rotate -> delete initial -> create_key -> restart
  R9  rotate -> revoke rotated Key (not delete) -> restart
  R10 rotate -> delete initial -> delete rotated Key -> restart
  R11 delete initial Key (flag=1) -> soft-delete member -> restart
  R12 rotate -> delete initial -> disable member -> restart ->
      re-enable -> rotated Key still works
"""
import importlib.util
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


def auth_ok(mod, path, token):
    try:
        mod.Ledger(path).authenticate(token)
        return True
    except mod.Rejected:
        return False


def flag(path, mid):
    c = sqlite3.connect(path)
    row = c.execute("SELECT initial_key_deleted FROM members WHERE id=?", (mid,)).fetchone()
    c.close()
    return row[0] if row else None


def keys(path, mid):
    c = sqlite3.connect(path)
    rows = c.execute("SELECT id, label, enabled FROM member_keys WHERE member_id=? ORDER BY created_at, id",
                     (mid,)).fetchall()
    c.close()
    return rows


def key_id_by_hash(mod, path, mid, token):
    c = sqlite3.connect(path)
    row = c.execute("SELECT id FROM member_keys WHERE member_id=? AND key_hash=?",
                    (mid, mod.digest(token))).fetchone()
    c.close()
    return row[0] if row else None


def initial_kid(led, mid):
    return [k for k in led.list_keys(mid) if k["label"] == "初始 Key"][0]["id"]


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (f" :: {detail}" if detail else ""))
    return cond


results = []

# ---------------- R1: rotate -> delete old initial row -> 2 restarts ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r1-member", 100000)
tok1 = led.update(mid, rotate=True)
results.append(check("R1 new token works after rotate", auth_ok(NEW, db, tok1)))
results.append(check("R1 old token dead after rotate", not auth_ok(NEW, db, tok0)))
led.delete_key(initial_kid(led, mid))
results.append(check("R1 flag stays 0 (stale hash)", flag(db, mid) == 0))
NEW.Ledger(db)
NEW.Ledger(db)
results.append(check("R1 rotated token works after 2 restarts", auth_ok(NEW, db, tok1)))
results.append(check("R1 old token still dead", not auth_ok(NEW, db, tok0)))
results.append(check("R1 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
results.append(check("R1 exactly 1 live row", len([k for k in keys(db, mid) if k[2] == 1]) == 1))

# ---------------- R2: rotate -> delete the rotated (current) Key ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r2-member", 100000)
tok1 = led.update(mid, rotate=True)
led.delete_key(key_id_by_hash(NEW, db, mid, tok1))
results.append(check("R2 flag set to 1 (current hash deleted)", flag(db, mid) == 1))
results.append(check("R2 rotated token dead", not auth_ok(NEW, db, tok1)))
results.append(check("R2 old token dead", not auth_ok(NEW, db, tok0)))
NEW.Ledger(db)
results.append(check("R2 no legacy row after restart (flag skips backfill)",
                     not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
results.append(check("R2 only the disabled initial row remains",
                     len(keys(db, mid)) == 1 and keys(db, mid)[0][2] == 0))
tok2 = led.create_key(mid, "recovery")
results.append(check("R2 recovery key works", auth_ok(NEW, db, tok2)))
NEW.Ledger(db)
results.append(check("R2 recovery key works after restart", auth_ok(NEW, db, tok2)))
results.append(check("R2 still no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))

# R2 control: same steps on OLD code resurrect the rotated Key (bug)
db = fresh_db()
led = OLD.Ledger(db)
mid, tok0 = led.create("r2c-member", 100000)
tok1 = led.update(mid, rotate=True)
led.delete_key(key_id_by_hash(OLD, db, mid, tok1))
OLD.Ledger(db)  # restart with OLD code
rows = [k for k in keys(db, mid) if k[0] == "legacy-" + mid]
results.append(check("R2-CTRL old code resurrects deleted rotated Key",
                     len(rows) == 1 and rows[0][2] == 1 and auth_ok(OLD, db, tok1)))

# ---------------- R3: rotate twice -> delete first rotated Key ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r3-member", 100000)
tok1 = led.update(mid, rotate=True)
tok2 = led.update(mid, rotate=True)
led.delete_key(key_id_by_hash(NEW, db, mid, tok1))
results.append(check("R3 flag stays 0 (stale hash)", flag(db, mid) == 0))
NEW.Ledger(db)
results.append(check("R3 current token works", auth_ok(NEW, db, tok2)))
results.append(check("R3 first rotated token dead", not auth_ok(NEW, db, tok1)))
results.append(check("R3 initial token dead", not auth_ok(NEW, db, tok0)))
results.append(check("R3 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
results.append(check("R3 exactly 1 live row", len([k for k in keys(db, mid) if k[2] == 1]) == 1))

# ---------------- R4: rotate twice -> delete the current Key ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r4-member", 100000)
tok1 = led.update(mid, rotate=True)
tok2 = led.update(mid, rotate=True)
led.delete_key(key_id_by_hash(NEW, db, mid, tok2))
results.append(check("R4 flag set to 1", flag(db, mid) == 1))
NEW.Ledger(db)
results.append(check("R4 current token dead", not auth_ok(NEW, db, tok2)))
results.append(check("R4 no legacy row after restart",
                     not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
results.append(check("R4 0 live rows", len([k for k in keys(db, mid) if k[2] == 1]) == 0))
tok3 = led.create_key(mid, "recovery")
NEW.Ledger(db)
results.append(check("R4 recovery key works after restart", auth_ok(NEW, db, tok3)))

# ---------------- R5: rotate -> delete initial -> restart -> rotate -> delete K1 ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r5-member", 100000)
tok1 = led.update(mid, rotate=True)
led.delete_key(initial_kid(led, mid))
NEW.Ledger(db)
tok2 = led.update(mid, rotate=True)
led.delete_key(key_id_by_hash(NEW, db, mid, tok1))
NEW.Ledger(db)
results.append(check("R5 second rotated token works", auth_ok(NEW, db, tok2)))
results.append(check("R5 first rotated token dead", not auth_ok(NEW, db, tok1)))
results.append(check("R5 initial token dead", not auth_ok(NEW, db, tok0)))
results.append(check("R5 flag stays 0", flag(db, mid) == 0))
results.append(check("R5 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))

# ---------------- R6: delete initial -> rotate -> 2 restarts ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r6-member", 100000)
led.delete_key(initial_kid(led, mid))
results.append(check("R6 flag set to 1 at delete", flag(db, mid) == 1))
tok1 = led.update(mid, rotate=True)
NEW.Ledger(db)
NEW.Ledger(db)
results.append(check("R6 rotated token works after 2 restarts", auth_ok(NEW, db, tok1)))
results.append(check("R6 old token dead", not auth_ok(NEW, db, tok0)))
results.append(check("R6 flag stays 1", flag(db, mid) == 1))
results.append(check("R6 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))

# ---------------- R7: delete initial -> rotate -> delete rotated -> create_key ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r7-member", 100000)
led.delete_key(initial_kid(led, mid))
tok1 = led.update(mid, rotate=True)
led.delete_key(key_id_by_hash(NEW, db, mid, tok1))
NEW.Ledger(db)
results.append(check("R7 rotated token dead", not auth_ok(NEW, db, tok1)))
results.append(check("R7 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
tok2 = led.create_key(mid, "recovery")
NEW.Ledger(db)
results.append(check("R7 recovery key works after restart", auth_ok(NEW, db, tok2)))
results.append(check("R7 flag stays 1", flag(db, mid) == 1))
results.append(check("R7 still no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))

# ---------------- R8: rotate -> delete initial -> create_key -> restart ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r8-member", 100000)
tok1 = led.update(mid, rotate=True)
led.delete_key(initial_kid(led, mid))
tok2 = led.create_key(mid, "extra")
NEW.Ledger(db)
results.append(check("R8 rotated token works", auth_ok(NEW, db, tok1)))
results.append(check("R8 extra key works", auth_ok(NEW, db, tok2)))
results.append(check("R8 old token dead", not auth_ok(NEW, db, tok0)))
results.append(check("R8 flag stays 0", flag(db, mid) == 0))
results.append(check("R8 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
results.append(check("R8 exactly 2 live rows", len([k for k in keys(db, mid) if k[2] == 1]) == 2))

# ---------------- R9: rotate -> revoke rotated Key -> restart ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r9-member", 100000)
tok1 = led.update(mid, rotate=True)
led.revoke_key(key_id_by_hash(NEW, db, mid, tok1))
NEW.Ledger(db)
results.append(check("R9 revoked token dead", not auth_ok(NEW, db, tok1)))
results.append(check("R9 old token dead", not auth_ok(NEW, db, tok0)))
results.append(check("R9 flag stays 0 (revoke is not delete)", flag(db, mid) == 0))
results.append(check("R9 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
results.append(check("R9 both rows still present (disabled)",
                     len(keys(db, mid)) == 2 and all(k[2] == 0 for k in keys(db, mid))))

# ---------------- R10: rotate -> delete initial -> delete rotated -> restart ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r10-member", 100000)
tok1 = led.update(mid, rotate=True)
led.delete_key(initial_kid(led, mid))
led.delete_key(key_id_by_hash(NEW, db, mid, tok1))
results.append(check("R10 flag set to 1", flag(db, mid) == 1))
NEW.Ledger(db)
results.append(check("R10 both tokens dead", not auth_ok(NEW, db, tok0) and not auth_ok(NEW, db, tok1)))
results.append(check("R10 member has 0 key rows", len(keys(db, mid)) == 0))
results.append(check("R10 no legacy row", not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
tok2 = led.create_key(mid, "recovery")
NEW.Ledger(db)
results.append(check("R10 recovery key works after restart", auth_ok(NEW, db, tok2)))

# ---------------- R11: delete initial (flag=1) -> soft-delete member -> restart ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r11-member", 100000)
led.delete_key(initial_kid(led, mid))
led.delete_member(mid)
NEW.Ledger(db)
results.append(check("R11 old token dead", not auth_ok(NEW, db, tok0)))
results.append(check("R11 0 key rows after restart", len(keys(db, mid)) == 0))
results.append(check("R11 flag stays 1", flag(db, mid) == 1))

# ---------------- R12: rotate -> delete initial -> disable -> restart -> re-enable ----------------
db = fresh_db()
led = NEW.Ledger(db)
mid, tok0 = led.create("r12-member", 100000)
tok1 = led.update(mid, rotate=True)
led.delete_key(initial_kid(led, mid))
led.update(mid, enabled=False)
NEW.Ledger(db)
results.append(check("R12 rotated token dead while disabled", not auth_ok(NEW, db, tok1)))
results.append(check("R12 no legacy row while disabled",
                     not [k for k in keys(db, mid) if k[0] == "legacy-" + mid]))
led.update(mid, enabled=True)
NEW.Ledger(db)
results.append(check("R12 rotated token works after re-enable", auth_ok(NEW, db, tok1)))
results.append(check("R12 old token dead", not auth_ok(NEW, db, tok0)))

print()
print(f"{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
