"""Dot 19:14 acceptance: transaction atomicity isolation breakpoint.

The one-time migration initial_key_resurrection_cleanup_20261205, the
legacy-Key backfill and the applied_migrations marker row must all live
in ONE Ledger.__init__ write transaction: if any step throws mid-way,
all three must roll back and the DB must be identical to pre-migration.

Background: the deployed ledger.py (prod c0a1a185) did NOT guarantee
this. Its __init__ opens BEGIN IMMEDIATE via connection(write=True),
then calls db.executescript() for the schema — and executescript()
implicitly commits under isolation_level=None (Python 3.12.3 /
SQLite 3.45.1, verified by /tmp/probe_executescript.py). Everything
after it ran in autocommit, one statement at a time, so the
connection() rollback on exception was a no-op. The fix (ledger.py,
7673aa90) executes the schema statements one by one with db.execute()
so the whole __init__ stays in a single transaction.

Runs the Ledger class only (no gateway, no upstream, no real tokens).
Three module copies: ledger_old (prod d31312c3, pre-live-fix) builds
the pre-migration state; ledger_prefix (prod c0a1a185, unfixed) is the
control that must FAIL the atomicity checks; ledger_new (fixed) is the
code under test. A fresh Ledger instance on the same file simulates a
gateway restart.

Pre-migration state (built with OLD, same shape as T4/T6/RB1):
  member A: live, initial Key deleted, delete_key audit present,
      resurrected legacy row (enabled=1) already back
  member B: live, case (ii) — no row for key_hash + delete_key audit
  member C: live, never migrated — key_hash present, no rows, no audit
  member D: deleted member with a disabled legacy row
  member E: live member with a normal initial Key row
  one inflight request (status='inflight') — the trailing
      UPDATE requests SET status='unknown' is in the same transaction
      and must roll back too.

Breakpoints (each on a fresh DB, via a RAISE(ABORT) trigger):
  BP0  control: unfixed code, marker INSERT fails -> state DIFFERS
       (cleanup persisted: proves the test catches the defect)
  BP1  marker INSERT fails (last step) -> all three roll back
  BP2  cleanup DELETE fails (first step) -> all three roll back
  BP3  backfill INSERT fails (middle step) -> all three roll back
Each breakpoint asserts, after the propagated exception:
  - the resurrected legacy row is still there (cleanup rolled back)
  - initial_key_deleted column is ABSENT (the ALTER TABLE rolled back)
  - member C has 0 rows (backfill rolled back)
  - no marker row (BP1: table pre-created empty, still 0 rows;
    BP2/BP3: applied_migrations table absent)
  - the inflight request is still 'inflight'
  - the full dump (all tables + sqlite_master, timestamps masked)
    is identical to the pre-run snapshot
Recovery (each breakpoint, after dropping the trigger and re-running):
  the migration completes and the post-state matches expectations
  (A row gone + flag=1 + old token dead, B flag=1, C exactly 1 legacy
  row + token works, D/E untouched, marker exactly once, inflight
  request now 'unknown').
"""
import importlib.util
import sqlite3
import sys
import tempfile
from pathlib import Path

WORK = Path(__file__).parent
MIG = "initial_key_resurrection_cleanup_20261205"


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


OLD = load("ledger_old", WORK / "ledger_orig.py")
PREFIX = load("ledger_prefix", WORK / "ledger_prefix.py")
NEW = load("ledger_new", WORK / "ledger.py")


def fresh_db():
    f = tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False)
    f.close()
    return f.name


def tables(path):
    c = sqlite3.connect(path)
    out = [r[0] for r in c.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
    c.close()
    return out


def full_dump(path, mask_ts=True):
    """All tables + sqlite_master, sorted. Timestamp columns are masked
    when mask_ts is set (run-time values). The members flag column is
    captured by dumping PRAGMA table_info alongside the rows: if the
    column is absent pre-run it must still be absent after a failed run."""
    c = sqlite3.connect(path)
    out = {}
    out["__schema__"] = sorted(
        tuple(r) for r in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name"))
    out["__members_cols__"] = tuple(
        r[1] for r in c.execute("PRAGMA table_info(members)"))
    for t in tables(path):
        cols = [r[1] for r in c.execute(f"PRAGMA table_info({t})")]
        rows = c.execute(f"SELECT * FROM {t}").fetchall()
        norm = []
        for r in rows:
            vals = []
            for i, v in enumerate(r):
                col = cols[i] if i < len(cols) else f"c{i}"
                vals.append("<TS>" if mask_ts and col in ("applied_at", "created_at", "at") else v)
            norm.append(tuple(vals))
        out[t] = sorted(norm, key=repr)
    c.close()
    return out


def build_pre_state():
    db = fresh_db()
    led = OLD.Ledger(db)
    midA, tokA = led.create("bpA-member", 100000)
    midD, tokD = led.create("bpD-member", 100000)
    led.delete_member(midD)
    midE, tokE = led.create("bpE-member", 100000)
    c = sqlite3.connect(db)
    # A: resurrected legacy row (enabled=1) + delete_key audit
    c.execute("DELETE FROM member_keys WHERE member_id=? AND label='初始 Key'", (midA,))
    c.execute("INSERT INTO audit VALUES (?,?,?)",
              ("2026-12-05T06:46:54+00:00", "delete_key", midA))
    khA = c.execute("SELECT key_hash FROM members WHERE id=?", (midA,)).fetchone()[0]
    c.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
              ("legacy-" + midA, midA, khA, "初始 Key", 1, "2026-12-05T07:37:58+00:00"))
    # B: case (ii)
    c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,deleted) "
              "VALUES (?,?,?,?,?,0)",
              ("bpB", "bpB-member", 100000, 1, OLD.digest("ksm_test_bpB_0123456789abcdef")))
    c.execute("INSERT INTO audit VALUES (?,?,?)",
              ("2026-12-05T08:00:00+00:00", "delete_key", "bpB"))
    # C: never migrated
    c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,deleted) "
              "VALUES (?,?,?,?,?,0)",
              ("bpC", "bpC-member", 100000, 1, OLD.digest("ksm_test_bpC_0123456789abcdef")))
    # D: deleted member legacy row
    c.execute("DELETE FROM member_keys WHERE member_id=? AND label='初始 Key'", (midD,))
    c.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
              ("legacy-" + midD, midD, OLD.digest(tokD), "初始 Key", 0, "2026-12-05T07:00:00+00:00"))
    # one inflight request (trailing UPDATE must roll back too)
    c.execute("INSERT INTO requests (id,member_id,period,model,reserved,consumed,"
              "status,at) VALUES (?,?,?,?,?,?,?,?)",
              ("req-inflight-1", midA, "2026-12", "step-5", 100000, None,
               "inflight", "2026-12-05T09:00:00+00:00"))
    c.commit()
    c.close()
    return db, midA, tokA, midD, midE, tokE


def auth_ok(mod, path, token):
    try:
        mod.Ledger(path).authenticate(token)
        return True
    except mod.Rejected:
        return False


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (f" :: {detail}" if detail else ""))
    return cond


def flag(path, mid):
    c = sqlite3.connect(path)
    cols = [r[1] for r in c.execute("PRAGMA table_info(members)")]
    if "initial_key_deleted" not in cols:
        c.close()
        return "NO COL"
    row = c.execute("SELECT initial_key_deleted FROM members WHERE id=?", (mid,)).fetchone()
    c.close()
    return row[0] if row else None


def marker_rows(path):
    if "applied_migrations" not in tables(path):
        return "NO TABLE"
    c = sqlite3.connect(path)
    n = c.execute("SELECT count(*) FROM applied_migrations WHERE name=?", (MIG,)).fetchone()[0]
    c.close()
    return n


def expect_rolled_back(name, db, midA, snap):
    """After a failed Ledger() run: the DB must equal the pre-run snapshot."""
    res = []
    res.append(check(f"{name} exception propagated and state identical to pre-run",
                     full_dump(db) == snap))
    c = sqlite3.connect(db)
    a_row = c.execute("SELECT enabled FROM member_keys WHERE id='legacy-' || ?", (midA,)).fetchone()
    c_rows = c.execute("SELECT count(*) FROM member_keys WHERE member_id='bpC'").fetchone()[0]
    inflight = c.execute("SELECT status FROM requests WHERE id='req-inflight-1'").fetchone()[0]
    c.close()
    res.append(check(f"{name} resurrected legacy row still present",
                     a_row is not None and a_row[0] == 1))
    res.append(check(f"{name} flag column absent (ALTER TABLE rolled back)",
                     flag(db, midA) == "NO COL"))
    res.append(check(f"{name} backfill inserted nothing for C", c_rows == 0))
    res.append(check(f"{name} no marker row", marker_rows(db) in ("NO TABLE", 0)))
    res.append(check(f"{name} inflight request still inflight", inflight == "inflight"))
    return res


def expect_recovered(name, db, midA, tokA, midD, midE, tokE):
    """After dropping the trigger and re-running: migration completes."""
    res = []
    NEW.Ledger(db)
    led = NEW.Ledger(db)
    res.append(check(f"{name} recovery: marker exactly once", marker_rows(db) == 1))
    res.append(check(f"{name} recovery: A row gone, flag=1, old token dead",
                     len(led.list_keys(midA)) == 0 and flag(db, midA) == 1
                     and not auth_ok(NEW, db, tokA)))
    res.append(check(f"{name} recovery: B flag=1, no rows",
                     flag(db, "bpB") == 1 and len(led.list_keys("bpB")) == 0))
    res.append(check(f"{name} recovery: C backfilled 1 row, token works",
                     len(led.list_keys("bpC")) == 1 and
                     auth_ok(NEW, db, "ksm_test_bpC_0123456789abcdef")))
    c = sqlite3.connect(db)
    d_row = c.execute("SELECT enabled FROM member_keys WHERE id='legacy-' || ?", (midD,)).fetchone()
    inflight = c.execute("SELECT status FROM requests WHERE id='req-inflight-1'").fetchone()[0]
    c.close()
    res.append(check(f"{name} recovery: D legacy row kept disabled",
                     d_row is not None and d_row[0] == 0))
    res.append(check(f"{name} recovery: E token still works", auth_ok(NEW, db, tokE)))
    res.append(check(f"{name} recovery: inflight request now unknown", inflight == "unknown"))
    return res


results = []

# ---------------- BP0: control — unfixed code must FAIL atomicity ----------------
db, midA, tokA, midD, midE, tokE = build_pre_state()
c = sqlite3.connect(db)
c.execute("CREATE TABLE IF NOT EXISTS applied_migrations "
          "(name TEXT PRIMARY KEY, applied_at TEXT NOT NULL)")
c.execute("CREATE TRIGGER bp0 BEFORE INSERT ON applied_migrations "
          "BEGIN SELECT RAISE(ABORT, 'bp0-marker'); END;")
c.commit()
c.close()
snap = full_dump(db)
exc = None
try:
    PREFIX.Ledger(db)
except BaseException as e:  # noqa: BLE001 - the test wants the exact type
    exc = f"{type(e).__name__}: {e}"
after = full_dump(db)
results.append(check("BP0 control: unfixed code raises on marker insert",
                     exc is not None and "bp0-marker" in exc, str(exc)))
results.append(check("BP0 control: unfixed code does NOT roll back (state differs)",
                     after != snap,
                     f"diff tables={[t for t in set(snap) | set(after) if snap.get(t) != after.get(t)]}"))
c = sqlite3.connect(db)
a_gone = c.execute("SELECT count(*) FROM member_keys WHERE id='legacy-' || ?", (midA,)).fetchone()[0] == 0
c.close()
results.append(check("BP0 control: cleanup persisted under unfixed code (row gone)", a_gone))

# ---------------- BP1: marker INSERT fails (last step) ----------------
db, midA, tokA, midD, midE, tokE = build_pre_state()
c = sqlite3.connect(db)
c.execute("CREATE TABLE IF NOT EXISTS applied_migrations "
          "(name TEXT PRIMARY KEY, applied_at TEXT NOT NULL)")
c.execute("CREATE TRIGGER bp1 BEFORE INSERT ON applied_migrations "
          "BEGIN SELECT RAISE(ABORT, 'bp1-marker'); END;")
c.commit()
c.close()
snap = full_dump(db)
exc = None
try:
    NEW.Ledger(db)
except BaseException as e:  # noqa: BLE001
    exc = f"{type(e).__name__}: {e}"
results.append(check("BP1 exception propagates", exc is not None and "bp1-marker" in exc, str(exc)))
results += expect_rolled_back("BP1", db, midA, snap)
c = sqlite3.connect(db)
c.execute("DROP TRIGGER bp1")
c.commit()
c.close()
results += expect_recovered("BP1", db, midA, tokA, midD, midE, tokE)

# ---------------- BP2: cleanup DELETE fails (first step) ----------------
db, midA, tokA, midD, midE, tokE = build_pre_state()
c = sqlite3.connect(db)
c.execute("CREATE TRIGGER bp2 BEFORE DELETE ON member_keys "
          "WHEN OLD.id LIKE 'legacy-%' "
          "BEGIN SELECT RAISE(ABORT, 'bp2-delete'); END;")
c.commit()
c.close()
snap = full_dump(db)
exc = None
try:
    NEW.Ledger(db)
except BaseException as e:  # noqa: BLE001
    exc = f"{type(e).__name__}: {e}"
results.append(check("BP2 exception propagates", exc is not None and "bp2-delete" in exc, str(exc)))
results += expect_rolled_back("BP2", db, midA, snap)
c = sqlite3.connect(db)
c.execute("DROP TRIGGER bp2")
c.commit()
c.close()
results += expect_recovered("BP2", db, midA, tokA, midD, midE, tokE)

# ---------------- BP3: backfill INSERT fails (middle step) ----------------
db, midA, tokA, midD, midE, tokE = build_pre_state()
c = sqlite3.connect(db)
c.execute("CREATE TRIGGER bp3 BEFORE INSERT ON member_keys "
          "WHEN NEW.id LIKE 'legacy-%' "
          "BEGIN SELECT RAISE(ABORT, 'bp3-insert'); END;")
c.commit()
c.close()
snap = full_dump(db)
exc = None
try:
    NEW.Ledger(db)
except BaseException as e:  # noqa: BLE001
    exc = f"{type(e).__name__}: {e}"
results.append(check("BP3 exception propagates", exc is not None and "bp3-insert" in exc, str(exc)))
results += expect_rolled_back("BP3", db, midA, snap)
c = sqlite3.connect(db)
c.execute("DROP TRIGGER bp3")
c.commit()
c.close()
results += expect_recovered("BP3", db, midA, tokA, midD, midE, tokE)

print()
print(f"{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
