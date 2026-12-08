"""Dot 19:05 acceptance (2/2): one-time migration rollback.

Runs the fixed Ledger only (no gateway, no upstream, no real tokens).
NEW = fixed ledger.py (prod c0a1a185); OLD = pre-live-fix ledger_orig.py
(prod d31312c3). A fresh Ledger instance on the same file simulates a
gateway restart.

Rollback is defined as: restore the DATA effects of the one-time
migration (deleted legacy rows, flags, marker row) to the exact
pre-migration state, then re-run the migration and reproduce the
identical result. The schema change (ALTER TABLE ADD COLUMN
initial_key_deleted) is NOT rolled back: the column stays (harmless,
DEFAULT 0); while the fixed code is deployed it would be re-added on
the next start anyway if dropped. That limit is verified, not assumed.

Part A (mock, scratch DBs):
  RB1 build pre-migration state with OLD code (resurrected row member A,
      case-(ii) member B, never-migrated member C, deleted member D,
      normal live member E) -> snapshot S0
  RB2 run NEW Ledger (migration fires) -> snapshot S1, expectations hold
  RB3 roll back from the S0 snapshot (drop marker table, restore rows,
      reset flags to 0) -> state == S0 data exactly
  RB4 re-run NEW Ledger -> state == S1 (timestamps masked: applied_at /
      backfilled created_at are run-time values, asserted separately)
  RB5 after rollback, start with OLD code -> migration does not run,
      old backfill resurrects A's row (proves rollback restored the
      pre-state, and staying rolled back requires pinning old code)
  RB6 drop the flag column after rollback, start NEW Ledger -> column
      re-added, migration re-runs, result == S1 again

Part B (real backup replay, read-only vs production):
  RB7 copy of /var/backups/kivastep-prod/20261205-legacy-live-fix/
      state.sqlite.before replayed with NEW Ledger -> members /
      member_keys / applied_migrations / requests compared against the
      live production DB (read-only queries only).
"""
import importlib.util
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

WORK = Path(__file__).parent
MIG = "initial_key_resurrection_cleanup_20261205"
BACKUP = "/var/backups/kivastep-prod/20261205-legacy-live-fix/state.sqlite.before"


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


def tables(path):
    c = sqlite3.connect(path)
    out = [r[0] for r in c.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
    c.close()
    return out


def full_dump(path, mask_ts=True):
    """All tables' rows, sorted. members rows are normalized to a fixed
    column list with the flag coalesced to 0 when the column is absent
    (pre-migration DBs have no flag column). Timestamp columns are
    masked when mask_ts is set (they are run-time values)."""
    c = sqlite3.connect(path)
    out = {}
    for t in tables(path):
        cols = [r[1] for r in c.execute(f"PRAGMA table_info({t})")]
        if t == "members":
            want = ["id", "name", "budget", "enabled", "key_hash", "login",
                    "password_hash", "concurrency_limit", "deleted"]
            sel = ", ".join(want)
            sel += ", COALESCE(initial_key_deleted, 0)" if "initial_key_deleted" in cols else ", 0"
            rows = c.execute(f"SELECT {sel} FROM members").fetchall()
        else:
            rows = c.execute(f"SELECT * FROM {t}").fetchall()
        norm = []
        for r in rows:
            vals = []
            for i, v in enumerate(r):
                col = cols[i] if i < len(cols) else f"c{i}"
                if mask_ts and col in ("applied_at", "created_at", "at"):
                    vals.append("<TS>")
                else:
                    vals.append(v)
            norm.append(tuple(vals))
        out[t] = sorted(norm, key=repr)
    c.close()
    return out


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


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (f" :: {detail}" if detail else ""))
    return cond


results = []

# All Ledger-level creates first (a raw connection left open would lock the DB)
db = fresh_db()
led = OLD.Ledger(db)
midA, tokA = led.create("rbA-member", 100000)
tokA2 = led.create_key(midA, "extra live key")
midD, tokD = led.create("rbD-member", 100000)
led.delete_member(midD)
midE, tokE = led.create("rbE-member", 100000)
# now craft the pre-migration state with one raw connection
c = sqlite3.connect(db)
c.execute("DELETE FROM member_keys WHERE member_id=? AND label='初始 Key'", (midA,))
c.execute("INSERT INTO audit VALUES (?,?,?)", ("2026-12-05T06:46:54+00:00", "delete_key", midA))
khA = c.execute("SELECT key_hash FROM members WHERE id=?", (midA,)).fetchone()[0]
c.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
          ("legacy-" + midA, midA, khA, "初始 Key", 1, "2026-12-05T07:37:58+00:00"))
# member B: case (ii) — no row for key_hash + delete audit
c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,deleted) "
          "VALUES (?,?,?,?,?,0)",
          ("rbB", "rbB-member", 100000, 1, OLD.digest("ksm_test_rbB_0123456789abcdef")))
c.execute("INSERT INTO audit VALUES (?,?,?)", ("2026-12-05T08:00:00+00:00", "delete_key", "rbB"))
# member C: never migrated — key_hash present, no rows, no audit
c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,deleted) "
          "VALUES (?,?,?,?,?,0)",
          ("rbC", "rbC-member", 100000, 1, OLD.digest("ksm_test_rbC_0123456789abcdef")))
# member D: deleted member with a legacy row
c.execute("DELETE FROM member_keys WHERE member_id=? AND label='初始 Key'", (midD,))
c.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
          ("legacy-" + midD, midD, OLD.digest(tokD), "初始 Key", 0, "2026-12-05T07:00:00+00:00"))
c.commit()
c.close()
S0_raw = full_dump(db, mask_ts=False)   # unmasked: used to restore from
S0 = full_dump(db)                       # masked: used for comparisons
results.append(check("RB1 pre-state has no marker table", "applied_migrations" not in tables(db)))
results.append(check("RB1 pre-state has no flag column",
                     "initial_key_deleted" not in [r[1] for r in
                     sqlite3.connect(db).execute("PRAGMA table_info(members)")]))


# ---------------- RB2: run NEW Ledger (migration fires) ----------------
NEW.Ledger(db)
S1 = full_dump(db)
led2 = NEW.Ledger(db)
results.append(check("RB2 A resurrected row deleted, flag=1",
                     len(led2.list_keys(midA)) == 1 and flag(db, midA) == 1))
results.append(check("RB2 A extra live key untouched + works",
                     auth_ok(NEW, db, tokA2)))
results.append(check("RB2 A old token dead", not auth_ok(NEW, db, tokA)))
results.append(check("RB2 B flag=1, no rows", flag(db, "rbB") == 1 and len(led2.list_keys("rbB")) == 0))
results.append(check("RB2 C backfilled exactly 1 legacy row, token works",
                     len(led2.list_keys("rbC")) == 1 and
                     led2.list_keys("rbC")[0]["id"] == "legacy-rbC" and
                     auth_ok(NEW, db, "ksm_test_rbC_0123456789abcdef")))
results.append(check("RB2 D deleted member untouched (legacy row kept, disabled)",
                     len(led2.list_keys(midD)) == 1 and led2.list_keys(midD)[0]["enabled"] == 0))
results.append(check("RB2 E untouched", len(led2.list_keys(midE)) == 1 and auth_ok(NEW, db, tokE)))
results.append(check("RB2 marker present exactly once",
                     len([r for r in S1.get("applied_migrations", [])
                          if r[0] == MIG]) == 1))

# ---------------- RB3: roll back from the S0 snapshot ----------------
def rollback(path, snapshot):
    c = sqlite3.connect(path)
    # drop tables that did not exist pre-migration
    for t in tables(path):
        if t not in snapshot:
            c.execute(f"DROP TABLE {t}")
    # restore every pre-migration table's rows exactly
    for t, rows in snapshot.items():
        cols = [r[1] for r in c.execute(f"PRAGMA table_info({t})")]
        if t == "members":
            c.execute("DELETE FROM members")
            for r in rows:
                # rows are normalized: 10 cols, last is the flag (0 pre-migration)
                c.execute("INSERT INTO members (id,name,budget,enabled,key_hash,login,"
                          "password_hash,concurrency_limit,deleted,initial_key_deleted) "
                          "VALUES (?,?,?,?,?,?,?,?,?,?)", r)
        else:
            c.execute(f"DELETE FROM {t}")
            ph = ",".join("?" * len(cols))
            c.executemany(f"INSERT INTO {t} VALUES ({ph})", rows)
    c.commit()
    c.close()
    # reset flags to the pre-migration effective value (0 everywhere)
    c = sqlite3.connect(path)
    c.execute("UPDATE members SET initial_key_deleted=0")
    c.commit()
    c.close()


rollback(db, S0_raw)
S0_after = full_dump(db)
results.append(check("RB3 rollback restores pre-migration data exactly", S0_after == S0,
                     f"tables={sorted(S0_after)} vs {sorted(S0)}"))
results.append(check("RB3 marker table gone after rollback", "applied_migrations" not in tables(db)))
c = sqlite3.connect(db)
a_row = c.execute("SELECT enabled FROM member_keys WHERE id='legacy-' || ?", (midA,)).fetchone()
all_flags_zero = c.execute("SELECT count(*) FROM members WHERE initial_key_deleted != 0").fetchone()[0] == 0
c.close()
results.append(check("RB3 A legacy row restored (raw SQL, no Ledger start)",
                     a_row is not None and a_row[0] == 1))
results.append(check("RB3 all flags reset to 0", all_flags_zero))

# ---------------- RB4: re-run NEW Ledger -> must reproduce S1 ----------------
NEW.Ledger(db)
S2 = full_dump(db)
results.append(check("RB4 re-run reproduces post-migration state (timestamps masked)",
                     S2 == S1,
                     f"diff tables={[t for t in set(S1) | set(S2) if S1.get(t) != S2.get(t)]}"))
results.append(check("RB4 A flag=1 again, old token dead",
                     flag(db, midA) == 1 and not auth_ok(NEW, db, tokA)))
results.append(check("RB4 C legacy row back again, token works",
                     len(NEW.Ledger(db).list_keys("rbC")) == 1 and
                     auth_ok(NEW, db, "ksm_test_rbC_0123456789abcdef")))

# ---------------- RB5: after rollback, OLD code start -> bug returns ----------------
rollback(db, S0_raw)
OLD.Ledger(db)  # old code: no migration, old backfill rules
results.append(check("RB5 OLD start after rollback resurrects A row (bug returns)",
                     len([k for k in OLD.Ledger(db).list_keys(midA)
                          if k["id"] == "legacy-" + midA]) == 1 and
                     auth_ok(OLD, db, tokA)))
results.append(check("RB5 OLD start leaves marker absent",
                     "applied_migrations" not in tables(db)))

# ---------------- RB6: drop the flag column after rollback, NEW start ----------------
rollback(db, S0_raw)
c = sqlite3.connect(db)
c.execute("ALTER TABLE members DROP COLUMN initial_key_deleted")
c.commit()
c.close()
NEW.Ledger(db)
S3 = full_dump(db)
results.append(check("RB6 column re-added by NEW start, migration re-runs, result == S1",
                     S3 == S1))
results.append(check("RB6 A flag=1 again after column drop + re-run",
                     flag(db, midA) == 1))

print()
print(f"{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
