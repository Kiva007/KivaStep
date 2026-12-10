"""Characterize legacy rotation using only synthetic state and a pinned ledger."""
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import sys
import tempfile
from types import ModuleType
from unittest.mock import patch

PIN = "5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492"
MARKER = "KivaStep stateproof database (synthetic only)\n"
BEFORE = datetime(2027, 1, 31, 15, 59, 59, tzinfo=timezone.utc)
AFTER = datetime(2027, 1, 31, 16, 0, 0, tzinfo=timezone.utc)
SYNTHETIC_KEY = b"\x01" * 32


def load(fixture):
    source = fixture.read_bytes()
    assert hashlib.sha256(source).hexdigest() == PIN
    m = ModuleType("pinned_rotation_fixture")
    m.__file__ = str(fixture)
    sys.modules[m.__name__] = m
    exec(compile(source, m.__file__, "exec"), m.__dict__)
    return m


def open_marked(m, root):
    db, key = root / "state.sqlite", root / "synthetic-aead-key"
    assert root.stat().st_mode & 0o077 == 0
    assert (root / ".kivastep-stateproof").read_text() == MARKER
    assert not db.is_symlink() and not key.is_symlink()
    assert key.read_bytes() == SYNTHETIC_KEY
    return m.Ledger(db, key)


def frozen(m, instant):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)
    return patch.object(m, "datetime", Clock)


def state(l, mid, original):
    with l.connection() as db:
        live = db.execute(
            "SELECT key_budget,key_used_carry,key_used_carry_period "
            "FROM member_keys WHERE member_id=? AND enabled=1", (mid,)
        ).fetchall()
        assert len(live) == 1
        history = db.execute(
            "SELECT status,consumed,period FROM requests WHERE key_id=?",
            (original,),
        ).fetchall()
        assert [tuple(r) for r in history] == [("settled", 40, "2027-01")]
        count = db.execute(
            "SELECT COUNT(*) FROM requests WHERE member_id=?", (mid,)
        ).fetchone()[0]
        assert count == 1
        return tuple(live[0])


def reject(m, action, code, reason):
    try:
        action()
    except m.Rejected as e:
        assert (e.code, e.error) == (code, reason)
    else:
        raise AssertionError("synthetic admission unexpectedly succeeded")


def allow(l, mid, token):
    rid = l.reserve(mid, token, "step-5", 15)
    with l.connection() as db:
        row = db.execute("SELECT status,reserved FROM requests WHERE id=?", (rid,)).fetchone()
    assert tuple(row) == ("inflight", 15)


def second_rotation(m, l, mid, token, original):
    assert m.month() == "2027-01"
    assert l.authenticate(token) == mid
    assert state(l, mid, original) == (50, 40, "2027-01")
    reject(m, lambda: l.reserve(mid, token, "step-5", 15), 429, "key_budget_exhausted")
    second = l.update(mid, rotate=True)
    reject(m, lambda: l.authenticate(token), 401, "invalid_member_key")
    assert l.authenticate(second) == mid
    assert state(l, mid, original) == (50, 0, "2027-01")
    # Original settled spend still counts against the member.
    l.update(mid, budget=50)
    reject(m, lambda: l.reserve(mid, second, "step-5", 15), 429, "member_budget_exhausted")
    assert state(l, mid, original) == (50, 0, "2027-01")
    l.update(mid, budget=100)
    allow(l, mid, second)


def python_only(m, rollover):
    with tempfile.TemporaryDirectory(prefix="kivastep-synthetic-rotation-") as temp:
        root = Path(temp)
        (root / ".kivastep-stateproof").write_text(MARKER)
        (root / "synthetic-aead-key").write_bytes(SYNTHETIC_KEY)
        (root / "synthetic-aead-key").chmod(0o600)
        with frozen(m, BEFORE):
            l = open_marked(m, root)
            mid, initial = l.create("synthetic", 100)
            with l.connection() as db:
                orig = db.execute("SELECT id FROM member_keys WHERE member_id=?", (mid,)).fetchone()[0]
            l.edit_key(orig, "synthetic capped Key", 50)
            rid = l.reserve(mid, initial, "step-5", 40)
            l.finish(rid, "settled", 40)
            first = l.update(mid, rotate=True)
            reject(m, lambda: l.authenticate(initial), 401, "invalid_member_key")
            if not rollover:
                second_rotation(m, l, mid, first, orig)
                return
            assert state(l, mid, orig) == (50, 40, "2027-01")
            reject(m, lambda: l.reserve(mid, first, "step-5", 15), 429, "key_budget_exhausted")
        with frozen(m, AFTER):
            assert m.month() == "2027-02"
            second = l.update(mid, rotate=True)
            assert state(l, mid, orig) == (50, 0, "2027-02")
            allow(l, mid, second)


if __name__ == "__main__":
    oracle = load(Path(sys.argv[1]))
    if len(sys.argv) == 3:
        with frozen(oracle, BEFORE):
            legacy = open_marked(oracle, Path(sys.argv[2]))
            second_rotation(
                oracle, legacy, "go-carry-member", "ksm_go_fixture_first_rotation", "go-carry-key"
            )
        print("Synthetic Go-to-legacy-Python rotation characterized.")
    else:
        assert len(sys.argv) == 2
        python_only(oracle, rollover=False)
        python_only(oracle, rollover=True)
        print("Synthetic legacy repeated rotation and Beijing rollover characterized.")
