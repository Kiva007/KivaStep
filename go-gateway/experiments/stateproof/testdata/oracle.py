"""Synthetic-only differential oracle against the repository's Python Ledger."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sqlite3
import sys
from unittest.mock import patch

import ledger as current

DIR = Path(sys.argv[2]).resolve()
DB = DIR / "state.sqlite"
SENTINEL = DIR / ".kivastep-stateproof"
EXPECTED = "KivaStep stateproof database (synthetic only)\n"
TEST_KEY = DIR / "synthetic-aead-key"
START = "2027-01-31T15:59:59+00:00"


def safe():
    assert SENTINEL.is_file() and SENTINEL.read_text() == EXPECTED
    assert DB.is_file() and not DB.is_symlink()
    assert TEST_KEY.is_file() and TEST_KEY.read_bytes() == b"\x01" * 32


def settings(obj, at):
    return patch.multiple(current, month=lambda: "2027-01" if at < "2027-01-31T16:00:00+00:00" else "2027-02",
                          now=lambda: at)


def seed():
    assert not DB.exists() and not SENTINEL.exists() and not TEST_KEY.exists()
    DIR.chmod(0o700)
    TEST_KEY.write_bytes(b"\x01"*32)
    fd = os.open(SENTINEL, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as marker:
        os.fchmod(marker.fileno(), 0o600)
        marker.write(EXPECTED)
    ledger = current.Ledger(DB, TEST_KEY)
    vals = [("member-a", "ksm_fixture_a", 200, 1, 0), ("member-x", "ksm_fixture_x", 400, 1, 0),
            ("member-d", "ksm_fixture_disabled", 50, 0, 0), ("member-deleted", "ksm_fixture_deleted", 50, 1, 1)]
    keys = [("key-a", "member-a", "ksm_fixture_a", 150), ("key-b", "member-a", "ksm_fixture_b", None),
            ("key-zero", "member-a", "ksm_fixture_zero", 0), ("key-x", "member-x", "ksm_fixture_x", None),
            ("key-d", "member-d", "ksm_fixture_disabled", 10), ("key-deleted", "member-deleted", "ksm_fixture_deleted", 10)]
    with ledger.connection(write=True) as db:
        db.executemany("INSERT INTO members(id,name,budget,enabled,key_hash,deleted) VALUES (?,?,?,?,?,?)",
                       [(mid, mid, budget, enabled, current.digest(token), deleted)
                        for mid, token, budget, enabled, deleted in vals])
        db.executemany("INSERT INTO member_keys(id,member_id,key_hash,enabled,created_at,key_budget) VALUES (?,?,?,1,?,?)",
                       [(kid, mid, current.digest(tok), START, cap) for kid, mid, tok, cap in keys])
        # A genuinely historical row: missing key_id must count only for the member.
        db.execute("INSERT INTO requests(id,member_id,period,model,reserved,consumed,status,at) "
                   "VALUES ('prior','member-a','2027-01','step-5',10,10,'settled',?)", (START,))
    return ledger


def no_init():
    # Ordinary Ledger.__init__ has a startup inflight cleanup and migrations.
    # Use its real methods on synthetic state without unintentionally running
    # those at the start of a separate rotate/revoke helper process.
    safe()
    obj = object.__new__(current.Ledger)
    obj.path = DB
    obj._key_aead = None
    if TEST_KEY.exists():
        obj._key_aead = current.AESGCM(current.load_key_encryption_key(TEST_KEY))
    return obj


def update(obj, action, at):
    with settings(obj, at):
        if action == "rotate":
            with patch.object(current.secrets, "token_urlsafe", return_value="fixture_replacement"), \
                 patch.object(current.secrets, "token_hex", return_value="key-rotated"):
                obj.update("member-a", budget=400)
                return obj.update("member-a", rotate=True)
        if action == "revoke":
            obj.revoke_key("key-rotated")
            return "revoke"


def golden():
    obj = seed()
    actions = json.loads((Path(__file__).parent / "plan.json").read_text())
    at = START
    outcomes = []
    for act in actions:
        name = act["op"]
        try:
            with settings(obj, at):
                if name == "clock":
                    at = act["at"]
                    value = "clock"
                elif name == "auth":
                    value = obj.authenticate(act["token"])
                elif name == "reserve":
                    with patch.object(current.secrets, "token_hex", return_value=act["id"]):
                        value = obj.reserve(act.get("member", "member-a"), act["token"], "step-5", act["amount"],
                                            client=act.get("client"), reasoning_effort=act.get("reasoning"))
                elif name == "finish":
                    obj.finish(act["id"], act["status"], act.get("consumed"),
                               prompt_tokens=act.get("prompt"), completion_tokens=act.get("completion"),
                               cached_input_tokens=act.get("cached"), cache_creation_tokens=act.get("cache_creation"),
                               latency_ms=act.get("latency_ms"), ttft_ms=act.get("ttft_ms"), credits=act.get("credits"),
                               usage_observed=act.get("usage_observed", False), settle_reason=act.get("reason"),
                               upstream_request_id=act.get("upstream_id"), timing_json=act.get("timing"))
                    value = "finish"
                elif name == "recover":
                    obj = current.Ledger(DB, TEST_KEY)
                    value = "recover"
                elif name in ("rotate", "revoke"):
                    value = update(obj, name, at)
                else:
                    raise AssertionError(name)
        except current.Rejected as error:
            value = f"{error.code}:{error.error}"
        outcomes.append(value)
    return {"outcomes": outcomes, "snapshot": snapshot()}


def snapshot():
    safe()
    obj = no_init()
    with obj.connection() as db:
        tables = dict(
            requests="SELECT * FROM requests ORDER BY id",
            request_cache="SELECT * FROM request_cache ORDER BY request_id",
            audit="SELECT * FROM audit ORDER BY rowid",
            members="SELECT * FROM members ORDER BY id",
            # Encryption is not a candidate concern. Normalize synthetic random ciphertext only.
            member_keys="""SELECT id,member_id,key_hash,label,enabled,created_at,key_plain,
                                  (key_cipher IS NOT NULL) AS cipher_present,key_budget,key_used_carry,
                                  key_used_carry_period FROM member_keys ORDER BY id""",
            schema="SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name",
        )
        return {key: [dict(row) for row in db.execute(query)] for key, query in tables.items()}


def concurrent_golden():
    obj = seed()
    def reserve(_):
        try:
            obj.reserve("member-a", "ksm_fixture_b", "step-5", 25)
            return "ok"
        except current.Rejected as exc:
            return f"{exc.code}:{exc.error}"
    with settings(obj, START), ThreadPoolExecutor(12) as pool:
        out = sorted(pool.map(reserve, range(12)))
    return out


def boundary():
    from threading import Event, Thread
    safe()
    obj = no_init()
    waiting = Event()
    expected = []

    def period():
        waiting.set()
        return "2027-01"

    def work():
        with patch.object(current, "month", period), patch.object(current, "now", return_value="2027-01-31T16:00:00+00:00"), patch.object(current.secrets, "token_hex", return_value="py-boundary"):
            expected.append(obj.reserve("member-a", "ksm_fixture_b", "step-5", 1))

    with obj.connection(write=True):
        child = Thread(target=work)
        child.start()
        assert waiting.wait(2)
        assert not expected
    child.join(2)
    assert expected == ["py-boundary"]
    with obj.connection() as db:
        return list(db.execute("SELECT period,at FROM requests WHERE id='py-boundary'").fetchone())


def crash():
    obj = seed()
    with settings(obj, START), patch.object(current.secrets, "token_hex", return_value="restart"):
        obj.reserve("member-a", "ksm_fixture_b", "step-5", 61)
    with obj.connection(write=True) as txn:
        txn.execute("UPDATE requests SET status='settled',consumed=999 WHERE id='restart'")
        os._exit(77)  # force process death before __exit__/commit


def details():
    safe()
    with sqlite3.connect(DB) as db:
        return {"sqlite_version": sqlite3.sqlite_version,
                "source_id": db.execute("select sqlite_source_id()").fetchone()[0],
                "journal_mode": db.execute("pragma journal_mode").fetchone()[0],
                "compile_options": [r[0] for r in db.execute("pragma compile_options")]}


mode = sys.argv[1]
if mode == "gold":
    result = golden()
elif mode == "seed":
    seed()
    result = "seed"
elif mode == "mutation":
    result = update(no_init(), sys.argv[3], sys.argv[4])
elif mode == "recover":
    safe()
    current.Ledger(DB, TEST_KEY)
    result = "recover"
elif mode == "snapshot":
    result = snapshot()
elif mode == "concurrent":
    result = concurrent_golden()
elif mode == "boundary":
    result = boundary()
elif mode == "crash":
    crash()
elif mode == "details":
    result = details()
else:
    raise AssertionError(mode)
print(json.dumps(result, sort_keys=True, ensure_ascii=False))
