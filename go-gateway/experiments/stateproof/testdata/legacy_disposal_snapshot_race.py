"""Deterministic legacy-disposer evidence race on a disposable SQLite database."""
from contextlib import closing
from pathlib import Path
import runpy
import sqlite3
import sys
import tempfile
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
CONNECT = sqlite3.connect
BEFORE = (9000, 8873)
AT = "2027-02-01T01:00:00+00:00"


def check(late_evidence):
    with tempfile.TemporaryDirectory(prefix="kivastep-synthetic-disposal-") as tmp:
        root = Path(tmp)
        db = root / "state.sqlite"
        (root / ".kivastep-stateproof").write_text(
            "KivaStep stateproof database (synthetic only)\n", encoding="utf-8"
        )
        (root / "synthetic-aead-key").write_bytes(b"\x01" * 32)
        with closing(CONNECT(db)) as con, con:
            con.executescript("""
                CREATE TABLE requests (
                    id TEXT PRIMARY KEY, at TEXT, member_id TEXT, model TEXT,
                    reserved INTEGER, settle_reason TEXT, probe_delta INTEGER,
                    probe_status TEXT, upstream_request_id TEXT,
                    probe_pre_remaining INTEGER, probe_post_remaining INTEGER,
                    latency_ms INTEGER, probe_other_credits REAL, status TEXT,
                    consumed INTEGER, prompt_tokens INTEGER,
                    completion_tokens INTEGER, credits REAL
                );
                CREATE TABLE frame_observations (
                    request_id TEXT, kind TEXT, frame_no INTEGER, usage_input INTEGER,
                    usage_output INTEGER, usage_cached INTEGER, conflict_code TEXT
                );
                CREATE TABLE request_cache (request_id TEXT, cached INTEGER);
                CREATE TABLE audit (at TEXT, action TEXT, member_id TEXT);
            """)
            con.execute("""
                INSERT INTO requests VALUES
                ('A', ?, 'synthetic', 'step-5', 1000, 'upstream_timeout', 127,
                 'ok', NULL, ?, ?, 1000, 0, 'unknown', NULL, NULL, NULL, NULL)
            """, (AT, *BEFORE))
            # B already exists outside A's competing-start window. Its probe
            # window evidence, not a new request, will become visible late.
            con.execute("""
                INSERT INTO requests (id, at, status)
                VALUES ('B', '2027-02-01T00:59:59+00:00', 'inflight')
            """)
            con.execute("""
                INSERT INTO frame_observations VALUES ('A','usage',1,90,1,0,NULL)
            """)
        connections = 0

        def connect_after_snapshot(path, *args, **kwargs):
            nonlocal connections
            assert Path(path).resolve() == db
            connections += 1
            if connections == 2:
                # The exact legacy oracle only opens connection 2 after its
                # SHA assertion. Also verify the copied DB and its evidence.
                backup, = (root / "legacy-backups").iterdir()
                assert backup.read_bytes() == db.read_bytes()
                with closing(CONNECT(backup)) as saved:
                    assert saved.execute("PRAGMA integrity_check").fetchone() == ("ok",)
                    assert saved.execute(
                        "SELECT probe_pre_remaining,probe_post_remaining FROM requests WHERE id='B'"
                    ).fetchone() == (None, None)
                if late_evidence:
                    with closing(CONNECT(db)) as other, other:
                        other.execute("""
                            UPDATE requests SET probe_pre_remaining=?,probe_post_remaining=?
                            WHERE id='B'
                        """, BEFORE)
                        assert other.execute(
                            "SELECT status FROM requests WHERE id='A'"
                        ).fetchone() == ("unknown",)
            return CONNECT(path, *args, **kwargs)

        script = HERE / "legacy_disposal_oracle.py"
        for run in range(2):
            with patch.object(sys, "argv", [str(script), str(root)]), patch.object(
                sqlite3, "connect", connect_after_snapshot
            ):
                try:
                    runpy.run_path(str(script), run_name="__main__")
                except SystemExit as exc:
                    assert exc.code == 0
                else:
                    raise AssertionError("disposer oracle did not exit")
            with closing(CONNECT(db)) as con:
                # Characterizes legacy only: even late evidence gets charged.
                assert con.execute(
                    "SELECT status, consumed, credits, prompt_tokens, completion_tokens "
                    "FROM requests WHERE id='A'"
                ).fetchone() == ("settled", 127, 127.0, None, None)
                assert con.execute("SELECT count(*) FROM request_cache").fetchone() == (0,)
                assert con.execute(
                    "SELECT status,probe_pre_remaining,probe_post_remaining FROM requests WHERE id='B'"
                ).fetchone() == ("inflight", *(BEFORE if late_evidence else (None, None)))
            assert connections == 2 + run


if __name__ == "__main__":
    check(late_evidence=False)
    check(late_evidence=True)
    print("Verified legacy control and post-snapshot evidence race (synthetic only).")
