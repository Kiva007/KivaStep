"""Phase 4C: independent canonical Python simulation, synthetic database only."""
from datetime import datetime
import json
import sqlite3
from pathlib import Path
import sys
from unittest.mock import patch

import ledger

mode, directory = sys.argv[1], Path(sys.argv[2]).resolve()
assert (directory / ".kivastep-stateproof").read_text() == "KivaStep stateproof database (synthetic only)\n"
path = directory / "state.sqlite"
assert path.is_file() and not path.is_symlink()
obj = object.__new__(ledger.Ledger)
obj.path = path
cur = datetime.fromisoformat("2027-01-31T15:59:59.123456+00:00")


class FixedDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cur if tz is None else cur.astimezone(tz)


def read_snapshot():
    with obj.connection() as db:
        return {k: [dict(row) for row in db.execute(q)] for k, q in {
            "requests": "SELECT * FROM requests ORDER BY rowid",
            "cache": "SELECT * FROM request_cache ORDER BY request_id",
            "frames": "SELECT * FROM frame_observations ORDER BY request_id,frame_no",
            "audit": "SELECT * FROM audit ORDER BY rowid",
            "schema": "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name",
        }.items()}


if mode == "gold":
    plan = json.loads((Path(__file__).parent / "evidence_plan.json").read_text())
    with patch.multiple(ledger, datetime=FixedDatetime,
                        now=lambda: cur.isoformat(timespec="seconds"),
                        month=lambda: cur.astimezone(ledger.BEIJING).strftime("%Y-%m")):
        for row in plan:
            name, rid = row["op"], row.get("id")
            if name == "reserve":
                with patch.object(ledger.secrets, "token_hex", return_value=rid):
                    obj.reserve("member-x", "ksm_fixture_x", "step-5", 10)
            elif name == "finish":
                obj.finish(rid, row["terminal"], row.get("consumed"),
                           credits=row.get("credits"), prompt_tokens=row.get("prompt"),
                           completion_tokens=row.get("completion"), cached_input_tokens=row.get("cached"),
                           cache_creation_tokens=row.get("creation"), usage_observed=row.get("usage_observed", False),
                           settle_reason=row.get("reason"), timing_json=row.get("timing_json"))
            elif name == "timing":
                obj.record_io_timing(rid, inbound_ms=row.get("inbound"), outbound_ms=row.get("outbound"))
            elif name == "probe":
                obj.record_probe(rid, pre_remaining=row.get("pre_remaining"), post_remaining=row.get("post_remaining"),
                                 pre_observed_at_ms=row.get("pre_at"), post_observed_at_ms=row.get("post_at"),
                                 delta=row.get("delta"), other_credits=row.get("other"), status=row.get("status"))
            elif name == "frames":
                obj.record_frame_observations(rid, row["frames"], row["summary"])
            elif name == "clock":
                cur = datetime.fromisoformat(row["at"])
            elif name == "window":
                assert obj.settled_credits_in_window(row["start"], row["end"], rid) == row["want"]
            elif name == "release":
                assert obj.release(rid) == row["changed"]
            else:
                raise AssertionError(name)
elif mode == "bad_frames":
    req = obj.reserve("member-x", "ksm_fixture_x", "step-5", 10)
    valid = {"frame_no": 1, "kind": "text", "observed_at_ms": 123}
    cases = [
        ("kind", req, {"frame_no": 2, "kind": "summary"}, {}),
        ("id", req, {"frame_no": 2, "kind": "done", "resp_id": "contains space"}, {}),
        ("model", req, {"frame_no": 2, "kind": "done", "model": "非标"}, {}),
        ("conflict", req, {"frame_no": 2, "kind": "usage", "conflict_code": "usage_change, "}, {}),
        ("missing timestamp", req, {"frame_no": 2, "kind": "usage"}, {}),
        ("duplicate input", req, valid, {}),
        ("summary key collision", req, {"frame_no": 0, "kind": "invalid", "observed_at_ms": 123}, {}),
        ("missing request", "vanished", None, {}),
        ("empty summary conflict", req, None, {"conflict": ""}),
    ]
    seen = {}
    for name, target, entry, summary in cases:
        try:
            obj.record_frame_observations(target, [valid, entry] if entry is not None else [], summary)
        except sqlite3.IntegrityError as error:
            seen[name] = getattr(error, "sqlite_errorname")
        except ValueError as error:
            seen[name] = str(error)
        else:
            raise AssertionError(name)
    with obj.connection() as db:
        assert db.execute("SELECT count(*) FROM frame_observations").fetchone()[0] == 0
    print(json.dumps(seen, sort_keys=True))
    sys.exit(0)
elif mode != "snapshot":
    raise AssertionError(mode)

print(json.dumps(read_snapshot(), ensure_ascii=False, sort_keys=True))
