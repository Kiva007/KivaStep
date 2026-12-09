"""Read-only mock fixture for the pinned Python admin model and traffic cards."""
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import sqlite3
import sys

SOURCE_SHA = "e7783b29fa89da6f9e591381f37438b46171afc9aed637e5448d75715d31ea6f"
CLOCK = datetime(2026, 12, 9, 14, 0, tzinfo=timezone.utc)


def metrics_reader(source):
    source = source.resolve()
    code = source.read_bytes()
    if hashlib.sha256(code).hexdigest() != SOURCE_SHA:
        raise SystemExit("panel_analytics.py does not match the pinned live baseline")
    isolated = {"__name__": "pinned_panel_analytics", "__file__": str(source)}
    exec(compile(code, str(source), "exec"), isolated)
    return isolated["overview_metrics"]


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: panel_metrics_oracle.py /path/to/live-baseline/panel_analytics.py")
    source = Path(sys.argv[1])
    read_metrics = metrics_reader(source)
    with sqlite3.connect(":memory:") as db:
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE requests(id TEXT PRIMARY KEY, member_id TEXT, period TEXT, model TEXT,
              status TEXT, settle_reason TEXT, at TEXT, consumed INTEGER, prompt_tokens INTEGER,
              completion_tokens INTEGER, ttft_ms INTEGER, latency_ms INTEGER, inbound_ms INTEGER,
              outbound_ms INTEGER);
            CREATE TABLE request_cache(request_id TEXT PRIMARY KEY, cached_input_tokens INTEGER);
        """)
        for i in range(10):
            db.execute("""INSERT INTO requests VALUES (?, 'member-a', '2026-12', 'step-5',
                'settled', 'stream_done_usage', '2026-12-09T13:59:00+00:00', 394, 88, 200,
                1000, 4000, 15, 16)""", (f"fixture-{i}",))
        baseline = read_metrics(db, CLOCK)
        model, p90, tps, count = baseline["performance"][0]
        assert (model, p90, count) == ("step-5", 1000, 10)
        assert abs(tps - 200 / 3) < 1e-9
        assert baseline["tpm"] == 2.0
        assert baseline["rpm"] == 10 / 1440

        # Changes only the upstream first-event milestone for nine requests.
        # The separate client visible milestones below are fixture inputs,
        # not real or simulated network measurements.
        db.execute("""UPDATE requests SET ttft_ms=200, settle_reason='message_stop_usage'
                      WHERE id != 'fixture-0'""")
        mixed = read_metrics(db, CLOCK)
        assert len(mixed["performance"]) == 1
        model, p90, tps, count = mixed["performance"][0]
        assert (model, p90, count) == ("step-5", 200, 10)
        assert abs(tps - 200 / 3.8) < 1e-9
        visible_before = [1000] * 10
        visible_after = [1000] + [2000] * 9
        assert sorted(visible_before)[8] == 1000 and sorted(visible_after)[8] == 2000

        # Probe-only reconciliation adds a settled call and Credits,
        # but does not fabricate usage, a stream-rate sample, or TPS.
        db.execute("""INSERT INTO requests(id, member_id, period, model, status, settle_reason, at, consumed)
                      VALUES ('probe-only', 'member-a', '2026-12', 'step-5', 'settled',
                              'upstream_timeout', '2026-12-09T13:59:59+00:00', 127)""")
        reconciled = read_metrics(db, CLOCK)
        assert reconciled["rpm"] == 11 / 1440 and reconciled["tpm"] == 2.0
        assert reconciled["credits"] == mixed["credits"] + 127
        assert reconciled["performance"] == mixed["performance"]
        assert reconciled["input"] == mixed["input"] and reconciled["output"] == mixed["output"]
    print("PASS: pinned card mix, illustrative client-text divergence, probe-only settled RPM/TPM")


if __name__ == "__main__":
    main()
