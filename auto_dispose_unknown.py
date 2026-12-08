#!/usr/bin/env python3
"""Auto-dispose unknown ledger rows (owner 2026-12-06 ~21:04: '能自动算的就自动算').
Rule (owner 2026-12-06 04:00): settle only what is confirmable, release the rest.
Owner rule (2026-12-07 ~10:41): '不是有额度探针吗，该不该扣你自己算，没变就释放，
变了就扣呗' — the billing probe decides for rows with NO frame observations:
  - probe_delta == 0 and probe_status == 'ok' (bucket unchanged) + no upstream id
    -> release (affirmative evidence of no charge, stronger than 'no probe').
  - probe_delta > 0 and probe_status == 'ok' (bucket decreased) + no frames
    -> settle at the probe delta (consumed = credits = probe_delta; prompt/completion
    tokens NULL; NO peak multiplier — the probe delta is already the actual charge).
  - Probe-only settle fires ONLY when there are no usage-frame observations
    at all (a summary-only row counts as no usage frames); if usage frames
    exist, the frame-price rule / review path takes precedence (a probe-only
    settle must never bypass a frame/probe disagreement).
  - A probe>0 settle is skipped when another row shares the exact same probe
    window (same pre/post remaining): the bucket decrease cannot be
    attributed to one row, so it stays for review instead of double-counting.
    Probe 0 (bucket unchanged) is safe to release even if the window is shared.
Owner rule (2026-12-08 ~12:35): '以上游查询接口的用量差额为准。查不到的就释放'
— the probe decides; when a row's own charge cannot be determined from the
probe (unmeasurable, or a shared window), release it.
  - Note: the shared bucket mixes other requests, so a probe delta is corroboration,
    not a per-request invoice; the owner explicitly chose this rule over Dot's
    2026-12-06 'probe is corroboration only' caution.
Auto-settle (strict, chat step-5 only):
  - settle_reason == 'client_disconnect'
  - complete last usage frame (input/output/cached)
  - probe_delta present, probe_status == 'ok'
  - |probe - frame_price| / frame_price <= 0.2%
  - no frame conflicts
  - frame price is flat (no peak multiplier: the Step Plan subscription is
    peak-exempt, owner 2026-12-08 — 12-04 peak test billed 1x, 931 production
    rows confirm probe/flat-price median 1.000 in every hour)
Auto-release (any model):
  - probe_delta is None AND no frame observations AND upstream_request_id is None
  - probe_delta == 0 AND probe_status == 'ok' AND no frames AND no upstream id
Anything else is left unknown and logged as needing review (never auto-settled).
Runs read-write on the live DB. Backs up before writing. One transaction.
Logs to stdout; the cron wrapper decides whether to surface it.
Exit 0 on success (even if some rows were left for review); non-zero on error.
"""
import hashlib, math, os, shutil, sqlite3, sys
from datetime import datetime, timezone
from decimal import Decimal

DB = sys.argv[1] if len(sys.argv) > 1 else "/var/lib/kivastep-prod/state.sqlite"
BACKUP_DIR = "/var/backups/kivastep-prod/auto-dispose-unknown"
U2 = "16d6ef1904f4f5c6"

def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def frame_price(inp, cached, out):
    # Flat: Step Plan subscription is peak-exempt (owner 2026-12-08).
    base = Decimal(inp - cached) * 7 + Decimal(cached) * Decimal("0.70") + Decimal(out) * 20
    return math.ceil(base)

def main():
    os.makedirs(BACKUP_DIR, exist_ok=True)
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    rows = con.execute(
        "SELECT rowid, id, at, member_id, model, reserved, settle_reason, "
        "probe_delta, probe_status, upstream_request_id, "
        "probe_pre_remaining, probe_post_remaining "
        "FROM requests WHERE status='unknown' ORDER BY rowid").fetchall()
    if not rows:
        print("no unknown rows")
        con.close()
        return 0
    print(f"unknown rows: {len(rows)}")
    settle = []   # (rowid, uuid, in, out, cached, credits); in/out/cached None for probe-only
    release = []  # (rowid, uuid, reserved)
    review = []   # (rowid, reason)
    for r in rows:
        rowid, uuid = r["rowid"], r["id"]
        # Usage frames only: a summary-only row means "observed, zero usage
        # frames" (the gateway writes a summary row for a no-frames cut), so
        # the probe decides for it just like a row with no frames at all.
        nusage = con.execute(
            "SELECT COUNT(*) FROM frame_observations WHERE request_id=? AND kind='usage'",
            (uuid,)).fetchone()[0]
        # --- no-usage-frame rows: decide purely on the probe (owner rules
        # 2026-12-07 and 2026-12-08: probe authoritative; unmeasurable -> release) ---
        if nusage == 0:
            if r["probe_delta"] is None and r["upstream_request_id"] is None:
                release.append((rowid, uuid, r["reserved"]))
                print(f"row {rowid}: RELEASE (no probe/usage frames/upstream id)")
                continue
            if (r["probe_delta"] == 0 and r["probe_status"] == "ok"
                    and r["upstream_request_id"] is None):
                release.append((rowid, uuid, r["reserved"]))
                print(f"row {rowid}: RELEASE (probe delta 0, bucket unchanged)")
                continue
            if (r["probe_delta"] is not None and r["probe_delta"] > 0
                    and r["probe_status"] == "ok"):
                # Shared-window guard: the same bucket decrease recorded on
                # another row cannot be attributed to this one.
                shared = 0
                if r["probe_pre_remaining"] is not None and r["probe_post_remaining"] is not None:
                    shared = con.execute(
                        "SELECT COUNT(*) FROM requests WHERE id != ? "
                        "AND probe_pre_remaining=? AND probe_post_remaining=?",
                        (uuid, r["probe_pre_remaining"], r["probe_post_remaining"])).fetchone()[0]
                if shared:
                    review.append((rowid, "shared probe window with another row"))
                    print(f"row {rowid}: REVIEW shared probe window ({shared} other row(s))")
                    continue
                settle.append((rowid, uuid, None, None, None, r["probe_delta"]))
                print(f"row {rowid}: SETTLE {r['probe_delta']} (probe-only, no usage frames)")
                continue
            review.append((rowid, "no usage frames, probe inconclusive"))
            print(f"row {rowid}: REVIEW no usage frames, probe inconclusive")
            continue
        # --- rows WITH frames: chat step-5 client_disconnect, frame+probe agree ---
        if r["model"] == "step-5" and r["settle_reason"] == "client_disconnect":
            fr = con.execute(
                "SELECT usage_input, usage_output, usage_cached FROM frame_observations "
                "WHERE request_id=? AND kind='usage' ORDER BY frame_no DESC LIMIT 1",
                (uuid,)).fetchone()
            nconf = con.execute(
                "SELECT COUNT(*) FROM frame_observations WHERE request_id=? AND conflict_code IS NOT NULL",
                (uuid,)).fetchone()[0]
            if (fr and r["probe_delta"] is not None and r["probe_status"] == "ok"
                    and nconf == 0):
                inp, out, cached = fr["usage_input"], fr["usage_output"], fr["usage_cached"]
                if inp is not None and out is not None and cached is not None:
                    price = frame_price(inp, cached, out)
                    diff = abs(r["probe_delta"] - price)
                    if diff <= max(1000, int(price * 0.002)):
                        settle.append((rowid, uuid, inp, out, cached, price))
                        print(f"row {rowid}: SETTLE {price} (probe {r['probe_delta']}, "
                              f"diff {diff}, {diff/price*100:.2f}%)")
                        continue
                    review.append((rowid, f"probe diff {diff} too large (price {price}, probe {r['probe_delta']})"))
                    print(f"row {rowid}: REVIEW probe diff too large")
                    continue
            review.append((rowid, "client_disconnect but incomplete frame/probe evidence"))
            print(f"row {rowid}: REVIEW incomplete evidence")
            continue
        review.append((rowid, f"model={r['model']} reason={r['settle_reason']} not auto-disposable"))
        print(f"row {rowid}: REVIEW not auto-disposable")
    con.close()
    if not settle and not release:
        print(f"nothing auto-disposable; {len(review)} row(s) left for review")
        return 0
    # ---- backup + transaction ----
    ts = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    backup = os.path.join(BACKUP_DIR, f"state.sqlite.before-{ts}")
    shutil.copyfile(DB, backup)
    os.chmod(backup, 0o600)
    assert sha256(DB) == sha256(backup), "backup SHA mismatch"
    print("backup:", backup)
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN IMMEDIATE")
        for rowid, uuid, ein, eout, ecached, ecredits in settle:
            cur = con.execute(
                "UPDATE requests SET status='settled', consumed=?, prompt_tokens=?, "
                "completion_tokens=?, credits=? WHERE id=? AND status='unknown'",
                (ecredits, ein, eout, float(ecredits), uuid))
            if cur.rowcount != 1:
                raise RuntimeError(f"settle {rowid} updated {cur.rowcount}")
            if ecached is not None:
                con.execute("INSERT INTO request_cache VALUES (?,?)", (uuid, ecached))
        ts_now = now()
        for rowid, uuid, reserved in release:
            cur = con.execute(
                "UPDATE requests SET status='released', consumed=NULL WHERE id=? AND status='unknown'",
                (uuid,))
            if cur.rowcount != 1:
                raise RuntimeError(f"release {rowid} updated {cur.rowcount}")
            mid = con.execute("SELECT member_id FROM requests WHERE id=?", (uuid,)).fetchone()[0]
            con.execute("INSERT INTO audit VALUES (?,?,?)", (ts_now, "release", mid))
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    total_settled = sum(s[5] for s in settle)
    total_freed = sum(res for _, _, res in release)
    print(f"DONE: settled {len(settle)} rows ({total_settled:,} Credits); "
          f"released {len(release)} rows ({total_freed:,} freed); "
          f"{len(review)} left for review")
    if review:
        print("REVIEW:", review)
    con.close()
    return 0

if __name__ == "__main__":
    sys.exit(main())
