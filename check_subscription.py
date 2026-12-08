#!/usr/bin/env python3
"""Subscription remaining-credits check (read-only).

Compares upstream Step Plan bucket remaining vs member me's remaining budget.
- Upstream: one GET to https://api.stepfun.com/step_plan/v1/usage (Bearer
  upstream key), validated exactly like gateway quota_snapshot; remaining =
  sum of bucket remaining across buckets. No chat/completions call, no
  Credits used.
- me: ledger member 988a4fe4929be55e, remaining = MAX(0, budget - settled
  consumed - unknown reserved - inflight reserved) for the current Beijing
  month, the same formula as Ledger.members_sorted/summary.
Writes JSON to /var/lib/kivastep-prod/subscription-check.json and prints it.
Exit 0 on a completed check (even when triggered); non-zero only when the
check itself could not be completed (upstream snapshot unknown/error, or
ledger unreadable). Never writes the key value anywhere.
"""
import json
import os
import re
import sqlite3
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

UPSTREAM_USAGE_URL = "https://api.stepfun.com/step_plan/v1/usage"
UPSTREAM_TIMEOUT = 15
MAX_REPLY = 1024 * 1024
UPSTREAM_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
KEY_FILE = "/etc/kivastep-prod/stepfun.key"
DB_PATH = "/var/lib/kivastep-prod/state.sqlite"
OUT_PATH = "/var/lib/kivastep-prod/subscription-check.json"
ME_ID = "988a4fe4929be55e"
BJ = ZoneInfo("Asia/Shanghai")


def amount(x):
    if not isinstance(x, str) or not re.fullmatch(r"[0-9]{1,28}(?:\.[0-9]{1,12})?", x):
        raise ValueError("invalid Credit amount")
    return Decimal(x)


def quota_snapshot(raw):
    # Same validation as stepfun_adapter.quota_snapshot.
    if (not isinstance(raw, dict) or type(raw.get("schema_version")) is not int
            or raw.get("schema_version") != 1 or raw.get("scope") != "personal_account"):
        raise ValueError("unsupported quota schema")
    obs = raw.get("observed_at_ms")
    if type(obs) is not int or obs < 0:
        raise ValueError("invalid snapshot timestamp")
    q = raw.get("quota")
    if (not isinstance(q, dict) or q.get("state") != "known"
            or type(q.get("allowed")) is not bool):
        return {"observed_at_ms": obs, "state": "unknown", "buckets": []}
    buckets = q.get("credit_buckets")
    if not isinstance(buckets, list) or not buckets:
        raise ValueError("missing Credit buckets")
    safe = []
    for b in buckets:
        typ = b["type"]
        if not isinstance(typ, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", typ):
            raise ValueError("invalid bucket type")
        if amount(b["remaining"]) > amount(b["total"]):
            raise ValueError("bucket remaining exceeds total")
        for dt in ("resets_at_ms", "expires_at_ms"):
            if b.get(dt) is not None and (type(b[dt]) is not int or b[dt] < 0):
                raise ValueError("invalid bucket timestamp")
        safe.append({k: b.get(k) for k in
                     ("type", "total", "remaining", "resets_at_ms", "expires_at_ms")})
    return {"observed_at_ms": obs, "state": "known",
            "allowed": q["allowed"], "buckets": safe}


def upstream_remaining(key):
    req = urllib.request.Request(UPSTREAM_USAGE_URL, headers={
        "Authorization": "Bearer " + key,
        "User-Agent": UPSTREAM_UA,
        "Accept": "application/json",
    }, method="GET")
    with urllib.request.urlopen(req, timeout=UPSTREAM_TIMEOUT) as resp:
        raw = resp.read(MAX_REPLY + 1)
        status = resp.status
    if status != 200 or len(raw) > MAX_REPLY:
        raise ValueError("upstream usage HTTP %s" % status)
    payload = json.loads(raw)
    snap = quota_snapshot(payload)
    if snap.get("state") != "known":
        raise ValueError("upstream quota state unknown")
    total = 0
    buckets = []
    for b in snap["buckets"]:
        rem = int(amount(b["remaining"]))
        total += rem
        buckets.append({"type": b["type"], "total": b["total"],
                        "remaining": b["remaining"],
                        "resets_at_ms": b.get("resets_at_ms"),
                        "expires_at_ms": b.get("expires_at_ms")})
    return total, buckets, snap["observed_at_ms"]


def me_remaining():
    period = datetime.now(BJ).strftime("%Y-%m")
    db = sqlite3.connect("file:%s?mode=ro" % DB_PATH, uri=True)
    db.row_factory = sqlite3.Row
    m = db.execute("SELECT budget FROM members WHERE id=? AND deleted=0",
                   (ME_ID,)).fetchone()
    if m is None:
        raise ValueError("member me not found or deleted")
    r = db.execute(
        "SELECT COALESCE(SUM(CASE WHEN status='settled' THEN consumed ELSE 0 END),0) consumed,"
        " COALESCE(SUM(CASE WHEN status='unknown' THEN reserved ELSE 0 END),0) held_unknown,"
        " COALESCE(SUM(CASE WHEN status='inflight' THEN reserved ELSE 0 END),0) inflight"
        " FROM requests WHERE member_id=? AND period=?",
        (ME_ID, period)).fetchone()
    budget = int(m["budget"])
    consumed = int(r["consumed"])
    held = int(r["held_unknown"])
    infl = int(r["inflight"])
    remaining = max(0, budget - consumed - held - infl)
    return {"period": period, "budget": budget, "consumed": consumed,
            "held_unknown": held, "inflight": infl, "remaining": remaining}


def main():
    now_bj = datetime.now(BJ)
    out = {"checked_at_bj": now_bj.isoformat(timespec="seconds"),
           "checked_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "upstream_remaining": None, "upstream_buckets": None,
           "upstream_observed_at_ms": None,
           "me": None, "triggered": None, "error": None}
    try:
        with open(KEY_FILE) as f:
            key = f.read().strip()
        if not key:
            raise ValueError("upstream key file empty")
        up_rem, buckets, obs_ms = upstream_remaining(key)
        out["upstream_remaining"] = up_rem
        out["upstream_buckets"] = buckets
        out["upstream_observed_at_ms"] = obs_ms
        me = me_remaining()
        out["me"] = me
        out["triggered"] = bool(up_rem < me["remaining"])
    except Exception as e:
        out["error"] = "%s: %s" % (type(e).__name__, e)
    tmp = OUT_PATH + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    os.replace(tmp, OUT_PATH)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if out["error"] is None else 1


if __name__ == "__main__":
    sys.exit(main())
