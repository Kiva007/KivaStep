"""Dot 17:49 check: probe_other_credits SQL time-window semantics (2026-12-05).

Q: does settled_credits_in_window use request start time (requests.at,
reservation time) or settlement time? requests has no settlement timestamp
column; at is set once at reserve and never updated by finish().

Live mock scenarios (isolated gateway copy, SHA-identical to prod 181ef121):
  B1: other request starts BEFORE the probe window, settles INSIDE it.
      Expect: other=0 (at < pre_at, rowid bound as backup), delta includes
      the other's charge -> net overstates -> attribution uncertain.
  B2: other request starts INSIDE the probe window, settles AFTER it.
      Expect: other=0 (not settled when the SQL runs), delta clean -> net
      correct.

Plus deterministic unit checks of settled_credits_in_window on a crafted DB.
Zero real upstream calls; only mock-local spend.
"""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.path.dirname(os.path.abspath(__file__))
MOCK_PORT = 8892
GW_PORT = 8790
WORK = "/tmp/kivastep-probe-window"
STATE = os.path.join(WORK, "state.sqlite")
ADMIN_PASS_FILE = os.path.join(WORK, "admin.pass")
UPSTREAM_KEY_FILE = os.path.join(WORK, "stepfun.key")
BASE_REMAINING = 8_000_000_000
EXPIRES_MS = 1796500000000


class MockState:
    def __init__(self):
        self.lock = threading.Lock()
        self.remaining = BASE_REMAINING
        self.observed_ms = 1796450000000

    def usage_payload(self):
        with self.lock:
            self.observed_ms += 1000
            return {"schema_version": 1, "scope": "personal_account",
                    "observed_at_ms": self.observed_ms,
                    "quota": {"state": "known", "allowed": True,
                              "credit_buckets": [{
                                  "type": "subscription",
                                  "total": str(BASE_REMAINING),
                                  "remaining": str(self.remaining),
                                  "resets_at_ms": None,
                                  "expires_at_ms": EXPIRES_MS}]}}, 200

    def charge(self, amount):
        with self.lock:
            self.remaining -= amount


MOCK = MockState()
USAGE_EVENT = {"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110,
               "prompt_tokens_details": {"cached_tokens": 0}}
CHARGE = 900  # step-5 non-peak: 100*7 + 10*20


def sse_frame(obj):
    return ("data: " + json.dumps(obj, separators=(",", ":")) + "\n\n").encode()


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/step_plan/v1/usage":
            payload, status = MOCK.usage_payload()
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            body = json.loads(raw) if raw else {}
        except ValueError:
            body = {}
        if self.path != "/step_plan/v1/chat/completions":
            self.send_response(404)
            self.end_headers()
            return
        mt = body.get("max_tokens")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("x-request-id", "req-mock-chat")
        self.end_headers()
        chunk = {"id": "chatcmpl-mock", "object": "chat.completion.chunk",
                 "model": "step-5",
                 "choices": [{"index": 0, "delta": {"content": "pong"},
                             "finish_reason": None}]}
        self.wfile.write(sse_frame(chunk))
        self.wfile.flush()
        if mt == 17:  # slow: 1.5s before the usage frame (charge lands then)
            time.sleep(1.5)
        MOCK.charge(CHARGE)
        usage_frame = {"id": "chatcmpl-mock", "object": "chat.completion.chunk",
                       "model": "step-5", "choices": [],
                       "usage": dict(USAGE_EVENT)}
        self.wfile.write(sse_frame(usage_frame))
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(detail)) if detail else ""),
          flush=True)


def gw_post(path, token, body, timeout=30):
    req = urllib.request.Request(
        f"http://127.0.0.1:{GW_PORT}{path}",
        data=json.dumps(body).encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
        method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()
    except Exception as exc:  # noqa: BLE001
        return None, str(exc).encode()


def db_rows(member_id=None, limit=10):
    con = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    q = "SELECT * FROM requests"
    args = []
    if member_id:
        q += " WHERE member_id=?"
        args.append(member_id)
    q += " ORDER BY rowid DESC LIMIT ?"
    args.append(limit)
    rows = [dict(r) for r in con.execute(q, args).fetchall()]
    con.close()
    return rows


def wait_healthz(timeout=20):
    for _ in range(int(timeout * 2)):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{GW_PORT}/healthz", timeout=2) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def main():
    os.makedirs(WORK, exist_ok=True)
    iso = os.path.join(WORK, "isolated")
    if os.path.exists(iso):
        shutil.rmtree(iso)
    shutil.copytree(os.path.join(BASE, "prod-base"), iso)
    for fname, old, new in (
            ("stepfun_adapter.py",
             'ROOT = "https://api.stepfun.com/step_plan/v1/"',
             f'ROOT = "http://127.0.0.1:{MOCK_PORT}/step_plan/v1/"'),
            ("gateway.py",
             'UPSTREAM_USAGE_URL = "https://api.stepfun.com/step_plan/v1/usage"',
             f'UPSTREAM_USAGE_URL = "http://127.0.0.1:{MOCK_PORT}/step_plan/v1/usage"')):
        p = os.path.join(iso, fname)
        src = open(p, encoding="utf-8").read()
        assert old in src, f"pattern not found in {fname}"
        open(p, "w", encoding="utf-8").write(src.replace(old, new, 1))
    if os.path.exists(STATE):
        os.remove(STATE)
    sys.path.insert(0, iso)
    from ledger import Ledger
    led = Ledger(STATE)
    probe_mid, probe_token = led.create("探针-窗口", 10_000_000)
    other_mid, other_token = led.create("其他-窗口", 10_000_000)
    open(ADMIN_PASS_FILE, "w").write("test-admin-password-1234567890")
    open(UPSTREAM_KEY_FILE, "w").write("sk-test-dummy-key-1234567890abcdef")
    mock = ThreadingHTTPServer(("127.0.0.1", MOCK_PORT), MockHandler)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    env = dict(os.environ)
    env["KIVASTEP_PROBE_MEMBER_ID"] = probe_mid
    env["KIVASTEP_OUTPUT_LIMITS"] = '{"step-5":64000,"step-5-preview":64000}'
    gw = subprocess.Popen(
        [sys.executable, os.path.join(iso, "gateway.py"), "--port", str(GW_PORT),
         "--state", STATE, "--admin-password-file", ADMIN_PASS_FILE,
         "--upstream-key-file", UPSTREAM_KEY_FILE],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        assert wait_healthz(), "gateway did not come up"
        chat = {"model": "step-5", "messages": [{"role": "user", "content": "ping"}]}
        t0 = time.time()

        # ---- B1: other starts before probe window, settles inside it ----
        # other (slow, 1.5s) at T0; probe (slow) at T0+1.0s.
        # other charge lands ~T0+1.5s, inside probe window [~T0+1.0, ~T0+2.5].
        res_b1 = {}

        def run_other_b1():
            res_b1["res"] = gw_post("/v1/chat/completions", other_token,
                                    dict(chat, stream=True, max_tokens=17))

        th = threading.Thread(target=run_other_b1)
        th.start()
        time.sleep(1.0)
        st_p, raw_p = gw_post("/v1/chat/completions", probe_token,
                              dict(chat, stream=True, max_tokens=17))
        th.join(timeout=20)
        st_o, raw_o = res_b1["res"]
        time.sleep(0.3)
        rows_p = db_rows(probe_mid, 1)
        rows_o = db_rows(other_mid, 1)
        rp, ro = rows_p[0], rows_o[0]
        print(f"B1 probe row: at={rp['at']} status={rp['status']} credits={rp['credits']} "
              f"delta={rp['probe_delta']} other={rp['probe_other_credits']} "
              f"probe_status={rp['probe_status']}", flush=True)
        print(f"B1 other row: at={ro['at']} status={ro['status']} credits={ro['credits']}",
              flush=True)
        check("B1 both 200 + settled", st_p == 200 and st_o == 200
              and rp["status"] == "settled" and ro["status"] == "settled", (st_p, st_o))
        check("B1 other started before probe window (at < probe at)",
              ro["at"] < rp["at"], (ro["at"], rp["at"]))
        check("B1 other NOT counted in other (excluded by at/rowid)",
              rp["probe_other_credits"] == 0.0, rp["probe_other_credits"])
        check("B1 delta includes other charge (1800 = 900+900)",
              rp["probe_delta"] == 1800, rp["probe_delta"])
        check("B1 net overstates probe's own 900 -> attribution uncertain",
              rp["probe_delta"] - (rp["probe_other_credits"] or 0) == 1800
              and rp["credits"] == 900.0, rp)

        # ---- B2: other starts inside probe window, settles after it ----
        # probe (slow) at T0; other (slow) at T0+0.8s; probe settles ~T0+1.5s,
        # other settles ~T0+2.3s (after probe's _probe_finish).
        res_b2 = {}

        def run_probe_b2():
            res_b2["res"] = gw_post("/v1/chat/completions", probe_token,
                                    dict(chat, stream=True, max_tokens=17))

        th2 = threading.Thread(target=run_probe_b2)
        th2.start()
        time.sleep(0.8)
        st_o2, raw_o2 = gw_post("/v1/chat/completions", other_token,
                                dict(chat, stream=True, max_tokens=17))
        th2.join(timeout=20)
        st_p2, raw_p2 = res_b2["res"]
        time.sleep(0.3)
        rp2 = db_rows(probe_mid, 1)[0]
        ro2 = db_rows(other_mid, 1)[0]
        print(f"B2 probe row: at={rp2['at']} status={rp2['status']} credits={rp2['credits']} "
              f"delta={rp2['probe_delta']} other={rp2['probe_other_credits']} "
              f"probe_status={rp2['probe_status']}", flush=True)
        print(f"B2 other row: at={ro2['at']} status={ro2['status']} credits={ro2['credits']}",
              flush=True)
        check("B2 both 200 + settled", st_p2 == 200 and st_o2 == 200
              and rp2["status"] == "settled" and ro2["status"] == "settled", (st_p2, st_o2))
        check("B2 other started inside probe window (at >= probe at)",
              ro2["at"] >= rp2["at"], (ro2["at"], rp2["at"]))
        check("B2 other NOT counted (not settled when SQL ran)",
              rp2["probe_other_credits"] == 0.0, rp2["probe_other_credits"])
        check("B2 delta clean (900, other charge landed after post snapshot)",
              rp2["probe_delta"] == 900, rp2["probe_delta"])
        check("B2 net == own credits 900",
              rp2["probe_delta"] - (rp2["probe_other_credits"] or 0) == rp2["credits"] == 900.0,
              rp2)
    finally:
        gw.terminate()
        try:
            gw.wait(timeout=10)
        except subprocess.TimeoutExpired:
            gw.kill()
        mock.shutdown()

    # ---- Unit: deterministic window semantics on a crafted DB ----
    udb = os.path.join(WORK, "unit.sqlite")
    if os.path.exists(udb):
        os.remove(udb)
    sys.path.insert(0, iso)
    from ledger import Ledger as Ledger2
    led2 = Ledger2(udb)
    con = sqlite3.connect(udb)
    # insert order = rowid order: before-rows first, then the probe row, then after-rows
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_before','m1','2026-12','step-5',100000,900,'settled',
        '2026-12-05T09:59:59+00:00',100,10,100,900.0,'mask',50,0,'complete_usage','x')""")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_same_sec_before','m1','2026-12','step-5',100000,900,'settled',
        '2026-12-05T10:00:00+00:00',100,10,100,900.0,'mask',50,0,'complete_usage','x')""")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_probe','m1','2026-12','step-5',100000,900,'settled',
        '2026-12-05T10:00:00+00:00',100,10,100,900.0,'mask',50,0,'complete_usage','x')""")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_inside','m1','2026-12','step-5',100000,900,'settled',
        '2026-12-05T10:00:01+00:00',100,10,100,900.0,'mask',50,0,'complete_usage','x')""")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_inside_unknown','m1','2026-12','step-5',100000,NULL,'unknown',
        '2026-12-05T10:00:01+00:00',NULL,NULL,NULL,NULL,'mask',NULL,0,'stream_cut_no_usage','x')""")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_same_sec_end','m1','2026-12','step-5',100000,900,'settled',
        '2026-12-05T10:00:02+00:00',100,10,100,900.0,'mask',50,0,'complete_usage','x')""")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r_after','m1','2026-12','step-5',100000,900,'settled',
        '2026-12-05T10:00:03+00:00',100,10,100,900.0,'mask',50,0,'complete_usage','x')""")
    con.commit()
    con.close()
    w = led2.settled_credits_in_window("2026-12-05T10:00:00+00:00",
                                       "2026-12-05T10:00:02+00:00", "r_probe")
    # expected: r_inside (900) + r_same_sec_end (900) = 1800.
    # excluded: r_before (at<start), r_same_sec_before (rowid bound),
    # r_inside_unknown (not settled), r_after (at>end), r_probe itself.
    check("U window sum == 1800 (inside + end-second only)", w == 1800.0, w)
    w2 = led2.settled_credits_in_window("2026-12-05T10:00:00+00:00",
                                        "2026-12-05T10:00:02+00:00", "r_inside")
    check("U self excluded, others counted", w2 == 900.0, w2)

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    if failed:
        print("FAILED: " + ", ".join(failed))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
