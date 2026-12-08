"""Isolated verification for the cut-stream billing probe (2026-12-05).

Mock upstream (usage snapshots + chat/messages) + isolated gateway copy.
Scenarios: normal settle, cut stream, non-stream, non-probe member,
stale snapshot, usage error (pre + post), other-traffic correction,
messages non-stream/stream, upstream-500 release path, DB migration, unit.
Zero real upstream calls; the only spend is mock-local.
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
ISO = os.path.join(BASE, "isolated")
MOCK_PORT = 8891
GW_PORT = 8789
WORK = "/tmp/kivastep-probe"
STATE = os.path.join(WORK, "state.sqlite")
ADMIN_PASS_FILE = os.path.join(WORK, "admin.pass")
UPSTREAM_KEY_FILE = os.path.join(WORK, "stepfun.key")

BASE_REMAINING = 8_000_000_000
EXPIRES_MS = 1796500000000  # ~2027-01-03 UTC


class MockState:
    def __init__(self):
        self.lock = threading.Lock()
        self.remaining = BASE_REMAINING
        self.observed_ms = 1796450000000
        self.mode = "normal"  # normal | stale | error | fail_2nd
        self.gets = 0
        self.usage_gets = 0

    def usage_payload(self):
        with self.lock:
            self.usage_gets += 1
            if self.mode == "error":
                return None, 500
            if self.mode == "fail_2nd":
                self.gets += 1
                if self.gets == 2:
                    return None, 500
            if self.mode != "stale":
                self.observed_ms += 1000
            return {
                "schema_version": 1,
                "scope": "personal_account",
                "observed_at_ms": self.observed_ms,
                "quota": {
                    "state": "known",
                    "allowed": True,
                    "credit_buckets": [{
                        "type": "subscription",
                        "total": str(BASE_REMAINING),
                        "remaining": str(self.remaining),
                        "resets_at_ms": None,
                        "expires_at_ms": EXPIRES_MS,
                    }],
                },
            }, 200

    def charge(self, amount):
        with self.lock:
            self.remaining -= amount


MOCK = MockState()
USAGE_EVENT = {
    "prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110,
    "prompt_tokens_details": {"cached_tokens": 0},
}
# step-5 Saturday non-peak: 100*7 + 10*20 = 900; input-only cut: 100*7 = 700
CHARGE_SETTLED = 900
CHARGE_CUT = 700


def sse_frame(obj):
    return ("data: " + json.dumps(obj, separators=(",", ":")) + "\n\n").encode()


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/step_plan/v1/usage":
            payload, status = MOCK.usage_payload()
            body = b"" if payload is None else json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def _read_body(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            return json.loads(raw) if raw else {}
        except ValueError:
            return {}

    def do_POST(self):
        body = self._read_body()
        mt = body.get("max_tokens")
        if self.path == "/step_plan/v1/chat/completions":
            if mt == 99:  # upstream 500 before any frame
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")
                return
            if mt == 64:  # non-stream
                MOCK.charge(CHARGE_SETTLED)
                out = {"id": "chatcmpl-mock-ns", "object": "chat.completion",
                       "model": "step-5",
                       "choices": [{"message": {"role": "assistant", "content": "pong"},
                                    "finish_reason": "stop"}],
                       "usage": dict(USAGE_EVENT)}
                raw = json.dumps(out).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            # stream: 16 normal, 17 slow (1.5s before final), 32 cut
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
            if mt == 32:  # cut: charge input only, then close without usage/[DONE]
                MOCK.charge(CHARGE_CUT)
                return
            if mt == 17:
                time.sleep(1.5)
            MOCK.charge(CHARGE_SETTLED)
            usage_frame = {"id": "chatcmpl-mock", "object": "chat.completion.chunk",
                           "model": "step-5", "choices": [],
                           "usage": dict(USAGE_EVENT)}
            self.wfile.write(sse_frame(usage_frame))
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            return
        if self.path == "/step_plan/v1/messages":
            msg = {"type": "message", "id": "msg_mock1", "role": "assistant",
                   "model": "step-5", "stop_reason": "end_turn",
                   "content": [{"type": "text", "text": "pong"}],
                   "usage": {"input_tokens": 100, "output_tokens": 10,
                             "cache_read_input_tokens": 0,
                             "cache_creation_input_tokens": 0}}
            if body.get("stream") is not True:  # non-stream
                MOCK.charge(CHARGE_SETTLED)
                raw = json.dumps(msg).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            # stream: message_start / message_delta(terminal) / message_stop
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("x-request-id", "req-mock-msg")
            self.end_headers()
            start = {"type": "message_start",
                     "message": dict(msg, usage={"input_tokens": 100, "output_tokens": 0,
                                                 "cache_read_input_tokens": 0,
                                                 "cache_creation_input_tokens": 0})}
            self.wfile.write(("event: message_start\ndata: " + json.dumps(start) + "\n\n").encode())
            self.wfile.flush()
            delta = {"type": "message_delta",
                     "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                     "usage": {"input_tokens": 100, "output_tokens": 10,
                               "cache_read_input_tokens": 0,
                               "cache_creation_input_tokens": 0}}
            self.wfile.write(("event: message_delta\ndata: " + json.dumps(delta) + "\n\n").encode())
            self.wfile.flush()
            MOCK.charge(CHARGE_SETTLED)
            stop = {"type": "message_stop"}
            self.wfile.write(("event: message_stop\ndata: " + json.dumps(stop) + "\n\n").encode())
            self.wfile.flush()
            return
        self.send_response(404)
        self.end_headers()


RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(detail)) if detail else ""), flush=True)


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
    except Exception as exc:  # noqa: BLE001 - report as failure
        return None, str(exc).encode()


def db_row(member_id):
    con = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    row = con.execute("SELECT * FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 1",
                      (member_id,)).fetchone()
    con.close()
    return dict(row) if row else None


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
    # --- isolated copy with mocked upstream endpoints ---
    if os.path.exists(ISO):
        shutil.rmtree(ISO)
    shutil.copytree(os.path.join(BASE, "prod-base"), ISO)
    for fname, old, new in (
            ("stepfun_adapter.py",
             'ROOT = "https://api.stepfun.com/step_plan/v1/"',
             f'ROOT = "http://127.0.0.1:{MOCK_PORT}/step_plan/v1/"'),
            ("gateway.py",
             'UPSTREAM_USAGE_URL = "https://api.stepfun.com/step_plan/v1/usage"',
             f'UPSTREAM_USAGE_URL = "http://127.0.0.1:{MOCK_PORT}/step_plan/v1/usage"')):
        p = os.path.join(ISO, fname)
        src = open(p, encoding="utf-8").read()
        assert old in src, f"pattern not found in {fname}"
        open(p, "w", encoding="utf-8").write(src.replace(old, new, 1))
    # --- state + members ---
    if os.path.exists(STATE):
        os.remove(STATE)
    sys.path.insert(0, ISO)
    from ledger import Ledger
    led = Ledger(STATE)
    probe_mid, probe_token = led.create("探针-隔离", 10_000_000)
    other_mid, other_token = led.create("其他-隔离", 10_000_000)
    # --- files the gateway needs ---
    open(ADMIN_PASS_FILE, "w").write("test-admin-password-1234567890")
    open(UPSTREAM_KEY_FILE, "w").write("sk-test-dummy-key-1234567890abcdef")
    # --- mock upstream ---
    mock = ThreadingHTTPServer(("127.0.0.1", MOCK_PORT), MockHandler)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    # --- isolated gateway ---
    env = dict(os.environ)
    env["KIVASTEP_PROBE_MEMBER_ID"] = probe_mid
    env["KIVASTEP_OUTPUT_LIMITS"] = '{"step-5":64000,"step-5-preview":64000}'
    gw = subprocess.Popen(
        [sys.executable, os.path.join(ISO, "gateway.py"), "--port", str(GW_PORT),
         "--state", STATE, "--admin-password-file", ADMIN_PASS_FILE,
         "--upstream-key-file", UPSTREAM_KEY_FILE],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        assert wait_healthz(), "gateway did not come up"
        chat = {"model": "step-5", "messages": [{"role": "user", "content": "ping"}]}
        msgs = {"model": "step-5", "max_tokens": 16,
                "messages": [{"role": "user", "content": "ping"}]}

        # S1: probe member, normal stream -> settled 900, delta 900
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=True, max_tokens=16))
        r = db_row(probe_mid)
        check("S1 probe stream settled", st == 200 and b"[DONE]" in raw, st)
        check("S1 settled credits 900", r["status"] == "settled" and r["credits"] == 900.0, r)
        check("S1 probe delta == settled", r["probe_status"] == "ok" and r["probe_delta"] == 900
              and r["probe_other_credits"] == 0.0, r)
        check("S1 snapshots advance", r["probe_post_observed_at_ms"] > r["probe_pre_observed_at_ms"]
              and r["probe_pre_remaining"] - r["probe_post_remaining"] == 900, r)

        # S2: probe member, cut stream -> unknown, delta 700 (input charged)
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=True, max_tokens=32))
        r = db_row(probe_mid)
        check("S2 cut stream unknown", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "stream_cut_no_usage", r)
        check("S2 cut delta 700, uncharged", r["credits"] is None and r["probe_status"] == "ok"
              and r["probe_delta"] == 700 and r["probe_other_credits"] == 0.0, r)

        # S3: probe member, non-stream -> settled 900, delta 900
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=False, max_tokens=64))
        r = db_row(probe_mid)
        check("S3 probe non-stream settled", st == 200 and r["status"] == "settled"
              and r["credits"] == 900.0 and r["probe_status"] == "ok"
              and r["probe_delta"] == 900, r)

        # S4: other member untouched: no probe columns, no extra usage GETs
        gets_before = MOCK.usage_gets
        st, raw = gw_post("/v1/chat/completions", other_token,
                          dict(chat, stream=True, max_tokens=16))
        r = db_row(other_mid)
        check("S4 other member settled 900", st == 200 and r["status"] == "settled"
              and r["credits"] == 900.0, r)
        check("S4 other member probe columns NULL",
              all(r[k] is None for k in ("probe_pre_remaining", "probe_post_remaining",
                                         "probe_pre_observed_at_ms", "probe_post_observed_at_ms",
                                         "probe_delta", "probe_other_credits", "probe_status")), r)
        check("S4 no usage GETs for non-probe", MOCK.usage_gets == gets_before,
              (gets_before, MOCK.usage_gets))

        # S5: stale snapshot -> invalid, delta NULL
        MOCK.mode = "stale"
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=True, max_tokens=16))
        r = db_row(probe_mid)
        check("S5 stale marked invalid", st == 200 and r["status"] == "settled"
              and r["probe_status"] == "stale_snapshot" and r["probe_delta"] is None
              and r["probe_post_observed_at_ms"] == r["probe_pre_observed_at_ms"], r)
        MOCK.mode = "normal"

        # S6a: usage endpoint 500 at pre -> request still settles, unprobed
        MOCK.mode = "error"
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=True, max_tokens=16))
        r = db_row(probe_mid)
        check("S6a pre-error request unaffected", st == 200 and r["status"] == "settled"
              and r["credits"] == 900.0
              and all(r[k] is None for k in ("probe_pre_remaining", "probe_delta",
                                             "probe_status")), r)
        MOCK.mode = "normal"
        # S6b: usage fails at post only -> usage_error, pre recorded
        MOCK.mode = "fail_2nd"
        MOCK.gets = 0
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=True, max_tokens=16))
        r = db_row(probe_mid)
        check("S6b post-error usage_error", st == 200 and r["status"] == "settled"
              and r["probe_status"] == "usage_error" and r["probe_delta"] is None
              and r["probe_pre_remaining"] is not None and r["probe_post_remaining"] is None, r)
        MOCK.mode = "normal"

        # S7: other-traffic correction: slow probe stream + other request inside window
        holder = {}
        def slow_probe():
            holder["res"] = gw_post("/v1/chat/completions", probe_token,
                                    dict(chat, stream=True, max_tokens=17))
        t = threading.Thread(target=slow_probe)
        t.start()
        time.sleep(0.4)
        st2, raw2 = gw_post("/v1/chat/completions", other_token,
                            dict(chat, stream=False, max_tokens=64))
        t.join(timeout=20)
        st, raw = holder["res"]
        r = db_row(probe_mid)
        ro = db_row(other_mid)
        check("S7 other request settled inside window", st2 == 200 and ro["status"] == "settled"
              and ro["credits"] == 900.0, ro)
        check("S7 probe delta 1800, other 900, net 900",
              r["status"] == "settled" and r["probe_status"] == "ok"
              and r["probe_delta"] == 1800 and r["probe_other_credits"] == 900.0
              and r["probe_delta"] - r["probe_other_credits"] == r["credits"] == 900.0, r)

        # S8: messages non-stream (probe)
        st, raw = gw_post("/v1/messages", probe_token, dict(msgs, stream=False))
        r = db_row(probe_mid)
        check("S8 messages non-stream probe", st == 200 and r["status"] == "settled"
              and r["credits"] == 900.0 and r["probe_status"] == "ok"
              and r["probe_delta"] == 900, r)

        # S9: messages stream (probe)
        st, raw = gw_post("/v1/messages", probe_token, dict(msgs, stream=True, max_tokens=17))
        r = db_row(probe_mid)
        check("S9 messages stream probe", st == 200 and b"message_stop" in raw
              and r["status"] == "settled" and r["credits"] == 900.0
              and r["probe_status"] == "ok" and r["probe_delta"] == 900
              and r["probe_other_credits"] == 0.0, r)

        # S10: upstream 500 before headers -> released, no probe row data
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          dict(chat, stream=True, max_tokens=99))
        r = db_row(probe_mid)
        check("S10 upstream 500 released, unprobed", st == 500 and r["status"] == "released"
              and all(r[k] is None for k in ("probe_pre_remaining", "probe_delta",
                                             "probe_status")), r)
    finally:
        gw.terminate()
        try:
            gw.wait(timeout=10)
        except subprocess.TimeoutExpired:
            gw.kill()
        mock.shutdown()

    # S11: migration on an old-schema DB + unit checks (no gateway needed)
    old_db = os.path.join(WORK, "old-schema.sqlite")
    if os.path.exists(old_db):
        os.remove(old_db)
    con = sqlite3.connect(old_db)
    con.executescript("""
        CREATE TABLE members (id TEXT PRIMARY KEY, name TEXT NOT NULL, budget INT NOT NULL,
          enabled INT NOT NULL, key_hash TEXT NOT NULL UNIQUE, deleted INT NOT NULL DEFAULT 0);
        CREATE TABLE member_keys (id TEXT PRIMARY KEY, member_id TEXT NOT NULL,
          key_hash TEXT NOT NULL UNIQUE, label TEXT NOT NULL DEFAULT '',
          enabled INT NOT NULL, created_at TEXT NOT NULL);
        CREATE TABLE requests (id TEXT PRIMARY KEY, member_id TEXT NOT NULL,
          period TEXT NOT NULL, model TEXT NOT NULL, reserved INT NOT NULL,
          consumed INT, status TEXT NOT NULL, at TEXT NOT NULL,
          prompt_tokens INT, completion_tokens INT, latency_ms INT, credits REAL,
          key_mask TEXT, ttft_ms INT, cache_creation_tokens INT,
          settle_reason TEXT, upstream_request_id TEXT);
        CREATE TABLE audit (at TEXT NOT NULL, action TEXT NOT NULL, member_id TEXT NOT NULL);
    """)
    con.execute("INSERT INTO members VALUES ('m1','old',100000,1,'h',0)")
    con.execute("""INSERT INTO requests (id,member_id,period,model,reserved,consumed,status,at,
        prompt_tokens,completion_tokens,latency_ms,credits,key_mask,ttft_ms,
        cache_creation_tokens,settle_reason,upstream_request_id)
        VALUES ('r1','m1','2026-12','step-5',100000,900,'settled','2026-12-05T08:00:00+00:00',
        100,10,100,900.0,'mask',50,0,'complete_usage','chatcmpl-x')""")
    con.commit()
    con.close()
    led2 = Ledger(old_db)
    con = sqlite3.connect(f"file:{old_db}?mode=ro", uri=True)
    cols = {row[1] for row in con.execute("PRAGMA table_info(requests)")}
    row = con.execute("SELECT credits,settle_reason FROM requests WHERE id='r1'").fetchone()
    con.close()
    check("S11 migration adds probe columns, old row intact",
          {"probe_pre_remaining", "probe_post_remaining", "probe_pre_observed_at_ms",
           "probe_post_observed_at_ms", "probe_delta", "probe_other_credits",
           "probe_status"} <= cols and row == (900.0, "complete_usage"), row)
    # unit: record_probe validation + window sum
    led2.record_probe("r1", pre_remaining=100, post_remaining=50, delta="bad",
                      other_credits=float("nan"), status="BAD-STATUS!")
    con = sqlite3.connect(f"file:{old_db}?mode=ro", uri=True)
    row = con.execute("SELECT probe_pre_remaining,probe_delta,probe_other_credits,probe_status "
                      "FROM requests WHERE id='r1'").fetchone()
    con.close()
    check("S11 unit record_probe sanitizes", row == (100, None, None, None), row)
    w = led2.settled_credits_in_window("2026-12-05T07:00:00+00:00", "2026-12-05T09:00:00+00:00", "zz")
    check("S11 unit window sum", w == 900.0, w)
    w2 = led2.settled_credits_in_window("2026-12-05T07:00:00+00:00", "2026-12-05T09:00:00+00:00", "r1")
    check("S11 unit window excludes self", w2 == 0.0, w2)

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    if failed:
        print("FAILED: " + ", ".join(failed))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
