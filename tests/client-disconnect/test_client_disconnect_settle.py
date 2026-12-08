"""Isolated verification: client_disconnect settles directly at the last
observed usage when the charge is directly calculable (owner 2026-12-06).

Rule: on a streaming chat client disconnect, if the last observed usage
is complete and self-consistent, has no unrecovered conflict, and can be
priced (model priced + peak multiplier fixed for the window), settle at
that usage with settle_reason client_disconnect (no [DONE], so never
stream_done_usage). Any condition failing keeps the row unknown with
reason client_disconnect. Other settle reasons are untouched.

Mock upstream + isolated gateway copy (modified gateway.py only).
Zero real upstream calls; the only spend is mock-local.
"""
import http.client
import json
import math
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.path.dirname(os.path.abspath(__file__))
ISO_SRC = os.path.join(BASE, "iso")
WORK = "/tmp/kivastep-cd-settle"
ISO = os.path.join(WORK, "isolated")
STATE = os.path.join(WORK, "state.sqlite")
ADMIN_PASS_FILE = os.path.join(WORK, "admin.pass")
UPSTREAM_KEY_FILE = os.path.join(WORK, "stepfun.key")
KEY_ENC_FILE = os.path.join(WORK, "key-encryption.key")
MOCK_PORT = 8897
GW_PORT = 8795

# max_tokens selects the mock stream shape.
DC_COMPLETE = 301      # disconnect, complete usage 100/10/0 -> settle 900*mult
DC_NO_USAGE = 302      # disconnect, text only, no usage -> unknown
DC_CACHE_MISSING = 303 # disconnect, usage cached missing -> unknown
DC_ROLLBACK = 304      # disconnect, usage rollback unrecovered -> unknown
DC_ZERO_PENDING = 305  # disconnect, zero placeholder unrecovered -> unknown
DC_ZERO_RECOVERED = 306  # disconnect, zero placeholder recovered -> settle 900*mult
DC_INVALID_USAGE = 307 # disconnect, usage total inconsistent -> unknown
DC_PREVIEW = 308       # disconnect, preview, complete usage -> settle 900*mult
DC_CACHED = 309        # disconnect, cached usage 100/10/60 -> settle (40*7+60*0.70+10*20)*mult
DC_NORMAL = 310        # full read, [DONE] -> settle stream_done_usage (control)
DC_USAGE_CUT = 311     # full read, usage then upstream EOF, no [DONE] -> unknown stream_cut_no_usage
DC_CONFLICT_DONE = 312 # full read, rollback then [DONE] -> unknown usage_conflict
DC_SLOW = 0.4          # seconds between mock frames (lets the client cut mid-stream)

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(detail)) if detail else ""), flush=True)


def sse_frame(obj):
    return ("data: " + json.dumps(obj, separators=(",", ":")) + "\n\n").encode()


DONE = b"data: [DONE]\n\n"


def chunk(cid="chatcmpl-mock", model="step-5", content="pong"):
    return sse_frame({"id": cid, "object": "chat.completion.chunk", "model": model,
                      "choices": [{"index": 0, "delta": {"content": content},
                                   "finish_reason": None}]})


def usage_frame(prompt, completion, cached=0, total=None, cid="chatcmpl-mock", model="step-5"):
    u = {"prompt_tokens": prompt, "completion_tokens": completion,
         "total_tokens": prompt + completion if total is None else total}
    if cached is not None:
        u["prompt_tokens_details"] = {"cached_tokens": cached}
    return sse_frame({"id": cid, "object": "chat.completion.chunk", "model": model,
                      "choices": [{"index": 0, "delta": {}, "finish_reason": None}],
                      "usage": u})


def scenario_frames(mt, model="step-5"):
    """(frames, ) — every frame sent 0.4 s apart; the client cuts after
    the first downstream data frame, so the gateway must hit the closed
    socket while the mock is still sending."""
    text_tail = [chunk(model=model) for _ in range(8)]
    if mt == DC_COMPLETE:
        return [usage_frame(100, 10, cached=0, model=model)] + text_tail
    if mt == DC_NO_USAGE:
        return [chunk(model=model) for _ in range(9)]
    if mt == DC_CACHE_MISSING:
        return [usage_frame(100, 10, cached=None, model=model)] + text_tail
    if mt == DC_ROLLBACK:
        return [usage_frame(100, 5, cached=0, model=model),
                usage_frame(100, 3, cached=0, model=model)] + text_tail
    if mt == DC_ZERO_PENDING:
        return [usage_frame(100, 5, cached=0, model=model),
                usage_frame(0, 0, cached=0, model=model)] + text_tail
    if mt == DC_ZERO_RECOVERED:
        return [usage_frame(100, 5, cached=0, model=model),
                usage_frame(0, 0, cached=0, model=model),
                usage_frame(100, 10, cached=0, model=model)] + text_tail
    if mt == DC_INVALID_USAGE:
        return [usage_frame(100, 10, cached=0, total=999, model=model)] + text_tail
    if mt == DC_PREVIEW:
        return [usage_frame(100, 10, cached=0, model="step-5-preview")] + [
            chunk(model="step-5-preview") for _ in range(8)]
    if mt == DC_CACHED:
        return [usage_frame(100, 10, cached=60, model=model)] + text_tail
    if mt == DC_NORMAL:
        return [chunk(model=model), usage_frame(100, 10, cached=0, model=model), DONE]
    if mt == DC_USAGE_CUT:
        return [usage_frame(100, 10, cached=0, model=model),
                chunk(model=model), chunk(model=model)]
    if mt == DC_CONFLICT_DONE:
        return [usage_frame(100, 5, cached=0, model=model),
                usage_frame(100, 3, cached=0, model=model),
                usage_frame(100, 10, cached=0, model=model), DONE]
    raise ValueError("unknown scenario %r" % mt)


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/step_plan/v1/usage":
            body = json.dumps({
                "schema_version": 1, "scope": "personal_account",
                "observed_at_ms": 1796500000000,
                "quota": {"state": "known", "allowed": True,
                          "credit_buckets": [{"type": "subscription",
                                              "total": "8000000000",
                                              "remaining": "8000000000",
                                              "resets_at_ms": None,
                                              "expires_at_ms": 1796500000000}]}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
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
        if self.path != "/step_plan/v1/chat/completions":
            self.send_response(404)
            self.end_headers()
            return
        mt = body.get("max_tokens")
        model = body.get("model", "step-5")
        frames = scenario_frames(mt, model=model)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("x-request-id", "req-mock-chat")
            self.end_headers()
            for f in frames:
                time.sleep(DC_SLOW)
                self.wfile.write(f)
                self.wfile.flush()
        except OSError:
            return  # gateway gave up (client disconnected); no charge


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


def gw_stream_disconnect(token, model="step-5", mt=DC_COMPLETE):
    """Open a streaming request, close the socket after the first
    downstream data frame. Returns (status, buf)."""
    conn = http.client.HTTPConnection("127.0.0.1", GW_PORT, timeout=30)
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": "ping"}],
                       "stream": True, "max_tokens": mt}).encode()
    conn.request("POST", "/v1/chat/completions", body=body,
                 headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    buf = b""
    status = None
    try:
        resp = conn.getresponse()
        status = resp.status
        while b"data:" not in buf:
            part = resp.read(64)
            if not part:
                break
            buf += part
    except (http.client.HTTPException, OSError):
        pass
    finally:
        conn.close()
    return status, buf


def db_conn():
    con = sqlite3.connect(f"file:{STATE}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    return con


def db_row(member_id):
    con = db_conn()
    row = con.execute("SELECT * FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 1",
                      (member_id,)).fetchone()
    con.close()
    return dict(row) if row else None


def db_frames(request_id):
    con = db_conn()
    rows = [dict(r) for r in con.execute(
        "SELECT * FROM frame_observations WHERE request_id=? ORDER BY frame_no", (request_id,))]
    con.close()
    return rows


def wait_row(member_id, timeout=25):
    """Poll until the member's latest request is finished (settle_reason set)."""
    for _ in range(int(timeout * 10)):
        r = db_row(member_id)
        if r and r.get("settle_reason"):
            return r
        time.sleep(0.1)
    return db_row(member_id)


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
    if os.path.exists(ISO):
        shutil.rmtree(ISO)
    shutil.copytree(ISO_SRC, ISO)
    # Point the isolated gateway at the mock upstream.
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
    if os.path.exists(STATE):
        os.remove(STATE)
    sys.path.insert(0, ISO)
    import stepfun_adapter as ad
    from ledger import Ledger
    # Test-only encryption key (32 random bytes); never the production key.
    import secrets
    open(KEY_ENC_FILE, "wb").write(secrets.token_bytes(32))
    led = Ledger(STATE, key_encryption_file=KEY_ENC_FILE)
    probe_mid, probe_token = led.create("me", 3_500_000_000)
    other_mid, other_token = led.create("other", 10_000_000)
    open(ADMIN_PASS_FILE, "w").write("test-admin-password-1234567890")
    open(UPSTREAM_KEY_FILE, "w").write("test-cd-settle-key-1234567890")
    mock = ThreadingHTTPServer(("127.0.0.1", MOCK_PORT), MockHandler)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
    env = dict(os.environ)
    env["KIVASTEP_PROBE_MEMBER_ID"] = probe_mid
    env["KIVASTEP_OUTPUT_LIMITS"] = '{"step-5":64000,"step-5-preview":64000}'
    gw = subprocess.Popen(
        [sys.executable, os.path.join(ISO, "gateway.py"), "--port", str(GW_PORT),
         "--state", STATE, "--admin-password-file", ADMIN_PASS_FILE,
         "--upstream-key-file", UPSTREAM_KEY_FILE,
         "--key-encryption-file", KEY_ENC_FILE],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        assert wait_healthz(), "gateway did not come up"

        def mult(model="step-5"):
            now = datetime.now(timezone.utc)
            return ad.peak_multiplier(model, now, now, "standard") or 1

        def run_disconnect(token, model="step-5", mt=DC_COMPLETE):
            st, buf = gw_stream_disconnect(token, model=model, mt=mt)
            return st, buf

        # DC1: disconnect, complete usage 100/10/0 -> settle 900*mult, reason client_disconnect.
        m = mult()
        run_disconnect(probe_token, mt=DC_COMPLETE)
        r = wait_row(probe_mid)
        check("DC1 disconnect complete usage settles",
              r["status"] == "settled" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] == 900 * m and r["credits"] == 900.0 * m
              and r["prompt_tokens"] == 100 and r["completion_tokens"] == 10, r)
        fr = db_frames(r["id"])
        check("DC1 frames recorded, no done",
              any(f["kind"] == "usage" for f in fr) and not any(f["kind"] == "done" for f in fr),
              [(f["kind"], f["usage_input"], f["usage_output"]) for f in fr])

        # DC2: disconnect, text only, no usage -> still unknown.
        run_disconnect(probe_token, mt=DC_NO_USAGE)
        r = wait_row(probe_mid)
        check("DC2 disconnect no usage stays unknown",
              r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] is None and r["credits"] is None, r)

        # DC3: disconnect, usage cached missing -> still unknown (cannot price).
        run_disconnect(probe_token, mt=DC_CACHE_MISSING)
        r = wait_row(probe_mid)
        check("DC3 disconnect cached-missing stays unknown",
              r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] is None, r)

        # DC4: disconnect, usage rollback unrecovered -> still unknown.
        run_disconnect(probe_token, mt=DC_ROLLBACK)
        r = wait_row(probe_mid)
        check("DC4 disconnect rollback stays unknown",
              r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] is None, r)

        # DC5: disconnect, zero placeholder unrecovered -> still unknown.
        run_disconnect(probe_token, mt=DC_ZERO_PENDING)
        r = wait_row(probe_mid)
        check("DC5 disconnect zero-unrecovered stays unknown",
              r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] is None, r)

        # DC6: disconnect, zero placeholder recovered -> settle 900*mult.
        m = mult()
        run_disconnect(probe_token, mt=DC_ZERO_RECOVERED)
        r = wait_row(probe_mid)
        check("DC6 disconnect zero-recovered settles",
              r["status"] == "settled" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] == 900 * m and r["prompt_tokens"] == 100
              and r["completion_tokens"] == 10, r)

        # DC7: normal [DONE] control -> settled, stream_done_usage, unaffected.
        m = mult()
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": True, "max_tokens": DC_NORMAL})
        r = wait_row(probe_mid)
        check("DC7 normal done settles stream_done_usage",
              st == 200 and b"[DONE]" in raw and r["status"] == "settled"
              and r["settle_reason"] == "stream_done_usage"
              and r["consumed"] == 900 * m and r["prompt_tokens"] == 100
              and r["completion_tokens"] == 10, (st, r))

        # DC8: disconnect, usage total inconsistent -> still unknown.
        run_disconnect(probe_token, mt=DC_INVALID_USAGE)
        r = wait_row(probe_mid)
        check("DC8 disconnect invalid usage stays unknown",
              r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] is None, r)

        # DC9: disconnect, non-observed member, complete usage -> settles too
        # (obs.usage is populated for every member; frames are probe-only).
        m = mult()
        run_disconnect(other_token, mt=DC_COMPLETE)
        r = wait_row(other_mid)
        fr = db_frames(r["id"])
        check("DC9 disconnect other member settles",
              r["status"] == "settled" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] == 900 * m and r["prompt_tokens"] == 100
              and r["completion_tokens"] == 10, r)
        check("DC9 other member has no frame rows", fr == [], fr)

        # DC10: disconnect, preview, complete usage -> settle 900*mult.
        m = mult("step-5-preview")
        run_disconnect(probe_token, model="step-5-preview", mt=DC_PREVIEW)
        r = wait_row(probe_mid)
        check("DC10 disconnect preview settles",
              r["status"] == "settled" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] == 900 * m and r["prompt_tokens"] == 100
              and r["completion_tokens"] == 10, r)

        # DC11: disconnect, cached usage 100/10/60 ->
        # (40*7 + 60*0.70 + 10*20) = 280+42+200 = 522, times mult.
        m = mult()
        run_disconnect(probe_token, mt=DC_CACHED)
        r = wait_row(probe_mid)
        check("DC11 disconnect cached usage settles at cached price",
              r["status"] == "settled" and r["settle_reason"] == "client_disconnect"
              and r["consumed"] == 522 * m and r["prompt_tokens"] == 100
              and r["completion_tokens"] == 10, r)

        # DC12: usage then upstream EOF without [DONE], client reads fully
        # (no disconnect) -> still unknown, stream_cut_no_usage.
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": True, "max_tokens": DC_USAGE_CUT})
        r = wait_row(probe_mid)
        check("DC12 usage-cut without disconnect stays unknown",
              st == 200 and b"[DONE]" not in raw and r["status"] == "unknown"
              and r["settle_reason"] == "stream_cut_no_usage"
              and r["consumed"] is None, (st, r))

        # DC13: rollback then [DONE], client reads fully -> still unknown,
        # usage_conflict (conflict blocks settlement even with [DONE]).
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": True, "max_tokens": DC_CONFLICT_DONE})
        r = wait_row(probe_mid)
        check("DC13 rollback with done stays unknown",
              st == 200 and b"[DONE]" in raw and r["status"] == "unknown"
              and r["settle_reason"] == "usage_conflict"
              and r["consumed"] is None, (st, r))
    finally:
        gw.terminate()
        try:
            out, _ = gw.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            gw.kill()
            out, _ = gw.communicate()
        mock.shutdown()
    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed", flush=True)
    if failed:
        print("FAILED: " + ", ".join(failed), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
