"""Isolated verification for desensitized SSE frame-level observation (Dot 2026-12-05).

Mock upstream + isolated gateway copy. Scenarios: the 5 conflict categories
(error event / invalid frame, id-model change, invalid usage, usage rollback,
cached rollback) + normal settle + the four cut-stream types Dot 18:32 requires
distinguishable (usage_conflict / done_no_usage / stream_cut_no_usage /
no_frames_no_usage) + non-observed controls. Baseline control: the 4 real
me/step-5/chat rows since probe launch (rowids 50-53, 2 settled + 2
usage_conflict) — the mock must reproduce both signatures (B1/B2).
Dot 19:05 additions: downstream write failure (G17/G17b/G18 — the client
disconnects mid-stream; the observation must still be recorded) and
summary-vs-upstream-EOF (G19/G20 — the summary's done field must separate
EOF with [DONE] from EOF without it).
Dot 19:29 narrow fix: a mid-stream all-zero usage frame on step-5 chat
streaming is a candidate placeholder (G21-G27, U11-U17) — it holds the
watermark instead of rolling back, and the stream settles at the final
usage only when it recovers to the watermark and [DONE] arrives.
Dot 19:45 narrowing: the placeholder needs all four counts explicitly
zero — a zero frame with the cached field missing rolls back (G28, U18),
total missing / nonzero total / nonzero cached are invalid_usage
(U19-U21), and a top-level cached_tokens: 0 still counts (G29, U22).
Dot 21:21 extension: the observation gate also covers step-5-preview
streaming chat for the probe member only (P1-P5). The step-5-only
zero-frame placeholder rule is untouched: a zero frame on preview is
still a usage_rollback and the row stays unknown (P2, U16). No other
member, no other model, no non-stream, no Messages.
Dot 21:54: the same preview zero-frame stream runs in two versions
(P6/P7) — the zero frame omits the cache count vs explicitly reports
0; the frame log must tell "missing" (NULL) from "0". Both still
settle unknown / usage_conflict under preview's original rules.
Zero real upstream calls; the only spend is mock-local.
"""
import http.client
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
from io import BytesIO

BASE = os.path.dirname(os.path.abspath(__file__))
# Isolated ports/workdir: the 45 s first-event worker runs the same
# suite in /tmp/kivastep-frame-obs on 8893/8791 — do not collide.
ISO = "/tmp/kivastep-obs-preview/isolated"
MOCK_PORT = 8894
GW_PORT = 8792
WORK = "/tmp/kivastep-obs-preview"
STATE = os.path.join(WORK, "state.sqlite")
ADMIN_PASS_FILE = os.path.join(WORK, "admin.pass")
UPSTREAM_KEY_FILE = os.path.join(WORK, "stepfun.key")

BASE_REMAINING = 8_000_000_000
EXPIRES_MS = 1796500000000

# max_tokens selects the mock stream shape (also the real max_tokens).
MT_NORMAL = 201
MT_ERROR = 202
MT_ID_CHANGE = 203
MT_INVALID_USAGE = 204
MT_USAGE_ROLLBACK = 205
MT_CACHED_ROLLBACK = 206
MT_CUT = 207
MT_MODEL_CHANGE = 208
MT_INVALID_JSON = 209
MT_DONE_NO_USAGE = 210
MT_NO_FRAMES = 211
MT_SLOW_CUT = 212
MT_SLOW_DONE = 213
MT_USAGE_CUT = 214
# Dot 2026-12-05 (row 57): mid-stream all-zero usage frames.
MT_ZERO_RECOVER = 215
MT_ZERO_NO_RECOVER = 216
MT_ZERO_RECOVER_CUT = 217
MT_ZERO_MULTI = 218
MT_ZERO_FIRST = 219
MT_ZERO_ROW57 = 220
# Dot 19:45: the placeholder needs all four counts explicitly zero.
MT_ZERO_CACHE_MISSING = 221
MT_ZERO_FLAT_CACHED = 222
# Dot 21:54: same zero-frame stream as P2, run in two versions — the
# zero frame omits the cache count (223) vs explicitly reports 0 (224).
MT_ZERO_RECOVER_CACHE_MISSING = 223
MT_ZERO_RECOVER_CACHE_ZERO = 224
# Observer gap (production rows 192-197): upstream never sends response
# headers, so the gateway's 15 s socket timeout fires in _open.
MT_NO_HEADERS = 225

# Seconds to wait before writing each frame of a slow scenario; slow
# streams let the test client disconnect mid-stream (Dot 19:05 item 1).
SLOW_DELAYS = {MT_SLOW_CUT: [0.4] * 6, MT_SLOW_DONE: [0.0, 0.1, 0.9]}


class MockState:
    def __init__(self):
        self.lock = threading.Lock()
        self.remaining = BASE_REMAINING
        self.observed_ms = 1796450000000
        self.usage_gets = 0

    def usage_payload(self):
        with self.lock:
            self.usage_gets += 1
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


def sse_frame(obj):
    return ("data: " + json.dumps(obj, separators=(",", ":")) + "\n\n").encode()


def chunk(cid="chatcmpl-mock", model="step-5", content="pong", usage=None, error=None):
    obj = {"id": cid, "object": "chat.completion.chunk", "model": model,
           "choices": [{"index": 0, "delta": {"content": content}, "finish_reason": None}]}
    if usage is not None:
        obj["choices"] = []
        obj["usage"] = usage
    if error is not None:
        obj["error"] = error
    return sse_frame(obj)


def usage_obj(prompt, completion, cached=None, total=None):
    u = {"prompt_tokens": prompt, "completion_tokens": completion,
         "total_tokens": prompt + completion if total is None else total}
    if cached is not None:
        u["prompt_tokens_details"] = {"cached_tokens": cached}
    return u


def usage_frame(prompt, completion, cached=0, total=None, cid="chatcmpl-mock", model="step-5"):
    return chunk(cid, model, content="", usage=usage_obj(prompt, completion, cached, total))


DONE = b"data: [DONE]\n\n"


def scenario_frames(mt, model="step-5"):
    """(frames, charge, done_expected) for one mock stream. Frames carry
    the requested model (except the deliberate model-change scenario)."""
    if mt == MT_NORMAL:
        return ([chunk(model=model), chunk(model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    if mt == MT_ERROR:
        return ([chunk(model=model),
                 chunk(model=model, error={"code": "upstream_error", "message": "boom"})], 700, False)
    if mt == MT_ID_CHANGE:
        return ([chunk("chatcmpl-mock-A", model=model), chunk("chatcmpl-mock-B", model=model),
                 usage_frame(100, 10, cached=0, cid="chatcmpl-mock-B", model=model), DONE], 900, True)
    if mt == MT_MODEL_CHANGE:
        return ([chunk(model="step-5"), chunk(model="step-5-preview"),
                 usage_frame(100, 10, cached=0, model="step-5-preview"), DONE], 900, True)
    if mt == MT_INVALID_USAGE:
        return ([chunk(model=model), usage_frame(17, 46, cached=0, total=70, model=model), DONE],
                900, True)
    if mt == MT_USAGE_ROLLBACK:
        frames = [usage_frame(17, n, cached=0, model=model) for n in (0, 12, 3, 32)]
        return (frames + [DONE], 900, True)
    if mt == MT_CACHED_ROLLBACK:
        frames = [usage_frame(708, 0, cached=640, model=model),
                  usage_frame(708, 1, cached=None, model=model),
                  usage_frame(708, 2, cached=639, model=model),
                  usage_frame(708, 32, cached=640, model=model)]
        return (frames + [DONE], 900, True)
    if mt == MT_CUT:
        return ([chunk(model=model)], 700, False)
    if mt == MT_INVALID_JSON:
        return ([chunk(model=model), b"data: {not json}\n\n"], 700, False)
    if mt == MT_DONE_NO_USAGE:
        # Text frames then a clean [DONE], but no usage event at all.
        return ([chunk(model=model), chunk(model=model), DONE], 700, True)
    if mt == MT_NO_FRAMES:
        # Upstream closes the stream without sending a single frame.
        return ([], 0, False)
    if mt == MT_SLOW_CUT:
        # Slow text-only stream for the downstream-disconnect test: the
        # client reads the first frame, then closes the socket.
        return ([chunk(model=model) for _ in range(6)], 700, False)
    if mt == MT_SLOW_DONE:
        # Slow stream ending in [DONE]: the client closes after the first
        # text frame, but [DONE] still arrives upstream afterwards.
        return ([chunk(model=model), usage_frame(100, 10, cached=0, model=model), DONE],
                900, True)
    if mt == MT_USAGE_CUT:
        # Usage frames arrive, then upstream EOFs without [DONE]: usage
        # alone must not settle a stream.
        return ([chunk(model=model), usage_frame(100, 10, cached=0, model=model),
                 chunk(model=model)], 700, False)
    if mt == MT_ZERO_RECOVER:
        # Dot 2026-12-05 (row 57): an all-zero usage frame mid-stream,
        # then recovery past the watermark and [DONE] -> settles at the
        # final usage (100/10, cached 0 -> 900 Credits).
        return ([usage_frame(100, 2, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(100, 8, cached=0, model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    if mt == MT_ZERO_NO_RECOVER:
        # Zero frame, then only text and [DONE]: never recovered.
        return ([usage_frame(100, 2, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 chunk(model=model), DONE], 700, True)
    if mt == MT_ZERO_RECOVER_CUT:
        # Zero frame, recovery, then upstream EOF without [DONE].
        return ([usage_frame(100, 2, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(100, 10, cached=0, model=model),
                 chunk(model=model)], 700, False)
    if mt == MT_ZERO_MULTI:
        # Three consecutive zero frames, then recovery and [DONE].
        return ([usage_frame(100, 2, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    if mt == MT_ZERO_FIRST:
        # Zero frame first (no prior watermark): the initial snapshot,
        # then normal climbing usage and [DONE].
        return ([usage_frame(0, 0, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    if mt == MT_ZERO_ROW57:
        # Mini-replay of production row 57 (2026-12-05 19:27:50): input
        # constant, output climbing, one all-zero frame, recovery with
        # cached appearing on the last usage frame, [DONE]. Final usage
        # 69226/1304/68096 costs (69226-68096)*7 + 68096*0.70 + 1304*20
        # = 81,657.2 -> ceil 81,658, exactly the probe delta.
        return ([usage_frame(69226, 500, cached=0, model=model),
                 usage_frame(69226, 1302, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(69226, 1304, cached=0, model=model),
                 usage_frame(69226, 1304, cached=68096, model=model), DONE], 81658, True)
    if mt == MT_ZERO_CACHE_MISSING:
        # Dot 19:45: input/output/total zero but the cached field
        # missing is NOT an all-zero frame — it must roll back, not
        # be swallowed by the placeholder special case.
        return ([usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=None, model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 700, True)
    if mt == MT_ZERO_FLAT_CACHED:
        # Control: the cached count spelled as a top-level cached_tokens
        # field with an explicit 0 is a genuine all-zero frame.
        flat_zero = chunk(usage={"prompt_tokens": 0, "completion_tokens": 0,
                                 "total_tokens": 0, "cached_tokens": 0},
                          model=model)
        return ([usage_frame(100, 5, cached=0, model=model),
                 flat_zero,
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    if mt == MT_ZERO_RECOVER_CACHE_MISSING:
        # Dot 21:54 (P6): same stream as MT_ZERO_RECOVER, but the
        # mid-stream zero frame omits the cache count entirely. The
        # frame log must record usage_cached NULL (missing), not 0.
        return ([usage_frame(100, 2, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=None, model=model),
                 usage_frame(100, 8, cached=0, model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    if mt == MT_ZERO_RECOVER_CACHE_ZERO:
        # Dot 21:54 (P7): same stream as MT_ZERO_RECOVER, zero frame
        # explicitly reports cached 0 — the paired control for P6.
        return ([usage_frame(100, 2, cached=0, model=model),
                 usage_frame(100, 5, cached=0, model=model),
                 usage_frame(0, 0, cached=0, model=model),
                 usage_frame(100, 8, cached=0, model=model),
                 usage_frame(100, 10, cached=0, model=model), DONE], 900, True)
    raise ValueError("unknown scenario %r" % mt)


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

    def _read_body(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        try:
            return json.loads(raw) if raw else {}
        except ValueError:
            return {}

    def do_POST(self):
        body = self._read_body()
        if self.path == "/step_plan/v1/messages":
            # Minimal valid native Messages stream (Dot 21:21 gate test
            # P5): message_start -> message_delta (end_turn, usage) ->
            # message_stop. Charged upfront so the probe post snapshot
            # sees the drop deterministically.
            model = body.get("model", "step-5")
            usage = {"input_tokens": 100, "output_tokens": 10,
                     "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}
            MOCK.charge(900)
            if body.get("stream") is not True:
                out = {"type": "message", "role": "assistant", "model": model,
                       "id": "msg_mock", "stop_reason": "end_turn", "usage": usage}
                raw = json.dumps(out).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            start_usage = dict(usage, output_tokens=0)
            events = [
                ("message_start", {"type": "message_start",
                                  "message": {"type": "message", "role": "assistant",
                                              "model": model, "id": "msg_mock",
                                              "usage": start_usage}}),
                ("message_delta", {"type": "message_delta",
                                  "delta": {"stop_reason": "end_turn"}, "usage": usage}),
                ("message_stop", {"type": "message_stop"}),
            ]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("x-request-id", "req-mock-messages")
            self.end_headers()
            for kind, obj in events:
                raw = ("event: %s\ndata: %s\n\n" % (
                    kind, json.dumps(obj, separators=(",", ":")))).encode()
                try:
                    self.wfile.write(raw)
                    self.wfile.flush()
                except OSError:
                    break
            return
        mt = body.get("max_tokens")
        if self.path != "/step_plan/v1/chat/completions":
            self.send_response(404)
            self.end_headers()
            return
        if mt == MT_NO_HEADERS:
            # First-response timeout: accept the request but never send
            # response headers. The gateway's 15 s socket timeout must
            # fire inside _open; by the time this returns the gateway
            # has already closed the connection, so nothing is written.
            time.sleep(20)
            return
        if body.get("stream") is not True:  # non-stream: complete JSON with usage
            MOCK.charge(900)
            out = {"id": "chatcmpl-mock-ns", "object": "chat.completion",
                   "model": body.get("model", "step-5"),
                   "choices": [{"message": {"role": "assistant", "content": "pong"},
                               "finish_reason": "stop"}],
                   "usage": {"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110,
                             "prompt_tokens_details": {"cached_tokens": 0}}}
            raw = json.dumps(out).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        frames, charge, _done = scenario_frames(mt, body.get("model", "step-5"))
        delays = SLOW_DELAYS.get(mt, [0.0] * len(frames))
        slow = mt in SLOW_DELAYS
        if slow:
            # Charge upfront: the gateway may stop reading mid-stream
            # (downstream disconnect), so a charge after the loop would
            # land after the gateway's post snapshot and read as delta 0.
            MOCK.charge(charge)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("x-request-id", "req-mock-chat")
        self.end_headers()
        for f, d in zip(frames, delays):
            if d:
                time.sleep(d)
            try:
                self.wfile.write(f)
                self.wfile.flush()
            except OSError:
                break  # gateway closed the upstream connection (client gone)
        if not slow:
            MOCK.charge(charge)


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


def gw_stream_disconnect(token, model="step-5", mt=MT_SLOW_CUT, close_after=b"data:"):
    """Open a streaming request, then close the socket abruptly.
    close_after: close once this byte string appears in the downstream
    body; None closes immediately without reading. Returns (status, buf)
    with status None when the close happened before the headers arrived."""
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
        if close_after is not None:
            while close_after not in buf:
                part = resp.read(64)
                if not part:
                    break
                buf += part
    except (http.client.HTTPException, OSError):
        pass
    finally:
        conn.close()
    return status, buf


def wait_observed_row(member_id, timeout=20):
    """Poll until the member's latest request is finished AND its
    observation summary row is in the DB (finish writes the ledger row
    first, the frames right after). Returns (request row, frame rows)."""
    for _ in range(int(timeout * 10)):
        r = db_row(member_id)
        if r and r.get("settle_reason"):
            fr = db_frames(r["id"])
            if summary_row(fr) is not None:
                return r, fr
        time.sleep(0.1)
    r = db_row(member_id)
    return r, db_frames(r["id"]) if r else []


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


def frames_by_kind(frames, kind):
    return [f for f in frames if f["kind"] == kind]


def summary_row(frames):
    rows = [f for f in frames if f["kind"] == "summary"]
    return rows[0] if rows else None

def unit_tests():
    """Adapter-level: drive sse_data directly, no gateway, no HTTP."""
    sys.path.insert(0, os.path.join(BASE, "prod-current"))
    # Import the MODIFIED adapter (working copy), not the prod base.
    sys.path.insert(0, BASE)
    import stepfun_adapter as ad
    from datetime import datetime, timezone
    OFF = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)

    def run_stream(frames, observe=True):
        obs = ad.Observation("gw", "m", "step-5", OFF)
        obs.observe_frames = observe
        out = list(ad.sse_data(BytesIO(b"".join(frames)), obs))
        return obs, out

    def text(cid="chatcmpl-mock", model="step-5"):
        return sse_frame({"id": cid, "object": "chat.completion.chunk", "model": model,
                          "choices": [{"index": 0, "delta": {"content": "x"}, "finish_reason": None}]})

    # U1: normal stream records text/usage/done + summary, no conflict
    obs, out = run_stream([text(), text(), usage_frame(100, 10, cached=0), DONE])
    check("U1 normal frames recorded",
          [f["kind"] for f in obs.frames] == ["text", "text", "usage", "done"]
          and obs.frames[2]["usage_input"] == 100 and obs.frames[2]["usage_output"] == 10
          and obs.frames[2]["usage_cached"] == 0 and obs.saw_done, obs.frames)
    s = obs.frames_summary()
    check("U1 summary totals", s == {"frames": 4, "text": 2, "usage": 1, "done": True,
                                     "conflict": None, "text_skipped": 0}, s)
    check("U1 normal settles",
          obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "estimated"
          and not obs.conflict
          and obs.row(OFF, complete=True, peak_policy="standard")["estimated_credits"] == "900.00",
          obs.row(OFF, complete=True, peak_policy="standard"))

    # U2: error event -> error_event, no content stored
    obs, out = run_stream([text(), chunk(error={"code": "upstream_error", "message": "boom"})])
    check("U2 error_event code", obs.conflict and obs.frames[1]["kind"] == "error"
          and obs.frames[1]["conflict_code"] == "error_event", obs.frames)
    check("U2 error message not stored",
          "boom" not in json.dumps(obs.frames) and "boom" not in json.dumps(obs.frames_summary()), "")

    # U3: id change + model change carry their codes and new values
    obs, out = run_stream([text("chatcmpl-mock-A"), text("chatcmpl-mock-B"),
                           usage_frame(100, 10, cid="chatcmpl-mock-B"), DONE])
    check("U3 id_change recorded",
          [f["conflict_code"] for f in obs.frames].count("id_change") == 1
          and obs.frames[1]["conflict_code"] == "id_change"
          and obs.frames[1]["resp_id"] == "chatcmpl-mock-B", obs.frames)
    obs, out = run_stream([text(model="step-5"), text(model="step-5-preview"),
                           usage_frame(100, 10, model="step-5-preview"), DONE])
    check("U3 model_change recorded",
          [f["conflict_code"] for f in obs.frames].count("model_change") == 1
          and obs.frames[1]["conflict_code"] == "model_change"
          and obs.frames[1]["model"] == "step-5-preview", obs.frames)

    # U4: invalid usage keeps raw numbers, code invalid_usage
    obs, out = run_stream([text(), usage_frame(17, 46, cached=0, total=70), DONE])
    u = [f for f in obs.frames if f["kind"] == "usage"][0]
    check("U4 invalid_usage raw numbers",
          u["conflict_code"] == "invalid_usage" and u["usage_input"] == 17
          and u["usage_output"] == 46 and u["usage_total"] == 70, u)

    # U5: usage rollback shows prev vs current
    frames = [usage_frame(17, n, cached=0) for n in (0, 12, 3, 32)] + [DONE]
    obs, out = run_stream(frames)
    bad = [f for f in obs.frames if f.get("conflict_code") == "usage_rollback"]
    check("U5 usage_rollback prev/current",
          len(bad) == 1 and bad[0]["prev_output"] == 12 and bad[0]["usage_output"] == 3, bad)

    # U6: cached rollback across an omission
    frames = [usage_frame(708, 0, cached=640), usage_frame(708, 1, cached=None),
              usage_frame(708, 2, cached=639), usage_frame(708, 32, cached=640), DONE]
    obs, out = run_stream(frames)
    bad = [f for f in obs.frames if f.get("conflict_code") == "cached_rollback"]
    check("U6 cached_rollback prev/current",
          len(bad) == 1 and bad[0]["prev_cached"] == 640 and bad[0]["usage_cached"] == 639, bad)

    # U7: invalid JSON recorded then raised (gateway maps to upstream_bad_response)
    obs = ad.Observation("gw", "m", "step-5", OFF)
    obs.observe_frames = True
    try:
        list(ad.sse_data(BytesIO(text() + b"data: {not json}\n\n"), obs))
        raised = False
    except ValueError:
        raised = True
    check("U7 invalid JSON recorded + raised",
          raised and [f["kind"] for f in obs.frames] == ["text", "invalid"]
          and obs.frames[1]["conflict_code"] == "invalid_frame", obs.frames)

    # U8: observation off -> no frames at all, behavior identical
    obs, out = run_stream([text(), usage_frame(100, 10), DONE], observe=False)
    check("U8 observe off records nothing", obs.frames == [] and obs.frame_seq == 0, obs.frames)

    # U9: cap drops only text frames, keeps usage/done, summary counts them
    ad.MAX_FRAME_OBS = 5
    try:
        many = [text() for _ in range(10)] + [usage_frame(100, 10), DONE]
        obs, out = run_stream(many)
    finally:
        ad.MAX_FRAME_OBS = 50000
    s = obs.frames_summary()
    check("U9 cap keeps usage/done, counts skipped text",
          obs.text_skipped == 5 and s["text"] == 10 and s["frames"] == 12
          and [f["kind"] for f in obs.frames][-2:] == ["usage", "done"], s)

    # U10: event() return codes for the non-stream path (usage change)
    obs = ad.Observation("gw", "m", "step-5", OFF)
    c1 = obs.event({"id": "chatcmpl-x", "model": "step-5",
                    "usage": {"prompt_tokens": 17, "completion_tokens": 46, "total_tokens": 63}})
    c2 = obs.event({"id": "chatcmpl-x", "model": "step-5",
                    "usage": {"prompt_tokens": 17, "completion_tokens": 47, "total_tokens": 64}})
    check("U10 non-stream usage change code", c1 == [] and c2 == ["usage_change"] and obs.conflict, (c1, c2))

    # U11 (Dot 2026-12-05, row 57): a mid-stream all-zero usage frame is a
    # candidate placeholder — no conflict, watermark held, recovery past
    # the watermark + [DONE] settles at the final usage.
    obs, out = run_stream([usage_frame(100, 2, cached=0), usage_frame(100, 5, cached=0),
                           usage_frame(0, 0, cached=0), usage_frame(100, 8, cached=0),
                           usage_frame(100, 10, cached=0), DONE])
    zero = [f for f in obs.frames if f.get("conflict_code") == "zero_placeholder"]
    check("U11 zero placeholder held, recovery settles",
          not obs.conflict and not obs.zero_pending
          and obs.usage == {"input": 100, "output": 10, "cached_input": 0}
          and len(zero) == 1 and zero[0]["prev_input"] == 100 and zero[0]["prev_output"] == 5
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "estimated"
          and obs.row(OFF, complete=True, peak_policy="standard")["estimated_credits"] == "900.00",
          (obs.frames, obs.usage))
    check("U11 summary carries zero_placeholder",
          obs.frames_summary()["conflict"] == "zero_placeholder", obs.frames_summary())

    # U12: zero frame never recovered -> the row stays pending even with [DONE].
    obs, out = run_stream([usage_frame(100, 2, cached=0), usage_frame(100, 5, cached=0),
                           usage_frame(0, 0, cached=0), text(), DONE])
    check("U12 unrecovered zero stays pending",
          not obs.conflict and obs.zero_pending and obs.saw_done
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation"
          and obs.row(OFF, complete=True, peak_policy="standard")["usage_tokens"] is None,
          (obs.frames_summary(), obs.usage))

    # U13: zero frame recovered but no [DONE] -> not complete, still pending.
    obs, out = run_stream([usage_frame(100, 2, cached=0), usage_frame(100, 5, cached=0),
                           usage_frame(0, 0, cached=0), usage_frame(100, 10, cached=0),
                           text()])
    check("U13 recovered zero without done stays pending",
          not obs.conflict and not obs.zero_pending and not obs.saw_done
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation",
          obs.frames_summary())

    # U14: three consecutive zero frames, then recovery + [DONE] settles.
    obs, out = run_stream([usage_frame(100, 2, cached=0), usage_frame(100, 5, cached=0),
                           usage_frame(0, 0, cached=0), usage_frame(0, 0, cached=0),
                           usage_frame(0, 0, cached=0), usage_frame(100, 10, cached=0), DONE])
    zeros = [f for f in obs.frames if f.get("conflict_code") == "zero_placeholder"]
    check("U14 multiple zero frames settle after recovery",
          not obs.conflict and not obs.zero_pending and len(zeros) == 3
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "estimated",
          (zeros, obs.frames_summary()))

    # U15: zero frame first (no prior watermark) is the initial snapshot,
    # not a rollback; the stream climbs normally and settles.
    obs, out = run_stream([usage_frame(0, 0, cached=0), usage_frame(100, 5, cached=0),
                           usage_frame(100, 10, cached=0), DONE])
    check("U15 zero first frame is the initial snapshot",
          not obs.conflict and not obs.zero_pending
          and obs.usage == {"input": 100, "output": 10, "cached_input": 0}
          and obs.frames_summary()["conflict"] is None
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "estimated",
          (obs.frames, obs.usage))

    # U16: scope gate — the placeholder rule is step-5 chat streaming only.
    # A zero frame on step-3.7-flash or step-5-preview is still a rollback.
    for model in ("step-3.7-flash", "step-5-preview"):
        obs = ad.Observation("gw", "m", model, OFF)
        obs.observe_frames = True
        list(ad.sse_data(BytesIO(b"".join(
            [usage_frame(100, 5, cached=0, model=model),
             usage_frame(0, 0, cached=0, model=model),
             usage_frame(100, 10, cached=0, model=model), DONE])), obs))
        check("U16 zero frame still rolls back on %s" % model,
              obs.conflict and not obs.zero_pending
              and any(f.get("conflict_code") == "usage_rollback" for f in obs.frames)
              and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation",
              (model, obs.frames_summary()))

    # U17: a post-zero frame below the watermark (output still short) is a
    # real rollback, not a recovery.
    obs, out = run_stream([usage_frame(100, 5, cached=0), usage_frame(0, 0, cached=0),
                           usage_frame(100, 3, cached=0), DONE])
    check("U17 partial recovery is still a rollback",
          obs.conflict
          and any(f.get("conflict_code") == "usage_rollback" for f in obs.frames),
          obs.frames)

    # U18 (Dot 19:45): input/output/total all zero but the cached field
    # MISSING is not an all-zero frame — tokens() yields cached_input
    # None, so it must not be swallowed by the placeholder special case.
    # It falls through to usage_rollback and the row stays pending.
    obs, out = run_stream([usage_frame(100, 5, cached=0), usage_frame(0, 0, cached=None),
                           usage_frame(100, 10, cached=0), DONE])
    bad = [f for f in obs.frames if f.get("conflict_code") == "usage_rollback"]
    check("U18 zero frame without cached field rolls back",
          obs.conflict and not obs.zero_pending and len(bad) == 1
          and bad[0]["usage_cached"] is None
          and (bad[0]["prev_input"], bad[0]["prev_output"]) == (100, 5)
          and not any(f.get("conflict_code") == "zero_placeholder" for f in obs.frames)
          and obs.frames_summary()["conflict"] == "usage_rollback"
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation"
          and obs.row(OFF, complete=True, peak_policy="standard")["usage_tokens"] is None,
          (obs.frames, obs.usage))

    # U19 (Dot 19:45): total_tokens field missing -> tokens() rejects the
    # frame outright (invalid_usage), never a placeholder.
    no_total = chunk(usage={"prompt_tokens": 0, "completion_tokens": 0,
                            "prompt_tokens_details": {"cached_tokens": 0}})
    obs, out = run_stream([usage_frame(100, 5, cached=0), no_total,
                           usage_frame(100, 10, cached=0), DONE])
    bad = [f for f in obs.frames if f.get("conflict_code") == "invalid_usage"]
    check("U19 zero frame without total field is invalid_usage",
          obs.conflict and len(bad) == 1 and bad[0]["usage_total"] is None
          and not any(f.get("conflict_code") == "zero_placeholder" for f in obs.frames)
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation",
          obs.frames)

    # U20 (Dot 19:45): total_tokens non-zero with input/output zero ->
    # p + c != t, tokens() rejects it (invalid_usage), never a placeholder.
    obs, out = run_stream([usage_frame(100, 5, cached=0),
                           usage_frame(0, 0, cached=0, total=5),
                           usage_frame(100, 10, cached=0), DONE])
    bad = [f for f in obs.frames if f.get("conflict_code") == "invalid_usage"]
    check("U20 zero frame with nonzero total is invalid_usage",
          obs.conflict and len(bad) == 1 and bad[0]["usage_total"] == 5
          and not any(f.get("conflict_code") == "zero_placeholder" for f in obs.frames)
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation",
          obs.frames)

    # U21 (Dot 19:45): cached count non-zero with input/output zero ->
    # cached > input, tokens() rejects it (invalid_usage), never a
    # placeholder.
    obs, out = run_stream([usage_frame(100, 5, cached=0),
                           usage_frame(0, 0, cached=5),
                           usage_frame(100, 10, cached=0), DONE])
    bad = [f for f in obs.frames if f.get("conflict_code") == "invalid_usage"]
    check("U21 zero frame with nonzero cached is invalid_usage",
          obs.conflict and len(bad) == 1 and bad[0]["usage_cached"] == 5
          and not any(f.get("conflict_code") == "zero_placeholder" for f in obs.frames)
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "pending_reconciliation",
          obs.frames)

    # U22 (Dot 19:45, control): the cached count spelled as a top-level
    # cached_tokens field (no nested details) with an explicit 0 is still
    # a genuine all-zero frame -> placeholder, recovery settles.
    flat_zero = chunk(usage={"prompt_tokens": 0, "completion_tokens": 0,
                             "total_tokens": 0, "cached_tokens": 0})
    obs, out = run_stream([usage_frame(100, 5, cached=0), flat_zero,
                           usage_frame(100, 10, cached=0), DONE])
    zero = [f for f in obs.frames if f.get("conflict_code") == "zero_placeholder"]
    check("U22 flat cached_tokens 0 is still a placeholder",
          not obs.conflict and not obs.zero_pending and len(zero) == 1
          and obs.row(OFF, complete=True, peak_policy="standard")["billing_status"] == "estimated"
          and obs.row(OFF, complete=True, peak_policy="standard")["estimated_credits"] == "900.00",
          (obs.frames, obs.usage))


def gateway_tests():
    os.makedirs(WORK, exist_ok=True)
    # --- isolated copy: current prod base + my 3 modified files ---
    if os.path.exists(ISO):
        shutil.rmtree(ISO)
    shutil.copytree(os.path.join(BASE, "prod-current"), ISO)
    for fname in ("gateway.py", "ledger.py", "stepfun_adapter.py"):
        shutil.copy2(os.path.join(BASE, fname), os.path.join(ISO, fname))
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
    from ledger import Ledger
    led = Ledger(STATE)
    probe_mid, probe_token = led.create("me", 3_500_000_000)
    other_mid, other_token = led.create("other", 10_000_000)
    open(ADMIN_PASS_FILE, "w").write("test-admin-password-1234567890")
    open(UPSTREAM_KEY_FILE, "w").write("test-frame-obs-key-1234567890")
    mock = ThreadingHTTPServer(("127.0.0.1", MOCK_PORT), MockHandler)
    threading.Thread(target=mock.serve_forever, daemon=True).start()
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

        def run(token, model="step-5", mt=MT_NORMAL):
            t0 = time.monotonic()
            st, raw = gw_post("/v1/chat/completions", token,
                              {"model": model, "messages": [{"role": "user", "content": "ping"}],
                               "stream": True, "max_tokens": mt})
            return st, raw, time.monotonic() - t0

        # G1: normal, probe member -> settled, frames distinguish a clean stream
        st, raw, dt = run(probe_token, mt=MT_NORMAL)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G1 normal settled", st == 200 and b"[DONE]" in raw and r["status"] == "settled"
              and r["settle_reason"] == "stream_done_usage" and r["credits"] in (900.0, 1800.0), r)
        check("G1 normal frames", [f["kind"] for f in fr] == ["summary", "text", "text", "usage", "done"]
              and s["usage_total"] == 4 and s["usage_input"] == 2 and s["usage_output"] == 1
              and s["usage_cached"] == 1 and s["conflict_code"] is None, fr)
        check("G1 probe delta == mock charge", r["probe_status"] == "ok" and r["probe_delta"] == 900, r)
        check("G1 no slowdown", dt < 5.0, round(dt, 3))

        # G2: error event -> usage_conflict, error frame, no content stored
        st, raw, dt = run(probe_token, mt=MT_ERROR)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        err = frames_by_kind(fr, "error")
        check("G2 error_event conflict", st == 200 and r["status"] == "unknown"
              and r["settle_reason"] == "usage_conflict" and len(err) == 1
              and err[0]["conflict_code"] == "error_event" and err[0]["frame_no"] == 2
              and not frames_by_kind(fr, "done"), fr)
        check("G2 no error text stored",
              "boom" not in json.dumps(fr), "")
        check("G2 probe delta 700", r["probe_status"] == "ok" and r["probe_delta"] == 700, r)

        # G3: id change (summary row also carries the code; exclude it)
        st, raw, dt = run(probe_token, mt=MT_ID_CHANGE)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        bad = [f for f in fr if f.get("conflict_code") == "id_change" and f["kind"] != "summary"]
        check("G3 id_change distinguished", r["settle_reason"] == "usage_conflict"
              and len(bad) == 1 and bad[0]["frame_no"] == 2 and bad[0]["resp_id"] == "chatcmpl-mock-B"
              and frames_by_kind(fr, "done"), fr)

        # G4: model change (summary row also carries the code; exclude it)
        st, raw, dt = run(probe_token, mt=MT_MODEL_CHANGE)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        bad = [f for f in fr if f.get("conflict_code") == "model_change" and f["kind"] != "summary"]
        check("G4 model_change distinguished", r["settle_reason"] == "usage_conflict"
              and len(bad) == 1 and bad[0]["frame_no"] == 2 and bad[0]["model"] == "step-5-preview", fr)

        # G5: invalid usage keeps raw numbers
        st, raw, dt = run(probe_token, mt=MT_INVALID_USAGE)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        u = frames_by_kind(fr, "usage")
        check("G5 invalid_usage raw numbers", r["settle_reason"] == "usage_conflict"
              and len(u) == 1 and u[0]["conflict_code"] == "invalid_usage"
              and (u[0]["usage_input"], u[0]["usage_output"], u[0]["usage_total"]) == (17, 46, 70), u)

        # G6: usage rollback shows prev vs current (exclude summary row)
        st, raw, dt = run(probe_token, mt=MT_USAGE_ROLLBACK)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        bad = [f for f in fr if f.get("conflict_code") == "usage_rollback" and f["kind"] != "summary"]
        check("G6 usage_rollback prev/current", r["settle_reason"] == "usage_conflict"
              and len(bad) == 1 and bad[0]["prev_output"] == 12 and bad[0]["usage_output"] == 3
              and bad[0]["frame_no"] == 3, bad)

        # G7: cached rollback across an omission (exclude summary row)
        st, raw, dt = run(probe_token, mt=MT_CACHED_ROLLBACK)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        bad = [f for f in fr if f.get("conflict_code") == "cached_rollback" and f["kind"] != "summary"]
        check("G7 cached_rollback prev/current", r["settle_reason"] == "usage_conflict"
              and len(bad) == 1 and bad[0]["prev_cached"] == 640 and bad[0]["usage_cached"] == 639
              and bad[0]["frame_no"] == 3, bad)

        # G8: cut stream -> stream_cut_no_usage, frames without done
        st, raw, dt = run(probe_token, mt=MT_CUT)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G8 cut frames, no done", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "stream_cut_no_usage"
              and [f["kind"] for f in fr] == ["summary", "text"]
              and s["usage_total"] == 1 and s["usage_cached"] == 0, fr)

        # G9: invalid JSON -> upstream_bad_response, invalid frame recorded
        st, raw, dt = run(probe_token, mt=MT_INVALID_JSON)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        bad = frames_by_kind(fr, "invalid")
        check("G9 invalid JSON recorded", r["status"] == "unknown"
              and r["settle_reason"] == "upstream_bad_response"
              and len(bad) == 1 and bad[0]["conflict_code"] == "invalid_frame", fr)

        # G10: other member, same stream -> settled, zero frame rows
        st, raw, dt = run(other_token, mt=MT_NORMAL)
        r = db_row(other_mid)
        fr = db_frames(r["id"])
        check("G10 other member no frames", st == 200 and r["status"] == "settled"
              and fr == [] and all(r[k] is None for k in (
                  "probe_pre_remaining", "probe_post_remaining", "probe_delta", "probe_status")), r)

        # G11: probe member, step-3.7-flash -> settled, zero frame rows
        st, raw, dt = run(probe_token, model="step-3.7-flash", mt=MT_NORMAL)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        check("G11 flash no frames", st == 200 and r["status"] == "settled"
              and r["credits"] == 216.0 and fr == [], r)

        # G12: settlement identical with observation on vs off (same stream)
        st, raw, dt = run(other_token, mt=MT_NORMAL)
        ro = db_row(other_mid)
        st, raw, dt = run(probe_token, mt=MT_NORMAL)
        rp = db_row(probe_mid)
        check("G12 settlement unaffected by observation",
              ro["credits"] == rp["credits"] and ro["status"] == rp["status"] == "settled",
              (ro["credits"], rp["credits"]))

        # G13: non-stream probe member -> settled, zero frame rows
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": False, "max_tokens": 64})
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        check("G13 non-stream settled, no frames", st == 200 and r["status"] == "settled"
              and r["credits"] in (900.0, 1800.0) and fr == []
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, r)

        # G14: [DONE] but no usage -> done_no_usage; summary says done, no usage
        st, raw, dt = run(probe_token, mt=MT_DONE_NO_USAGE)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G14 done without usage distinguished", st == 200 and b"[DONE]" in raw
              and r["status"] == "unknown" and r["settle_reason"] == "done_no_usage"
              and [f["kind"] for f in fr] == ["summary", "text", "text", "done"]
              and s["usage_total"] == 3 and s["usage_input"] == 2 and s["usage_output"] == 0
              and s["usage_cached"] == 1 and s["conflict_code"] is None, fr)

        # G15: stream closes with zero frames -> no_frames_no_usage, summary-only row
        st, raw, dt = run(probe_token, mt=MT_NO_FRAMES)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G15 zero frames distinguished", st == 200 and raw == b""
              and r["status"] == "unknown" and r["settle_reason"] == "no_frames_no_usage"
              and r["ttft_ms"] is None
              and [f["kind"] for f in fr] == ["summary"]
              and s["usage_total"] == 0 and s["usage_input"] == 0 and s["usage_output"] == 0
              and s["usage_cached"] == 0 and s["conflict_code"] is None, fr)

        # G16 (Dot 18:32 bar): the four cut-stream types have pairwise distinct
        # observation signatures (settle_reason, done, usage frames, text frames,
        # conflict code, logical frames). Run each fresh and compare.
        def _cut_sig(mt):
            st, raw, dt = run(probe_token, mt=mt)
            r = db_row(probe_mid)
            s = summary_row(db_frames(r["id"]))
            return (r["settle_reason"], s["usage_cached"], s["usage_output"],
                    s["usage_input"], s["conflict_code"], s["usage_total"])
        sigs = {
            "conflict": _cut_sig(MT_ERROR),
            "done_no_usage": _cut_sig(MT_DONE_NO_USAGE),
            "cut": _cut_sig(MT_CUT),
            "no_frames": _cut_sig(MT_NO_FRAMES),
        }
        check("G16 four cut types pairwise distinct",
              sigs["conflict"] == ("usage_conflict", 0, 0, 1, "error_event", 2)
              and sigs["done_no_usage"] == ("done_no_usage", 1, 0, 2, None, 3)
              and sigs["cut"] == ("stream_cut_no_usage", 0, 0, 1, None, 1)
              and sigs["no_frames"] == ("no_frames_no_usage", 0, 0, 0, None, 0)
              and len(set(sigs.values())) == 4, sigs)

        # Baseline control (Dot 18:32 criterion 1): the 4 real me/step-5/chat
        # rows since probe launch (rowids 50-53, UTC 2026-12-05 09:44:57-09:45:37;
        # 2 settled + 2 usage_conflict, unknown probe deltas 1,144 / 49,960).
        # The mock must reproduce both signatures.
        # B1: settled baseline — usage + [DONE] settles, probe delta == credits.
        st, raw, dt = run(probe_token, mt=MT_NORMAL)
        r = db_row(probe_mid)
        check("B1 settled baseline signature", st == 200 and r["status"] == "settled"
              and r["settle_reason"] == "stream_done_usage"
              and r["prompt_tokens"] == 100 and r["completion_tokens"] == 10
              and r["credits"] == 900.0 and r["probe_delta"] == 900
              and r["probe_status"] == "ok", r)
        # B2: unknown baseline — first frame arrived, then cut, no usage, no
        # [DONE]; the bucket was still charged (probe delta > 0 with no usage
        # evidence), exactly the two unknown rows' situation.
        st, raw, dt = run(probe_token, mt=MT_CUT)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("B2 unknown baseline signature", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "stream_cut_no_usage"
              and r["ttft_ms"] is not None
              and r["probe_delta"] == 700 and r["probe_status"] == "ok"
              and [f["kind"] for f in fr] == ["summary", "text"]
              and s["usage_output"] == 0 and s["usage_cached"] == 0
              and s["conflict_code"] is None, (r, fr))

        # G17 (Dot 19:05 item 1): downstream write failure mid-stream.
        # The client reads the first text frame, then closes the socket;
        # the gateway's next downstream write fails and the request must
        # finish as client_disconnect — with the frames seen so far and
        # the summary still recorded (done=False, no conflict).
        st, buf = gw_stream_disconnect(probe_token, mt=MT_SLOW_CUT)
        r, fr = wait_observed_row(probe_mid)
        s = summary_row(fr)
        check("G17 downstream write failure recorded", st == 200
              and r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and s is not None and s["usage_cached"] == 0 and s["conflict_code"] is None
              and s["usage_output"] == 0 and s["usage_input"] >= 1 and s["usage_total"] >= 1
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, fr))

        # G17b: client closes before reading anything — the gateway's
        # header/first-frame write fails instead. Same outcome: the
        # request still finishes as client_disconnect with a summary row.
        st, buf = gw_stream_disconnect(probe_token, mt=MT_SLOW_CUT, close_after=None)
        r, fr = wait_observed_row(probe_mid)
        s = summary_row(fr)
        check("G17b immediate close recorded",
              r["status"] == "unknown" and r["settle_reason"] == "client_disconnect"
              and s is not None and s["usage_cached"] == 0 and s["conflict_code"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, fr))

        # G18: [DONE] arrives upstream but the downstream write of it
        # fails — the settlement made before the write stands ("upstream
        # completion is authoritative even if delivery fails").
        st, buf = gw_stream_disconnect(probe_token, mt=MT_SLOW_DONE)
        r, fr = wait_observed_row(probe_mid)
        s = summary_row(fr)
        check("G18 done settles despite downstream failure", st == 200
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and [f["kind"] for f in fr] == ["summary", "text", "usage", "done"]
              and s["usage_cached"] == 1 and s["conflict_code"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # G19: usage frames then upstream EOF without [DONE] — the cut
        # is still stream_cut_no_usage (usage alone does not settle a
        # stream), but the observation keeps the usage numbers.
        st, raw, dt = run(probe_token, mt=MT_USAGE_CUT)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        u = frames_by_kind(fr, "usage")
        check("G19 usage then EOF without done", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "stream_cut_no_usage"
              and len(u) == 1 and u[0]["usage_input"] == 100 and u[0]["usage_output"] == 10
              and s["usage_cached"] == 0 and s["usage_output"] == 1
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, fr))

        # G20 (Dot 19:05 item 2): the summary separates upstream EOF
        # with [DONE] from EOF without [DONE] — done=True exactly when
        # [DONE] arrived, and the five EOF variants have pairwise
        # distinct (settle_reason, done, usage, frames) signatures.
        def _eof_sig(mt):
            st, raw, dt = run(probe_token, mt=mt)
            r = db_row(probe_mid)
            s = summary_row(db_frames(r["id"]))
            return (r["settle_reason"], s["usage_cached"], s["usage_output"], s["usage_total"])
        sigs = {
            "done_usage": _eof_sig(MT_NORMAL),
            "done_no_usage": _eof_sig(MT_DONE_NO_USAGE),
            "usage_cut": _eof_sig(MT_USAGE_CUT),
            "cut": _eof_sig(MT_CUT),
            "no_frames": _eof_sig(MT_NO_FRAMES),
        }
        check("G20 summary separates EOF with/without done",
              sigs["done_usage"] == ("stream_done_usage", 1, 1, 4)
              and sigs["done_no_usage"] == ("done_no_usage", 1, 0, 3)
              and sigs["usage_cut"] == ("stream_cut_no_usage", 0, 1, 3)
              and sigs["cut"] == ("stream_cut_no_usage", 0, 0, 1)
              and sigs["no_frames"] == ("no_frames_no_usage", 0, 0, 0)
              and len(set(sigs.values())) == 5, sigs)

        # G21 (Dot 2026-12-05, row 57): mid-stream all-zero usage frame,
        # recovery past the watermark, [DONE] -> settles at the final
        # usage. The zero frame is recorded as a zero_placeholder with
        # the pre-zero watermark as prev values; it never overwrites usage.
        st, raw, dt = run(probe_token, mt=MT_ZERO_RECOVER)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        zero = [f for f in fr if f.get("conflict_code") == "zero_placeholder"
                and f["kind"] != "summary"]
        check("G21 zero frame recovers and settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0)
              and r["prompt_tokens"] == 100 and r["completion_tokens"] == 10
              and len(zero) == 1 and zero[0]["frame_no"] == 3
              and (zero[0]["usage_input"], zero[0]["usage_output"]) == (0, 0)
              and (zero[0]["prev_input"], zero[0]["prev_output"]) == (100, 5)
              and s["conflict_code"] == "zero_placeholder" and s["usage_cached"] == 1
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # G22: zero frame never recovered (only text, then [DONE]) -> the
        # row stays unknown under its own reason, not done_no_usage.
        st, raw, dt = run(probe_token, mt=MT_ZERO_NO_RECOVER)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G22 unrecovered zero stays unknown", st == 200 and b"[DONE]" in raw
              and r["status"] == "unknown" and r["settle_reason"] == "zero_usage_unrecovered"
              and s["usage_cached"] == 1 and s["conflict_code"] == "zero_placeholder"
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, fr))

        # G23: zero frame recovered but upstream EOFs without [DONE] ->
        # still unknown under the existing cut rule.
        st, raw, dt = run(probe_token, mt=MT_ZERO_RECOVER_CUT)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G23 recovered zero without done stays unknown",
              st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "stream_cut_no_usage"
              and s["usage_cached"] == 0 and s["conflict_code"] == "zero_placeholder"
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, fr))

        # G24: three consecutive zero frames, then recovery + [DONE] settles.
        st, raw, dt = run(probe_token, mt=MT_ZERO_MULTI)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        zero = [f for f in fr if f.get("conflict_code") == "zero_placeholder"
                and f["kind"] != "summary"]
        check("G24 multiple zero frames settle after recovery",
              st == 200 and r["status"] == "settled"
              and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0) and len(zero) == 3
              and [f["frame_no"] for f in zero] == [3, 4, 5]
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # G25: zero frame first (no prior watermark) is the initial snapshot.
        st, raw, dt = run(probe_token, mt=MT_ZERO_FIRST)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G25 zero first frame settles", st == 200 and r["status"] == "settled"
              and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0)
              and s["conflict_code"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # G26: mini-replay of production row 57 (2026-12-05 19:27:50):
        # input 69226 constant, output climbing, one all-zero frame,
        # recovery, cached appearing on the last usage frame, [DONE].
        # Final usage 69226/1304/68096 costs 81,657.2 -> ceil 81,658.
        st, raw, dt = run(probe_token, mt=MT_ZERO_ROW57)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("G26 row-57 replay settles at final usage",
              st == 200 and r["status"] == "settled"
              and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (81657.2, 163314.4)
              and r["prompt_tokens"] == 69226 and r["completion_tokens"] == 1304
              and s["conflict_code"] == "zero_placeholder"
              and r["probe_status"] == "ok" and r["probe_delta"] == 81658, (r, fr))

        # G27: scope gate at the gateway level — the same zero stream on
        # step-3.7-flash is still a usage_rollback conflict (and, like all
        # flash streams, carries no frame rows).
        st, raw, dt = run(probe_token, model="step-3.7-flash", mt=MT_ZERO_RECOVER)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        check("G27 zero frame still conflicts on flash", st == 200
              and r["status"] == "unknown" and r["settle_reason"] == "usage_conflict"
              and fr == [] and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # G28 (Dot 19:45): a zero frame with the cached field missing is
        # not a placeholder — it rolls back and the row stays unknown.
        st, raw, dt = run(probe_token, mt=MT_ZERO_CACHE_MISSING)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        bad = [f for f in fr if f.get("conflict_code") == "usage_rollback"
               and f["kind"] != "summary"]
        check("G28 zero frame without cached field rolls back", st == 200
              and r["status"] == "unknown" and r["settle_reason"] == "usage_conflict"
              and len(bad) == 1 and bad[0]["frame_no"] == 2
              and bad[0]["usage_cached"] is None
              and (bad[0]["prev_input"], bad[0]["prev_output"]) == (100, 5)
              and not any(f.get("conflict_code") == "zero_placeholder" for f in fr)
              and s["conflict_code"] == "usage_rollback"
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, fr))

        # G29 (Dot 19:45, control): a zero frame with the cached count as
        # a top-level cached_tokens: 0 is a genuine all-zero frame and
        # settles after recovery like the nested spelling.
        st, raw, dt = run(probe_token, mt=MT_ZERO_FLAT_CACHED)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        zero = [f for f in fr if f.get("conflict_code") == "zero_placeholder"
                and f["kind"] != "summary"]
        check("G29 flat cached_tokens 0 settles after recovery", st == 200
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0) and len(zero) == 1
              and zero[0]["frame_no"] == 2 and zero[0]["usage_cached"] == 0
              and s["conflict_code"] == "zero_placeholder"
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # P1 (Dot 21:21): probe member, step-5-preview normal stream ->
        # settled, frames recorded exactly like step-5.
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_NORMAL)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("P1 preview normal settled + frames", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0)
              and [f["kind"] for f in fr] == ["summary", "text", "text", "usage", "done"]
              and s["usage_total"] == 4 and s["usage_input"] == 2 and s["usage_output"] == 1
              and s["usage_cached"] == 1 and s["conflict_code"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # P2 (Dot 21:21): preview zero-frame stream (mid-stream all-zero
        # usage, recovery, [DONE]) is OBSERVED but NOT settled: the
        # step-5-only placeholder rule does not apply, so the zero frame
        # is a usage_rollback and the row stays usage_conflict / unknown.
        # No zero_placeholder anywhere — observation only records.
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_ZERO_RECOVER)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        bad = [f for f in fr if f.get("conflict_code") == "usage_rollback"
               and f["kind"] != "summary"]
        check("P2 preview zero frame still conflicts, frames recorded",
              st == 200 and b"[DONE]" in raw
              and r["status"] == "unknown" and r["settle_reason"] == "usage_conflict"
              and [f["kind"] for f in fr] == ["summary", "usage", "usage", "usage",
                                              "usage", "usage", "done"]
              and len(bad) == 1 and bad[0]["frame_no"] == 3
              and (bad[0]["usage_input"], bad[0]["usage_output"],
                   bad[0]["usage_total"], bad[0]["usage_cached"]) == (0, 0, 0, 0)
              and (bad[0]["prev_input"], bad[0]["prev_output"]) == (100, 5)
              and not any(f.get("conflict_code") == "zero_placeholder" for f in fr)
              and s["usage_total"] == 6 and s["usage_input"] == 0 and s["usage_output"] == 5
              and s["usage_cached"] == 1 and s["conflict_code"] == "usage_rollback"
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # P3: other member, step-5-preview -> settled, zero frame rows.
        st, raw, dt = run(other_token, model="step-5-preview", mt=MT_NORMAL)
        r = db_row(other_mid)
        fr = db_frames(r["id"])
        check("P3 other member preview no frames", st == 200 and r["status"] == "settled"
              and fr == [] and all(r[k] is None for k in (
                  "probe_pre_remaining", "probe_post_remaining", "probe_delta", "probe_status")), r)

        # P4: probe member, step-5-preview non-stream -> settled, zero frame rows.
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5-preview", "messages": [{"role": "user", "content": "ping"}],
                           "stream": False, "max_tokens": 64})
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        check("P4 preview non-stream settled, no frames", st == 200 and r["status"] == "settled"
              and r["credits"] in (900.0, 1800.0) and fr == []
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, r)

        # P5: probe member, Messages stream -> settled, zero frame rows.
        # (Model step-5: preview is not in the Messages whitelist; the
        # gate under test is the Messages path, which never observes.)
        st, raw = gw_post("/v1/messages", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": True, "max_tokens": 64})
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        check("P5 Messages stream settled, no frames", st == 200 and r["status"] == "settled"
              and r["settle_reason"] == "message_stop_usage" and fr == []
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # P6 (Dot 21:54): same zero-frame stream as P2, but the zero
        # frame OMITS the cache count. The frame log must record
        # usage_cached NULL (missing), not 0 — and the row still settles
        # as unknown / usage_conflict under preview's original rules.
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_ZERO_RECOVER_CACHE_MISSING)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        bad6 = [f for f in fr if f.get("conflict_code") == "usage_rollback"
                and f["kind"] != "summary"]
        check("P6 preview zero frame, cache missing -> NULL, still conflicts",
              st == 200 and b"[DONE]" in raw
              and r["status"] == "unknown" and r["settle_reason"] == "usage_conflict"
              and r["credits"] is None
              and [f["kind"] for f in fr] == ["summary", "usage", "usage", "usage",
                                              "usage", "usage", "done"]
              and len(bad6) == 1 and bad6[0]["frame_no"] == 3
              and (bad6[0]["usage_input"], bad6[0]["usage_output"],
                   bad6[0]["usage_total"]) == (0, 0, 0)
              and bad6[0]["usage_cached"] is None
              and (bad6[0]["prev_input"], bad6[0]["prev_output"],
                   bad6[0]["prev_cached"]) == (100, 5, 0)
              and not any(f.get("conflict_code") == "zero_placeholder" for f in fr)
              and s["usage_total"] == 6 and s["usage_input"] == 0 and s["usage_output"] == 5
              and s["usage_cached"] == 1 and s["conflict_code"] == "usage_rollback"
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))

        # P7 (Dot 21:54): same stream, zero frame EXPLICITLY reports
        # cached 0 — the paired control for P6. The zero row must read
        # usage_cached 0, identical to P6 in every compared field except
        # that one.
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_ZERO_RECOVER_CACHE_ZERO)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        bad7 = [f for f in fr if f.get("conflict_code") == "usage_rollback"
                and f["kind"] != "summary"]
        check("P7 preview zero frame, cache explicit 0, still conflicts",
              st == 200 and b"[DONE]" in raw
              and r["status"] == "unknown" and r["settle_reason"] == "usage_conflict"
              and r["credits"] is None
              and [f["kind"] for f in fr] == ["summary", "usage", "usage", "usage",
                                              "usage", "usage", "done"]
              and len(bad7) == 1 and bad7[0]["frame_no"] == 3
              and (bad7[0]["usage_input"], bad7[0]["usage_output"],
                   bad7[0]["usage_total"], bad7[0]["usage_cached"]) == (0, 0, 0, 0)
              and (bad7[0]["prev_input"], bad7[0]["prev_output"],
                   bad7[0]["prev_cached"]) == (100, 5, 0)
              and not any(f.get("conflict_code") == "zero_placeholder" for f in fr)
              and s["usage_total"] == 6 and s["usage_input"] == 0 and s["usage_output"] == 5
              and s["usage_cached"] == 1 and s["conflict_code"] == "usage_rollback"
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, fr))
        check("P6/P7 zero rows differ only in usage_cached (NULL vs 0)",
              len(bad6) == 1 and len(bad7) == 1
              and bad6[0]["usage_cached"] is None and bad7[0]["usage_cached"] == 0
              and all(bad6[0][k] == bad7[0][k] for k in (
                  "usage_input", "usage_output", "usage_total",
                  "prev_input", "prev_output", "prev_cached", "conflict_code")),
              (bad6, bad7))

        # P8 (observer gap, production rows 192-197): an observed
        # first-response timeout (upstream never sends response headers)
        # must still write a summary-only frame row: total 0, usage 0,
        # done 0, no conflict. The row stays unknown / upstream_timeout.
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_NO_HEADERS)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        s = summary_row(fr)
        check("P8 observed first-response timeout writes summary",
              st == 502 and 14 <= dt < 30
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None
              and [f["kind"] for f in fr] == ["summary"]
              and s["usage_total"] == 0 and s["usage_input"] == 0 and s["usage_output"] == 0
              and s["usage_cached"] == 0 and s["conflict_code"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (st, round(dt, 2), r, fr))

        # P9 (control): the same first-response timeout for the other
        # member is still upstream_timeout but writes no frame rows.
        st, raw, dt = run(other_token, model="step-5-preview", mt=MT_NO_HEADERS)
        r = db_row(other_mid)
        fr = db_frames(r["id"])
        check("P9 unobserved first-response timeout writes no frames",
              st == 502 and 14 <= dt < 30
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and fr == []
              and all(r[k] is None for k in (
                  "probe_pre_remaining", "probe_post_remaining", "probe_delta", "probe_status")),
              (st, round(dt, 2), r, fr))

        # P10 (concurrency repro for production rows 192-197): six
        # OBSERVED first-response timeouts fired at once (the production
        # retry storm) must each write their summary row. A swallowed
        # DB-lock failure under concurrency would show up as missing rows.
        results = []

        def _fire(idx):
            st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_NO_HEADERS)
            results.append((idx, st, round(dt, 2)))

        threads = [threading.Thread(target=_fire, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        con = db_conn()
        rows6 = [dict(x) for x in con.execute(
            "SELECT * FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 6",
            (probe_mid,))]
        con.close()
        summaries = 0
        for r in rows6:
            fr = db_frames(r["id"])
            s = summary_row(fr)
            if (r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
                    and r["ttft_ms"] is None and [f["kind"] for f in fr] == ["summary"]
                    and s is not None and s["usage_total"] == 0 and s["usage_cached"] == 0
                    and s["conflict_code"] is None):
                summaries += 1
        check("P10 six concurrent observed timeouts all write summaries",
              len(results) == 6 and all(st == 502 for _, st, _ in results)
              and len(rows6) == 6 and summaries == 6,
              (sorted(results), len(rows6), summaries))
    finally:
        gw.terminate()
        try:
            gw.wait(timeout=10)
        except subprocess.TimeoutExpired:
            gw.kill()
        mock.shutdown()


def migration_and_sql_checks():
    os.makedirs(WORK, exist_ok=True)
    import re
    # probe SQL identical between modified ledger and current prod base
    cur = open(os.path.join(BASE, "prod-current", "ledger.py"), encoding="utf-8").read()
    new = open(os.path.join(BASE, "ledger.py"), encoding="utf-8").read()

    def _window(src):
        m = re.search(r"def settled_credits_in_window.*?return float\(row\[0\]\) if row else 0\.0",
                      src, re.S)
        return m.group(0) if m else None
    check("M1 probe SQL unchanged", _window(cur) == _window(new) and _window(cur) is not None, "")

    # old-schema DB migration: table created, old row intact, recording works
    old_db = os.path.join(WORK, "old-schema.sqlite")
    if os.path.exists(old_db):
        os.remove(old_db)
    con = sqlite3.connect(old_db)
    con.executescript("""
        CREATE TABLE members (id TEXT PRIMARY KEY, name TEXT NOT NULL, budget INT NOT NULL,
          enabled INT NOT NULL, key_hash TEXT NOT NULL UNIQUE, deleted INT NOT NULL DEFAULT 0);
        CREATE TABLE member_keys (id TEXT PRIMARY KEY, member_id TEXT NOT NULL,
          key_hash TEXT NOT NULL UNIQUE, label TEXT NOT NULL DEFAULT '', enabled INT NOT NULL,
          created_at TEXT NOT NULL);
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
    sys.path.insert(0, os.path.join(BASE))
    # use the MODIFIED ledger from the working copy
    import importlib
    import ledger as led_mod
    importlib.reload(led_mod)
    led2 = led_mod.Ledger(old_db)
    con = sqlite3.connect(f"file:{old_db}?mode=ro", uri=True)
    has_table = con.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='frame_observations'"
    ).fetchone()[0] == 1
    row = con.execute("SELECT credits,settle_reason FROM requests WHERE id='r1'").fetchone()
    con.close()
    check("M2 migration creates table, old row intact",
          has_table and row == (900.0, "complete_usage"), row)
    frames = [{"frame_no": 1, "kind": "text", "usage_input": None, "usage_output": None,
               "usage_total": None, "usage_cached": None, "prev_input": None, "prev_output": None,
               "prev_cached": None, "conflict_code": None, "resp_id": None, "model": None,
               "observed_at_ms": 1796463900000}]
    led2.record_frame_observations("r1", frames,
                                   {"frames": 1, "text": 1, "usage": 0, "done": False,
                                    "conflict": None, "text_skipped": 0})
    con = sqlite3.connect(f"file:{old_db}?mode=ro", uri=True)
    rows = con.execute("SELECT frame_no,kind FROM frame_observations WHERE request_id='r1' "
                       "ORDER BY frame_no").fetchall()
    con.close()
    check("M3 recording on migrated DB", rows == [(0, "summary"), (1, "text")], rows)
    # validation rejects content smuggling / bad codes
    bad = dict(frames[0], kind="text", conflict_code="boom")
    try:
        led2.record_frame_observations("r1", [bad],
                                       {"frames": 1, "text": 1, "usage": 0, "done": False,
                                        "conflict": None, "text_skipped": 0})
        rejected = False
    except ValueError:
        rejected = True
    check("M4 bad conflict code rejected", rejected, "")
    bad2 = dict(frames[0], kind="text", resp_id="x" * 200)
    try:
        led2.record_frame_observations("r1", [bad2],
                                       {"frames": 1, "text": 1, "usage": 0, "done": False,
                                        "conflict": None, "text_skipped": 0})
        rejected2 = False
    except ValueError:
        rejected2 = True
    check("M4 bad identifier rejected", rejected2, "")


def main():
    unit_tests()
    migration_and_sql_checks()
    gateway_tests()
    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    if failed:
        print("FAILED: " + ", ".join(failed))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
