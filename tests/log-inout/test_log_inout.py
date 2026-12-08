"""Isolated verification for log inbound/outbound timing (owner 2026-12-06 03:40).

Base: the full frame-observation suite (126 checks) run unchanged
against the modified gateway/ledger, plus 17 inbound/outbound
timing checks (IO1-IO10: stream/non-stream x success/timeout/disconnect, both
chat and Messages routes, panel columns + sorting). Zero real upstream
calls; the only spend is mock-local.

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
ISO = "/tmp/kivastep-log-inout/isolated"
MOCK_PORT = 8895
GW_PORT = 8793
WORK = "/tmp/kivastep-log-inout"
STATE = os.path.join(WORK, "state.sqlite")
ADMIN_PASS_FILE = os.path.join(WORK, "admin.pass")
UPSTREAM_KEY_FILE = os.path.join(WORK, "stepfun.key")
# Isolated-only AEAD key (32 random bytes, regenerated each run):
# encrypted Key storage (2026-12-06) refuses Key creation without
# one, so the isolated Ledger and gateway both need a throwaway key.
KEY_ENC_FILE = os.path.join(WORK, "key-encryption.key")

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

# First-event timeout scenarios (Dot 2026-12-05, 20:29 + 20:56).
# Real clock: the 45 s first-event budget and the 15 s idle rule are
# exercised at full scale. Header/first-frame delays in seconds.
MT_FE_H20 = 230        # headers 20 s, then a normal stream -> settles
MT_FE_H40 = 231        # headers 40 s, then a normal stream -> settles
MT_FE_H46 = 232        # headers 46 s -> first-event timeout, gateway 502
MT_FE_D20 = 233        # first data line 20 s -> settles
MT_FE_D46 = 234        # first data line 46 s -> first-event timeout, 200 + cut
MT_FE_STALL20 = 235    # first frame 5 s, then a 20 s stall -> mid-stream timeout
MT_FE_STALL14 = 236    # first frame 5 s, then a 14 s stall -> settles
MT_FE_H44_D46 = 237    # headers 44 s, first frame 46 s -> timeout (no 5 s floor)
MT_FE_DRIBBLE = 238    # headers at once, partial lines dribbled -> 45 s timeout
MT_FE_SPLIT46 = 239    # data line at once, blank line 46 s -> first-event timeout
MT_FE_ROLE_IDLE = 240  # role-only event 10 s, then a 20 s stall -> mid-stream timeout
MT_FE_H44 = 241        # headers 44 s, then a normal stream -> settles (F12)
MT_FE_HDR_DRIBBLE = 242  # Dot 22:12 item 1: header bytes dribbled 1/2 s,
                         # never complete before the 45 s deadline -> timeout

# Preview gate extension (owner 2026-12-05 23:59): the 45 s
# first-event budget now also covers step-5-preview streaming chat
# for the probe member (same gate as frame observation).
MT_PV_D20 = 243        # preview: first data line 20 s -> settles (FP1)

# Seconds to wait before writing each frame of a slow scenario; slow
# streams let the test client disconnect mid-stream (Dot 19:05 item 1).
SLOW_DELAYS = {MT_SLOW_CUT: [0.4] * 6, MT_SLOW_DONE: [0.0, 0.1, 0.9]}


class MockState:
    def __init__(self):
        self.lock = threading.Lock()
        self.remaining = BASE_REMAINING
        self.observed_ms = 1796450000000
        self.usage_gets = 0
        # First-event acceptance (F9): how many chat POSTs arrived and
        # on how many distinct handler objects — a retry would be a
        # second POST on a second handler. The handler objects are kept
        # alive in chat_handler_objs: id() alone is not stable, because
        # a collected handler's address can be reused by a later one
        # and would then read as "the same handler" (F9 failed on
        # exactly that in the 22:12 run: 42 posts but only 41 distinct
        # ids before F3). Holding the objects keeps the ids distinct.
        self.chat_posts = 0
        self.chat_handler_ids = set()
        self.chat_handler_objs = []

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
    raise ValueError("unknown scenario %r" % mt)


def _fe_normal_frames():
    return [chunk(), chunk(), usage_frame(100, 10, cached=0), DONE]


def _fe_role_event():
    return sse_frame({"id": "chatcmpl-mock", "object": "chat.completion.chunk",
                      "model": "step-5",
                      "choices": [{"index": 0, "delta": {"role": "assistant"},
                                   "finish_reason": None}]})


def _messages_stream(model="step-5"):
    """Minimal valid native Messages SSE stream (message_start with
    usage, terminal message_delta, message_stop)."""
    start = {"type": "message_start",
             "message": {"id": "msg-mock", "type": "message", "role": "assistant",
                         "model": model, "content": [], "stop_reason": None,
                         "stop_sequence": None,
                         "usage": {"input_tokens": 100, "output_tokens": 0}}}
    delta = {"type": "message_delta",
             "delta": {"type": "text_delta", "text": "pong", "stop_reason": "end_turn"},
             "usage": {"output_tokens": 10}}
    stop = {"type": "message_stop"}
    out = []
    for kind, obj in (("message_start", start), ("message_delta", delta),
                      ("message_stop", stop)):
        out.append(("event: %s\n" % kind).encode())
        out.append(("data: " + json.dumps(obj, separators=(",", ":")) + "\n\n").encode())
    return out


# First-event scenarios: mt -> (header_delay, [(delay_before, bytes), ...],
# charge, charge_upfront). charge_upfront is True for cut streams (the
# gateway may stop reading mid-stream but the upstream still processed
# it); otherwise the charge lands only after full delivery, so a
# gateway timeout before delivery reads as probe delta 0.
FE_SCENARIOS = {
    MT_FE_H20: (20, [(0, f) for f in _fe_normal_frames()], 900, False),
    MT_FE_H40: (40, [(0, f) for f in _fe_normal_frames()], 900, False),
    MT_FE_H46: (46, [(0, f) for f in _fe_normal_frames()], 900, False),
    MT_FE_D20: (0, [(20, chunk()), (0, chunk()),
                    (0, usage_frame(100, 10, cached=0)), (0, DONE)], 900, False),
    MT_FE_D46: (0, [(46, chunk()), (0, chunk()),
                    (0, usage_frame(100, 10, cached=0)), (0, DONE)], 900, False),
    MT_FE_STALL20: (0, [(5, chunk()), (20, usage_frame(100, 10, cached=0)),
                        (0, DONE)], 700, True),
    MT_FE_STALL14: (0, [(5, chunk()), (14, usage_frame(100, 10, cached=0)),
                        (0, DONE)], 900, False),
    MT_FE_H44_D46: (44, [(2, chunk()), (0, chunk()),
                         (0, usage_frame(100, 10, cached=0)), (0, DONE)], 900, False),
    MT_FE_DRIBBLE: (0, [(2, b"data: {\"id\":\"chatcmpl-mock\",")] * 30, 0, False),
    MT_FE_SPLIT46: (0, [(0, chunk()[:-1]), (46, b"\n"),
                        (0, usage_frame(100, 10, cached=0)), (0, DONE)], 900, False),
    MT_FE_ROLE_IDLE: (0, [(10, _fe_role_event()), (20, chunk()),
                          (0, usage_frame(100, 10, cached=0)), (0, DONE)], 700, True),
    MT_FE_H44: (44, [(0, f) for f in _fe_normal_frames()], 900, False),
    MT_PV_D20: (0, [(20, chunk(model="step-5-preview")),
                    (0, chunk(model="step-5-preview")),
                    (0, usage_frame(100, 10, cached=0, model="step-5-preview")),
                    (0, DONE)], 900, False),
}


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
        mt = body.get("max_tokens")
        if self.path == "/step_plan/v1/messages":
            # Minimal valid Messages stream (F8 gate-off dimension):
            # the first-event delay comes from the FE scenario, so a
            # 20 s first event must time out at the plain 15 s socket
            # timeout — Messages gets no 45 s budget.
            model = body.get("model", "step-5")
            if body.get("stream") is not True:
                # Non-streaming: a complete JSON message with explicit
                # zero cache counts, so the row can settle (IO8).
                MOCK.charge(900)
                out = {"id": "msg-mock", "type": "message", "role": "assistant",
                       "model": model,
                       "content": [{"type": "text", "text": "pong"}],
                       "stop_reason": "end_turn",
                       "usage": {"input_tokens": 100, "output_tokens": 10,
                                 "cache_read_input_tokens": 0,
                                 "cache_creation_input_tokens": 0}}
                raw = json.dumps(out).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("x-request-id", "req-mock-msg")
                self.end_headers()
                self.wfile.write(raw)
                return
            delay = 0
            spec = FE_SCENARIOS.get(mt)
            if spec is not None:
                delay = spec[0] + (spec[1][0][0] if spec[1] else 0)
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("x-request-id", "req-mock-msg")
                self.end_headers()
                if delay:
                    time.sleep(delay)
                for line in _messages_stream(model):
                    self.wfile.write(line)
                    self.wfile.flush()
            except OSError:
                return  # gateway gave up; no charge
            MOCK.charge(900)
            return
        if self.path != "/step_plan/v1/chat/completions":
            self.send_response(404)
            self.end_headers()
            return
        with MOCK.lock:
            MOCK.chat_posts += 1
            MOCK.chat_handler_ids.add(id(self))
            MOCK.chat_handler_objs.append(self)
        if mt == MT_FE_HDR_DRIBBLE:
            # Header dribble (Dot 22:12 item 1): raw header bytes, 1
            # byte per 2 s, never the terminating blank line before the
            # 45 s deadline. The 30-byte prefix is 60 s of dribble; only
            # after it does the mock complete the headers and send a
            # normal stream — that completion only bounds the regressed
            # case (without the fix the gateway would settle at ~60 s
            # instead of ending at ~45 s). The gateway must abort at
            # ~45 s, while the headers are still incomplete.
            prefix = b"HTTP/1.1 200 OK\r\nContent-Type:"
            try:
                for i in range(len(prefix)):
                    self.wfile.write(prefix[i:i + 1])
                    self.wfile.flush()
                    time.sleep(2)
                self.wfile.write(b" text/event-stream\r\n")
                self.wfile.write(b"x-request-id: req-mock-chat\r\n")
                self.wfile.write(b"\r\n")
                self.wfile.flush()
                for f in _fe_normal_frames():
                    self.wfile.write(f)
                    self.wfile.flush()
            except OSError:
                return  # gateway gave up; no charge
            MOCK.charge(900)
            return
        if body.get("stream") is not True:  # non-stream: complete JSON with usage
            fe = FE_SCENARIOS.get(mt)
            header_delay = fe[0] if fe else 0
            if not header_delay:
                MOCK.charge(900)
            out = {"id": "chatcmpl-mock-ns", "object": "chat.completion",
                   "model": body.get("model", "step-5"),
                   "choices": [{"message": {"role": "assistant", "content": "pong"},
                               "finish_reason": "stop"}],
                   "usage": {"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110,
                             "prompt_tokens_details": {"cached_tokens": 0}}}
            raw = json.dumps(out).encode()
            try:
                if header_delay:
                    time.sleep(header_delay)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            except OSError:
                return  # gateway gave up; no charge
            if header_delay:
                MOCK.charge(900)
            return
        if mt in FE_SCENARIOS:
            # First-event timeout scenarios (Dot 2026-12-05): header
            # delays, first-frame delays, dribble and split events.
            # Charge upfront only for cut streams; otherwise charge
            # after full delivery, so a gateway timeout before
            # delivery reads as probe delta 0.
            header_delay, steps, charge, charge_upfront = FE_SCENARIOS[mt]
            if charge_upfront:
                MOCK.charge(charge)
            try:
                if header_delay:
                    time.sleep(header_delay)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("x-request-id", "req-mock-chat")
                self.end_headers()
                for delay, data in steps:
                    if delay:
                        time.sleep(delay)
                    self.wfile.write(data)
                    self.wfile.flush()
            except OSError:
                return  # gateway gave up; no (further) charge
            if not charge_upfront:
                MOCK.charge(charge)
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

    # ---- First-event timeout (Dot 2026-12-05, 20:29 + 20:56) ----
    # Local in-process HTTP server; behaviour dispatched by max_tokens
    # in the request body (mirrors the mock's design). Short clock:
    # budgets of 3-10 s stand in for the production 45 s / 15 s.
    FE_FAST = 9101       # headers + a complete stream at once
    FE_DRIBBLE = 9102    # headers, then partial bytes forever, no newline
    FE_HDR_SLOW = 9103   # headers after 6 s
    FE_SPLIT = 9104      # data line at once, blank line after 6 s
    FE_ROLE_IDLE = 9105  # role-only event at 2 s, then silence
    FE_HDR_DRIBBLE = 9106  # Dot 22:12 item 1: header bytes 1/2 s, short clock

    class FEHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, *args):
            pass

        def _put(self, data):
            self.wfile.write(data)
            self.wfile.flush()

        def do_POST(self):
            try:
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b""
                try:
                    body = json.loads(raw) if raw else {}
                except ValueError:
                    body = {}
                mt = body.get("max_tokens")
                if mt == FE_HDR_SLOW:
                    time.sleep(6)
                if mt == FE_HDR_DRIBBLE:
                    # Header dribble, short clock (Dot 22:12 item 1):
                    # raw header bytes, 1 byte per 2 s, never completed
                    # before the 5 s budget. The 30-byte prefix is 60 s
                    # of dribble; only after it does the server complete
                    # the headers and send a normal stream (that
                    # completion only bounds the regressed case).
                    prefix = b"HTTP/1.1 200 OK\r\nContent-Type:"
                    for i in range(len(prefix)):
                        self._put(prefix[i:i + 1])
                        time.sleep(2)
                    self._put(b" text/event-stream\r\n\r\n")
                    self._put(chunk())
                    self._put(usage_frame(100, 10, cached=0))
                    self._put(DONE)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                if mt == FE_DRIBBLE:
                    for _ in range(20):
                        time.sleep(0.5)
                        self._put(b"data: {\"id\":\"chatcmpl-mock\",")
                    return
                if mt == FE_SPLIT:
                    # Data line only — no terminating blank line yet.
                    # (chunk() is a complete event, so strip its final \n.)
                    self._put(chunk()[:-1])
                    time.sleep(6)
                    self._put(b"\n")
                    return
                if mt == FE_ROLE_IDLE:
                    time.sleep(2)
                    role = {"id": "chatcmpl-mock", "object": "chat.completion.chunk",
                            "model": "step-5",
                            "choices": [{"index": 0, "delta": {"role": "assistant"},
                                         "finish_reason": None}]}
                    self._put(sse_frame(role))
                    time.sleep(8)
                    return
                self._put(chunk())
                self._put(usage_frame(100, 10, cached=0))
                self._put(DONE)
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

    fe_server = ThreadingHTTPServer(("127.0.0.1", 0), FEHandler)
    fe_port = fe_server.server_address[1]
    threading.Thread(target=fe_server.serve_forever, daemon=True).start()
    orig_root = ad.ROOT
    ad.ROOT = f"http://127.0.0.1:{fe_port}/step_plan/v1/"
    fe_key = "test-first-event-key-1234567890"

    def fe_body(mt):
        return {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                "stream": True, "max_tokens": mt}

    def fe_run(sp, mt):
        """Drive one gated chat; return (timed_out, elapsed, obs, frames)."""
        obs = ad.Observation("gw", "m", "step-5", OFF)
        obs.observe_frames = True
        out = []
        t0 = time.monotonic()
        try:
            with sp.chat(fe_body(mt), obs) as payload:
                for frame in payload:
                    out.append(frame)
            timed_out = False
        except TimeoutError:
            timed_out = True
        return timed_out, time.monotonic() - t0, obs, out

    try:
        # U23: the live socket resolves on a real urllib response;
        # test fakes (BytesIO) have no socket.
        check("U23 BytesIO has no upstream socket",
              ad._upstream_socket(BytesIO(b"data: x\n\n")) is None, "")
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=45)
        with sp._open("chat/completions", fe_body(FE_FAST)) as resp:
            sock = ad._upstream_socket(resp)
            check("U23 real response resolves a socket",
                  sock is not None and hasattr(sock, "settimeout"), sock)

        # U24: the gated opener widens the socket to the first-event
        # budget after connect; the plain opener keeps 15 s.
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=45)
        with sp._open("chat/completions", fe_body(FE_FAST)) as resp:
            check("U24 gated opener widens socket to 45",
                  ad._upstream_socket(resp).gettimeout() == 45,
                  ad._upstream_socket(resp).gettimeout())
        sp = ad.StepPlan(fe_key, timeout=15)
        with sp._open("chat/completions", fe_body(FE_FAST)) as resp:
            check("U24 plain opener keeps socket at 15",
                  ad._upstream_socket(resp).gettimeout() == 15,
                  ad._upstream_socket(resp).gettimeout())

        # U25: a server dribbling partial bytes never completes an
        # event; the hard deadline fires at ~3 s (short clock).
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=3)
        timed_out, dt, obs, out = fe_run(sp, FE_DRIBBLE)
        check("U25 dribble hits the hard deadline",
              timed_out and 2.5 <= dt <= 4.5
              and obs.timing["headers_at"] is not None
              and obs.timing["first_event_at"] is None,
              (round(dt, 2), obs.timing))

        # U26: headers delayed past the budget -> timeout, headers_at None.
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=5)
        timed_out, dt, obs, out = fe_run(sp, FE_HDR_SLOW)
        check("U26 late headers time out",
              timed_out and 4.5 <= dt <= 6.5
              and obs.timing["headers_at"] is None
              and obs.timing["first_event_at"] is None,
              (round(dt, 2), obs.timing))

        # U27: on success t0 < headers_at < first_event_at.
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=10)
        timed_out, dt, obs, out = fe_run(sp, FE_FAST)
        t = obs.timing
        check("U27 timing fields ordered",
              not timed_out and t["t0"] is not None and t["headers_at"] is not None
              and t["first_event_at"] is not None
              and t["t0"] < t["headers_at"] < t["first_event_at"], t)
        check("U27 fast stream settles",
              obs.saw_done and len(out) == 3, out)

        # U28 (Dot 20:56, short clock): a complete data: line without
        # its terminating blank line is NOT a first event; the deadline
        # fires at ~5 s.
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=5)
        timed_out, dt, obs, out = fe_run(sp, FE_SPLIT)
        check("U28 data line without blank line is a first-event timeout",
              timed_out and 4.5 <= dt <= 6.5
              and obs.timing["headers_at"] is not None
              and obs.timing["first_event_at"] is None,
              (round(dt, 2), obs.timing))

        # U29 (Dot 20:56, short clock): a complete role-only event at
        # 2 s satisfies the first-event budget; the following silence
        # is then judged by the 3 s idle rule, not the 10 s budget.
        sp = ad.StepPlan(fe_key, timeout=3, first_event_timeout=10)
        timed_out, dt, obs, out = fe_run(sp, FE_ROLE_IDLE)
        fe = obs.timing["first_event_at"]
        check("U29 role-only event ends the first-event budget",
              timed_out and 4.5 <= dt <= 6.5 and len(out) == 1
              and fe is not None
              and 1.5 <= fe - obs.timing["t0"] <= 3.0,
              (round(dt, 2), obs.timing, len(out)))

        # U30 (Dot 22:12 item 1, short clock): the server dribbles
        # response-header bytes, 1 byte per 2 s, never completing the
        # headers before the budget. The gateway must abort at ~5 s,
        # not when the server finishes the headers (~60 s).
        sp = ad.StepPlan(fe_key, timeout=15, first_event_timeout=5)
        timed_out, dt, obs, out = fe_run(sp, FE_HDR_DRIBBLE)
        check("U30 header dribble hits the hard deadline",
              timed_out and 4.5 <= dt <= 6.5
              and obs.timing["headers_at"] is None
              and obs.timing["first_event_at"] is None
              and out == [],
              (round(dt, 2), obs.timing, len(out)))
    finally:
        ad.ROOT = orig_root
        fe_server.shutdown()
        fe_server.server_close()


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
    open(KEY_ENC_FILE, "wb").write(os.urandom(32))
    led = Ledger(STATE, key_encryption_file=KEY_ENC_FILE)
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
         "--upstream-key-file", UPSTREAM_KEY_FILE,
         "--key-encryption-file", KEY_ENC_FILE],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        assert wait_healthz(), "gateway did not come up"
        chat = {"model": "step-5", "messages": [{"role": "user", "content": "ping"}]}

        def run(token, model="step-5", mt=MT_NORMAL, timeout=30):
            t0 = time.monotonic()
            st, raw = gw_post("/v1/chat/completions", token,
                              {"model": model, "messages": [{"role": "user", "content": "ping"}],
                               "stream": True, "max_tokens": mt}, timeout=timeout)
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

        # ---- First-event timeout (Dot 2026-12-05, 20:29 + 20:56) ----
        # Real clock: the 45 s first-event budget and the 15 s idle
        # rule at full scale. All F-cases use timeout=120 (delays run
        # to 46 s). timing_json is asserted from the ledger row.
        def timing_of(row):
            raw = row.get("timing_json") if row else None
            try:
                return json.loads(raw) if raw else None
            except ValueError:
                return None

        # F1: headers 20 s, first frame follows -> settles at ~20 s.
        st, raw, dt = run(probe_token, mt=MT_FE_H20, timeout=120)
        r = db_row(probe_mid)
        t = timing_of(r)
        check("F1 header 20s settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0) and 18000 <= (r["ttft_ms"] or 0) <= 22000
              and 18 <= dt <= 25
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        check("F1 timing headers/first_event ~ ttft, budget 45",
              t is not None and t["budget_ms"] == 45000
              and t["probe_ms"] is not None and t["probe_ms"] < 5000
              and t["headers_ms"] is not None and t["first_event_ms"] is not None
              and abs(t["headers_ms"] - r["ttft_ms"]) <= 1000
              and abs(t["first_event_ms"] - r["ttft_ms"]) <= 1000, t)

        # F2: headers 40 s, first frame follows -> settles at ~40 s.
        st, raw, dt = run(probe_token, mt=MT_FE_H40, timeout=120)
        r = db_row(probe_mid)
        t = timing_of(r)
        f2_rid = r["id"]
        check("F2 header 40s settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0) and 38000 <= (r["ttft_ms"] or 0) <= 42000
              and 38 <= dt <= 45
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        check("F2 timing headers/first_event ~ ttft, budget 45",
              t is not None and t["budget_ms"] == 45000
              and t["probe_ms"] is not None and t["probe_ms"] < 5000
              and t["headers_ms"] is not None and t["first_event_ms"] is not None
              and abs(t["headers_ms"] - r["ttft_ms"]) <= 1000
              and abs(t["first_event_ms"] - r["ttft_ms"]) <= 1000, t)

        # F3: headers 46 s -> the gateway's own 502 at ~45 s; the row
        # stays unknown/upstream_timeout with no charge. Snapshot the
        # mock counts first: F9 proves no retry from the delta.
        f3_before = (MOCK.chat_posts, len(MOCK.chat_handler_ids))
        st, raw, dt = run(probe_token, mt=MT_FE_H46, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F3 header 46s times out with gateway 502", st == 502
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("F3 timing headers/first_event None, budget 45",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is None and t["first_event_ms"] is None, t)
        check("F3 zero frames observed", [f["kind"] for f in fr] == ["summary"]
              and summary_row(fr)["usage_total"] == 0, fr)
        f3_after = (MOCK.chat_posts, len(MOCK.chat_handler_ids))

        # F4: first data line 20 s -> settles at ~20 s.
        st, raw, dt = run(probe_token, mt=MT_FE_D20, timeout=120)
        r = db_row(probe_mid)
        t = timing_of(r)
        check("F4 first line 20s settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and 18000 <= (r["ttft_ms"] or 0) <= 22000
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        check("F4 timing first_event ~20s, headers at once",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and t["headers_ms"] < 2000
              and t["first_event_ms"] is not None
              and 18000 <= t["first_event_ms"] <= 22000, t)

        # F5: first data line 46 s -> first-event timeout; the client
        # already has 200, so the stream is cut, no [DONE], no 502.
        st, raw, dt = run(probe_token, mt=MT_FE_D46, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F5 first line 46s times out, 200 + cut stream", st == 200
              and b"[DONE]" not in raw and r["status"] == "unknown"
              and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("F5 timing headers at once, first_event None",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and t["headers_ms"] < 2000
              and t["first_event_ms"] is None, t)
        check("F5 zero frames observed", [f["kind"] for f in fr] == ["summary"], fr)

        # F6: first frame 5 s, then a 20 s stall -> mid-stream idle
        # timeout at ~20 s (first event already satisfied the budget).
        st, raw, dt = run(probe_token, mt=MT_FE_STALL20, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F6 mid-stream 20s stall times out", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is not None and 4000 <= r["ttft_ms"] <= 7000
              and 19 <= dt <= 22
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, round(dt, 2)))
        check("F6 first frame recorded, then cut",
              [f["kind"] for f in fr] == ["summary", "text"]
              and t is not None and t["first_event_ms"] is not None
              and 4000 <= t["first_event_ms"] <= 7000, (fr, t))

        # F7: first frame 5 s, then a 14 s stall -> still within the
        # 15 s idle rule, settles.
        st, raw, dt = run(probe_token, mt=MT_FE_STALL14, timeout=120)
        r = db_row(probe_mid)
        check("F7 mid-stream 14s stall still settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["ttft_ms"] is not None and 4000 <= r["ttft_ms"] <= 7000
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))

        # F8: the gate is off in four dimensions — each first event at
        # 20 s must time out at the plain 15 s socket timeout.
        # (a) another member: no probe, no 45 s budget.
        st, raw, dt = run(other_token, mt=MT_FE_D20, timeout=120)
        r = db_row(other_mid)
        t = timing_of(r)
        check("F8a other member times out at 15s", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 14 <= dt <= 17
              and t is not None and t["budget_ms"] == 15000
              and t["first_event_ms"] is None
              and r["probe_status"] is None and r["probe_delta"] is None,
              (r, round(dt, 2), t))
        # (b) step-3.7-flash: same stream, no 45 s budget, no frames.
        st, raw, dt = run(probe_token, model="step-3.7-flash", mt=MT_FE_D20, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F8b flash times out at 15s", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 14 <= dt <= 17 and fr == []
              and t is not None and t["budget_ms"] == 15000
              and t["first_event_ms"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2), t))
        # (c) non-stream: no SSE event at all, plain 15 s socket timeout.
        t0 = time.monotonic()
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": False, "max_tokens": MT_FE_H20}, timeout=120)
        dt = time.monotonic() - t0
        r = db_row(probe_mid)
        t = timing_of(r)
        check("F8c non-stream times out at 15s", st == 502
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is not None and 14000 <= r["ttft_ms"] <= 17000
              and 14 <= dt <= 17
              and t is not None and t["budget_ms"] == 15000
              and t["headers_ms"] is None and t["first_event_ms"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2), t))
        # (d) Messages: same 20 s first event, plain 15 s socket timeout.
        t0 = time.monotonic()
        st, raw = gw_post("/v1/messages", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": True, "max_tokens": MT_FE_D20}, timeout=120)
        dt = time.monotonic() - t0
        r = db_row(probe_mid)
        check("F8d messages times out at 15s", st == 200 and b"message_stop" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 14 <= dt <= 17
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))

        # F9: no retry — exactly one upstream POST on one handler across F3.
        check("F9 no retry across F3",
              (f3_after[0] - f3_before[0], f3_after[1] - f3_before[1]) == (1, 1),
              (f3_before, f3_after))

        # F10: probe semantics — re-read F2's row (no new request).
        con = db_conn()
        f2 = dict(con.execute("SELECT * FROM requests WHERE id=?", (f2_rid,)).fetchone())
        con.close()
        check("F10 probe brackets F2 exactly",
              f2["probe_status"] == "ok" and f2["probe_delta"] == 900
              and f2["probe_pre_remaining"] is not None
              and f2["probe_post_remaining"] is not None
              and f2["probe_pre_remaining"] - f2["probe_post_remaining"] == 900
              and f2["credits"] in (900.0, 1800.0), f2)

        # F11: regression — zero failures so far, and the adapter's own
        # 18 tests still pass.
        failed_so_far = [n for n, ok, _ in RESULTS if not ok]
        check("F11 no failures so far", not failed_so_far, failed_so_far)
        ad_test = subprocess.run(
            [sys.executable, os.path.join(BASE, "test_stepfun_adapter.py")],
            cwd=BASE, capture_output=True, text=True, timeout=120)
        check("F11 adapter suite 18/18", ad_test.returncode == 0
              and "Ran 18 tests" in ad_test.stderr and "OK" in ad_test.stderr,
              ad_test.stderr.strip().splitlines()[-3:])

        # F12: boundary — 44 s settles, 46 s times out (±1-2 s tolerance).
        st, raw, dt = run(probe_token, mt=MT_FE_H44, timeout=120)
        r = db_row(probe_mid)
        check("F12 44s settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and 42000 <= (r["ttft_ms"] or 0) <= 46000
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        st, raw, dt = run(probe_token, mt=MT_FE_H46, timeout=120)
        r = db_row(probe_mid)
        check("F12 46s times out", st == 502 and r["status"] == "unknown"
              and r["settle_reason"] == "upstream_timeout" and r["ttft_ms"] is None
              and 44 <= dt <= 47 and r["probe_delta"] == 0, (r, round(dt, 2)))

        # (i) Dot 20:29: headers at 44 s, first frame at 46 s -> still
        # a first-event timeout (hard total limit, no 5 s floor).
        st, raw, dt = run(probe_token, mt=MT_FE_H44_D46, timeout=120)
        r = db_row(probe_mid)
        t = timing_of(r)
        check("(i) headers 44s + first frame 46s still times out", st == 200
              and b"[DONE]" not in raw and r["status"] == "unknown"
              and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("(i) timing proves headers arrived at ~44s",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and 42000 <= t["headers_ms"] <= 46000
              and t["first_event_ms"] is None, t)

        # (ii) Dot 20:29: headers at once, partial lines dribbled, never
        # a complete event -> 45 s timeout, 0 frames.
        st, raw, dt = run(probe_token, mt=MT_FE_DRIBBLE, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("(ii) dribble times out at 45s", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("(ii) timing headers at once, first_event None, 0 frames",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and t["headers_ms"] < 2000
              and t["first_event_ms"] is None
              and [f["kind"] for f in fr] == ["summary"], (t, fr))

        # F13 (Dot 20:56): data line at once, blank line at 46 s -> the
        # first event never completes; first-event timeout at 45 s.
        st, raw, dt = run(probe_token, mt=MT_FE_SPLIT46, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F13 split event times out at 45s", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("F13 timing first_event None, 0 frames",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and t["headers_ms"] < 2000
              and t["first_event_ms"] is None
              and [f["kind"] for f in fr] == ["summary"], (t, fr))

        # F14 (Dot 20:56): a complete role-only event at 10 s satisfies
        # the first-event budget; the 20 s silence after it is judged
        # by the 15 s idle rule -> mid-stream timeout at ~25 s.
        st, raw, dt = run(probe_token, mt=MT_FE_ROLE_IDLE, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F14 role-only event then idle times out at ~25s", st == 200
              and b"[DONE]" not in raw and r["status"] == "unknown"
              and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is not None and 9000 <= r["ttft_ms"] <= 12000
              and 24 <= dt <= 27
              and r["probe_status"] == "ok" and r["probe_delta"] == 700, (r, round(dt, 2)))
        check("F14 first_event ~10s, one text frame recorded",
              t is not None and t["budget_ms"] == 45000
              and t["first_event_ms"] is not None
              and 9000 <= t["first_event_ms"] <= 12000
              and [f["kind"] for f in fr] == ["summary", "text"], (t, fr))

        # F15 (Dot 22:12 item 1): the upstream dribbles response-header
        # bytes, 1 byte per 2 s, never completing the headers before the
        # 45 s deadline. The gateway must end the request at ~45 s (its
        # own 502, no frames, no charge), with exactly one upstream POST
        # (no retry). (b) The concurrency slot must be released: me's
        # limit is dropped to 1 for this case, so a leaked slot would
        # 429 the follow-up request; it must settle instead. (c) The
        # mock count delta across the dribble is exactly one POST on one
        # handler. The limit is restored to 8 right after, whatever the
        # outcome (check() never raises, so control flow reaches it).
        def _set_limit(mid, limit):
            con = sqlite3.connect(STATE, timeout=10)
            con.execute("UPDATE members SET concurrency_limit=? WHERE id=?", (limit, mid))
            con.commit()
            con.close()

        _set_limit(probe_mid, 1)
        f15_before = (MOCK.chat_posts, len(MOCK.chat_handler_ids))
        st, raw, dt = run(probe_token, mt=MT_FE_HDR_DRIBBLE, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("F15 header dribble ends at ~45s with gateway 502", st == 502
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("F15 timing headers/first_event None, 0 frames, one upstream POST",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is None and t["first_event_ms"] is None
              and [f["kind"] for f in fr] == ["summary"]
              and (MOCK.chat_posts - f15_before[0],
                   len(MOCK.chat_handler_ids) - f15_before[1]) == (1, 1),
              (t, fr, (MOCK.chat_posts - f15_before[0],
                       len(MOCK.chat_handler_ids) - f15_before[1])))
        # (b) slot release: the follow-up request for the same member
        # must be admitted and settle (limit 1: a leaked slot 429s).
        st, raw, dt = run(probe_token, mt=MT_NORMAL)
        r = db_row(probe_mid)
        check("F15 slot released: follow-up settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        _set_limit(probe_mid, 8)

        # F16 (Dot 22:12 item 2): headers arrive at once, the first
        # complete SSE event 20 s later. headers_ms must be near 0
        # while first_event_ms is near 20000 — the two milestones are
        # genuinely separate (unlike F1/F2, where the header and the
        # first event arrive together and both equal ttft).
        st, raw, dt = run(probe_token, mt=MT_FE_D20, timeout=120)
        r = db_row(probe_mid)
        t = timing_of(r)
        check("F16 headers at once, first event 20s settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0)
              and 18000 <= (r["ttft_ms"] or 0) <= 22000
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        check("F16 timing headers ~0, first_event ~20000, separated",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and t["headers_ms"] < 1000
              and t["first_event_ms"] is not None
              and 19000 <= t["first_event_ms"] <= 21000
              and t["first_event_ms"] - t["headers_ms"] >= 18000, t)

        # FP1 (owner 2026-12-05 23:59: gate extended to preview):
        # preview streaming, first data line 20 s -> settles at ~20 s
        # (before the gate change this timed out at 15 s).
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_PV_D20, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("FP1 preview first line 20s settles", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled" and r["settle_reason"] == "stream_done_usage"
              and r["credits"] in (900.0, 1800.0)
              and 18000 <= (r["ttft_ms"] or 0) <= 22000
              and r["probe_status"] == "ok" and r["probe_delta"] == 900, (r, round(dt, 2)))
        check("FP1 preview timing budget 45, first_event ~20s, frames carry preview",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is not None and t["headers_ms"] < 2000
              and t["first_event_ms"] is not None
              and 18000 <= t["first_event_ms"] <= 22000
              and [f["kind"] for f in fr] == ["summary", "text", "text", "usage", "done"]
              and any(f.get("model") == "step-5-preview" for f in fr if f["kind"] != "summary")
              and all(f.get("model") in (None, "step-5-preview") for f in fr), (t, fr))

        # FP2 (owner 2026-12-05 23:59): preview streaming, upstream
        # dribbles response-header bytes — the gateway must end at
        # ~45 s (F15-style), its own 502, no frames, no charge, and
        # exactly one upstream POST (no retry).
        fp2_before = (MOCK.chat_posts, len(MOCK.chat_handler_ids))
        st, raw, dt = run(probe_token, model="step-5-preview", mt=MT_FE_HDR_DRIBBLE, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("FP2 preview header dribble ends at ~45s with gateway 502", st == 502
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 44 <= dt <= 47
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2)))
        check("FP2 preview timing headers/first_event None, 0 frames, one upstream POST",
              t is not None and t["budget_ms"] == 45000
              and t["headers_ms"] is None and t["first_event_ms"] is None
              and [f["kind"] for f in fr] == ["summary"]
              and (MOCK.chat_posts - fp2_before[0],
                   len(MOCK.chat_handler_ids) - fp2_before[1]) == (1, 1),
              (t, fr, (MOCK.chat_posts - fp2_before[0],
                       len(MOCK.chat_handler_ids) - fp2_before[1])))

        # FP3 (owner 2026-12-05 23:59): preview non-streaming keeps
        # the plain 15 s socket timeout (no 45 s budget off the gate).
        t0 = time.monotonic()
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5-preview", "messages": [{"role": "user", "content": "ping"}],
                           "stream": False, "max_tokens": MT_FE_H20}, timeout=120)
        dt = time.monotonic() - t0
        r = db_row(probe_mid)
        t = timing_of(r)
        check("FP3 preview non-stream times out at 15s", st == 502
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is not None and 14000 <= r["ttft_ms"] <= 17000
              and 14 <= dt <= 17
              and t is not None and t["budget_ms"] == 15000
              and t["headers_ms"] is None and t["first_event_ms"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2), t))

        # FP4 (owner 2026-12-05 23:59): another member's preview
        # streaming keeps the plain 15 s socket timeout.
        st, raw, dt = run(other_token, model="step-5-preview", mt=MT_FE_D20, timeout=120)
        r = db_row(other_mid)
        t = timing_of(r)
        check("FP4 preview other member times out at 15s", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 14 <= dt <= 17
              and t is not None and t["budget_ms"] == 15000
              and t["first_event_ms"] is None
              and r["probe_status"] is None and r["probe_delta"] is None,
              (r, round(dt, 2), t))

        # FP5 (owner 2026-12-05 23:59): step-3.7-flash keeps the plain
        # 15 s socket timeout — the gate change did not widen it.
        st, raw, dt = run(probe_token, model="step-3.7-flash", mt=MT_FE_D20, timeout=120)
        r = db_row(probe_mid)
        fr = db_frames(r["id"])
        t = timing_of(r)
        check("FP5 flash times out at 15s", st == 200 and b"[DONE]" not in raw
              and r["status"] == "unknown" and r["settle_reason"] == "upstream_timeout"
              and r["ttft_ms"] is None and 14 <= dt <= 17 and fr == []
              and t is not None and t["budget_ms"] == 15000
              and t["first_event_ms"] is None
              and r["probe_status"] == "ok" and r["probe_delta"] == 0, (r, round(dt, 2), t))

        # --- IO timing (owner 2026-12-06 03:40) ---
        # inbound = gateway receipt -> upstream send (body, auth,
        # budget, probe); outbound = first upstream byte (stream)
        # or full response (non-stream) -> downstream write done.
        # A milestone never reached stays NULL, never invented.
        # The io UPDATE lands in the request handler's finally,
        # after the downstream write, so a test that reads the row
        # the moment the response arrives can race it: wait until
        # inbound_ms is stored (the finally ran) before asserting.
        def wait_io_row(member_id, timeout=5):
            for _ in range(int(timeout * 10)):
                row = db_row(member_id)
                if row and row.get("inbound_ms") is not None:
                    return row
                time.sleep(0.1)
            return db_row(member_id)

        # IO1: streaming success, probe member -> both set, sane bounds.
        st, raw, dt = run(probe_token, mt=MT_NORMAL)
        r = wait_io_row(probe_mid)
        t = timing_of(r)
        check("IO1 stream success io set", st == 200 and b"[DONE]" in raw
              and r["status"] == "settled"
              and r["inbound_ms"] is not None and 0 <= r["inbound_ms"] <= r["latency_ms"] + 100
              and r["outbound_ms"] is not None and 0 <= r["outbound_ms"] <= r["latency_ms"] + 100
              and t is not None and t["probe_ms"] is not None
              and r["inbound_ms"] >= t["probe_ms"], (r, t))
        # IO2: non-streaming success, probe member -> both set, outbound small.
        t0 = time.monotonic()
        st, raw = gw_post("/v1/chat/completions", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": False, "max_tokens": MT_NORMAL}, timeout=30)
        dt = time.monotonic() - t0
        r = wait_io_row(probe_mid)
        check("IO2 non-stream success io set", st == 200 and r["status"] == "settled"
              and r["settle_reason"] == "complete_usage"
              and r["inbound_ms"] is not None and 0 <= r["inbound_ms"] <= r["latency_ms"] + 100
              and r["outbound_ms"] is not None and 0 <= r["outbound_ms"] <= r["latency_ms"] + 100
              and r["outbound_ms"] < 1000, (r, round(dt, 3)))
        # IO3: no frames -> inbound set, outbound NULL.
        st, raw, dt = run(probe_token, mt=MT_NO_FRAMES)
        r = wait_io_row(probe_mid)
        check("IO3 no frames inbound set outbound NULL", r["status"] == "unknown"
              and r["settle_reason"] == "no_frames_no_usage"
              and r["inbound_ms"] is not None and r["inbound_ms"] >= 0
              and r["outbound_ms"] is None, r)
        # IO4: cut stream (EOF, no DONE) -> inbound set, outbound set
        # (every received frame was written; the loop exited normally).
        st, raw, dt = run(probe_token, mt=MT_CUT)
        r = wait_io_row(probe_mid)
        check("IO4 cut stream io set", r["status"] == "unknown"
              and r["settle_reason"] == "stream_cut_no_usage"
              and r["inbound_ms"] is not None and r["inbound_ms"] >= 0
              and r["outbound_ms"] is not None and r["outbound_ms"] >= 0, r)
        # IO5: client disconnect mid-stream -> inbound set, outbound NULL.
        st, buf = gw_stream_disconnect(probe_token, mt=MT_SLOW_CUT)
        r, fr = wait_observed_row(probe_mid)
        r = wait_io_row(probe_mid)
        check("IO5 disconnect inbound set outbound NULL", r["status"] == "unknown"
              and r["settle_reason"] == "client_disconnect"
              and r["inbound_ms"] is not None and r["inbound_ms"] >= 0
              and r["outbound_ms"] is None, r)
        # IO6: upstream timeout (flash, first line 20 s, plain 15 s
        # socket timeout) -> inbound set, outbound NULL.
        st, raw, dt = run(probe_token, model="step-3.7-flash", mt=MT_FE_D20, timeout=120)
        r = wait_io_row(probe_mid)
        check("IO6 timeout inbound set outbound NULL", r["status"] == "unknown"
              and r["settle_reason"] == "upstream_timeout"
              and r["inbound_ms"] is not None and r["inbound_ms"] >= 0
              and r["outbound_ms"] is None and 14 <= dt <= 17, (r, round(dt, 2)))
        # IO7: Messages streaming success -> both set. The mock stream
        # carries no cache counts, so the row stays unknown with
        # cache_creation_unpriced (Dot's rule) — the io values are
        # what this check is about, not the settlement status.
        st, raw = gw_post("/v1/messages", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": True, "max_tokens": MT_NORMAL}, timeout=30)
        r = wait_io_row(probe_mid)
        check("IO7 messages stream io set", st == 200 and b"message_stop" in raw
              and r["settle_reason"] == "cache_creation_unpriced"
              and r["inbound_ms"] is not None and 0 <= r["inbound_ms"] <= r["latency_ms"] + 100
              and r["outbound_ms"] is not None and 0 <= r["outbound_ms"] <= r["latency_ms"] + 100,
              (r, raw[:120]))
        # IO8: Messages non-streaming success -> both set.
        st, raw = gw_post("/v1/messages", probe_token,
                          {"model": "step-5", "messages": [{"role": "user", "content": "ping"}],
                           "stream": False, "max_tokens": MT_NORMAL}, timeout=30)
        r = wait_io_row(probe_mid)
        check("IO8 messages non-stream io set", st == 200
              and r["status"] == "settled"
              and r["inbound_ms"] is not None and 0 <= r["inbound_ms"] <= r["latency_ms"] + 100
              and r["outbound_ms"] is not None and 0 <= r["outbound_ms"] <= r["latency_ms"] + 100
              and r["outbound_ms"] < 1000, (r, raw[:120]))
        # IO9: panel log pages carry the two columns + the footnote
        # definition, in both admin and member views; sorting links
        # for inbound/outbound return 200.
        import base64 as _b64

        def gw_get(path, auth):
            req = urllib.request.Request(
                f"http://127.0.0.1:{GW_PORT}{path}",
                headers={"Authorization": "Basic " + _b64.b64encode(auth.encode()).decode()},
                method="GET")
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    return resp.status, resp.read().decode("utf-8", "replace")
            except urllib.error.HTTPError as exc:
                return exc.code, exc.read().decode("utf-8", "replace")

        admin_auth = "admin:test-admin-password-1234567890"
        st, page = gw_get("/admin?view=logs", admin_auth)
        check("IO9a admin logs has io columns", st == 200
              and "入站用时" in page and "出站用时" in page
              and "sort=inbound" in page and "sort=outbound" in page
              and "入站用时为网关收到请求到发出上游请求的时间" in page, st)
        # IO9f: refresh button sits with the filter actions (right
        # after 重置), not in the explanatory footnote (owner
        # 2026-12-06 04:37).
        btn_html = '<button type="button" class="ks-button" id="ks-logs-refresh-now">立即刷新</button>'
        form_start = page.find('<form class="ks-log-filter"')
        form_end = page.find('</form>', form_start)
        note_start = page.find('缓存命中已计入输入 tokens')
        check("IO9f admin refresh button with filter actions", st == 200
              and btn_html in page
              and form_start != -1 and form_start < page.find(btn_html) < form_end
              and '重置</a>' + btn_html in page
              and btn_html not in page[note_start:], (form_start, form_end, note_start))
        st, page = gw_get("/admin?view=logs&sort=inbound&dir=desc", admin_auth)
        check("IO9b admin logs sort=inbound 200", st == 200 and "入站用时" in page, st)
        st, page = gw_get("/admin?view=logs&sort=outbound&dir=asc", admin_auth)
        check("IO9c admin logs sort=outbound 200", st == 200 and "出站用时" in page, st)
        io_mid, io_token = led.create("io-member", 10_000_000,
                                      login="io-member", password="io-pass-12345678")
        st, raw, dt = run(io_token, mt=MT_NORMAL)
        r = wait_io_row(io_mid)
        check("IO9d member row io set", r["status"] == "settled"
              and r["inbound_ms"] is not None and r["outbound_ms"] is not None, r)
        st, page = gw_get("/admin?view=logs", "io-member:io-pass-12345678")
        check("IO9e member logs has io columns", st == 200
              and "入站用时" in page and "出站用时" in page
              and "入站用时为网关收到请求到发出上游请求的时间" in page, st)
        form_start = page.find('<form class="ks-log-filter"')
        form_end = page.find('</form>', form_start)
        note_start = page.find('缓存命中已计入输入 tokens')
        check("IO9g member refresh button with filter actions", st == 200
              and btn_html in page
              and form_start != -1 and form_start < page.find(btn_html) < form_end
              and '重置</a>' + btn_html in page
              and btn_html not in page[note_start:], (form_start, form_end, note_start))
        # IO10: ledger sorting by inbound/outbound orders rows.
        hist = led.request_history(sort="inbound", direction="desc")
        vals = [row["inbound_ms"] for row in hist["rows"]]
        nonnull = [v for v in vals if v is not None]
        check("IO10a sort inbound desc", nonnull == sorted(nonnull, reverse=True)
              and all(v is None for v in vals[len(nonnull):]), vals)
        hist = led.request_history(sort="outbound", direction="asc")
        vals = [row["outbound_ms"] for row in hist["rows"]]
        nonnull = [v for v in vals if v is not None]
        check("IO10b sort outbound asc", nonnull == sorted(nonnull)
              and all(v is None for v in vals[len(nonnull):]), vals)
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
