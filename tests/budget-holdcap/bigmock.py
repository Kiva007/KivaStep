#!/usr/bin/env python3
"""Big mock for merge verification: B1 mock behaviour plus
- 17 MiB body acceptance (gateway 16 MiB tiers),
- step-mock-overrun: returns completion far above the reservation,
- media-capable real model ids (step-5/5-preview/3.7-flash) for image tests,
- usage always carries prompt_tokens_details.cached_tokens=0 (like real),
- SSE frames spaced 0.3s apart (for the [DONE]-then-disconnect test),
- GET /_count and GET /_last (last raw request body, for image echo checks).
Never sends outbound requests.
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODELS = ("step-mock", "step-mock-cut", "step-mock-slow", "step-mock-error",
          "step-mock-overrun", "step-5", "step-5-preview", "step-3.7-flash")
MAX_BODY = 17 * 1024 * 1024
STOP = "[DONE]"
MOCK_EPOCH = 1796256000000
_lock = threading.Lock()
_count = 0
_last = b""


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def mock_input_tokens(request):
    return 4 + len(encode(request.get("messages", []))) + len(encode(request.get("tools", [])))


def overrun_value(request):
    for m in request.get("messages", []):
        c = m.get("content")
        if isinstance(c, str) and "OVERRUN:" in c:
            try:
                return int(c.split("OVERRUN:")[1].split()[0])
            except (ValueError, IndexError):
                pass
    return 5000


class Mock(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_json(self, status, value, *, not_charged=False):
        raw = encode(value)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        if not_charged:
            self.send_header("X-Mock-Charged", "false")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/v1/models":
            self.send_json(200, {"object": "list", "data": [
                {"id": item, "object": "model", "owned_by": "mock"} for item in MODELS]})
        elif self.path == "/step_plan/v1/usage":
            self.send_json(200, {
                "schema_version": 1, "mock": True,
                "observed_at_ms": int(time.time() * 1000),
                "scope": "mock_account",
                "plan": {"name": "Token-Pro 模拟", "subscription": {"expires_at_ms": MOCK_EPOCH + 31 * 86400000}},
                "credit_buckets": [
                    {"name": "月度模拟桶", "limit": 8_000_000_000, "used": 812_345,
                     "remaining": 7_999_187_655, "reset_at_ms": None}],
                "windows": [], "quota": {"allowed": True}})
        elif self.path == "/_count":
            with _lock:
                self.send_json(200, {"chat_completions": _count})
        elif self.path == "/_last":
            with _lock:
                raw = _last
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        else:
            self.send_json(404, {"error": {"message": "not found"}}, not_charged=True)

    def do_POST(self):
        global _count, _last
        if self.path != "/v1/chat/completions":
            self.send_json(404, {"error": {"message": "not found"}}, not_charged=True)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY:
                raise ValueError
            raw = self.rfile.read(length)
            req = json.loads(raw)
            model = req["model"]
            if model not in MODELS:
                raise ValueError
        except (ValueError, KeyError, TypeError):
            self.send_json(400, {"error": {"message": "invalid mock request"}}, not_charged=True)
            return
        with _lock:
            _count += 1
            _last = raw
        if model == "step-mock-error":
            self.send_json(429, {"error": {"message": "mock overloaded", "code": "mock_overloaded"}},
                           not_charged=True)
            return
        call = (bool(req.get("tools")) and req.get("tool_choice") != "none"
                and req["messages"][-1].get("role") != "tool")
        if model == "step-mock-overrun":
            output = overrun_value(req)
        else:
            output = min(req.get("max_completion_tokens", req.get("max_tokens", 64)), 20 if call else 8)
        usage = {"prompt_tokens": mock_input_tokens(req), "completion_tokens": output,
                 "total_tokens": mock_input_tokens(req) + output,
                 "prompt_tokens_details": {"cached_tokens": 0}}
        tool = {"id": "call_mock_1", "type": "function", "function": {
            "name": req["tools"][0]["function"]["name"], "arguments": "{}"}} if call else None
        message = {"role": "assistant", "content": None, "tool_calls": [tool]} if call else {
            "role": "assistant", "content": "KivaStep mock OK"}
        reason = "tool_calls" if call else "stop"
        base = {"id": "chatcmpl_mock", "created": MOCK_EPOCH // 1000, "model": model}
        if not req.get("stream"):
            if model == "step-mock-slow":
                time.sleep(3)
            self.send_json(200, {**base, "object": "chat.completion",
                "choices": [{"index": 0, "message": message, "finish_reason": reason}], "usage": usage})
            return
        base["object"] = "chat.completion.chunk"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

        def event(delta=None, finish=None, reported_usage=None, done=False):
            if done:
                raw = STOP.encode()
            elif reported_usage is not None:
                raw = encode({**base, "choices": [], "usage": reported_usage})
            else:
                raw = encode({**base, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
            self.wfile.write(b"data: " + raw + b"\n\n")
            self.wfile.flush()

        try:
            event({"role": "assistant"})
            time.sleep(0.3)
            if model == "step-mock-cut":
                event({"content": "truncated"})
                return
            if model == "step-mock-slow":
                time.sleep(3)
            event({"tool_calls": [{"index": 0, **tool}]} if call else {"content": "KivaStep mock OK"})
            time.sleep(0.3)
            event({}, finish=reason)
            time.sleep(0.3)
            if req.get("stream_options", {}).get("include_usage"):
                event(reported_usage=usage)
                time.sleep(0.3)
            event(done=True)
        except (BrokenPipeError, ConnectionResetError):
            pass


if __name__ == "__main__":
    import sys
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8771
    with ThreadingHTTPServer(("127.0.0.1", port), Mock) as server:
        print(f"bigmock http://127.0.0.1:{port}", flush=True)
        server.serve_forever()
