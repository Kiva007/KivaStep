#!/usr/bin/env python3
"""Mock upstream for the Key-level-limit isolation run (2026-12-06).

Based on the merge-verification bigmock (chat completions only), plus a
native /v1/messages endpoint (non-stream + SSE) so both gateway routes
can be exercised against the same mock. Counts chat and messages
separately: GET /_count -> {"chat_completions": n, "messages": m};
GET /_last / /_last_messages return the last raw request bodies.
Never sends outbound requests; never touches production.
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODELS = ("step-mock", "step-mock-cut", "step-mock-slow", "step-mock-error",
          "step-mock-overrun", "step-5", "step-5-preview", "step-3.7-flash",
          "step-3.5-flash", "step-3.5-flash-2603")
MESSAGES_MODELS = ("step-5", "step-3.7-flash")
MAX_BODY = 17 * 1024 * 1024
STOP = "[DONE]"
MOCK_EPOCH = 1796256000000
_lock = threading.Lock()
_count = 0
_msg_count = 0
_last = b""
_last_msg = b""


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


def messages_input_tokens(request):
    total = 10
    for m in request.get("messages", []):
        c = m.get("content")
        if isinstance(c, str):
            total += len(c)
        elif isinstance(c, list):
            for p in c:
                if isinstance(p, dict) and isinstance(p.get("text"), str):
                    total += len(p["text"])
    return total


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
                self.send_json(200, {"chat_completions": _count, "messages": _msg_count})
        elif self.path == "/_last":
            with _lock:
                raw = _last
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        elif self.path == "/_last_messages":
            with _lock:
                raw = _last_msg
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        else:
            self.send_json(404, {"error": {"message": "not found"}}, not_charged=True)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= MAX_BODY:
            raise ValueError
        raw = self.rfile.read(length)
        return raw, json.loads(raw)

    def do_POST(self):
        global _count, _msg_count, _last, _last_msg
        if self.path == "/v1/messages":
            try:
                raw, req = self._read_json()
                model = req["model"]
                if model not in MESSAGES_MODELS:
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                self.send_json(400, {"error": {"message": "invalid mock request"}}, not_charged=True)
                return
            with _lock:
                _msg_count += 1
                _last_msg = raw
            self._messages(req)
            return
        if self.path != "/v1/chat/completions":
            self.send_json(404, {"error": {"message": "not found"}}, not_charged=True)
            return
        try:
            raw, req = self._read_json()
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

    def _messages(self, req):
        """Native Anthropic-style Messages. Usage always carries explicit
        cache_read_input_tokens=0 and cache_creation_input_tokens=0 so
        the gateway can price the call with the existing 3-tier table."""
        model = req["model"]
        limit = req.get("max_tokens") if type(req.get("max_tokens")) is int else 64
        output = min(limit, 8)
        usage = {"input_tokens": messages_input_tokens(req), "output_tokens": output,
                 "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}
        message = {"type": "message", "id": "msg_mock_1", "role": "assistant",
                   "model": model, "stop_reason": "end_turn",
                   "content": [{"type": "text", "text": "KivaStep mock OK"}],
                   "usage": usage}
        if not req.get("stream"):
            self.send_json(200, message)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

        def frame(kind, payload):
            self.wfile.write(b"event: " + kind.encode() + b"\n")
            self.wfile.write(b"data: " + encode(payload) + b"\n\n")
            self.wfile.flush()

        try:
            start_usage = {"input_tokens": usage["input_tokens"], "output_tokens": 0,
                           "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}
            frame("message_start", {"type": "message_start",
                                    "message": {**message, "usage": start_usage,
                                                "content": [], "stop_reason": None}})
            time.sleep(0.1)
            frame("content_block_start", {"type": "content_block_start", "index": 0,
                                          "content_block": {"type": "text", "text": ""}})
            time.sleep(0.1)
            frame("content_block_delta", {"type": "content_block_delta", "index": 0,
                                          "delta": {"type": "text_delta", "text": "KivaStep mock OK"}})
            time.sleep(0.1)
            frame("content_block_stop", {"type": "content_block_stop", "index": 0})
            time.sleep(0.1)
            frame("message_delta", {"type": "message_delta",
                                    "delta": {"stop_reason": "end_turn"},
                                    "usage": {"output_tokens": output}})
            time.sleep(0.1)
            frame("message_stop", {"type": "message_stop"})
        except (BrokenPipeError, ConnectionResetError):
            pass


if __name__ == "__main__":
    import sys
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 18780
    with ThreadingHTTPServer(("127.0.0.1", port), Mock) as server:
        print(f"keylimit-mock http://127.0.0.1:{port}", flush=True)
        server.serve_forever()
