"""Deterministic OpenAI + Step Plan simulator. Never sends outbound requests."""
import argparse
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MODELS = ("step-mock", "step-mock-cut", "step-mock-slow", "step-mock-error")
MAX_BODY = 65536
STOP = "[DONE]"
MOCK_EPOCH = 1796256000000


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def mock_input_tokens(request):
    # A documented synthetic accounting unit, not a StepFun tokenizer.
    return 4 + len(encode(request.get("messages", []))) + len(encode(request.get("tools", [])))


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
                "schema_version": 1, "mock": True, "observed_at_ms": int(time.time() * 1000),
                "scope": "mock_account",
                "plan": {"name": "Token-Pro 模拟", "subscription": {"expires_at_ms": MOCK_EPOCH + 31*86400000}},
                "credit_buckets": [
                    {"name": "月度模拟桶", "limit": 8_000_000_000, "used": 812_345,
                     "remaining": 7_999_187_655, "reset_at_ms": None},
                    {"name": "额外模拟桶", "limit": 1_000, "used": 125,
                     "remaining": 875, "reset_at_ms": None}],
                "windows": [], "quota": {"allowed": True}})
        else:
            self.send_json(404, {"error": {"message": "not found"}}, not_charged=True)

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.send_json(404, {"error": {"message": "not found"}}, not_charged=True)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY:
                raise ValueError
            req = json.loads(self.rfile.read(length))
            model = req["model"]
            if model not in MODELS:
                raise ValueError
        except (ValueError, KeyError, TypeError):
            self.send_json(400, {"error": {"message": "invalid mock request"}}, not_charged=True)
            return
        if model == "step-mock-error":
            self.send_json(429, {"error": {"message": "mock overloaded", "code": "mock_overloaded"}},
                           not_charged=True)
            return
        call = (bool(req.get("tools")) and req.get("tool_choice") != "none"
                and req["messages"][-1].get("role") != "tool")
        output = min(req.get("max_completion_tokens", req.get("max_tokens", 64)), 20 if call else 8)
        usage = {"prompt_tokens": mock_input_tokens(req), "completion_tokens": output,
                 "total_tokens": mock_input_tokens(req) + output}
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
            if model == "step-mock-cut":
                event({"content": "truncated"})
                return
            if model == "step-mock-slow":
                time.sleep(3)
            event({"tool_calls": [{"index": 0, **tool}]} if call else {"content": "KivaStep mock OK"})
            event({}, finish=reason)
            if req.get("stream_options", {}).get("include_usage"):
                event(reported_usage=usage)
            event(done=True)
        except (BrokenPipeError, ConnectionResetError):
            pass


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8766)
    p.add_argument("--ready-file", type=Path)
    a = p.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", a.port), Mock) as server:
        port = server.server_port
        print(f"mock http://127.0.0.1:{port}", flush=True)
        if a.ready_file:
            a.ready_file.write_text(str(port), encoding="ascii")
        server.serve_forever()


if __name__ == "__main__":
    main()
