"""Offline HTTP regression for terminal cumulative usage on Messages."""
import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

import gateway
import stepfun_adapter


def frame(kind, **fields):
    data = json.dumps({"type": kind, **fields}, separators=(",", ":"))
    return f"event: {kind}\ndata: {data}\n\n".encode()


class MessagesTerminalUsageTests(unittest.TestCase):
    def run_case(self, *, with_stop, nonterminal_growth=False):
        frames = frame("message_start", message={
            "type": "message", "id": "msg_cumulative_fixture",
            "role": "assistant", "model": "step-5", "content": [],
            "stop_reason": None, "usage": {
                "input_tokens": 12, "output_tokens": 0,
                "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0,
            },
        })
        if nonterminal_growth:
            frames += frame("message_delta", delta={"stop_reason": None},
                            usage={"input_tokens": 20, "output_tokens": 1})
        frames += frame("message_delta", delta={"stop_reason": "end_turn"},
                        usage={"input_tokens": 20, "output_tokens": 2})
        if with_stop:
            frames += frame("message_stop")

        calls = []
        connect = socket.socket.connect

        def loopback_only(sock, address):
            if not isinstance(address, tuple) or address[0] != "127.0.0.1":
                raise AssertionError("non-loopback connection in an offline test")
            return connect(sock, address)

        class MockUpstream(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                calls.append((self.path, body))
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(frames)))
                self.end_headers()
                self.wfile.write(frames)

        request = {
            "model": "step-5", "stream": True, "max_tokens": 32,
            "messages": [{"role": "user", "content": "fixture"}],
        }
        with tempfile.TemporaryDirectory() as tmp:
            mock_key = Path(tmp) / "upstream.key"
            mock_key.write_text("fixture-placeholder-only-not-a-real-key")
            encryption_key = Path(tmp) / "encryption.key"
            encryption_key.write_bytes(b"\x01" * 32)
            with ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream) as upstream:
                with (
                    patch.object(socket.socket, "connect", loopback_only),
                    patch.object(stepfun_adapter, "ROOT",
                                 f"http://127.0.0.1:{upstream.server_port}/step_plan/v1/"),
                    patch.object(gateway, "_probe_active", return_value=False),
                    gateway.App(0, str(Path(tmp) / "ledger.sqlite"), "fixture-admin",
                                mock_key, key_encryption_file=encryption_key) as app,
                ):
                    member, key = app.ledger.create("fixture", 100_000)
                    threads = []
                    conn = http.client.HTTPConnection("127.0.0.1", app.server_port,
                                                      timeout=3)
                    try:
                        for server in (upstream, app):
                            thread = threading.Thread(
                                target=server.serve_forever,
                                kwargs={"poll_interval": 0.01}, daemon=True,
                            )
                            thread.start()
                            threads.append((server, thread))
                        conn.request("POST", "/v1/messages", json.dumps(request), {
                            "Content-Type": "application/json", "x-api-key": key,
                        })
                        response = conn.getresponse()
                        self.assertEqual(response.status, 200)
                        self.assertEqual(response.read(), frames)
                        result = app.ledger.summary(member)
                    finally:
                        conn.close()
                        for server, thread in reversed(threads):
                            server.shutdown()
                            thread.join(3)
        self.assertEqual(calls, [("/step_plan/v1/messages", request)])
        self.assertEqual(len(result["recent"]), 1)
        self.assertEqual(len(result["members"]), 1)
        return result["recent"][0], result["members"][0]

    def test_stop_settles_terminal_total_once(self):
        row, member = self.run_case(with_stop=True)
        self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                         ("settled", "message_stop_usage", 180))
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"],
                          row["cached_input_tokens"]), (20, 2, 0))
        self.assertEqual((member["settled_count"], member["consumed"],
                          member["held_unknown"], member["inflight"]), (1, 180, 0, 0))

    def test_eof_after_terminal_delta_does_not_settle(self):
        row, member = self.run_case(with_stop=False)
        self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                         ("unknown", "stream_cut_no_usage", None))
        self.assertGreater(row["reserved"], 0)
        self.assertEqual((member["settled_count"], member["consumed"],
                          member["held_unknown"], member["inflight"]),
                         (0, 0, row["reserved"], 0))


    def test_nonterminal_growth_stays_invalid_even_with_stop(self):
        row, member = self.run_case(with_stop=True, nonterminal_growth=True)
        self.assertEqual((row["status"], row["settle_reason"], row["consumed"]),
                         ("unknown", "message_invalid", None))
        diag = json.loads(row["timing_json"])["msg_diag"]
        self.assertEqual((diag["reason"], diag["field"], diag["parser_saw_stop"]),
                         ("fixed_counter_changed", "input_tokens", True))
        self.assertGreater(row["reserved"], 0)
        self.assertEqual((member["settled_count"], member["consumed"],
                          member["held_unknown"], member["inflight"]),
                         (0, 0, row["reserved"], 0))


if __name__ == "__main__":
    unittest.main()
