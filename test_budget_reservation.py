"""Offline admission and settlement checks; all HTTP stays on loopback."""
import base64
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import gateway
import stepfun_adapter


def payload(**overrides):
    return dict({"model": "step-3.5-flash",
                 "messages": [{"role": "user", "content": "ping"}]}, **overrides)


def tool(text):
    return {"type": "function", "function": {"name": "search",
            "description": text, "parameters": {"type": "object"}}}


class BudgetTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.arrivals = []
        self.prompts = 13
        self.cached = 0
        parent = self

        class Upstream(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                parent.arrivals.append(req)
                usage = {"prompt_tokens": parent.prompts, "completion_tokens": 16,
                         "total_tokens": parent.prompts + 16}
                if parent.cached is not None:
                    usage["prompt_tokens_details"] = {"cached_tokens": parent.cached}
                event = {"id": "chatcmpl-test", "model": req["model"], "usage": usage}
                out = json.dumps(event).encode()
                if req.get("stream"):
                    out = b"data: " + out + b"\n\ndata: [DONE]\n\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream" if req.get("stream")
                                 else "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.listen(upstream)
        self.enterContext(patch.object(stepfun_adapter, "ROOT",
                          f"http://127.0.0.1:{upstream.server_port}/"))
        # Admin rendering does not use the chat adapter's ROOT for quota.
        # Stub it explicitly so this suite never attempts external access.
        self.enterContext(patch.object(gateway, "test_upstream", return_value=None))
        key = Path(tmp.name) / "fake.key"
        key.write_text("offline-fixture-only-no-real-credentials")
        self.app = gateway.App(0, str(Path(tmp.name) / "ledger.sqlite"),
                               "placeholder-admin-password", key)
        self.listen(self.app)

    def listen(self, server):
        worker = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.01}, daemon=True)
        worker.start()
        self.addCleanup(worker.join, 3)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

    def http(self, method, path, auth, request=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.app.server_port, timeout=4)
        try:
            conn.request(method, path, None if request is None else json.dumps(request),
                         {"Authorization": auth, "Content-Type": "application/json"})
            res = conn.getresponse()
            return res.status, res.read()
        finally:
            conn.close()

    def post(self, key, request):
        status, body = self.http("POST", "/v1/chat/completions", "Bearer " + key, request)
        return status, json.loads(body)

    def panel(self, login, password):
        auth = "Basic " + base64.b64encode(f"{login}:{password}".encode()).decode()
        status, body = self.http("GET", "/admin", auth)
        self.assertEqual(status, 200)
        return body.decode()

    def estimate(self, request):
        return gateway.validated(json.dumps(request).encode())[1]

    def test_default_on_wire_matches_reservation(self):
        member, key = self.app.ledger.create("default", 100_000)
        self.assertEqual(self.post(key, payload())[0], 200)
        self.assertEqual(self.arrivals[0]["max_tokens"], gateway.DEFAULT_OUTPUT)
        self.assertGreater(gateway.DEFAULT_OUTPUT, 64)
        self.assertEqual(self.app.ledger.summary(member)["recent"][0]["reserved"],
                         self.estimate(payload()))

    def test_output_alias_normalized_on_wire(self):
        _, key = self.app.ledger.create("alias", 100_000)
        self.assertEqual(self.post(key, payload(max_completion_tokens=128))[0], 200)
        self.assertEqual(self.arrivals[0]["max_tokens"], 128)
        self.assertNotIn("max_completion_tokens", self.arrivals[0])
        self.assertEqual(self.post(key, payload(max_tokens=32, max_completion_tokens=32))[0], 400)
        self.assertEqual(len(self.arrivals), 1)

    def test_tools_and_schema_affect_admission(self):
        bare = payload(max_tokens=32)
        tools = dict(bare, tools=[tool("工具说明" * 300)])
        schema = dict(bare, response_format={"type": "json_schema",
                      "json_schema": {"schema": {"description": "schema " * 200}}})
        self.assertGreater(self.estimate(tools), self.estimate(bare))
        self.assertGreater(self.estimate(schema), self.estimate(bare))
        member, key = self.app.ledger.create("tools", self.estimate(bare))
        status, body = self.post(key, tools)
        self.assertEqual((status, body["error"]["code"]), (429, "member_budget_exhausted"))
        self.assertEqual(self.arrivals, [])
        self.assertEqual(self.app.ledger.summary(member)["recent"], [])

    def test_media_budget_not_based_on_url_or_base64_bytes(self):
        def media(kind, url):
            return payload(model="step-5", max_tokens=32, messages=[{"role": "user", "content":
                           [{"type": kind, kind: {"url": url}}]}])

        image = media("image_url", "https://example.invalid/frame.png")
        inline = media("image_url", "data:image/png;base64," + "AAAA" * 1024)
        video = media("video_url", "https://example.invalid/video.mp4")
        self.assertEqual(self.estimate(image), self.estimate(inline))
        self.assertEqual(self.estimate(image), self.estimate(video))
        self.assertEqual(self.estimate(image), (1_048_576 * 7 + 32 * 20) * 2)
        _, key = self.app.ledger.create("media", 60_000_000)
        for request in (image, inline, video):
            self.assertEqual(self.post(key, request)[0], 200)
            self.assertEqual(self.arrivals[-1]["messages"], request["messages"])
        self.assertEqual(self.post(key, dict(image, model="step-3.5-flash"))[0], 400)
        self.assertEqual(len(self.arrivals), 3)

    def test_overrun_is_recorded_and_blocks_next_request(self):
        member, key = self.app.ledger.create("overrun", 1_000)
        ledger = self.app.ledger
        old = ledger.reserve(member, key, "step-3.5-flash", 420)
        ledger.finish(old, "settled", 420)
        request = payload(max_tokens=32)
        self.assertLessEqual(self.estimate(request), 580)
        self.prompts = 952  # mock reports 700 Credits (952 * 0.7 + 16 * 2.1)
        self.assertEqual(self.post(key, request)[0], 200)
        row = ledger.summary(member)["recent"][0]
        self.assertEqual((row["status"], row["consumed"]), ("settled", 700))
        self.assertGreater(row["consumed"], row["reserved"])
        ledger.finish(row["id"], "settled", 700)
        self.assertFalse(ledger.release(row["id"]))
        self.assertEqual(ledger.summary(member)["members"][0]["consumed"], 1_120)
        with ledger.connection() as db:
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM audit WHERE action='reservation_overrun'").fetchone()[0], 1)
        self.assertEqual(self.post(key, request)[0], 429)
        self.assertEqual(len(self.arrivals), 1)

    def test_cache_column_shows_hit_zero_and_unknown_in_each_role(self):
        ledger = self.app.ledger
        member, key = ledger.create("member-a", 100_000, "member-a", "password-a")
        other, other_key = ledger.create("member-b", 100_000, "member-b", "password-b")
        self.prompts = 900
        request = payload(max_tokens=32)
        self.cached = 640
        self.assertEqual(self.post(key, request)[0], 200)
        self.cached = 0
        self.assertEqual(self.post(key, request)[0], 200)
        self.cached = None
        self.assertEqual(self.post(key, request)[0], 200)
        self.cached = 320
        self.assertEqual(self.post(other_key, request)[0], 200)
        calls = ledger.summary(member)["recent"]
        self.assertEqual([c["cached_input_tokens"] for c in calls], [None, 0, 640])
        self.assertEqual(calls[2]["consumed"], 306)
        admin = self.panel("admin", "placeholder-admin-password")
        user = self.panel("member-a", "password-a")
        other_id = ledger.summary(other)["recent"][0]["id"]
        self.assertIn(other_id, admin)
        self.assertNotIn(other_id, user)
        for page, cell_count in ((admin, 13), (user, 11)):
            self.assertIn("<th>输入</th><th>缓存命中</th><th>输出</th>", page)
            rows = re.findall(r"<tr>.*?</tr>", page, flags=re.S)
            for call, displayed in zip(calls, ("—", "0", "640"), strict=True):
                row = next(r for r in rows if call["id"] in r)
                self.assertEqual(row.count("<td>"), cell_count)
                prompt = "900" if call["status"] == "settled" else "—"
                output = "16" if call["status"] == "settled" else "—"
                self.assertIn(f"<td>{prompt}</td><td>{displayed}</td><td>{output}</td>", row)

    def test_sse_cache_survives_reopen_and_replay(self):
        member, key = self.app.ledger.create("stream", 100_000)
        self.prompts, self.cached = 900, 640
        status, body = self.http("POST", "/v1/chat/completions", "Bearer " + key,
                                 payload(stream=True, max_tokens=32))
        self.assertEqual(status, 200)
        self.assertIn(b"data: [DONE]", body)
        reopened = gateway.Ledger(self.app.ledger.path)
        row = reopened.summary(member)["recent"][0]
        self.assertEqual((row["cached_input_tokens"], row["status"]), (640, "settled"))
        reopened.finish(row["id"], "settled", 1, prompt_tokens=900, cached_input_tokens=0)
        self.assertEqual(reopened.summary(member)["recent"][0]["cached_input_tokens"], 640)

    def test_additive_migration_keeps_legacy_rows_and_insert_shape(self):
        ledger = self.app.ledger
        member, key = ledger.create("legacy", 100_000, "legacy", "password-x")
        legacy = ledger.reserve(member, key, "step-3.5-flash", 80)
        ledger.finish(legacy, "settled", 43, prompt_tokens=13, completion_tokens=16)
        with ledger.connection(write=True) as db:
            db.execute("DROP TABLE request_cache")
        migrated = gateway.Ledger(ledger.path)
        migrated.reserve(member, key, "step-3.5-flash", 80)
        old = next(r for r in migrated.summary(member)["recent"] if r["id"] == legacy)
        self.assertEqual((old["cached_input_tokens"], old["consumed"]), (None, 43))
        self.assertIn('<td>13</td><td>—</td><td>16</td>', self.panel("legacy", "password-x"))

    def test_empty_cache_table_headers_match_colspan(self):
        self.app.ledger.create("empty", 100_000, "empty", "password-x")
        for login, password, columns in (("empty", "password-x", 11),
                                          ("admin", "placeholder-admin-password", 13)):
            page = self.panel(login, password)
            self.assertIn("<th>缓存命中</th>", page)
            self.assertIn(f'<td colspan="{columns}">没有调用</td>', page)


if __name__ == "__main__":
    unittest.main()
