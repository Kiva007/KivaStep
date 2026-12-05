"""Offline admission and settlement checks; all HTTP stays on loopback."""
import base64
from datetime import date, timedelta
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import random
import struct
import zlib
import re
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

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
        self.send_done = True
        self.enter_upstream = threading.Event()
        self.unblock_upstream = None
        parent = self

        class Upstream(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                parent.arrivals.append(req)
                parent.enter_upstream.set()
                if parent.unblock_upstream is not None:
                    parent.unblock_upstream.wait(3)
                usage = {"prompt_tokens": parent.prompts, "completion_tokens": 16,
                         "total_tokens": parent.prompts + 16}
                if parent.cached is not None:
                    usage["prompt_tokens_details"] = {"cached_tokens": parent.cached}
                event = {"id": "chatcmpl-test", "model": req["model"], "usage": usage}
                out = json.dumps(event).encode()
                if req.get("stream"):
                    out = b"data: " + out + b"\n\n"
                    if parent.send_done:
                        out += b"data: [DONE]\n\n"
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
                               "placeholder-admin-password", key,
                               output_limits={"step-3.5-flash": 16_384})
        self.listen(self.app)

    def listen(self, server):
        worker = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.01}, daemon=True)
        worker.start()
        self.addCleanup(worker.join, 3)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

    def http(self, method, path, auth, request=None, *, origin=None, declared_size=None, content_type="application/json"):
        conn = http.client.HTTPConnection("127.0.0.1", self.app.server_port, timeout=4)
        try:
            conn.request(method, path, request if request is None or isinstance(request, bytes) else json.dumps(request),
                         {"Authorization": auth, "Content-Type": content_type,
                          **({"Origin": origin} if origin else {}),
                          **({"Content-Length": str(declared_size)} if declared_size else {})})
            res = conn.getresponse()
            return res.status, res.read()
        finally:
            conn.close()

    def post(self, key, request):
        status, body = self.http("POST", "/v1/chat/completions", "Bearer " + key, request)
        return status, json.loads(body)

    def panel(self, login, password, view="overview", **params):
        auth = "Basic " + base64.b64encode(f"{login}:{password}".encode()).decode()
        status, body = self.http("GET", "/admin?" + urlencode({"view": view, **params}), auth)
        self.assertEqual(status, 200)
        return body.decode()

    def estimate(self, request):
        return gateway.validated(json.dumps(request).encode(), self.app.output_limits)[1]

    def test_default_on_wire_matches_reservation(self):
        member, key = self.app.ledger.create("default", 100_000)
        self.assertEqual(self.post(key, payload())[0], 200)
        self.assertEqual(self.arrivals[0]["max_tokens"], 16_384)
        self.assertEqual(self.app.ledger.summary(member)["recent"][0]["reserved"],
                         self.estimate(payload()))

    def test_output_alias_normalized_on_wire(self):
        _, key = self.app.ledger.create("alias", 100_000)
        self.assertEqual(self.post(key, payload(max_completion_tokens=128))[0], 200)
        self.assertEqual(self.arrivals[0]["max_tokens"], 128)
        self.assertNotIn("max_completion_tokens", self.arrivals[0])
        self.assertEqual(self.post(key, payload(max_tokens=32, max_completion_tokens=32))[0], 400)
        self.assertEqual(len(self.arrivals), 1)

    def test_unknown_default_fails_closed_and_explicit_limits_keep_working(self):
        _, key = self.app.ledger.create("unconfigured-cap", 100_000)
        code, result = self.post(key, payload(model="step-3.7-flash"))
        self.assertEqual((code, result["error"]["code"]), (400, "output_limit_required"))
        self.assertEqual(self.post(key, payload(max_tokens=16_385))[0], 400)
        self.assertEqual(self.arrivals, [])
        self.assertEqual(self.post(key, payload(model="step-3.7-flash", max_tokens=8192))[0], 200)
        self.assertEqual(self.arrivals[0]["max_tokens"], 8192)

    def test_default_over_budget_never_reaches_upstream(self):
        member, key = self.app.ledger.create("small-default", self.estimate(payload()) - 1)
        self.assertEqual(self.post(key, payload())[0], 429)
        self.assertEqual(self.arrivals, [])
        self.assertEqual(self.app.ledger.summary(member)["recent"], [])
        self.assertEqual(self.post(key, payload(max_tokens=32))[0], 200)

    def test_chat_only_limit_and_no_debit_at_limit_plus_one(self):
        member, key = self.app.ledger.create("body-limits", 100_000)
        raw = json.dumps(payload(max_tokens=32)).encode()
        path = "/v1/chat/completions"
        for size in (64 * 1024, 1024**2, 8 * 1024**2, gateway.MAX_CHAT_BODY):
            body = raw + b" " * (size - len(raw))
            self.assertEqual(self.http("POST", path, "Bearer " + key, body)[0], 200)
        self.assertEqual(self.http("POST", path, "Bearer " + key, b"",
                                   declared_size=gateway.MAX_CHAT_BODY + 1)[0], 413)
        self.assertEqual(len(self.arrivals), 4)
        self.assertEqual(len(self.app.ledger.summary(member)["recent"]), 4)
        admin = "Basic " + base64.b64encode(b"admin:placeholder-admin-password").decode()
        status, _ = self.http("POST", "/admin/members", admin, b"", declared_size=gateway.MAX_BODY + 1,
                              origin=f"http://127.0.0.1:{self.app.server_port}",
                              content_type="application/x-www-form-urlencoded")
        self.assertEqual(status, 413)

    def test_parallel_requests_compete_for_same_member_budget(self):
        request = payload(max_tokens=32)
        bound = self.estimate(request)
        member, key = self.app.ledger.create("parallel-budget", bound * 2 - 1)
        self.unblock_upstream = threading.Event()
        first = []
        worker = threading.Thread(target=lambda: first.append(self.post(key, request)), daemon=True)
        worker.start()
        try:
            self.assertTrue(self.enter_upstream.wait(2))
            status, result = self.post(key, request)
            self.assertEqual((status, result["error"]["code"]), (429, "member_budget_exhausted"))
            self.assertEqual(len(self.arrivals), 1)
        finally:
            self.unblock_upstream.set()
            worker.join(4)
        self.assertEqual(first[0][0], 200)
        self.assertEqual(len(self.app.ledger.summary(member)["recent"]), 1)

    def test_large_real_png_and_tools_are_forwarded_unchanged(self):
        w, h = 2304, 1600
        rng = random.Random(219)
        def chunk(kind, data):
            return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
        pixels = b"".join(b"\0" + rng.randbytes(w * 3) for _ in range(h))
        png = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
               + chunk(b"IDAT", zlib.compress(pixels, level=1)) + chunk(b"IEND", b""))
        image = "data:image/png;base64," + base64.b64encode(png).decode()
        request = payload(model="step-5", max_tokens=32, tools=[tool("image tool")],
                          messages=[{"role": "user", "content":
                                     [{"type": "image_url", "image_url": {"url": image}}]}])
        raw = json.dumps(request).encode()
        self.assertGreater(len(raw), 14 * 1024**2)
        self.assertLess(len(raw), gateway.MAX_CHAT_BODY)
        member, low_key = self.app.ledger.create("media-low", 10_000_000)
        _, ok_key = self.app.ledger.create("media-ok", 60_000_000)
        path = "/v1/chat/completions"
        self.assertEqual(self.http("POST", path, "Bearer " + low_key, raw)[0], 429)
        self.assertEqual(self.arrivals, [])
        self.assertEqual(self.app.ledger.summary(member)["recent"], [])
        self.assertEqual(self.http("POST", path, "Bearer " + ok_key, raw)[0], 200)
        self.assertEqual(self.arrivals, [request])

    def test_sse_completed_upstream_even_if_downstream_done_write_fails(self):
        member, key = self.app.ledger.create("done-write", 100_000)
        real_begin = gateway.Handler.begin

        class FailDone:
            failures = 0
            def __init__(self, writer):
                self.writer = writer
            def write(self, data):
                if data == b"data: [DONE]\n\n":
                    type(self).failures += 1
                    raise BrokenPipeError("injected downstream write failure")
                return self.writer.write(data)
            def __getattr__(self, name):
                return getattr(self.writer, name)

        def begin(handler, *args, **kwargs):
            real_begin(handler, *args, **kwargs)
            if kwargs.get("is_stream"):
                handler.wfile = FailDone(handler.wfile)

        with patch.object(gateway.Handler, "begin", begin):
            self.assertEqual(self.http("POST", "/v1/chat/completions", "Bearer " + key,
                                       payload(stream=True, max_tokens=32))[0], 200)
        self.assertEqual(FailDone.failures, 1)
        rows = self.app.ledger.summary(member)["recent"]
        self.assertEqual([(r["status"], r["consumed"]) for r in rows], [("settled", 43)])

    def test_sse_without_upstream_done_stays_unknown(self):
        member, key = self.app.ledger.create("missing-done", 100_000)
        self.send_done = False
        status, body = self.http("POST", "/v1/chat/completions", "Bearer " + key,
                                 payload(stream=True, max_tokens=32))
        self.assertEqual(status, 200)
        self.assertNotIn(b"[DONE]", body)
        row = self.app.ledger.summary(member)["recent"][0]
        self.assertEqual((row["status"], row["consumed"]), ("unknown", None))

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
        admin = self.panel("admin", "placeholder-admin-password", "logs")
        user = self.panel("member-a", "password-a", "logs")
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

    def test_model_analytics_counts_the_full_utc_window_and_scopes_members(self):
        ledger = self.app.ledger
        member, key = ledger.create("analytics-a", 100_000, "analytics-a", "password-a")
        other, other_key = ledger.create("analytics-b", 100_000, "analytics-b", "password-b")
        for _ in range(31):
            settled = ledger.reserve(member, key, "step-3.5-flash", 40)
            ledger.finish(settled, "settled", 10)
        unknown = ledger.reserve(member, key, "step-3.5-flash", 90)
        ledger.finish(unknown, "unknown")
        previous = ledger.reserve(member, key, "step-3.5-flash", 100)
        ledger.finish(previous, "settled", 100)
        other_call = ledger.reserve(other, other_key, "step-3.7-flash", 70)
        ledger.finish(other_call, "settled", 70)
        days = ledger.model_usage(member)["days"]
        self.assertEqual(len(days), 7)
        before_window = date.fromisoformat(days[0]) - timedelta(days=1)
        with ledger.connection(write=True) as db:
            db.execute("UPDATE requests SET at=? WHERE id=?", (days[0] + "T00:00:00+00:00", settled))
            db.execute("UPDATE requests SET at=? WHERE id=?", (f"{before_window}T23:59:59+00:00", previous))
        usage = ledger.model_usage(member)
        self.assertEqual(usage["rows"][0]["day"], days[0])
        self.assertEqual(sum(row["calls"] for row in usage["rows"]), 32)
        self.assertEqual(sum(row["credits"] for row in usage["rows"]), 310)
        self.assertEqual(len(ledger.summary(member)["recent"]), 30)
        admin = self.panel("admin", "placeholder-admin-password")
        user = self.panel("analytics-a", "password-a")
        self.assertIn("账本记录 33 次调用", admin)
        self.assertIn("已结算 380 Credits", admin)
        self.assertIn("账本记录 32 次调用", user)
        self.assertIn("已结算 310 Credits", user)
        self.assertNotIn("step-3.7-flash", user)
        first_page = self.panel("analytics-a", "password-a", "logs")
        second_page = self.panel("analytics-a", "password-a", "logs", page=2)
        self.assertIn("第 1 – 30 条，共 33 条", first_page)
        self.assertIn("第 31 – 33 条，共 33 条", second_page)
        self.assertNotIn("step-3.7-flash</td>", second_page)
        filtered = self.panel("admin", "placeholder-admin-password", "logs", model="step-3.7-flash")
        self.assertIn("第 1 – 1 条，共 1 条", filtered)
        status, body = self.http("GET", "/v1/usage", "Bearer " + key)
        self.assertEqual(status, 200)
        self.assertNotIn("model_usage", json.loads(body))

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
        self.assertIn('<td>13</td><td>—</td><td>16</td>', self.panel("legacy", "password-x", "logs"))

    def test_empty_cache_table_headers_match_colspan(self):
        self.app.ledger.create("empty", 100_000, "empty", "password-x")
        for login, password, columns in (("empty", "password-x", 11),
                                          ("admin", "placeholder-admin-password", 13)):
            page = self.panel(login, password, "logs")
            self.assertIn("<th>缓存命中</th>", page)
            self.assertIn(f'<td colspan="{columns}">没有调用</td>', page)
            self.assertIn("最近 7 天暂无调用记录。", self.panel(login, password))

    def test_console_pages_and_catalog_use_the_existing_role_and_model_boundaries(self):
        _, key = self.app.ledger.create("sidebar-user", 100_000, "sidebar-user", "password-x")
        user = self.panel("sidebar-user", "password-x", "connection")
        for path in ("/step_plan/v1", "/step_plan", "/step_plan/v1/chat/completions", "/step_plan/v1/messages"):
            self.assertIn(f'<code>https://api.kivaspace.com{path}</code>', user)
        self.assertIn("ANTHROPIC_BASE_URL", user)
        for model, _ in gateway.MODEL_CATALOG:
            self.assertIn(f"<code>{model}</code>", user)
        self.assertEqual(user.count('class="ks-status pending">线上路由待核验'), 5)
        forbidden = self.panel("sidebar-user", "password-x", "upstream")
        self.assertIn("我的月度预算", forbidden)
        self.assertNotIn('name="upstream_key"', forbidden)
        keys = self.panel("admin", "placeholder-admin-password", "keys")
        self.assertIn("成员 API Key", keys)
        self.assertIn("sidebar-user", keys)
        self.assertNotIn(key, keys)
        status, body = self.http("GET", "/v1/models", "Bearer " + key)
        self.assertEqual(status, 200)
        self.assertEqual([entry["id"] for entry in json.loads(body)["data"]], list(gateway.MODELS))

    def test_budget_units_create_and_update_exact_credits(self):
        page = self.panel("admin", "placeholder-admin-password", "members")
        self.assertIn('required value="10"', page)
        self.assertIn('<option value="K" selected>K</option><option value="M">M</option>', page)
        csrf = re.search(r'name="csrf" value="([^"]+)"', page)[1]
        auth = "Basic " + base64.b64encode(b"admin:placeholder-admin-password").decode()

        def submit(**fields):
            port = self.app.server_port
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
            try:
                fields.update(csrf=csrf, concurrency_limit="8")
                conn.request("POST", "/admin/members", urlencode(fields), {
                    "Authorization": auth, "Origin": f"http://127.0.0.1:{port}",
                    "Content-Type": "application/x-www-form-urlencoded",
                })
                response = conn.getresponse()
                response.read()
                return response.status
            finally:
                conn.close()

        ledger = self.app.ledger
        self.assertEqual(submit(action="create", name="budget-unit", budget=".5", budget_unit="M"), 200)
        member = ledger.summary()["members"][0]
        self.assertEqual(member["budget"], 500_000)
        update = {"action": "update", "member_id": member["id"], "enabled": "1"}
        self.assertEqual(submit(**update, budget="1.234567", budget_unit="M"), 303)
        self.assertEqual(ledger.get_member(member["id"])["budget"], 1_234_567)
        self.assertIn('required value="1.234567"', self.panel("admin", "placeholder-admin-password", "members"))
        self.assertEqual(submit(**update, budget="23456"), 303)
        for amount, unit in (("1.0001", "K"), ("1000000.000001", "M"), ("1", "B")):
            self.assertEqual(submit(**update, budget=amount, budget_unit=unit), 400)
        self.assertEqual(ledger.get_member(member["id"])["budget"], 23_456)


if __name__ == "__main__":
    unittest.main()
