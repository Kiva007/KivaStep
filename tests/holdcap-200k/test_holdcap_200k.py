"""Hold-cap 200k checks: cap semantics, overrun badge removal, catalog text.
Offline; all HTTP stays on loopback; mock upstream only. Zero paid requests."""
import base64
import http.client
import json
import math
import tempfile
import threading
import unittest
from decimal import Decimal, localcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlencode

import gateway
import stepfun_adapter

LIMITS = {"step-5": 64_000, "step-3.5-flash": 16_384}


def formula_hold(model, req, limit):
    """Independent re-implementation of the reserve math (same formula as
    gateway.reserve_credits, written out here so the test does not just
    call the code under test)."""
    messages = req["messages"]
    has_media = False
    for message in messages:
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if part["type"] in ("image_url", "video_url"):
                    has_media = True
    media_context = {"step-5": 1_048_576, "step-5-preview": 1_048_576,
                     "step-3.7-flash": 262_144}
    if has_media:
        input_est = media_context[model]
    else:
        wire = len(json.dumps(req, allow_nan=False, separators=(",", ":")).encode())
        input_est = wire + 64 + 16 * (len(messages) + len(req.get("tools", [])))
    prices = {"step-5": (7, 0.70, 20), "step-3.5-flash": (0.7, 0.14, 2.1)}
    uncached, _, output = (Decimal(str(p)) for p in prices[model])
    with localcontext() as ctx:
        ctx.prec = 64
        raw = (Decimal(input_est) * uncached + Decimal(limit) * Decimal(str(output))) * (
            2 if model in ("step-5", "step-5-preview") else 1)
    return math.ceil(raw)


def payload(**overrides):
    return dict({"model": "step-3.5-flash",
                 "messages": [{"role": "user", "content": "ping"}]}, **overrides)


class Holdcap200kTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.arrivals = []
        self.prompts = 13
        self.cached = 0
        self.send_done = True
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
        self.enterContext(patch.object(gateway, "test_upstream", return_value=None))
        key = Path(tmp.name) / "fake.key"
        key.write_text("offline-fixture-only-no-real-credentials")
        self.app = gateway.App(0, str(Path(tmp.name) / "ledger.sqlite"),
                               "placeholder-admin-password", key,
                               output_limits=dict(LIMITS))
        self.listen(self.app)

    def listen(self, server):
        worker = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.01}, daemon=True)
        worker.start()
        self.addCleanup(worker.join, 3)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

    def http(self, method, path, auth, request=None, *, origin=None,
             content_type="application/json"):
        conn = http.client.HTTPConnection("127.0.0.1", self.app.server_port, timeout=4)
        try:
            conn.request(method, path,
                         request if request is None or isinstance(request, bytes)
                         else json.dumps(request),
                         {"Authorization": auth, "Content-Type": content_type,
                          **({"Origin": origin} if origin else {})})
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
        return gateway.validated(json.dumps(request).encode(), dict(LIMITS))[1]

    def test_huge_estimates_cap_at_200k_chat_and_messages(self):
        media = payload(model="step-5", max_tokens=32, messages=[{"role": "user", "content":
                       [{"type": "image_url", "image_url": {"url": "https://example.invalid/x.png"}}]}])
        raw = formula_hold("step-5", media, 32)
        self.assertEqual(raw, 14_681_344)
        self.assertEqual(self.estimate(media), 200_000)
        self.assertEqual(gateway.reserve_credits("step-5", media, 32), 200_000)
        msg = {"model": "step-5", "max_tokens": 32, "messages": [{"role": "user", "content":
                [{"type": "image", "source": {"type": "url", "url": "https://example.invalid/x.png"}}]}]}
        self.assertEqual(gateway.reserve_messages_credits("step-5", msg, 32), 200_000)

    def test_mid_size_estimate_returns_exact_value_not_old_cap(self):
        # step-3.5-flash, ~214k text chars: raw estimate lands between the
        # old 100k cap and the new 200k cap, so the exact value must come back.
        big = payload(max_tokens=32, messages=[{"role": "user", "content": "y" * 214_000}])
        expected = formula_hold("step-3.5-flash", big, 32)
        self.assertGreater(expected, 100_000)
        self.assertLess(expected, 200_000)
        self.assertEqual(self.estimate(big), expected)
        # step-5 (peak, x2 before the cap): ~10.4k chars, raw also in the window.
        peak = payload(model="step-5", max_tokens=32,
                       messages=[{"role": "user", "content": "z" * 10_400}])
        expected_peak = formula_hold("step-5", peak, 32)
        self.assertGreater(expected_peak, 100_000)
        self.assertLess(expected_peak, 200_000)
        self.assertEqual(self.estimate(peak), expected_peak)

    def test_small_request_hold_unchanged(self):
        small = payload(max_tokens=32)
        self.assertEqual(self.estimate(small), formula_hold("step-3.5-flash", small, 32))
        self.assertLess(self.estimate(small), 100_000)

    def test_overrun_badge_gone_but_booking_and_audit_kept(self):
        ledger = self.app.ledger
        member, key = ledger.create("overrun", 1_000, "overrun", "password-x")
        old = ledger.reserve(member, key, "step-3.5-flash", 420)
        ledger.finish(old, "settled", 420)
        request = payload(max_tokens=32)
        self.assertLessEqual(self.estimate(request), 580)
        self.prompts = 952  # mock reports 700 Credits (952 * 0.7 + 16 * 2.1)
        self.assertEqual(self.post(key, request)[0], 200)
        row = ledger.summary(member)["recent"][0]
        self.assertEqual((row["status"], row["consumed"]), ("settled", 700))
        self.assertGreater(row["consumed"], row["reserved"])
        self.assertEqual(row.get("overrun"), 1)
        with ledger.connection() as db:
            self.assertEqual(db.execute(
                "SELECT COUNT(*) FROM audit WHERE action='reservation_overrun'"
                ).fetchone()[0], 1)
        admin = self.panel("admin", "placeholder-admin-password", "logs")
        user = self.panel("overrun", "password-x", "logs")
        for page in (admin, user):
            self.assertNotIn("超预留", page)
            self.assertIn(row["id"], page)
            self.assertIn("已结算", page)

    def test_catalog_text_shows_200k_cap(self):
        _, key = self.app.ledger.create("conn-user", 100_000, "conn-user", "password-x")
        page = self.panel("conn-user", "password-x", "connection")
        self.assertIn("单笔预留上限 200,000 Credits", page)
        self.assertNotIn("100,000", page)


if __name__ == "__main__":
    unittest.main()
