"""Regression coverage for the admin dashboard's display-only metrics."""
import sqlite3
import unittest
from datetime import datetime, timezone

from gateway import panel_credits_cell, panel_overview_cards, panel_overview_credits, panel_upstream_card, render_user
from panel_analytics import _axis_label, overview_metrics, render_model_analytics


class PanelDashboardTests(unittest.TestCase):
    def test_compact_threshold_and_exact_credit_rows(self):
        self.assertEqual(panel_overview_credits(999999), "999,999")
        self.assertIn(">1M<", panel_overview_credits(1_000_000))
        self.assertIn(">165.1M<", panel_overview_credits(165_100_000))
        self.assertIn('title="165,100,000 Credits"', panel_overview_credits(165_100_000))
        self.assertEqual(panel_credits_cell({"credits": 1_234_567.5}), "1,234,567.5")
        self.assertEqual(panel_credits_cell({"credits": 1_000_000.0, "key_budget": 2000000}), "50.0%<br>1,000,000")
        self.assertEqual(_axis_label(1), "<0.01M")
        self.assertEqual(_axis_label(1_650_000_000), "1650M")

    def test_chart_exact_tooltip_and_no_redundant_subtitle(self):
        days = [f"2026-12-{d:02d}" for d in range(1, 8)]
        result = render_model_analytics({"days": days, "rows": [
            {"day": days[0], "credits": 165_100_000, "calls": 5, "model": "step-5"}]})
        self.assertIn("165.1M</text>", result)
        self.assertIn("165,100,000 Credits</title>", result)
        self.assertNotIn("按北京时间分日", result)
        self.assertNotIn("查看每日消耗", result)

    def test_quota_headline_has_exact_remaining_in_details(self):
        quota = {"ok": True, "buckets": [{"name": "subscription", "limit": 8_000_000_000,
                                         "remaining": 7_500_000_000, "used": 500_000_000}]}
        result = panel_upstream_card(quota, None, "/admin")
        self.assertIn(">7,500M<", result)
        self.assertIn("<dt>剩余额度</dt><dd>7,500,000,000 Credits</dd>", result)

    def test_metrics_windows_and_only_trustworthy_streams(self):
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.executescript("""CREATE TABLE requests (id,period,consumed,status,prompt_tokens,
                   completion_tokens,model,settle_reason,ttft_ms,latency_ms,inbound_ms,outbound_ms,at,member_id);
                CREATE TABLE request_cache (request_id,cached_input_tokens);""")
            db.executemany("INSERT INTO requests VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", [
                ("a", "2026-12", 100, "settled", 920, 80, "step-5", "stream_done_usage", 1500, 2500, 30, 50, "2026-11-30T16:00:00+00:00", "owner"),
                ("b", "2026-12", 200, "settled", 890, 110, "step-5", "complete_usage", 2500, 2500, 60, 100, "2026-11-30T17:00:00+00:00", "other"),
                ("c", "2026-12", None, "unknown", None, None, "step-5", "upstream_timeout", None, 5000, 600, 2000, "2026-11-30T18:00:00+00:00", "other"),
                ("d", "2026-11", 999, "settled", 500, 100, "step-5", "stream_done_usage", 30, 300, 70, 100, "2026-11-29T15:59:59+00:00", "owner"),
            ])
            db.execute("INSERT INTO request_cache VALUES ('a',300)")
            now = datetime(2026,12,1,15,59,tzinfo=timezone.utc)
            m = overview_metrics(db, now)
            own = overview_metrics(db, now, member_id="owner")
            empty = overview_metrics(db, now, member_id="no-rows")
        self.assertEqual((own["credits"], own["input"], own["output"], own["cached"]), (100, 920, 80, 300))
        self.assertEqual((own["successful_24h"], own["input_p90"], own["output_p90"], own["unknown"]), (1, 30, 50, 0))
        self.assertEqual(own["performance"], [("step-5", 1500, 80.0, 1)])
        self.assertEqual((empty["successful_24h"], empty["input_p90"], empty["performance"]), (0, None, []))
        self.assertEqual((m["credits"],m["input"],m["output"],m["cached"]), (300,1810,190,300))
        self.assertEqual(m["tpm"], 2000/1440)
        self.assertEqual(m["rpm"], 2/1440)
        self.assertEqual((m["input_p90"],m["output_p90"],m["unknown"]), (60,100,1))
        self.assertEqual(m["performance"], [("step-5",1500,80.0,1)])
        summary=panel_overview_cards(m,0,1_123_456,7,2)
        self.assertIn("待核对 1,123,456<br>在途预留 7 / 200,000", summary)
        self.assertIn("本月 Credits", summary)
        self.assertIn("平均 TPM", summary)

        member = {"id": "owner", "name": "fixture member", "budget": 123456, "consumed": 100,
                  "held_unknown": 17, "inflight": 11, "enabled": 1, "concurrency_limit": 3}
        page = render_user(member, {"recent": [], "period": "2026-12", "overview_metrics": own}, inflight=1)
        self.assertNotIn("服务连通性", page)
        self.assertIn("我的模型性能", page)
        self.assertIn("1 / 3 <small>并发</small>", page)
        self.assertIn("入站 P90 0.03 s · 出站 P90 0.05 s", page)
        self.assertIn("近 24 小时已结算 1 笔", page)
        self.assertNotIn("近 24 小时已结算 2 笔", page)
        self.assertNotIn("待核对 1,123,456", page)
