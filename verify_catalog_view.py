from html.parser import HTMLParser
import unittest

from model_catalog_view import AUDIO, TEXT, EFFORT, render_model_catalog


class Capture(HTMLParser):
    def __init__(self, data):
        super().__init__()
        self.tags = []
        self.feed(data)
    def handle_starttag(self, tag, attrs):
        self.tags.append((tag, dict(attrs)))


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.rows = [(i, "对话") for i in TEXT] + [(i, "音频") for i in AUDIO]
        self.enabled = set(TEXT) - {"step-router-v1"}
        self.view = render_model_catalog(self.rows, self.enabled, hold_cap=100_000)

    def test_rows_and_status(self):
        self.assertEqual(self.view.count("<tr>"), 13)  # 10 rows, 3 header rows
        self.assertEqual(self.view.count("网关已实现"), 5)
        self.assertEqual(self.view.count("网关未接入"), 5)
        self.assertEqual(self.view.count("1 元 = 1,000,000 Credits"), 1)
        self.assertIn("实际消费可能超过预留和剩余预算", self.view)
        self.assertIn("按命中引擎计费", self.view)

    def test_official_effort_not_inferred_or_used_for_accounting(self):
        self.assertEqual(EFFORT["step-5"], ("low", "medium", "high", "xhigh", "max"))
        self.assertNotIn("step-3.5-flash", EFFORT)
        self.assertIn("未公布可调档位", self.view)
        self.assertIn("<strong>580</strong></td><td>每计费字符", self.view)
        self.assertNotIn("0.58", self.view)

    def test_accessible_scroll_regions_and_escaped_cells(self):
        dom = Capture(self.view)
        self.assertEqual(sum(attrs.get("role") == "region" and attrs.get("tabindex") == "0"
                             for _, attrs in dom.tags), 2)
        unsafe = render_model_catalog([("<img src=x>", "x")], [])
        self.assertIn("&lt;img", unsafe)
        self.assertNotIn("<img", unsafe)
