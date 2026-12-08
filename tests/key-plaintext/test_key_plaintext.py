"""Isolated tests for Key plaintext copy (2026-12-06, owner decision
02:21 overriding Dot 01:56/02:07): new Keys store plaintext again,
no list page carries a full Key, and copy fetches a single Key once
per click, per permission. Zero paid requests: the HTTP layer only
renders the panel and posts panel forms; no upstream key is
configured and no chat/messages route is touched."""
import base64
import http.client
import json
import os
import re
import secrets
import sqlite3
import sys
import tempfile
import threading
import unittest
from urllib.parse import urlencode

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ledger import Ledger, Rejected, digest  # noqa: E402
from gateway import App  # noqa: E402

ADMIN_PASSWORD = "test-admin-password-0123456789"


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "state.sqlite")
        self.led = Ledger(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def _audit(self, action, member_id=None):
        db = sqlite3.connect(self.path)
        try:
            if member_id is None:
                return db.execute("SELECT COUNT(*) FROM audit WHERE action=?",
                                  (action,)).fetchone()[0]
            return db.execute("SELECT COUNT(*) FROM audit WHERE action=? AND member_id=?",
                              (action, member_id)).fetchone()[0]
        finally:
            db.close()

    def test_create_stores_plain_and_auth_still_hash(self):
        # Owner decision 2026-12-06 02:21: creating a member / Key /
        # rotation stores plaintext in key_plain again, so the
        # single-fetch copy button returns a usable Key. Auth still
        # compares the hash only, and the token is returned exactly
        # once; list pages never select key_plain.
        mid, token = self.led.create("A", 100_000, login="usera", password="password-A1")
        self.assertEqual(self.led.authenticate(token), mid)
        keys = self.led.list_keys(mid)
        self.assertEqual(len(keys), 1)
        self.assertNotIn("key_plain", keys[0])
        self.assertEqual(self.led.get_key_plain(keys[0]["id"]), token)
        self.assertEqual(self.led.get_key_plain(keys[0]["id"], member_id=mid), token)
        extra = self.led.create_key(mid, "extra")
        extra_id = [k for k in self.led.list_keys(mid) if k["label"] == "extra"][0]["id"]
        self.assertEqual(self.led.get_key_plain(extra_id), extra)
        # Rotation stores plaintext for the fresh Key too.
        fresh = self.led.update(mid, rotate=True)
        self.assertEqual(self.led.authenticate(fresh), mid)
        fresh_id = [k for k in self.led.list_keys(mid) if k["label"] == "轮换 Key"][0]["id"]
        self.assertEqual(self.led.get_key_plain(fresh_id), fresh)
        # Rotation still returns the fresh token exactly once.
        self.assertEqual(self.led.authenticate(
            self.led.update(mid, rotate=True)), mid)

    def test_get_key_plain_returns_stored_value(self):
        # A Key created during the 2026-12-06 plaintext window (row
        # inserted directly, simulating a pre-stop-loss row), and a
        # freshly created Key (plaintext stored since the 2026-12-06
        # 02:21 owner decision): the single-fetch path returns both.
        mid, token = self.led.create("A", 100_000, login="usera", password="password-A1")
        stored = "ksm_" + secrets.token_urlsafe(32)
        sid = secrets.token_hex(8)
        db = sqlite3.connect(self.path)
        db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?,?)",
                   (sid, mid, digest(stored), "stored", 1,
                    "2026-12-06T01:50:00+00:00", stored))
        db.commit()
        db.close()
        self.assertEqual(self.led.get_key_plain(sid), stored)
        self.assertEqual(self.led.get_key_plain(sid, member_id=mid), stored)
        init_id = [k for k in self.led.list_keys(mid) if k["label"] == "初始 Key"][0]["id"]
        self.assertEqual(self.led.get_key_plain(init_id), token)

    def test_get_key_plain_errors(self):
        mid, _ = self.led.create("A", 100_000, login="usera", password="password-A1")
        other, _ = self.led.create("B", 100_000, login="userb", password="password-B1")
        kid = self.led.list_keys(mid)[0]["id"]
        with self.assertRaises(Rejected) as cm:
            self.led.get_key_plain(kid, member_id=other)
        self.assertEqual(cm.exception.code, 403)
        with self.assertRaises(Rejected) as cm:
            self.led.get_key_plain("0" * 16)
        self.assertEqual(cm.exception.code, 404)

    def test_old_db_migration(self):
        # Build a pre-change database: member_keys without key_plain.
        old = os.path.join(self.tmp.name, "old.sqlite")
        db = sqlite3.connect(old)
        db.execute("""CREATE TABLE members (id TEXT PRIMARY KEY, name TEXT NOT NULL,
            budget INT NOT NULL, enabled INT NOT NULL, key_hash TEXT NOT NULL UNIQUE,
            deleted INT NOT NULL DEFAULT 0, login TEXT, password_hash TEXT,
            concurrency_limit INT NOT NULL DEFAULT 8, initial_key_deleted INT NOT NULL DEFAULT 0)""")
        db.execute("""CREATE TABLE member_keys (id TEXT PRIMARY KEY,
            member_id TEXT NOT NULL REFERENCES members(id), key_hash TEXT NOT NULL UNIQUE,
            label TEXT NOT NULL DEFAULT '', enabled INT NOT NULL, created_at TEXT NOT NULL)""")
        db.execute("""CREATE TABLE requests (id TEXT PRIMARY KEY, member_id TEXT NOT NULL,
            period TEXT NOT NULL, model TEXT NOT NULL, reserved INT NOT NULL, consumed INT,
            status TEXT NOT NULL, at TEXT NOT NULL)""")
        db.execute("CREATE TABLE audit (at TEXT NOT NULL, action TEXT NOT NULL, member_id TEXT NOT NULL)")
        tok = "ksm_" + secrets.token_urlsafe(32)
        db.execute("INSERT INTO members VALUES (?,?,?,?,?,?,?,?,?,?)",
                   ("aabbccddeeff0011", "Old", 1000, 1, digest(tok), 0, None, None, 8, 0))
        db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
                   ("0011223344556677", "aabbccddeeff0011", digest(tok), "初始 Key", 1, "2026-12-05T00:00:00+00:00"))
        db.commit()
        db.close()
        led = Ledger(old)
        db = sqlite3.connect(old)
        cols = [r[1] for r in db.execute("PRAGMA table_info(member_keys)")]
        self.assertIn("key_plain", cols)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM applied_migrations WHERE name=?",
                                    ("key_plaintext_20261206",)).fetchone()[0], 1)
        row = db.execute("SELECT key_plain FROM member_keys WHERE id=?",
                         ("0011223344556677",)).fetchone()
        self.assertIsNone(row[0])
        db.close()
        # Old Key plaintext is unrecoverable: copy falls back to mask.
        self.assertIsNone(led.get_key_plain("0011223344556677"))
        # Reopen is a no-op (marker, no duplicate migration).
        Ledger(old)
        db = sqlite3.connect(old)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM applied_migrations WHERE name=?",
                                    ("key_plaintext_20261206",)).fetchone()[0], 1)
        db.close()

    def test_bulk_delete_members(self):
        m1, _ = self.led.create("M1", 100_000, login="u1", password="password-11")
        m2, _ = self.led.create("M2", 100_000, login="u2", password="password-22")
        m3, _ = self.led.create("M3", 100_000, login="u3", password="password-33")
        res = self.led.bulk_delete_members([m1, m2])
        self.assertEqual(res, {"processed": 2, "skipped": 0})
        for mid in (m1, m2):
            row = self.led.get_member(mid)
            self.assertEqual((row["deleted"], row["enabled"]), (1, 0))
            self.assertTrue(all(not k["enabled"] for k in self.led.list_keys(mid)))
        self.assertEqual(self._audit("delete_member", m1), 1)
        self.assertEqual(self._audit("delete_member", m2), 1)
        self.assertEqual(self.led.get_member(m3)["deleted"], 0)
        # Already deleted: skipped, not an error.
        self.assertEqual(self.led.bulk_delete_members([m1, "0" * 16]),
                         {"processed": 0, "skipped": 2})

    def test_bulk_set_members_enabled(self):
        m1, _ = self.led.create("M1", 100_000, login="u1", password="password-11")
        self.assertEqual(self.led.bulk_set_members_enabled([m1], 0), {"processed": 1, "skipped": 0})
        self.assertEqual(self.led.get_member(m1)["enabled"], 0)
        self.assertEqual(self._audit("update", m1), 1)
        self.assertEqual(self.led.bulk_set_members_enabled([m1], 0), {"processed": 0, "skipped": 1})
        self.assertEqual(self.led.bulk_set_members_enabled([m1], 1), {"processed": 1, "skipped": 0})
        self.assertEqual(self.led.get_member(m1)["enabled"], 1)
        # Deleted members are tombstones: never re-enabled.
        self.led.delete_member(m1)
        self.assertEqual(self.led.bulk_set_members_enabled([m1], 1), {"processed": 0, "skipped": 1})
        self.assertEqual(self.led.get_member(m1)["deleted"], 1)

    def test_bulk_delete_keys_and_initial_flag(self):
        mid, token = self.led.create("M1", 100_000, login="u1", password="password-11")
        initial_id = self.led.list_keys(mid)[0]["id"]
        extra = self.led.create_key(mid, "extra")
        extra_id = [k for k in self.led.list_keys(mid) if k["id"] != initial_id][0]["id"]
        res = self.led.bulk_delete_keys([initial_id, extra_id])
        self.assertEqual(res, {"processed": 2, "skipped": 0})
        self.assertEqual(self.led.list_keys(mid), [])
        self.assertEqual(self._audit("delete_key", mid), 2)
        # Deleting the initial Key flags the member; a restart must NOT
        # resurrect it (same rule as the single-delete path).
        Ledger(self.path)
        self.assertEqual(self.led.list_keys(mid), [])
        db = sqlite3.connect(self.path)
        self.assertEqual(db.execute("SELECT initial_key_deleted FROM members WHERE id=?",
                                    (mid,)).fetchone()[0], 1)
        db.close()

    def test_bulk_set_keys_enabled(self):
        mid, _ = self.led.create("M1", 100_000, login="u1", password="password-11")
        kid = self.led.list_keys(mid)[0]["id"]
        self.assertEqual(self.led.bulk_set_keys_enabled([kid], 0), {"processed": 1, "skipped": 0})
        self.assertEqual(self.led.list_keys(mid)[0]["enabled"], 0)
        self.assertEqual(self._audit("revoke_key", mid), 1)
        self.assertEqual(self.led.bulk_set_keys_enabled([kid], 0), {"processed": 0, "skipped": 1})
        self.assertEqual(self.led.bulk_set_keys_enabled([kid], 1), {"processed": 1, "skipped": 0})
        self.assertEqual(self.led.list_keys(mid)[0]["enabled"], 1)
        self.assertEqual(self._audit("enable_key", mid), 1)

    def test_member_scope_bulk_skips_foreign_keys(self):
        a, _ = self.led.create("A", 100_000, login="ua", password="password-aa")
        b, _ = self.led.create("B", 100_000, login="ub", password="password-bb")
        ka = self.led.list_keys(a)[0]["id"]
        kb = self.led.list_keys(b)[0]["id"]
        res = self.led.bulk_delete_keys([ka, kb], member_id=a)
        self.assertEqual(res, {"processed": 1, "skipped": 1})
        self.assertEqual(self.led.list_keys(a), [])
        self.assertEqual(len(self.led.list_keys(b)), 1)
        self.assertEqual(self.led.list_keys(b)[0]["enabled"], 1)
        self.assertEqual(self._audit("delete_key", b), 0)

    def test_bulk_empty_is_noop(self):
        mid, _ = self.led.create("M1", 100_000, login="u1", password="password-11")
        for res in (self.led.bulk_delete_keys([]), self.led.bulk_set_keys_enabled([], 0),
                    self.led.bulk_delete_members([]), self.led.bulk_set_members_enabled([], 0)):
            self.assertEqual(res, {"processed": 0, "skipped": 0})
        self.assertEqual(self._audit("delete_key", mid), 0)
        self.assertEqual(len(self.led.list_keys(mid)), 1)


class HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.state = os.path.join(cls.tmp.name, "state.sqlite")
        cls.upstream_file = os.path.join(cls.tmp.name, "stepfun.key")
        open(cls.upstream_file, "w").close()
        cls.server = App(0, cls.state, ADMIN_PASSWORD, upstream_key_file=cls.upstream_file)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        led = cls.server.ledger
        cls.a_id, cls.a_token = led.create("Alpha", 100_000, login="usera", password="password-A1")
        cls.b_id, cls.b_token = led.create("Beta", 100_000, login="userb", password="password-B1")
        cls.a_extra = led.create_key(cls.a_id, "a-extra")
        cls.b_extra = led.create_key(cls.b_id, "b-extra")
        cls.a_key_id = [k for k in led.list_keys(cls.a_id) if k["label"] == "a-extra"][0]["id"]
        cls.b_key_id = [k for k in led.list_keys(cls.b_id) if k["label"] == "b-extra"][0]["id"]
        cls.a_init_id = [k for k in led.list_keys(cls.a_id) if k["label"] == "初始 Key"][0]["id"]
        # A legacy Key: plaintext never stored (key_plain NULL).
        db = sqlite3.connect(cls.state)
        cls.legacy_token = "ksm_" + secrets.token_urlsafe(32)
        cls.legacy_id = secrets.token_hex(8)
        db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?,?)",
                   (cls.legacy_id, cls.a_id, digest(cls.legacy_token), "旧 Key", 1,
                    "2026-12-05T00:00:00+00:00", None))
        db.commit()
        db.close()
        cls.legacy_prefix = digest(cls.legacy_token)[:8]
        # Keys created during the 2026-12-06 plaintext window: full
        # text stored (inserted directly). The single-fetch endpoint
        # returns them, but no list page may show them.
        db = sqlite3.connect(cls.state)
        cls.stored_token = "ksm_" + secrets.token_urlsafe(32)
        cls.stored_id = secrets.token_hex(8)
        db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?,?)",
                   (cls.stored_id, cls.a_id, digest(cls.stored_token), "窗口内 Key", 1,
                    "2026-12-06T01:50:00+00:00", cls.stored_token))
        cls.b_stored_token = "ksm_" + secrets.token_urlsafe(32)
        cls.b_stored_id = secrets.token_hex(8)
        db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?,?)",
                   (cls.b_stored_id, cls.b_id, digest(cls.b_stored_token), "窗口内 Key", 1,
                    "2026-12-06T01:50:00+00:00", cls.b_stored_token))
        db.commit()
        db.close()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.tmp.cleanup()

    # -- HTTP helpers -------------------------------------------------
    def _req(self, method, path, auth=None, body=None, headers=None, origin=True):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        h = {}
        if auth:
            h["Authorization"] = "Basic " + base64.b64encode(auth.encode()).decode()
        if origin:
            h["Origin"] = f"http://127.0.0.1:{self.port}"
        if headers:
            h.update(headers)
        conn.request(method, path, body=body, headers=h)
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data, dict(resp.getheaders())

    def _get(self, path, auth):
        return self._req("GET", path, auth=auth)

    def _csrf(self, html_text):
        m = re.search(r'name="csrf" value="([^"]+)"', html_text)
        self.assertIsNotNone(m, "no CSRF token on page")
        return m.group(1)

    def _post(self, path, auth, fields, origin=True):
        # fields: list of (name, value); fetch a fresh page for CSRF first.
        # The member keys page carries a CSRF input; the member has no
        # members view, so /user/key must fetch keys, not members.
        view = "keys" if path in {"/user/keys", "/user/key"} else "members"
        _, page, _ = self._get(f"/admin?view={view}", auth)
        csrf = self._csrf(page.decode())
        body = urlencode([("csrf", csrf)] + fields, doseq=True)
        return self._req("POST", path, auth=auth, body=body,
                         headers={"Content-Type": "application/x-www-form-urlencoded"},
                         origin=origin)

    # -- Panel rendering ----------------------------------------------
    def test_admin_members_page_has_bulk_ui_and_no_full_text(self):
        status, body, _ = self._get("/admin?view=members", f"admin:{ADMIN_PASSWORD}")
        self.assertEqual(status, 200)
        html_text = body.decode()
        self.assertIn('id="ks-bulk-members"', html_text)
        self.assertIn('value="bulk_delete_members" disabled', html_text)
        self.assertIn('value="bulk_disable_members" disabled', html_text)
        self.assertIn('value="bulk_enable_members" disabled', html_text)
        self.assertIn('data-select-all="ks-bulk-members"', html_text)
        self.assertIn(f'name="member_ids" value="{self.a_id}"', html_text)
        # No full text anywhere on the page, not even for the stored Key.
        self.assertNotIn("data-copy-full=", html_text)
        self.assertNotIn(self.a_token, html_text)
        self.assertNotIn(self.a_extra, html_text)
        self.assertNotIn(self.stored_token, html_text)
        # Copy buttons fetch on demand; legacy Key falls back to mask.
        self.assertIn(f'data-fetch-key="{self.a_key_id}"', html_text)
        self.assertIn('data-fetch-url="/admin/key"', html_text)
        self.assertIn(f'data-copy-mask="ksm_…{self.legacy_prefix}"', html_text)

    def test_admin_keys_page_no_full_text_fetch_buttons(self):
        status, body, _ = self._get("/admin?view=keys", f"admin:{ADMIN_PASSWORD}")
        self.assertEqual(status, 200)
        html_text = body.decode()
        self.assertIn('id="ks-bulk-keys"', html_text)
        self.assertIn('value="bulk_delete_keys" disabled', html_text)
        self.assertIn('data-select-all="ks-bulk-keys"', html_text)
        self.assertIn(f'name="key_ids" value="{self.a_key_id}"', html_text)
        self.assertNotIn("data-copy-full=", html_text)
        self.assertNotIn(self.a_token, html_text)
        self.assertNotIn(self.a_extra, html_text)
        self.assertNotIn(self.stored_token, html_text)
        self.assertIn(f'data-fetch-key="{self.a_key_id}"', html_text)
        self.assertIn('data-fetch-url="/admin/key"', html_text)
        self.assertIn(f'data-copy-mask="ksm_…{self.legacy_prefix}"', html_text)

    def test_member_keys_page_own_only(self):
        status, body, _ = self._get("/admin?view=keys", "usera:password-A1")
        self.assertEqual(status, 200)
        html_text = body.decode()
        self.assertIn('id="ks-bulk-mykeys"', html_text)
        self.assertIn('value="bulk_delete_keys" disabled', html_text)
        self.assertIn(f'name="key_ids" value="{self.a_key_id}"', html_text)
        self.assertNotIn("data-copy-full=", html_text)
        self.assertNotIn(self.a_extra, html_text)
        self.assertNotIn(self.stored_token, html_text)
        self.assertIn(f'data-fetch-key="{self.a_key_id}"', html_text)
        self.assertIn('data-fetch-url="/user/key"', html_text)
        self.assertNotIn(self.b_key_id, html_text)
        self.assertNotIn(self.b_extra, html_text)
        self.assertNotIn(self.b_token, html_text)

    # -- Single-fetch copy endpoint ------------------------------------
    def test_fetch_key_admin(self):
        # Stored Key (plaintext window): returns the full text once.
        status, body, _ = self._post("/admin/key", f"admin:{ADMIN_PASSWORD}",
                                     [("key_id", self.stored_id)])
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["key"], self.stored_token)
        # New Key (plaintext stored since 2026-12-06 02:21): 200.
        status, body, _ = self._post("/admin/key", f"admin:{ADMIN_PASSWORD}",
                                     [("key_id", self.a_key_id)])
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["key"], self.a_extra)
        # Legacy Key (NULL plaintext): 404, and no text leaks in the body.
        status, body, _ = self._post("/admin/key", f"admin:{ADMIN_PASSWORD}",
                                     [("key_id", self.legacy_id)])
        self.assertEqual(status, 404)
        self.assertNotIn(self.legacy_token.encode(), body)
        # Unknown id: 404. Bad format: 400.
        status, _, _ = self._post("/admin/key", f"admin:{ADMIN_PASSWORD}",
                                  [("key_id", "0" * 16)])
        self.assertEqual(status, 404)
        status, _, _ = self._post("/admin/key", f"admin:{ADMIN_PASSWORD}",
                                  [("key_id", "not-an-id")])
        self.assertEqual(status, 400)
        # No Origin -> 403; bad CSRF -> 403; no auth -> 401; GET -> 404.
        status, _, _ = self._post("/admin/key", f"admin:{ADMIN_PASSWORD}",
                                  [("key_id", self.stored_id)], origin=False)
        self.assertEqual(status, 403)
        raw = urlencode([("csrf", "admin.bad"), ("key_id", self.stored_id)])
        status, _, _ = self._req("POST", "/admin/key", auth=f"admin:{ADMIN_PASSWORD}",
                                 body=raw,
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 403)
        status, _, _ = self._req("POST", "/admin/key", body=raw,
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 401)
        status, _, _ = self._req("GET", "/admin/key", auth=f"admin:{ADMIN_PASSWORD}",
                                 origin=False)
        self.assertEqual(status, 404)

    def test_fetch_key_member(self):
        # Own stored Key: 200.
        status, body, _ = self._post("/user/key", "usera:password-A1",
                                     [("key_id", self.stored_id)])
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["key"], self.stored_token)
        # Another member's stored Key: 403.
        status, body, _ = self._post("/user/key", "usera:password-A1",
                                     [("key_id", self.b_stored_id)])
        self.assertEqual(status, 403)
        self.assertNotIn(self.b_stored_token.encode(), body)
        # Own new Key (plaintext stored since 2026-12-06 02:21): 200.
        status, body, _ = self._post("/user/key", "usera:password-A1",
                                     [("key_id", self.a_key_id)])
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["key"], self.a_extra)
        # Legacy Key (NULL plaintext): 404.
        status, _, _ = self._post("/user/key", "usera:password-A1",
                                  [("key_id", self.legacy_id)])
        self.assertEqual(status, 404)
        # No Origin -> 403; bad CSRF -> 403; GET -> 404.
        status, _, _ = self._post("/user/key", "usera:password-A1",
                                  [("key_id", self.stored_id)], origin=False)
        self.assertEqual(status, 403)
        raw = urlencode([("csrf", "member.bad"), ("key_id", self.stored_id)])
        status, _, _ = self._req("POST", "/user/key", auth="usera:password-A1",
                                 body=raw,
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 403)
        status, _, _ = self._req("GET", "/user/key", auth="usera:password-A1",
                                 origin=False)
        self.assertEqual(status, 404)

    def test_create_key_shows_once_and_stores_plain(self):
        led = self.server.ledger
        status, body, _ = self._post("/user/keys", "usera:password-A1",
                                     [("action", "create_key"), ("name", "once-only")])
        self.assertEqual(status, 200)
        m = re.search(r"新 Key 仅显示一次</strong><br><code>(ksm_[A-Za-z0-9_\-]+)</code>",
                      body.decode())
        self.assertIsNotNone(m, "one-time box missing")
        token = m.group(1)
        # The new Key's plaintext IS stored (owner decision 2026-12-06
        # 02:21), so the single-fetch copy button returns it later.
        kid = [k for k in led.list_keys(self.a_id) if k["label"] == "once-only"][0]["id"]
        self.assertEqual(led.get_key_plain(kid), token)
        # And the token is gone from the Keys list page afterwards.
        status, body, _ = self._get("/admin?view=keys", "usera:password-A1")
        self.assertEqual(status, 200)
        self.assertNotIn(token, body.decode())
        self.assertNotIn("data-copy-full=", body.decode())

    def test_usage_api_never_leaks_plain(self):
        status, body, _ = self._req("GET", "/v1/usage",
                                    headers={"Authorization": "Bearer " + self.a_token},
                                    origin=False)
        self.assertEqual(status, 200)
        self.assertNotIn(self.a_token.encode(), body)
        self.assertNotIn(self.a_extra.encode(), body)

    # -- Bulk actions ---------------------------------------------------
    def test_admin_bulk_disable_enable_keys(self):
        led = self.server.ledger
        kid = led.create_key(self.a_id, "http-toggle")
        kid = [k for k in led.list_keys(self.a_id) if k["label"] == "http-toggle"][0]["id"]
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_disable_keys"), ("key_ids", kid)])
        self.assertEqual(status, 303)
        self.assertEqual([k for k in led.list_keys(self.a_id) if k["id"] == kid][0]["enabled"], 0)
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_enable_keys"), ("key_ids", kid)])
        self.assertEqual(status, 303)
        self.assertEqual([k for k in led.list_keys(self.a_id) if k["id"] == kid][0]["enabled"], 1)

    def test_member_bulk_forged_cross_member_blocked(self):
        led = self.server.ledger
        ka = led.create_key(self.a_id, "http-victim")
        ka = [k for k in led.list_keys(self.a_id) if k["label"] == "http-victim"][0]["id"]
        kb = led.create_key(self.b_id, "http-target")
        kb = [k for k in led.list_keys(self.b_id) if k["label"] == "http-target"][0]["id"]
        status, _, _ = self._post("/user/keys", "usera:password-A1",
                                  [("action", "bulk_delete_keys"),
                                   ("key_ids", ka), ("key_ids", kb)])
        self.assertEqual(status, 303)
        self.assertEqual([k for k in led.list_keys(self.a_id) if k["id"] == ka], [])
        # The forged cross-member id changed nothing.
        self.assertEqual(len([k for k in led.list_keys(self.b_id) if k["id"] == kb]), 1)
        self.assertEqual([k for k in led.list_keys(self.b_id) if k["id"] == kb][0]["enabled"], 1)

    def test_member_bulk_disable_enable_own(self):
        led = self.server.ledger
        ka = led.create_key(self.a_id, "http-self")
        ka = [k for k in led.list_keys(self.a_id) if k["label"] == "http-self"][0]["id"]
        status, _, _ = self._post("/user/keys", "usera:password-A1",
                                  [("action", "bulk_disable_keys"), ("key_ids", ka)])
        self.assertEqual(status, 303)
        self.assertEqual([k for k in led.list_keys(self.a_id) if k["id"] == ka][0]["enabled"], 0)
        status, _, _ = self._post("/user/keys", "usera:password-A1",
                                  [("action", "bulk_enable_keys"), ("key_ids", ka)])
        self.assertEqual(status, 303)
        self.assertEqual([k for k in led.list_keys(self.a_id) if k["id"] == ka][0]["enabled"], 1)

    def test_admin_bulk_delete_members(self):
        led = self.server.ledger
        c_id, _ = led.create("Gamma", 100_000, login="userc", password="password-C1")
        d_id, _ = led.create("Delta", 100_000, login="userd", password="password-D1")
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_delete_members"),
                                   ("member_ids", c_id), ("member_ids", d_id)])
        self.assertEqual(status, 303)
        for mid in (c_id, d_id):
            self.assertEqual(led.get_member(mid)["deleted"], 1)
            self.assertTrue(all(not k["enabled"] for k in led.list_keys(mid)))

    def test_admin_bulk_disable_enable_members(self):
        led = self.server.ledger
        e_id, _ = led.create("Epsilon", 100_000, login="usere", password="password-E1")
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_disable_members"), ("member_ids", e_id)])
        self.assertEqual(status, 303)
        self.assertEqual(led.get_member(e_id)["enabled"], 0)
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_enable_members"), ("member_ids", e_id)])
        self.assertEqual(status, 303)
        self.assertEqual(led.get_member(e_id)["enabled"], 1)

    def test_empty_selection_is_noop(self):
        led = self.server.ledger
        before = len(led.list_keys(self.a_id))
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_disable_keys")])
        self.assertEqual(status, 303)
        self.assertEqual(len(led.list_keys(self.a_id)), before)
        self.assertTrue(all(k["enabled"] for k in led.list_keys(self.a_id)
                            if k["id"] == self.a_init_id))

    def test_bulk_rejects_bad_origin_csrf_id(self):
        # No Origin -> 403 (existing panel Origin rule).
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_disable_keys"),
                                   ("key_ids", self.a_key_id)], origin=False)
        self.assertEqual(status, 403)
        # Bad CSRF -> 403.
        body = urlencode([("csrf", "admin.bad"), ("action", "bulk_disable_keys"),
                          ("key_ids", self.a_key_id)])
        status, _, _ = self._req("POST", "/admin/members", auth=f"admin:{ADMIN_PASSWORD}",
                                 body=body,
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 403)
        # Off-pattern id -> 400.
        status, _, _ = self._post("/admin/members", f"admin:{ADMIN_PASSWORD}",
                                  [("action", "bulk_disable_keys"), ("key_ids", "not-an-id")])
        self.assertEqual(status, 400)
        # No auth -> 401.
        status, _, _ = self._req("POST", "/admin/members", body=body,
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 401)

    def test_healthz_and_404(self):
        status, body, _ = self._req("GET", "/healthz", origin=False)
        self.assertEqual(status, 200)
        self.assertIn(b"prod-real", body)
        status, _, _ = self._req("GET", "/", origin=False)
        self.assertEqual(status, 404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
