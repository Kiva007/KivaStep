"""KivaStep 正式网关：真实 StepFun 上游 + 成员预算账本 + 管理面板。

B1 的壳 + B2 r3 真实上游适配器。成员请求走官方 Step Plan 聊天接口，
按官方价目精算 Credits；断流、缺 usage 或 usage 冲突时留待核对，不猜扣费。
与生产中转、B1 模拟网关并行，不共用状态库，不改 B1 的任何文件。
"""
import argparse
import base64
import binascii
import fcntl
import hashlib
import hmac
import html
import http.client
import json
import math
import os
import re
import secrets
import socket
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from ledger import INT_MAX_BUDGET, Ledger, Rejected
from stepfun_adapter import PLAN_PRICES, PEAK_MODELS, Observation, StepPlan, quote, tokens

MODELS = tuple(PLAN_PRICES)
MAX_BODY = 65536
STOP = "[DONE]"


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()

# Credits 按 B2 r3 的官方价目精算（stepfun_adapter.PLAN_PRICES）。
# quote() 在横跨峰谷边界或超长调用时返回 None，此时用 2 倍上限按同一价目表
# 手工精算，不猜价格。返回 Decimal 字符串（Credits），或 None（无法计价）。
def credits_for(model, counts, start, end):
    if counts is None:
        return None
    value = quote(model, counts, start, end, "standard")
    if value is not None:
        return value
    price = PLAN_PRICES.get(model)
    if price is None:
        return None
    uncached, cached, output = (Decimal(p) for p in price)
    hit = counts["cached_input"] or 0
    with localcontext() as ctx:
        ctx.prec = 64
        total = 2 * ((counts["input"] - hit) * uncached + hit * cached
                     + counts["output"] * output)
    return format(total, "f")


# For media, use the model's full context as a conservative input hold.
# Unlike text, neither the URL length nor the Base64 length bounds visual tokens.
MEDIA_CONTEXT = {
    "step-5": 1_048_576,
    "step-5-preview": 1_048_576,
    "step-3.7-flash": 262_144,
}
MEDIA_TYPES = {"image_url", "video_url"}


def reserve_credits(model, req, limit):
    """Conservative admission estimate, not a provider token count."""
    if limit != req.get("max_tokens"):
        raise ValueError("reservation must use the forwarded output cap")
    messages = req["messages"]
    has_media = False
    for message in messages:
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if not isinstance(part, dict) or not isinstance(part.get("type"), str):
                    raise Rejected(400, "invalid_content_part")
                kind = part["type"]
                if kind in MEDIA_TYPES:
                    has_media = True
                elif kind != "text":
                    raise Rejected(400, "unpriced_content_type")

    if has_media:
        if model not in MEDIA_CONTEXT:
            raise Rejected(400, "media_budget_unsupported")
        input_est = MEDIA_CONTEXT[model]
    else:
        # Count tool schemas, response format and other fields in addition to
        # messages. Use the adapter's JSON encoding plus a templating margin.
        wire_bytes = len(json.dumps(req, allow_nan=False, separators=(",", ":")).encode())
        input_est = wire_bytes + 64 + 16 * (len(messages) + len(req.get("tools", [])))
    uncached, _, output = (Decimal(p) for p in PLAN_PRICES[model])
    with localcontext() as ctx:
        ctx.prec = 64
        estimate = (input_est * uncached + limit * output) * (2 if model in PEAK_MODELS else 1)
    return max(1, math.ceil(estimate))


MAX_REPLY = 1024 * 1024
MAX_EVENT = 65536
MAX_STREAM = 4 * MAX_REPLY
DEFAULT_OUTPUT = 1024
MAX_OUTPUT = 4096

# Global concurrency cap: the official account holds a single Pro
# subscription, so the whole gateway may never have more than 8 requests
# in flight at once, whatever the per-member limits say.
GLOBAL_MAX_CONCURRENCY = 8

# Public panel origin (Dot 02:22): on the public path Nginx forwards the
# browser's Origin untouched and overwrites X-Forwarded-Host with the
# public host, so only this exact origin is accepted there.
PUBLIC_HOST = "api.kivaspace.com"
PUBLIC_ORIGIN = "https://" + PUBLIC_HOST


class ConcurrencyLimiter:
    """In-memory in-flight counters, per member and gateway-wide.

    try_acquire() is checked BEFORE any budget reservation, so a rejected
    request never touches the ledger or the upstream. Every successful
    acquire must be paired with exactly one release() in a finally block;
    release() is defensive against double-release and unknown members."""

    def __init__(self, global_max=GLOBAL_MAX_CONCURRENCY):
        self.global_max = global_max
        self._lock = threading.Lock()
        self._per_member = {}
        self._global = 0

    def try_acquire(self, member_id, member_limit):
        with self._lock:
            if self._global >= self.global_max:
                return False
            if self._per_member.get(member_id, 0) >= member_limit:
                return False
            self._per_member[member_id] = self._per_member.get(member_id, 0) + 1
            self._global += 1
            return True

    def release(self, member_id):
        with self._lock:
            cur = self._per_member.get(member_id, 0)
            if cur > 0:
                if cur == 1:
                    del self._per_member[member_id]
                else:
                    self._per_member[member_id] = cur - 1
                if self._global > 0:
                    self._global -= 1
            # Unknown member or double release: no-op, never drive the
            # global counter negative.

    def counts(self):
        with self._lock:
            return {"global": self._global, "per_member": dict(self._per_member)}

    def counts_for(self, member_id):
        with self._lock:
            return self._per_member.get(member_id, 0)

# Official upstream key: stored ONLY in this file (0600), never in SQLite,
# never logged, never returned whole in any response. It is used for real
# member chat traffic to StepFun and for the connectivity test below.
UPSTREAM_KEY_FILE = Path("/etc/kivastep-prod/stepfun.key")
UPSTREAM_USAGE_URL = "https://api.stepfun.com/step_plan/v1/usage"
UPSTREAM_TIMEOUT = 15
# The upstream front-end rejects Python's default UA; use a browser UA.
UPSTREAM_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")


def read_upstream_key(path):
    try:
        key = path.read_text(encoding="utf-8", errors="strict").strip()
    except (OSError, UnicodeError):
        return None
    return key or None


def upstream_key_tail(key):
    return key[-4:] if key else None


def write_upstream_key(path, key):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    tmp.write_text(key, encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def clear_upstream_key(path):
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def _stamp(ms):
    if type(ms) is int:
        from datetime import datetime, timezone
        return str(datetime.fromtimestamp(ms / 1000, timezone.utc))
    return "未提供"


def _upstream_plan(payload):
    plan = payload.get("plan")
    if isinstance(plan, dict) and isinstance(plan.get("name"), str):
        return plan["name"]
    return "未提供"


def _upstream_expires(payload):
    plan = payload.get("plan")
    if isinstance(plan, dict):
        sub = plan.get("subscription")
        if isinstance(sub, dict):
            return _stamp(sub.get("expires_at_ms"))
    return "未提供"


def _upstream_buckets(payload):
    out = []
    # Dot 规则：quota.credit_buckets 字段存在（哪怕是 [] 或 null）就按新结构
    # 处理，绝不回落显示旧值；只有该嵌套字段本身缺失时，才读顶层旧结构。
    # remaining "0" 是真实零剩余额度，不是没数据（num("0") == 0）。
    quota = payload.get("quota")
    if isinstance(quota, dict) and "credit_buckets" in quota:
        buckets = quota.get("credit_buckets")
    else:
        buckets = payload.get("credit_buckets")
    if isinstance(buckets, list):
        for b in buckets:
            if not isinstance(b, dict):
                continue
            # New shape: total/remaining arrive as digit strings, the bucket
            # is named by "type" (e.g. subscription), no "used" field.
            # Old shape: int limit/used/remaining + "name". Accept both.
            num = lambda v: v if type(v) is int else (int(v) if isinstance(v, str) and v.isdigit() else None)
            total = num(b.get("limit"))
            if total is None:
                total = num(b.get("total"))
            remaining = num(b.get("remaining"))
            used = num(b.get("used"))
            if used is None and total is not None and remaining is not None:
                used = total - remaining
            name = b.get("name") if isinstance(b.get("name"), str) else None
            if name is None:
                name = b.get("type") if isinstance(b.get("type"), str) else "未命名"
            out.append({"name": name,
                        "limit": total, "used": used,
                        "remaining": remaining,
                        "reset": _stamp(b.get("reset_at_ms"))})
    return out


def _http_reason(status):
    return {401: "密钥不对（401）", 403: "被拒绝（403）", 404: "接口不存在（404）",
            429: "请求过于频繁（429）"}.get(status, f"上游返回 {status}")


def test_upstream(key):
    """GET the real upstream usage endpoint only. No chat request, no credits used."""
    started = time.monotonic()
    req = urllib.request.Request(UPSTREAM_USAGE_URL, headers={
        "Authorization": "Bearer " + key,
        "User-Agent": UPSTREAM_UA,
        "Accept": "application/json",
    }, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=UPSTREAM_TIMEOUT) as resp:
            raw = resp.read(MAX_REPLY + 1)
            status = resp.status
    except urllib.error.HTTPError as exc:
        try:
            exc.read()
        except Exception:
            pass
        return {"ok": False, "status": exc.code, "reason": _http_reason(exc.code),
                "latency_ms": int((time.monotonic() - started) * 1000)}
    except urllib.error.URLError as exc:
        reason = exc.reason
        text = "连接超时（15 秒）" if isinstance(reason, TimeoutError) or "timed out" in str(reason) else "网络错误"
        return {"ok": False, "status": None, "reason": text,
                "latency_ms": int((time.monotonic() - started) * 1000)}
    except (TimeoutError, OSError):
        return {"ok": False, "status": None, "reason": "连接超时（15 秒）",
                "latency_ms": int((time.monotonic() - started) * 1000)}
    latency_ms = int((time.monotonic() - started) * 1000)
    if status != 200 or len(raw) > MAX_REPLY:
        return {"ok": False, "status": status, "reason": _http_reason(status),
                "latency_ms": latency_ms}
    try:
        payload = json.loads(raw)
    except (UnicodeError, ValueError):
        return {"ok": False, "status": status, "reason": "响应无法解析",
                "latency_ms": latency_ms}
    if not isinstance(payload, dict):
        return {"ok": False, "status": status, "reason": "响应无法解析",
                "latency_ms": latency_ms}
    return {"ok": True, "status": 200, "reason": "", "latency_ms": latency_ms,
            "plan": _upstream_plan(payload), "buckets": _upstream_buckets(payload),
            "expires": _upstream_expires(payload)}


def usage_breakdown(payload):
    """取上游 usage 报告并校验，返回 B2 tokens() 的计数
    {input, output, cached_input}（另附 total_tokens）。

    缺失、部分或不一致时返回 None：绝不从缺失或部分的 usage 报告推断扣费。"""
    if not isinstance(payload, dict):
        return None
    got = tokens(payload.get("usage"))
    if got is None:
        return None
    return {"prompt_tokens": got["input"], "completion_tokens": got["output"],
            "total_tokens": got["input"] + got["output"],
            "cached_input": got["cached_input"]}


def usage_total(payload):
    breakdown = usage_breakdown(payload)
    return breakdown["total_tokens"] if breakdown else None


def validated(raw):
    try:
        req = json.loads(raw, parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite")))
    except (UnicodeError, ValueError, RecursionError):
        raise Rejected(400, "invalid_json")
    if not isinstance(req, dict) or req.get("model") not in MODELS:
        raise Rejected(400, "unsupported_model")
    if not isinstance(req.get("messages"), list) or not req["messages"] or not all(
        isinstance(m, dict) and isinstance(m.get("role"), str) for m in req["messages"]
    ):
        raise Rejected(400, "invalid_messages")
    for name in ("stream",):
        if name in req and type(req[name]) is not bool:
            raise Rejected(400, "invalid_stream_option")
    if "stream_options" in req and not isinstance(req["stream_options"], dict):
        raise Rejected(400, "invalid_stream_option")
    if "tools" in req and (not isinstance(req["tools"], list) or not all(
        isinstance(t, dict) and t.get("type") == "function" and isinstance(t.get("function"), dict)
        and isinstance(t["function"].get("name"), str) and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", t["function"]["name"])
        for t in req["tools"]
    )):
        raise Rejected(400, "invalid_tools")
    if "max_tokens" in req and "max_completion_tokens" in req:
        raise Rejected(400, "conflicting_output_limits")
    limit = req.get("max_completion_tokens", req.get("max_tokens", DEFAULT_OUTPUT))
    if type(limit) is not int or not 1 <= limit <= MAX_OUTPUT:
        raise Rejected(400, "invalid_output_limit")
    if type(req.get("n", 1)) is not int or req.get("n", 1) != 1:
        raise Rejected(400, "n_must_be_1")
    # Normalize both caller aliases to the one field sent to StepFun.
    req.pop("max_completion_tokens", None)
    req["max_tokens"] = limit
    include_usage = req.get("stream_options", {}).get("include_usage", False)
    if type(include_usage) is not bool:
        raise Rejected(400, "invalid_stream_option")
    try:
        return req, reserve_credits(req["model"], req, limit), include_usage
    except (UnicodeError, ValueError, RecursionError):
        raise Rejected(400, "invalid_json")


class App(ThreadingHTTPServer):
    def __init__(self, port, state, admin_password,
                 upstream_key_file=UPSTREAM_KEY_FILE):
        self.upstream_key_file = upstream_key_file
        self.ledger = Ledger(state)
        self.limiter = ConcurrencyLimiter()
        self.admin_hash = hashlib.sha256(("admin:" + admin_password).encode()).digest()
        self.csrf_secret = secrets.token_bytes(32)
        super().__init__(("127.0.0.1", port), Handler)

    def issue_csrf(self, principal):
        """Form token bound to the principal it was issued for ("admin" or
        "member:<id>"). A page restored from bfcache after an account
        switch still carries the old principal's token, so its forms are
        rejected instead of acting on the new account. The secret is
        per-process: a gateway restart invalidates open pages' tokens,
        which is the safe direction."""
        mac = hmac.new(self.csrf_secret, ("csrf:" + principal).encode(),
                       hashlib.sha256).digest()
        return principal + "." + base64.urlsafe_b64encode(mac).decode().rstrip("=")

    def valid_csrf(self, token, principal):
        try:
            who, mac = token.split(".", 1)
            raw = base64.urlsafe_b64decode(mac + "=" * (-len(mac) % 4))
        except (ValueError, binascii.Error):
            return False
        if who != principal:
            return False
        expect = hmac.new(self.csrf_secret, ("csrf:" + principal).encode(),
                          hashlib.sha256).digest()
        return hmac.compare_digest(raw, expect)

    def handle_error(self, request, client_address):
        # Do not log request headers, content, or exception payloads.
        print("request interrupted or internal error", flush=True)


class Handler(BaseHTTPRequestHandler):
    # Connection-close framing keeps the stream visible until upstream EOF.
    protocol_version = "HTTP/1.0"

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def log_message(self, *_):
        pass

    def begin(self, status, content_type, body_len=None, *, ask_admin=False, ask_member=False, ask_panel=False, rid=None, is_stream=False, nonce=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "same-origin")
        self.send_header("X-Frame-Options", "DENY")
        # CSP nonce (Dot 02:22): only the panel's own script and styles
        # run, no unsafe-inline anywhere. API/JSON responses carry no
        # nonce, so scripts are fully blocked there.
        script_src = f"'nonce-{nonce}'" if nonce else "'none'"
        style_src = f"'nonce-{nonce}'" if nonce else "'none'"
        self.send_header("Content-Security-Policy",
                         f"default-src 'none'; img-src 'self'; script-src {script_src}; style-src {style_src}; connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
        if ask_admin:
            self.send_header("WWW-Authenticate", 'Basic realm="KivaStep B1 local admin", charset="UTF-8"')
        if ask_member:
            self.send_header("WWW-Authenticate", 'Basic realm="KivaStep user panel", charset="UTF-8"')
        if ask_panel:
            self.send_header("WWW-Authenticate", 'Basic realm="KivaStep prod panel", charset="UTF-8"')
        if body_len is not None:
            self.send_header("Content-Length", str(body_len))
        if rid:
            self.send_header("X-Request-ID", rid)
        if is_stream:
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Connection", "close")
        self.end_headers()

    def raw(self, status, body, content_type="application/json", **kwargs):
        self.begin(status, content_type, len(body), **kwargs)
        self.wfile.write(body)

    def error(self, code, msg, **kwargs):
        self.raw(code, encode({"error": {"message": msg, "code": msg}}), **kwargs)

    def redirect_admin(self):
        self.send_response(303)
        self.send_header("Location", "/admin")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def body(self):
        if self.headers.get("Transfer-Encoding"):
            raise Rejected(400, "transfer_encoding_unsupported")
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            raise Rejected(400, "invalid_content_length")
        if size > MAX_BODY:
            raise Rejected(413, "body_too_large")
        if size <= 0:
            raise Rejected(400, "body_required")
        raw = self.rfile.read(size)
        if len(raw) != size:
            raise Rejected(400, "incomplete_body")
        return raw

    def guard_host(self):
        # Do not let an arbitrary DNS name resolve to loopback and read the UI.
        if len(self.headers.get_all("Host", [])) != 1 or not re.fullmatch(
            r"(127\.0\.0\.1|localhost)(:[0-9]{1,5})?", self.headers.get("Host", ""), re.ASCII):
            raise Rejected(403, "local_host_required")

    def require_admin(self):
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Basic ") and len(auth) < 512:
            try:
                hashed = hashlib.sha256(base64.b64decode(auth[6:], validate=True)).digest()
                if hmac.compare_digest(self.server.admin_hash, hashed):
                    return
            except (ValueError, binascii.Error):
                pass
        raise Rejected(401, "admin_login_required")

    def require_member(self):
        """Member panel login: Basic auth, username = the member's registered
        login, password = the member's panel password (pbkdf2-verified by
        Ledger.authenticate_member). An API Key can never log into the
        panel. Returns the member id."""
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Basic ") and len(auth) < 512:
            try:
                decoded = base64.b64decode(auth[6:], validate=True).decode("utf-8")
            except (ValueError, binascii.Error, UnicodeError):
                decoded = None
            if decoded is not None and ":" in decoded:
                username, password = decoded.split(":", 1)
                try:
                    return self.server.ledger.authenticate_member(username, password)
                except Rejected:
                    pass
        raise Rejected(401, "member_login_required")

    def require_unified(self):
        """Single panel entry: one Basic login box serves both roles.

        - Username "admin" + the admin password (compared only as the
          SHA-256 of the decoded credential, same as require_admin) ->
          ("admin", None).
        - Username = a member's registered login + that member's panel
          password (pbkdf2-verified via Ledger.authenticate_member) ->
          ("member", member_id).
        - An API Key as the password is rejected: Keys call the API, they
          never open the panel. Anything else -> 401. No plaintext
          credential is stored or echoed back anywhere."""
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Basic ") and len(auth) < 512:
            try:
                raw = base64.b64decode(auth[6:], validate=True)
                decoded = raw.decode("utf-8")
            except (ValueError, binascii.Error, UnicodeError):
                raw = decoded = None
            if decoded is not None and ":" in decoded:
                if hmac.compare_digest(
                        self.server.admin_hash,
                        hashlib.sha256(raw).digest()):
                    return ("admin", None)
                username, password = decoded.split(":", 1)
                try:
                    mid = self.server.ledger.authenticate_member(username, password)
                except Rejected:
                    mid = None
                if mid is not None:
                    return ("member", mid)
        raise Rejected(401, "panel_login_required")

    def redirect_panel(self):
        # Old member entry (/user, /admin/user) no longer serves a panel:
        # send the browser to the single entry. Nginx rewrites the
        # Location /admin to the public /dashboard-prod path.
        self.send_response(302)
        self.send_header("Location", "/admin")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def member(self):
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            raise Rejected(401, "invalid_member_key")
        token = auth[7:]
        return self.server.ledger.authenticate(token), token

    def logout_page(self):
        # Log out of the panel (HTTP Basic: there is no session cookie).
        # The panel button first fires an XHR with bogus credentials to
        # overwrite the browser's cached credentials, then navigates here.
        # - No (or rejected) credentials -> 401 with WWW-Authenticate, so
        #   the browser pops the login box; cancelling shows this page.
        # - Valid credentials (i.e. the user just answered the login box
        #   after logging out) -> straight to the panel as that account.
        try:
            self.require_unified()
        except Rejected:
            body = ("<!doctype html><html lang=\"zh-CN\"><meta charset=\"utf-8\">"
                    "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">"
                    "<title>\u5df2\u9000\u51fa\u767b\u5f55 \u00b7 KivaStep</title>"
                    "<body><h1>\u5df2\u9000\u51fa\u767b\u5f55</h1>"
                    "<p>\u6d4f\u89c8\u5668\u5df2\u4e22\u5f03\u521a\u624d\u7684\u767b\u5f55"
                    "\u51ed\u8bc1\u3002\u5982\u9700\u7ee7\u7eed\u4f7f\u7528\uff0c\u8bf7"
                    "<a href=\"/admin\">\u91cd\u65b0\u767b\u5f55</a>\u3002</p></body></html>").encode()
            self.begin(401, "text/html; charset=utf-8", len(body), ask_panel=True)
            self.wfile.write(body)
            return
        self.send_response(303)
        self.send_header("Location", "/admin")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        try:
            self.guard_host()
            path = urlsplit(self.path).path
            if path == "/healthz":
                self.raw(200, encode({"status": "ok", "mode": "prod-real"}))
            elif path in {"/logout", "/admin/logout"}:
                self.logout_page()
            elif path in {"/admin", "/admin/"}:
                role, mid = self.require_unified()
                if role == "admin":
                    self.admin_page()
                else:
                    self.user_page(mid)
            elif path in {"/user", "/user/", "/admin/user"}:
                self.redirect_panel()
            elif path == "/v1/models":
                self.member()
                self.raw(200, encode({"object": "list", "data": [
                    {"id": item, "object": "model", "owned_by": "stepfun"}
                    for item in MODELS]}))
            elif path == "/v1/usage":
                mid, _ = self.member()
                self.raw(200, encode(self.server.ledger.summary(mid)))
            else:
                self.error(404, "not_found")
        except Rejected as exc:
            self.error(exc.code, exc.error, ask_admin=(exc.error == "admin_login_required"),
                       ask_member=(exc.error == "member_login_required"),
                       ask_panel=(exc.error == "panel_login_required"))

    def do_POST(self):
        try:
            self.guard_host()
            path = urlsplit(self.path).path
            if path == "/v1/chat/completions":
                mid, token = self.member()
                if self.headers.get_content_type() != "application/json":
                    raise Rejected(415, "expected_json")
                # Concurrency gate, before any budget reservation or upstream
                # call: the member's own in-flight count and the gateway-wide
                # cap (8) are both enforced here. A rejected request is
                # answered 429 by the gateway, never reaches the upstream,
                # and leaves no ledger row and no budget movement.
                member = self.server.ledger.get_member(mid)
                limit = (member or {}).get("concurrency_limit") or 8
                if not self.server.limiter.try_acquire(mid, limit):
                    raise Rejected(429, "concurrency_limit_exceeded")
                try:
                    req, bound, include_usage = validated(self.body())
                    rid = self.server.ledger.reserve(mid, token, req["model"], bound)
                    self.chat(req, mid, rid, include_usage)
                finally:
                    # Released on every exit path: success, stream break,
                    # upstream error, validation/reserve rejection.
                    self.server.limiter.release(mid)
            elif path == "/user/keys":
                self.member_action()
            elif path == "/admin/members":
                self.require_admin()
                self.admin_action()
            else:
                self.error(404, "not_found")
        except Rejected as exc:
            self.error(exc.code, exc.error, ask_admin=(exc.error == "admin_login_required"))

    def chat(self, req, mid, rid, include_usage):
        """Real upstream via B2 StepPlan. settle exactly once per request.

        - Non-stream: complete only when the full JSON object arrived with a
          valid usage report; obs.row() decides settled vs pending.
        - Stream: complete only when a real [DONE] arrived; cumulative usage
          is settled from the last snapshot (r3 logic in stepfun_adapter).
        - Upstream HTTP rejection (4xx/5xx): not charged, reservation released.
        - Network/parse failure or truncation: unknown, held for reconciliation.
        A debit is never inferred from a missing or partial usage report."""
        streamed = req.get("stream", False)
        started = time.monotonic()
        start_dt = datetime.now(timezone.utc)
        key = read_upstream_key(self.server.upstream_key_file)
        if key is None:
            self.server.ledger.finish(rid, "released", latency_ms=0)
            self.error(502, "upstream_key_not_set", rid=rid)
            return
        try:
            adapter = StepPlan(key)
        except ValueError:
            self.server.ledger.finish(rid, "released", latency_ms=0)
            self.error(502, "upstream_key_invalid", rid=rid)
            return
        obs = Observation(rid, mid, req["model"], start_dt)
        settled = False

        def finish_once(complete):
            nonlocal settled
            if settled:
                return
            settled = True
            row = obs.row(datetime.now(timezone.utc), complete=complete,
                          peak_policy="standard")
            latency = int((time.monotonic() - started) * 1000)
            counts = row["usage_tokens"]
            if row["billing_status"] == "estimated" and counts is not None:
                estimate = Decimal(row["estimated_credits"])
                self.server.ledger.finish(
                    rid, "settled", math.ceil(estimate),
                    prompt_tokens=counts["input"],
                    completion_tokens=counts["output"],
                    cached_input_tokens=counts["cached_input"],
                    latency_ms=latency, credits=float(estimate))
            else:
                self.server.ledger.finish(rid, "unknown", latency_ms=latency)

        def release_once():
            nonlocal settled
            if settled:
                return
            settled = True
            self.server.ledger.finish(
                rid, "released",
                latency_ms=int((time.monotonic() - started) * 1000))

        headers_sent = False
        try:
            with adapter.chat(req, obs) as payload:
                if not streamed:
                    # payload is the complete JSON object; usage already
                    # observed by StepPlan.chat via Observation.event.
                    finish_once(True)
                    headers_sent = True
                    self.raw(200, encode(payload), rid=rid)
                    return
                # Stream: forward frame by frame. usage-only frames are hidden
                # from the client unless it asked for usage; accounting still
                # reads them through Observation (r3 cumulative logic).
                headers_sent = True
                self.begin(200, "text/event-stream", rid=rid, is_stream=True)
                for frame in payload:
                    if frame == b"[DONE]":
                        self.wfile.write(b"data: [DONE]\n\n")
                        self.wfile.flush()
                        continue
                    if not include_usage:
                        try:
                            value = json.loads(frame)
                        except (UnicodeError, ValueError):
                            value = None
                        if (isinstance(value, dict) and value.get("usage") is not None
                                and not value.get("choices")):
                            continue
                    self.wfile.write(b"data: " + frame + b"\n\n")
                    self.wfile.flush()
                finish_once(True)
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read(MAX_REPLY + 1)
            except Exception:
                raw = b""
            if not headers_sent:
                release_once()
                status = exc.code if 400 <= exc.code < 600 else 502
                body = raw[:MAX_REPLY] if raw else encode(
                    {"error": {"message": "upstream_error", "code": "upstream_error"}})
                self.raw(status, body, rid=rid)
            else:
                finish_once(False)
        except (OSError, ValueError, http.client.HTTPException, urllib.error.URLError):
            if not headers_sent:
                finish_once(False)
                self.error(502, "upstream_unavailable", rid=rid)
            else:
                finish_once(False)
        finally:
            finish_once(False)

    def _origin_ok(self):
        # Panel write ops require an explicit same-origin Origin (Dot
        # 02:22): missing, literal "null", and cross-site are all
        # rejected. CSRF and ownership checks stay in place. On the public
        # path Nginx forwards the browser's Origin untouched and
        # overwrites X-Forwarded-Host with the public host, so only
        # https://api.kivaspace.com is accepted there. Direct loopback
        # access (isolated verification) must send an Origin matching its
        # own Host. Member API auth is untouched: this check only guards
        # the two panel form endpoints.
        origin = self.headers.get("Origin")
        if not origin or origin == "null":
            return False
        xfh = self.headers.get("X-Forwarded-Host", "")
        if xfh:
            return xfh == PUBLIC_HOST and origin == PUBLIC_ORIGIN
        host = self.headers.get("Host", "")
        return origin in ("http://" + host, "https://" + host)

    def member_action(self):
        """Self-service Key actions for the logged-in member (login +
        password auth, CSRF-checked, same as the admin form). A member may
        only create Keys for, or revoke Keys of, their own account."""
        mid = self.require_member()
        if self.headers.get_content_type() != "application/x-www-form-urlencoded":
            raise Rejected(415, "expected_form")
        if not self._origin_ok():
            raise Rejected(403, "invalid_origin")
        try:
            form = parse_qs(self.body().decode(), max_num_fields=8, strict_parsing=True)
        except (UnicodeError, ValueError):
            raise Rejected(400, "invalid_form")
        if any(len(v) != 1 for v in form.values()):
            raise Rejected(400, "repeated_form_value")

        def field(name):
            return form.get(name, [""])[0]

        if not self.server.valid_csrf(field("csrf"), "member:" + mid):
            raise Rejected(403, "invalid_csrf")
        action = field("action")
        if action == "create_key":
            label = field("label").strip()
            if len(label) > 80:
                raise Rejected(400, "invalid_key_label")
            token = self.server.ledger.create_key(mid, label)
            self.user_page(mid, new_token=token)
            return
        if action == "revoke_key":
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.revoke_key(key_id, member_id=mid)
            self.redirect_admin()
            return
        raise Rejected(400, "invalid_member_action")

    def admin_action(self):
        if self.headers.get_content_type() != "application/x-www-form-urlencoded":
            raise Rejected(415, "expected_form")
        if not self._origin_ok():
            raise Rejected(403, "invalid_origin")
        try:
            form = parse_qs(self.body().decode(), max_num_fields=12, strict_parsing=True)
        except (UnicodeError, ValueError):
            raise Rejected(400, "invalid_form")
        if any(len(v) != 1 for v in form.values()):
            raise Rejected(400, "repeated_form_value")

        def field(name):
            return form.get(name, [""])[0]

        if not self.server.valid_csrf(field("csrf"), "admin"):
            raise Rejected(403, "invalid_csrf")
        action, name, mid = field("action"), field("name").strip(), field("member_id")
        budget = field("budget")
        if action in {"create", "update"}:
            if not re.fullmatch(r"[0-9]{1,13}", budget) or int(budget) > INT_MAX_BUDGET:
                raise Rejected(400, "invalid_budget")
        if action == "create":
            if not 1 <= len(name) <= 80 or any(ord(c) < 32 for c in name):
                raise Rejected(400, "invalid_member_name")
            login = field("login").strip()
            password = field("password")
            conc = field("concurrency_limit")
            if login:
                if not re.fullmatch(r"[A-Za-z0-9_.\-]{1,64}", login) or login.lower() == "admin":
                    raise Rejected(400, "invalid_login")
                if not 8 <= len(password) <= 128:
                    raise Rejected(400, "invalid_password")
            elif password:
                raise Rejected(400, "login_and_password_required")
            if not re.fullmatch(r"[1-8]", conc or ""):
                raise Rejected(400, "invalid_concurrency_limit")
            mid, token = self.server.ledger.create(
                name, int(budget), login=login or None,
                password=password or None, concurrency_limit=int(conc))
            self.admin_page(new_token=token)
            return
        if action == "release":
            # Release a held 'unknown' request: its reservation stops occupying
            # the member's budget. CSRF + admin login already checked above.
            rid = field("request_id")
            if not re.fullmatch(r"[a-f0-9]{32}", rid):
                raise Rejected(400, "invalid_request_id")
            self.server.ledger.release(rid)
            self.redirect_admin()
            return
        if action == "save_upstream_key":
            # Official upstream key: file only, never SQLite, never logged.
            # The input never echoes the stored value back.
            key = field("upstream_key").strip()
            if not 1 <= len(key) <= 512 or any(ord(c) <= 32 or ord(c) == 127 for c in key):
                raise Rejected(400, "invalid_upstream_key")
            write_upstream_key(self.server.upstream_key_file, key)
            self.redirect_admin()
            return
        if action == "clear_upstream_key":
            clear_upstream_key(self.server.upstream_key_file)
            self.redirect_admin()
            return
        if action == "test_upstream":
            # Connectivity test only: GET the official usage endpoint.
            # No chat request, no credits spent. Rendered in-page (no redirect)
            # so the result is visible.
            key = read_upstream_key(self.server.upstream_key_file)
            if key is None:
                result = {"ok": False, "status": None, "reason": "未设置密钥",
                          "latency_ms": 0}
            else:
                result = test_upstream(key)
            self.admin_page(upstream_result=result)
            return
        if action == "set_login":
            login = field("login").strip()
            password = field("password")
            if not re.fullmatch(r"[A-Za-z0-9_.\-]{1,64}", login) or login.lower() == "admin":
                raise Rejected(400, "invalid_login")
            if not 8 <= len(password) <= 128:
                raise Rejected(400, "invalid_password")
            if not re.fullmatch(r"[a-f0-9]{16}", mid):
                raise Rejected(400, "invalid_member_id")
            self.server.ledger.set_login(mid, login, password)
            self.redirect_admin()
            return
        if action == "create_key":
            if not re.fullmatch(r"[a-f0-9]{16}", mid):
                raise Rejected(400, "invalid_member_id")
            token = self.server.ledger.create_key(mid, field("label").strip())
            self.admin_page(new_token=token)
            return
        if action == "revoke_key":
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.revoke_key(key_id)
            self.redirect_admin()
            return
        if action == "delete_member":
            # Admin-only (require_admin already ran in do_POST; a member
            # hitting /admin/members gets 401 there). CSRF + Origin
            # already checked above. Tombstone: the member row stays
            # (deleted=1), their Keys die at once, login is refused,
            # and past call records keep the original name with a
            # '已删除成员' tag in the recent-calls table.
            if not re.fullmatch(r"[a-f0-9]{16}", mid):
                raise Rejected(400, "invalid_member_id")
            self.server.ledger.delete_member(mid)
            self.redirect_admin()
            return
        if not re.fullmatch(r"[a-f0-9]{16}", mid):
            raise Rejected(400, "invalid_member_id")
        if action == "update" and field("enabled") in {"0","1"}:
            conc = field("concurrency_limit")
            if not re.fullmatch(r"[1-8]", conc or ""):
                raise Rejected(400, "invalid_concurrency_limit")
            self.server.ledger.update(mid, budget=int(budget), enabled=int(field("enabled")),
                                      concurrency_limit=int(conc))
        elif action == "rotate":
            token = self.server.ledger.update(mid, rotate=True)
            self.admin_page(new_token=token)
            return
        else:
            raise Rejected(400, "invalid_admin_action")
        self.send_response(303)
        self.send_header("Location", "/admin")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def user_page(self, mid, new_token=None):
        # Member view: only this member's own budget, usage, calls and
        # Keys. No upstream key, no connectivity test, no other members,
        # no management actions of any kind.
        data = self.server.ledger.summary(mid)
        member = data["members"][0] if data["members"] else None
        if member is None:
            raise Rejected(404, "member_not_found")
        counts = self.server.limiter.counts()
        nonce = secrets.token_urlsafe(16)
        page = render_user(member, data, self.server.issue_csrf("member:" + mid),
                           new_token, nonce=nonce,
                           inflight=counts["per_member"].get(mid, 0),
                           global_inflight=counts["global"])
        self.raw(200, page.encode(), "text/html; charset=utf-8", nonce=nonce)

    def admin_page(self, new_token=None, upstream_result=None):
        # Quota section reads the REAL official usage endpoint (one GET, no
        # chat request, no credits spent). When the page is rendered right
        # after an explicit connectivity test, reuse that result.
        key = read_upstream_key(self.server.upstream_key_file)
        if upstream_result is not None:
            quota = upstream_result
        elif key is None:
            quota = None
        else:
            quota = test_upstream(key)
        data = self.server.ledger.summary()
        counts = self.server.limiter.counts()
        nonce = secrets.token_urlsafe(16)
        page = render(data, quota, self.server.issue_csrf("admin"), new_token,
                      key_tail=upstream_key_tail(key), test_result=upstream_result,
                      inflight=counts, nonce=nonce)
        self.raw(200, page.encode(), "text/html; charset=utf-8", nonce=nonce)


USER_STYLE = """
:root{color-scheme:light;--ks-bg:#f4f7fb;--ks-panel:#fff;--ks-line:#e2eaf3;--ks-text:#17243b;--ks-sub:#68778d;--ks-teal:#08a889;--ks-blue:#347ff0;--ks-focus:#e5a52a;--ks-field:#fff}
*,*::before,*::after{box-sizing:border-box}
html{background:var(--ks-bg);scroll-behavior:smooth}
body{margin:0;background:radial-gradient(ellipse at 8% 0,#e5f6f4 0,transparent 35rem),linear-gradient(135deg,#f9fbfe,#f1f5fb);color:var(--ks-text);font:14px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}
.ks-shell{min-height:100vh;display:grid;grid-template-columns:220px minmax(0,1fr)}
.ks-sidebar{position:sticky;top:0;height:100vh;background:rgba(255,255,255,.92);border-right:1px solid var(--ks-line);padding:22px 14px;display:flex;flex-direction:column;gap:24px}
.ks-brand{display:flex;align-items:center;gap:10px;padding:2px 8px 18px;font-size:1.12rem;font-weight:800;color:#17243b}
.ks-brand-mark{width:32px;height:32px;border-radius:10px;background:linear-gradient(135deg,#21c8a7,#347ff0);display:grid;place-items:center;color:#fff;font-size:17px}
.ks-nav{display:grid;gap:6px}.ks-nav a{text-decoration:none;color:#53647c;padding:11px 12px;border-radius:9px;font-weight:650;display:flex;gap:10px;align-items:center}
.ks-nav a:hover,.ks-nav a.active{background:#e9f1ff;color:#246bd1}
.ks-sidebar-foot{margin-top:auto;padding:12px;border:1px solid var(--ks-line);border-radius:10px;color:#718096;font-size:.82rem}
.ks-main{min-width:0;padding:25px clamp(14px,2vw,32px);max-width:1700px;width:100%;margin:0 auto}
main>header{padding:0 0 17px;border-bottom:1px solid var(--ks-line);margin:0 0 15px}
h1,h2,h3{line-height:1.25;overflow-wrap:anywhere;color:#14223a}
h1{font-size:clamp(1.65rem,3vw,2.25rem);letter-spacing:-.035em;margin:.2rem 0 .35rem}
h2{font-size:1.12rem;margin:0 0 .65rem}
p{margin:.35rem 0 .85rem;overflow-wrap:anywhere}header p,small{color:var(--ks-sub)}a{color:#078f79;text-underline-offset:.2em}
section{min-width:0;max-width:100%;background:rgba(255,255,255,.97);padding:clamp(15px,1.8vw,22px);margin:14px 0;border:1px solid var(--ks-line);border-radius:14px;overflow:visible;box-shadow:0 5px 18px #203c5b0b}
aside.ks-once{background:#e8faf5;color:#087d69;border:1px solid #a9e8d8;border-radius:12px;margin:12px 0;padding:14px;overflow-wrap:anywhere}
code{font-family:ui-monospace,SFMono-Regular,Consolas,monospace;overflow-wrap:anywhere;color:#40536d}
.ks-table-scroll{width:100%;max-width:100%;min-width:0;overflow:auto;overscroll-behavior-x:contain;border:1px solid var(--ks-line);border-radius:10px;margin:.8rem 0 .15rem;background:#fff}
.ks-table-scroll table{width:100%;min-width:40rem;margin:0;border-collapse:separate;border-spacing:0;font-size:.86rem;font-variant-numeric:tabular-nums}
.ks-table-scroll table:has(thead tr>:nth-child(9)){min-width:64rem}
.ks-table-scroll thead th{color:#42536d;background:#f1f5fa;white-space:nowrap;font-weight:700}
.ks-table-scroll :is(th,td){padding:.7rem .72rem;text-align:left;border-bottom:1px solid #e8edf4;vertical-align:middle}
.ks-table-scroll tbody tr:nth-child(even){background:#f9fbfd}.ks-table-scroll tbody tr:last-child>*{border-bottom:0}.ks-table-scroll tbody tr:hover{background:#f0f7ff}
.ks-table-scroll code{word-break:normal;white-space:nowrap}
form{max-width:100%;min-width:0;margin:.55rem 0}label{color:var(--ks-sub);font-size:.88rem}
input:not([type=hidden]),select,textarea,button,input[type=submit]{min-height:40px;max-width:100%;margin:.2rem .15rem;padding:.5rem .65rem;border:1px solid #d6e0ec;border-radius:8px;background:var(--ks-field);color:var(--ks-text);font:inherit;box-shadow:0 1px 2px #17243b08}
input[type=number]{width:8rem}input[type=password],input[type=text],input:not([type]){width:min(100%,19rem)}
button,input[type=submit]{background:#eaf3ff;color:#245d9d;border-color:#cbdcf1;font-weight:650;cursor:pointer;transition:background .15s,border-color .15s}
button:hover,input[type=submit]:hover{background:#dcecff;border-color:#a9c9ed}button:active{transform:translateY(1px)}
button[value=create_key]{background:#347ff0;color:#fff;border-color:#347ff0}button[value=create_key]:hover{background:#246bd1}
button[value=revoke_key]{background:#fff;color:#c53e45;border-color:#f1c7ca}button[value=revoke_key]:hover{background:#fff0f1}
button:disabled,input:disabled{opacity:.64;cursor:not-allowed}
:is(a,button,input,select,textarea,.ks-table-scroll):focus-visible{outline:2px solid var(--ks-focus);outline-offset:2px}
.ks-kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:14px 0 18px}
.ks-kpi{background:#fff;border:1px solid var(--ks-line);border-radius:13px;padding:15px 17px;box-shadow:0 5px 18px #203c5b08;min-width:0}
.ks-kpi span{display:block;color:var(--ks-sub);font-size:.84rem}.ks-kpi strong{display:block;font-size:1.35rem;letter-spacing:-.02em;margin-top:3px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
.ks-kpi .ks-kpi-note{font-size:.78rem;font-weight:500;color:var(--ks-sub);letter-spacing:0}
.ks-kpi .ks-kpi-icon{width:34px;height:34px;border-radius:50%;display:grid;place-items:center;background:#edf4ff;color:#347ff0;font-size:17px;margin-bottom:8px}
.ks-status{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;background:#e8faf2;color:#14815d;font-weight:700;font-size:.82rem;white-space:nowrap}
.ks-status.off{background:#fff0ef;color:#b64d4a}.ks-status.pending{background:#fff6e8;color:#a96b12}.ks-status.released{background:#eef1f5;color:#637083}.ks-status.running{background:#edf4ff;color:#2c6ecb}
.warn{display:inline-block;white-space:nowrap;color:#b43e42;background:#fff0ef;border:1px solid #f2cecc;border-radius:999px;padding:.15rem .52rem;margin:.15rem .2rem;font-weight:700}
.ks-progress{height:8px;width:100%;margin-top:8px;accent-color:#20b985}
.ks-title-sep{color:#08a889}.ks-member-head{display:flex;justify-content:space-between;align-items:flex-start;gap:16px;flex-wrap:wrap}
.ks-member-identity{text-align:right;color:#53647c;font-size:.88rem}.ks-member-identity strong{display:inline-flex;background:#edf4ff;color:#245d9d;border-radius:9px;padding:7px 10px}
.ks-logout{background:#fff;color:#b84b49;border-color:#f0d0ce}.ks-logout:hover{background:#fff0ef}
.ks-inline{display:inline}
@media(max-width:1100px){.ks-kpis{grid-template-columns:repeat(3,minmax(0,1fr))}}
@media(max-width:760px){.ks-shell{display:block}.ks-sidebar{position:relative;height:auto;padding:12px;border-right:0;border-bottom:1px solid var(--ks-line);gap:8px}.ks-brand{padding:0 5px 5px}.ks-nav{display:flex;overflow:auto;gap:4px}.ks-nav a{white-space:nowrap;padding:8px 10px}.ks-sidebar-foot{display:none}.ks-main{padding:14px}.ks-kpis{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:570px){.ks-kpis{gap:8px}.ks-kpi{padding:12px}.ks-kpi strong{font-size:1.12rem}section{padding:13px}section>form:not([hidden]){display:grid;gap:.3rem}section>form:not([hidden]) label{display:grid;gap:.25rem}section>form:not([hidden]) :is(input:not([type=hidden]),select,textarea,button){width:100%;margin:.1rem 0}.ks-member-identity{text-align:left}}
"""


def bfcache_script(nonce):
    """The panel's own script (CSP nonce, no unsafe-inline). On pagehide
    it drops one-time Key boxes and hides the whole document, so a
    bfcache snapshot never shows old billing; on a persisted restore it
    stays hidden and reloads, so only the currently logged-in account's
    fresh page appears. Programmatic style changes are not blocked by
    the style-src nonce, so the hide works without unsafe-inline."""
    if not nonce:
        return ""
    return (f'<script nonce="{nonce}">'
            "(function(){"
            "function clearOnce(){document.querySelectorAll('.ks-once').forEach(function(n){n.remove();});}"
            "document.querySelectorAll('form.ks-delete-form').forEach(function(f){"
            "f.addEventListener('submit',function(e){"
            "var n=f.getAttribute('data-member-name')||'';"
            "if(!window.confirm('确定要删除成员「'+n+'」吗？该成员的全部 Key 立即失效，登录禁用；过去的调用记录保留原名、带已删除标记。')){e.preventDefault();}"
            "});});"
            "function hide(){document.documentElement.style.display='none';}"
            "window.addEventListener('pagehide',function(){clearOnce();hide();});"
            "window.addEventListener('pageshow',function(e){"
            "if(e.persisted){clearOnce();hide();location.reload();}"
            "else{document.documentElement.style.display='';}});"
            "document.querySelectorAll('.ks-logout').forEach(function(b){""b.addEventListener('click',function(){""var p=location.pathname;var n=p.length;if(n>1&&p.charAt(n-1)==='/'){p=p.slice(0,n-1);}""var lurl=(p==='/admin'||p==='/dashboard')?p+'/logout':'/logout';""var done=false;var once=function(){if(!done){done=true;location.href=lurl;}};""try{var x=new XMLHttpRequest();""x.open('GET',lurl,true,'logout','logout-'+Math.random().toString(36).slice(2));""x.timeout=3000;x.onload=once;x.onerror=once;x.ontimeout=once;x.send();""setTimeout(once,3500);}catch(e){once();}""});});""})();</script>")


def render_user(member, data, csrf="", new_token=None, inflight=0, global_inflight=0, nonce=""):
    """Member panel: own budget/usage, own Keys, and own calls only."""
    esc = lambda v: html.escape(str(v), quote=True)
    hidden = f'<input type="hidden" name="csrf" value="{esc(csrf)}">'
    token_box = (f'<aside class="ks-once"><strong>新 Key 仅显示一次</strong><br><code>{esc(new_token)}</code><br>'
                 f'请妥善保存，刷新后不再显示。</aside>') if new_token else ""
    key_rows = []
    for key in data.get("keys", []):
        status = "启用" if key["enabled"] else "已作废"
        status_class = "on" if key["enabled"] else "off"
        revoke = "—"
        if key["enabled"]:
            revoke = (f"""<form method="post" action="/user/keys" class="ks-inline">{hidden}"""
                      f"""<input type="hidden" name="key_id" value="{esc(key['id'])}">"""
                      f"""<button name="action" value="revoke_key">作废</button></form>""")
        key_rows.append(f"""<tr><td><code>ksm_…{esc(key['key_prefix'])}</code></td><td>{esc(key['label'] or '—')}</td>
<td>{esc(key['created_at'])}</td><td><span class="ks-status {status_class}">{status}</span></td><td>{revoke}</td></tr>""")
    labels = {"settled": "已结算", "unknown": "待核对", "released": "已释放", "inflight": "处理中"}
    status_classes = {"settled": "on", "unknown": "pending", "released": "released", "inflight": "running"}
    remaining = max(0, member["budget"] - member["consumed"] - member["held_unknown"] - member["inflight"])
    used = member["consumed"] + member["held_unknown"] + member["inflight"]
    pct = (used / member["budget"] * 100) if member["budget"] else 0
    pct_bar = min(100, pct)  # 进度条宽度封顶 100%，文字显示真实比例
    warn = f'<strong class="warn">⚠ 已用 {pct:.0f}%</strong>' if pct >= 80 else ""
    status = ["停用", "启用"][member["enabled"]]
    status_class = "on" if member["enabled"] else "off"
    rows = []
    for row in data["recent"]:
        num = lambda v: f"{v:,}" if v is not None else "—"
        credits = f"{row['credits']:g}" if row.get("credits") is not None else "—"
        latency = f"{row['latency_ms']:,} ms" if row.get("latency_ms") is not None else "—"
        rows.append(f"""<tr><td>{esc(row['at'])}</td><td>{esc(row['model'])}</td>
<td><span class="ks-status {status_classes[row['status']]}">{labels[row['status']]}</span></td>
<td>{row['reserved']:,}</td><td>{esc(row['consumed'] if row['consumed'] is not None else '—')}</td>
<td>{num(row.get('prompt_tokens'))}</td><td>{num(row.get('cached_input_tokens'))}</td><td>{num(row.get('completion_tokens'))}</td>
<td>{latency}</td><td>{credits}</td><td><code>{esc(row['id'])}</code></td></tr>""")
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>KivaStep 正式网关 · 我的用量</title>
<link rel="icon" href="/favicon.ico">
<style nonce="{nonce}">{USER_STYLE}</style>
<div class="ks-shell"><aside class="ks-sidebar"><div class="ks-brand"><span class="ks-brand-mark">◆</span><span>KivaStep</span></div>
<nav class="ks-nav" aria-label="成员面板导航"><a class="active" href="#top">⌂　我的用量</a><a href="#keys">⚿　我的 Key</a><a href="#calls">▦　调用记录</a></nav>
<div class="ks-sidebar-foot">KivaStep<br>AI Gateway · Member</div></aside>
<main class="ks-main" id="top"><header><div class="ks-member-head"><div><h1>我的用量</h1><p>只显示你自己的预算、调用记录与 Key。预算与设置只读，不能改；Key 可以自建与作废。待核对的调用请联系管理员处理。</p></div>
<div class="ks-member-identity"><strong>● 成员：{esc(member['name'])}</strong><div>ID：{esc(member['id'])}</div><button type="button" class="ks-logout" title="退出当前账号">退出登录</button></div></div></header>
{token_box}
<section id="budget"><h2>我的月度预算</h2><p>周期：{esc(data['period_utc'])}（UTC），单位为 Credits（按官方价目精算，结算取整到 1）。预算使用达 80% 以上时标红提醒。并发上限与所有 Key 共用：名下全部 Key 的在途请求加起来不能超过该上限，全网关在途总数不超过 8。</p>
<div class="ks-kpis">
<div class="ks-kpi"><div class="ks-kpi-icon">◉</div><span>状态</span><strong><span class="ks-status {status_class}">{status}</span></strong></div>
<div class="ks-kpi"><div class="ks-kpi-icon">▱</div><span>月预算</span><strong>{member['budget']:,}</strong><span class="ks-kpi-note">Credits</span></div>
<div class="ks-kpi"><div class="ks-kpi-icon">✓</div><span>已结算</span><strong>{member['consumed']:,}</strong><span class="ks-kpi-note">Credits</span></div>
<div class="ks-kpi"><div class="ks-kpi-icon">⌛</div><span>待核对保留</span><strong>{member['held_unknown']:,}</strong><span class="ks-kpi-note">Credits</span></div>
<div class="ks-kpi"><div class="ks-kpi-icon">↻</div><span>在途</span><strong>{member['inflight']:,}</strong><span class="ks-kpi-note">Credits</span></div>
<div class="ks-kpi"><div class="ks-kpi-icon">◌</div><span>可用预算 {warn}</span><strong>{remaining:,}</strong><span class="ks-kpi-note">Credits · 已用 {pct:.1f}%</span><progress class="ks-progress" max="100" value="{pct_bar:.1f}"> {pct:.1f}% </progress></div>
<div class="ks-kpi"><div class="ks-kpi-icon">▰</div><span>并发上限</span><strong>{member['concurrency_limit']}</strong><span class="ks-kpi-note">当前在途：{inflight}（全局 {global_inflight} / 8）</span></div>
</div>
<div class="ks-table-scroll" tabindex="0" role="region" aria-label="我的月度预算明细（可横向滚动）"><table><thead><tr><th>状态</th><th>月预算</th><th>已结算</th><th>待核对保留</th><th>在途</th><th>可用预算</th><th>并发上限</th><th>当前在途</th></tr></thead>
<tbody><tr><td><span class="ks-status {status_class}">{status}</span></td><td>{member['budget']:,}</td><td>{member['consumed']:,}</td><td>{member['held_unknown']:,}</td><td>{member['inflight']:,}</td><td>{remaining:,}{warn}</td><td>{member['concurrency_limit']}</td><td>{inflight}（全局 {global_inflight} / 8）</td></tr></tbody></table></div></section>
<section id="keys"><h2>我的 Key</h2><p>自建 Key 立即生效，可用于调用 API；只显示一次明文，刷新后不再显示。作废后该 Key 立即失效。</p>
<form method="post" action="/user/keys">{hidden}<label>新 Key 备注 <input name="label" maxlength="80" placeholder="如：本地测试"></label>
<button name="action" value="create_key">新建 Key</button></form>
<div class="ks-table-scroll" tabindex="0" role="region" aria-label="我的 Key（可横向滚动）"><table><thead><tr><th>Key（前缀）</th><th>备注</th><th>创建时间</th><th>状态</th><th>操作</th></tr></thead>
<tbody>{''.join(key_rows) or '<tr><td colspan="5">没有 Key</td></tr>'}</tbody></table></div></section>
<section id="calls"><h2>最近 30 条调用</h2><p>输入 / 输出 tokens 与耗时按真实上游 usage 记录。缓存命中 tokens 已包含在输入中；0 表示未命中，— 表示无记录。Credits 列按官方价格换算填入。</p>
<div class="ks-table-scroll" tabindex="0" role="region" aria-label="我的最近调用（可横向滚动）"><table><thead><tr><th>时间</th><th>模型</th><th>状态</th><th>预留</th><th>结算</th><th>输入</th><th>缓存命中</th><th>输出</th><th>耗时</th><th>Credits</th><th>请求 ID</th></tr></thead>
<tbody>{''.join(rows) or '<tr><td colspan="11">没有调用</td></tr>'}</tbody></table></div></section>
</main></div>{bfcache_script(nonce)}</html>"""


def render(data, quota, csrf, new_token, key_tail=None, test_result=None, inflight=None, nonce=""):
    esc = lambda v: html.escape(str(v), quote=True)
    hidden = f'<input type="hidden" name="csrf" value="{esc(csrf)}">'
    token_box = f'<aside class="ks-once">Key 仅显示一次： <code>{esc(new_token)}</code><br>请勿发群聊。<a href="/admin">返回后台</a></aside>' if new_token else ""
    keys_by_member = {}
    for key in data.get("keys", []):
        keys_by_member.setdefault(key["member_id"], []).append(key)
    inflight = inflight or {}
    per_member_live = inflight.get("per_member", {})
    rows = []
    for member in data["members"]:
        mid = esc(member["id"])
        status = ["停用", "启用"][member["enabled"]]
        remaining = max(0, member["budget"] - member["consumed"] - member["held_unknown"] - member["inflight"])
        used = member["consumed"] + member["held_unknown"] + member["inflight"]
        pct = (used / member["budget"] * 100) if member["budget"] else 0
        warn = f' <strong class="warn">⚠ 已用 {pct:.0f}%</strong>' if pct >= 80 else ""
        if member.get("login"):
            login_html = f"账号：{esc(member['login'])}"
        else:
            login_html = '<strong class="warn">⚠ 未设登录账号</strong>'
        live = per_member_live.get(member["id"], 0)
        key_items = []
        for key in keys_by_member.get(member["id"], []):
            kstatus = "启用" if key["enabled"] else "已作废"
            revoke = ""
            if key["enabled"]:
                revoke = (f""" <form method="post" action="/admin/members" class="ks-inline">{hidden}"""
                          f"""<input type="hidden" name="key_id" value="{esc(key['id'])}">"""
                          f"""<button name="action" value="revoke_key">作废</button></form>""")
            key_items.append(f"<li><code>ksm_…{esc(key['key_prefix'])}</code> {esc(key['label'] or '—')} · {esc(key['created_at'])} · {kstatus}{revoke}</li>")
        keys_html = f"<ul>{''.join(key_items)}</ul>" if key_items else "<p>没有 Key</p>"
        rows.append(f"""<tr><th scope="row">{esc(member['name'])}<small>{mid}</small><small>{login_html}</small></th>
<td>{status}</td><td>{member['consumed']:,}</td><td>{member['held_unknown']:,} / {member['inflight']:,}</td><td>{remaining:,}{warn}</td>
<td>{member['concurrency_limit']}（在途 {live}）</td>
<td><form method="post" action="/admin/members">{hidden}<input type="hidden" name="member_id" value="{mid}">
<label>预算 <input name="budget" type="number" min="0" max="{INT_MAX_BUDGET}" required value="{member['budget']}"></label>
<label>并发上限 <input name="concurrency_limit" type="number" min="1" max="8" required value="{member['concurrency_limit']}"></label>
<label>状态 <select name="enabled"><option value="1" {'selected' if member['enabled'] else ''}>启用</option>
<option value="0" {'selected' if not member['enabled'] else ''}>停用</option></select></label>
<button name="action" value="update">保存</button>
<button name="action" value="rotate" formnovalidate>轮换 Key（作废全部旧 Key）</button></form>
<form method="post" action="/admin/members">{hidden}<input type="hidden" name="member_id" value="{mid}">
<label>登录账号 <input name="login" maxlength="64" placeholder="成员登录账号" value="{esc(member.get('login') or '')}"></label>
<label>登录密码 <input name="password" type="password" autocomplete="new-password" minlength="8" maxlength="128" placeholder="至少 8 位"></label>
<button name="action" value="set_login">设置账号密码</button></form>
<form method="post" action="/admin/members">{hidden}<input type="hidden" name="member_id" value="{mid}">
<label>新 Key 备注 <input name="label" maxlength="80" placeholder="如：备用"></label>
<button name="action" value="create_key">为该成员新建 Key</button></form>
<form method="post" action="/admin/members" class="ks-delete-form" data-member-name="{esc(member['name'])}">{hidden}<input type="hidden" name="member_id" value="{mid}">
<button name="action" value="delete_member">删除成员</button></form>
{keys_html}</td></tr>""")
    recent = []
    labels = {"settled":"已结算","unknown":"待核对","released":"已释放","inflight":"处理中"}
    for row in data["recent"]:
        num = lambda v: f"{v:,}" if v is not None else "—"
        credits = f"{row['credits']:g}" if row.get("credits") is not None else "—"
        latency = f"{row['latency_ms']:,} ms" if row.get("latency_ms") is not None else "—"
        release_btn = ""
        if row["status"] == "unknown":
            release_btn = (f"""<form method="post" action="/admin/members">{hidden}"""
                f"""<input type="hidden" name="request_id" value="{esc(row['id'])}">"""
                f"""<button name="action" value="release">释放</button></form>""")
        name_html = esc(row['name'])
        if row.get('deleted'):
            name_html += ' <span class="ks-del">已删除成员</span>'
        recent.append(f"""<tr><td>{esc(row['at'])}</td><td>{name_html}</td><td>{esc(row['model'])}</td>
<td>{labels[row['status']]}</td><td>{row['reserved']:,}</td><td>{esc(row['consumed'] if row['consumed'] is not None else '—')}</td>
<td>{num(row.get('prompt_tokens'))}</td><td>{num(row.get('cached_input_tokens'))}</td><td>{num(row.get('completion_tokens'))}</td>
<td>{latency}</td><td>{credits}</td>
<td><code>{esc(row['id'])}</code></td><td>{release_btn}</td></tr>""")
    if quota is None:
        quota_html = "<p>上游官方密钥未设置，先在下方保存密钥再查看官方额度。</p>"
    elif not quota["ok"]:
        code = f"状态码 {quota['status']}" if quota["status"] else "无状态码"
        quota_html = (f"<p><strong>官方额度读取失败：</strong>{esc(code)} · {esc(quota['reason'])}"
                      f" · 耗时 {quota['latency_ms']:,} ms。未沿用旧值。<a href='/admin'>重试查询</a></p>")
    else:
        num = lambda v: f"{v:,}" if type(v) is int else "—"
        bucket_rows = "".join(f"""<tr><th scope="row">{esc(b['name'])}</th><td>{num(b['limit'])}</td>"""
                             f"""<td>{num(b['used'])}</td><td>{num(b['remaining'])}</td>"""
                             f"""<td>{esc(b['reset'])}</td></tr>""" for b in quota["buckets"])
        buckets_html = (f"""<div class="ks-table-scroll" tabindex="0" role="region" aria-label="上游官方额度（可横向滚动）"><table><thead><tr><th>额度桶</th><th>总额</th><th>已用</th><th>剩余</th>"""
                        f"""<th>重置时间</th></tr></thead><tbody>{bucket_rows}</tbody></table></div>"""
                        if bucket_rows else "<p>官方未返回额度桶。</p>")
        quota_html = (f"<p>套餐：{esc(quota['plan'])} · 订阅到期：{esc(quota['expires'])}"
                      f" · 耗时 {quota['latency_ms']:,} ms · <a href='/admin'>刷新</a></p>{buckets_html}")
    key_status = f"已设置（尾号 …{esc(key_tail)}）" if key_tail else "未设置"
    if test_result is None:
        test_html = "<p>尚未测试。测试只调用官方额度接口，不发聊天请求、不消耗调用额度。</p>"
    elif not test_result["ok"]:
        code = f"状态码 {test_result['status']}" if test_result["status"] else "无状态码"
        test_html = (f"<p><strong>连通失败：</strong>{esc(code)} · {esc(test_result['reason'])}"
                     f" · 耗时 {test_result['latency_ms']:,} ms</p>")
    else:
        num = lambda v: f"{v:,}" if type(v) is int else "—"
        bucket_rows = "".join(f"""<tr><th scope="row">{esc(b['name'])}</th><td>{num(b['limit'])}</td>"""
                             f"""<td>{num(b['used'])}</td><td>{num(b['remaining'])}</td>"""
                             f"""<td>{esc(b['reset'])}</td></tr>""" for b in test_result["buckets"])
        buckets_html = (f"""<div class="ks-table-scroll" tabindex="0" role="region" aria-label="StepFun 连通性额度明细（可横向滚动）"><table><thead><tr><th>额度桶</th><th>总额</th><th>已用</th><th>剩余</th>"""
                        f"""<th>重置时间</th></tr></thead><tbody>{bucket_rows}</tbody></table></div>"""
                        if bucket_rows else "<p>官方未返回额度桶。</p>")
        test_html = (f"<p><strong>连通成功</strong> · 套餐：{esc(test_result['plan'])}"
                     f" · 订阅到期：{esc(test_result['expires'])}"
                     f" · 耗时 {test_result['latency_ms']:,} ms</p>{buckets_html}")
    member_count = len(data["members"])
    settled_total = sum(m["consumed"] for m in data["members"])
    held_total = sum(m["held_unknown"] + m["inflight"] for m in data["members"])
    global_live = inflight.get("global", 0)
    key_html = f"""<section id="upstream"><h2>上游官方密钥</h2><p>状态：{key_status}</p>
<p>此密钥就是成员请求的真实上游凭证：成员请求用它调用官方 StepFun，并按官方价目精算 Credits、消耗官方额度。密钥只存文件，不进数据库、不写日志、不在任何响应里返回完整值。</p>
<form method="post" action="/admin/members">{hidden}
<label>官方密钥 <input name="upstream_key" type="password" autocomplete="new-password" maxlength="512" placeholder="粘贴 StepFun 官方 key" required></label>
<button name="action" value="save_upstream_key">保存密钥</button>
<button name="action" value="clear_upstream_key" formnovalidate>清除密钥</button></form>
<form method="post" action="/admin/members">{hidden}<button name="action" value="test_upstream">测试连通性</button></form>
{test_html}</section>"""
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>KivaStep 正式网关管理台</title>
<link rel="icon" href="/favicon.ico">
<style nonce="{nonce}">

:root{{--ks-bg:#f4f7fb;--ks-panel:#fff;--ks-line:#e1e8f1;--ks-text:#17243b;--ks-sub:#68778d;--ks-teal:#08a889;--ks-focus:#e5a52a;--ks-field:#fff}}
*,*::before,*::after{{box-sizing:border-box}}
html{{background:var(--ks-bg);scroll-behavior:smooth}}
body{{margin:0;background:radial-gradient(ellipse at 8% 0,#e3f7f3 0,transparent 34rem),linear-gradient(135deg,#f8fafc,#f1f5fb);color:var(--ks-text);font:14px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}}
.ks-shell{{min-height:100vh;display:grid;grid-template-columns:220px minmax(0,1fr)}}
.ks-sidebar{{position:sticky;top:0;height:100vh;background:rgba(255,255,255,.92);border-right:1px solid var(--ks-line);padding:22px 14px;display:flex;flex-direction:column;gap:24px}}
.ks-brand{{display:flex;align-items:center;gap:10px;padding:2px 8px 18px;font-size:1.12rem;font-weight:800;color:#17243b}}
.ks-brand-mark{{width:32px;height:32px;border-radius:10px;background:linear-gradient(135deg,#21c8a7,#0b9cbb);display:grid;place-items:center;color:#fff;font-size:17px}}
.ks-nav{{display:grid;gap:6px}}.ks-nav a{{text-decoration:none;color:#53647c;padding:11px 12px;border-radius:9px;font-weight:650;display:flex;gap:10px;align-items:center}}
.ks-nav a:hover,.ks-nav a:first-child{{background:#e6f8f4;color:#078d77}}
.ks-sidebar-foot{{margin-top:auto;padding:12px;border:1px solid var(--ks-line);border-radius:10px;color:#718096;font-size:.82rem}}
.ks-main{{min-width:0;padding:25px clamp(14px,2vw,32px);max-width:1700px;width:100%;margin:0 auto}}
main>header{{padding:0 0 17px;border-bottom:1px solid var(--ks-line);margin:0 0 15px}}
h1,h2,h3{{line-height:1.25;overflow-wrap:anywhere;color:#14223a}}
h1{{font-size:clamp(1.65rem,3vw,2.25rem);letter-spacing:-.035em;margin:.2rem 0 .35rem}}
h2{{font-size:1.12rem;margin:0 0 .65rem}}
p{{margin:.35rem 0 .85rem;overflow-wrap:anywhere}}header p,small{{color:var(--ks-sub)}}a{{color:#078f79;text-underline-offset:.2em}}
section{{min-width:0;max-width:100%;background:rgba(255,255,255,.97);padding:clamp(15px,1.8vw,22px);margin:14px 0;border:1px solid var(--ks-line);border-radius:14px;overflow:visible;box-shadow:0 5px 18px #203c5b0b}}
aside{{background:#e8faf5;color:#087d69;border:1px solid #a9e8d8;border-radius:12px;margin:12px 0;padding:14px;overflow-wrap:anywhere}}
code{{font-family:ui-monospace,SFMono-Regular,Consolas,monospace;overflow-wrap:anywhere;color:#40536d}}
.ks-table-scroll{{width:100%;max-width:100%;min-width:0;overflow:auto;overscroll-behavior-x:contain;border:1px solid var(--ks-line);border-radius:10px;margin:.8rem 0 .15rem;background:#fff}}
.ks-table-scroll table{{width:100%;min-width:40rem;margin:0;border-collapse:separate;border-spacing:0;font-size:.86rem;font-variant-numeric:tabular-nums}}
.ks-table-scroll table:has(thead tr>:nth-child(9)){{min-width:64rem}}
.ks-table-scroll thead th{{color:#42536d;background:#f1f5fa;white-space:nowrap;font-weight:700}}
.ks-table-scroll :is(th,td){{padding:.7rem .72rem;text-align:left;border-bottom:1px solid #e8edf4;vertical-align:middle}}
.ks-table-scroll tbody tr:nth-child(even){{background:#f9fbfd}}.ks-table-scroll tbody tr:last-child>*{{border-bottom:0}}.ks-table-scroll tbody tr:hover{{background:#f0faf7}}
.ks-table-scroll code{{word-break:normal;white-space:nowrap}}
form{{max-width:100%;min-width:0;margin:.55rem 0}}label{{color:var(--ks-sub);font-size:.88rem}}
input:not([type=hidden]),select,textarea,button,input[type=submit]{{min-height:40px;max-width:100%;margin:.2rem .15rem;padding:.5rem .65rem;border:1px solid #d6e0ec;border-radius:8px;background:var(--ks-field);color:var(--ks-text);font:inherit;box-shadow:0 1px 2px #17243b08}}
input[type=number]{{width:8rem}}input[type=password],input[type=text],input:not([type]){{width:min(100%,19rem)}}
button,input[type=submit]{{background:#eaf3ff;color:#245d9d;border-color:#cbdcf1;font-weight:650;cursor:pointer;transition:background .15s}}
button:hover,input[type=submit]:hover{{background:#dcecff;border-color:#a9c9ed}}
button[value=create],button[value=create_key],button[value=save_upstream_key]{{background:#08ae8d;color:#fff;border-color:#08ae8d}}
button[value=create]:hover,button[value=create_key]:hover,button[value=save_upstream_key]:hover{{background:#079779}}
button[value=release],button[value=clear_upstream_key],button[value=delete_member]{{background:#fff1f0;color:#b84b49;border-color:#f0d0ce}}
button:disabled,input:disabled{{opacity:.64;cursor:not-allowed}}
:is(a,button,input,select,textarea,.ks-table-scroll):focus-visible{{outline:2px solid var(--ks-focus);outline-offset:2px}}
small{{display:block}}.ks-inline{{display:inline}}
.ks-logout{{background:#fff;color:#b84b49;border-color:#f0d0ce}}.ks-logout:hover{{background:#fff0ef}}
.warn{{display:inline-block;white-space:nowrap;color:#b43e42;background:#fff0ef;border:1px solid #f2cecc;border-radius:999px;padding:.15rem .52rem;margin:.15rem .2rem;font-weight:700}}
.ks-del{{display:inline-block;white-space:nowrap;color:#5b6b7f;background:#eef2f7;border:1px solid #d3dce6;border-radius:999px;padding:.05rem .45rem;margin-left:.35rem;font-size:.8rem;font-weight:600}}
.ks-kpis{{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:13px;margin:14px 0 18px}}
.ks-kpi{{background:#fff;border:1px solid var(--ks-line);border-radius:13px;padding:15px 17px;box-shadow:0 5px 18px #203c5b08}}
.ks-kpi span{{display:block;color:var(--ks-sub);font-size:.84rem}}.ks-kpi strong{{display:block;font-size:1.4rem;letter-spacing:-.02em;margin-top:3px;font-variant-numeric:tabular-nums}}
.ks-create{{display:grid;grid-template-columns:repeat(5,minmax(120px,1fr)) auto;gap:9px;align-items:end;background:#f7fafc;border:1px solid #e7edf4;border-radius:11px;padding:12px;margin:.8rem 0}}
.ks-create label{{display:grid;gap:4px}}.ks-create input{{width:100%!important;margin:0!important}}
.ks-create button{{white-space:nowrap;margin:0}}
.ks-members td:last-child{{min-width:390px}}.ks-members td:last-child form{{display:flex;flex-wrap:wrap;align-items:center;gap:5px;padding:7px 0;border-bottom:1px solid #edf1f6}}
.ks-members td:last-child form:last-of-type{{border-bottom:0}}.ks-members td:last-child label{{display:inline-flex;align-items:center;gap:4px;flex-wrap:wrap}}
.ks-members td:last-child input,.ks-members td:last-child select{{width:auto;min-width:100px;margin:2px}}
.ks-members td:last-child ul{{margin:.5rem 0;padding-left:1.2rem;color:#64748b}}.ks-members td:last-child li{{margin:.3rem 0;overflow-wrap:anywhere}}
.ks-two-col{{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.1fr);gap:14px;align-items:stretch}}
.ks-two-col>section{{margin:0;min-width:0}}.ks-status{{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;background:#e8faf2;color:#14815d;font-weight:700;font-size:.82rem}}
.ks-status.off{{background:#fff0ef;color:#b64d4a}}
@media(max-width:1100px){{.ks-shell{{grid-template-columns:190px minmax(0,1fr)}}.ks-create{{grid-template-columns:repeat(3,minmax(120px,1fr))}}.ks-two-col{{grid-template-columns:1fr}}}}
@media(max-width:760px){{.ks-shell{{display:block}}.ks-sidebar{{position:relative;height:auto;padding:12px;border-right:0;border-bottom:1px solid var(--ks-line);gap:8px}}.ks-brand{{padding:0 5px 5px}}.ks-nav{{display:flex;overflow:auto;gap:4px}}.ks-nav a{{white-space:nowrap;padding:8px 10px}}.ks-sidebar-foot{{display:none}}.ks-main{{padding:14px}}.ks-kpis{{grid-template-columns:repeat(2,minmax(0,1fr))}}}}
@media(max-width:570px){{.ks-create{{grid-template-columns:1fr 1fr}}.ks-create label{{min-width:0}}.ks-create button{{grid-column:1/-1;width:100%}}section{{padding:13px}}section>form:not([hidden]){{display:grid;gap:.3rem}}section>form:not([hidden]) label{{display:grid;gap:.25rem}}section>form:not([hidden]) :is(input:not([type=hidden]),select,textarea,button){{width:100%;margin:.1rem 0}}.ks-members td:last-child{{min-width:320px}}}}

</style>
<div class="ks-shell"><aside class="ks-sidebar"><div class="ks-brand"><span class="ks-brand-mark">◆</span><span>KivaStep</span></div><nav class="ks-nav" aria-label="管理台导航"><a href="#top">⌂　总览</a><a href="#members">♧　成员与预算</a><a href="#upstream">⚿　上游官方密钥</a><a href="#quota">▤　上游官方额度</a><a href="#calls">▦　调用记录</a></nav><div class="ks-sidebar-foot">KivaStep<br>AI Gateway · Admin</div></aside><main class="ks-main" id="top"><header><h1>KivaStep 正式网关管理台</h1><p>真实 StepFun 上游。成员请求调用官方 Step Plan 接口、按官方价目精算 Credits；断流或缺 usage 时留待核对，不猜扣费。</p><button type="button" class="ks-logout" title="退出当前账号">退出登录</button></header>
{token_box}
<div class="ks-kpis"><div class="ks-kpi"><span>成员总数</span><strong>{member_count}</strong></div><div class="ks-kpi"><span>本月已结算</span><strong>{settled_total:,} <small>Credits</small></strong></div><div class="ks-kpi"><span>待核对 / 在途</span><strong>{held_total:,} <small>Credits</small></strong></div><div class="ks-kpi"><span>全局在途</span><strong>{global_live} <small>/ 8</small></strong></div></div>
<section id="members"><h2>成员与预算</h2><p>周期：{esc(data['period_utc'])}（UTC），单位为 Credits（按官方价目精算，结算取整到 1）。预算使用达 80% 以上时标红提醒。并发：单个成员上限 1–8，全网关在途总数不超过 8（当前全局在途 {inflight.get('global', 0)} / 8）。成员用注册的账号密码登录面板，Key 只调 API、不能登录。</p>
<form class="ks-create" method="post" action="/admin/members">{hidden}<label>名称 <input name="name" maxlength="80" required></label>
<label>月预算 <input name="budget" type="number" min="0" max="{INT_MAX_BUDGET}" value="10000" required></label>
<label>登录账号 <input name="login" maxlength="64" placeholder="成员登录账号"></label>
<label>登录密码 <input name="password" type="password" autocomplete="new-password" minlength="8" maxlength="128" placeholder="至少 8 位"></label>
<label>并发上限 <input name="concurrency_limit" type="number" min="1" max="8" value="8" required></label>
<button name="action" value="create">添加成员并生成 Key</button></form>
<div class="ks-table-scroll ks-members" tabindex="0" role="region" aria-label="成员与预算（可横向滚动）"><table><thead><tr><th>成员</th><th>状态</th><th>已结算</th><th>未知保留 / 在途</th><th>可用预算</th><th>并发</th><th>管理</th></tr></thead>
<tbody>{''.join(rows) or '<tr><td colspan="7">没有成员</td></tr>'}</tbody></table></div></section>
<div class="ks-two-col">{key_html}
<section id="quota"><h2>上游官方额度（Credits）</h2>{quota_html}</section></div>
<section id="calls"><h2>最近 30 条调用</h2><p>输入 / 输出 tokens 与耗时按真实上游 usage 记录。Credits 列按官方价格换算填入；待核对的行可用“释放”按钮释放其预留预算。</p><div class="ks-table-scroll" tabindex="0" role="region" aria-label="最近调用和账单（可横向滚动）"><table><thead><tr><th>时间</th><th>成员</th><th>模型</th><th>状态</th><th>预留</th><th>结算</th><th>输入</th><th>缓存命中</th><th>输出</th><th>耗时</th><th>Credits</th><th>请求 ID</th><th>操作</th></tr></thead>
<tbody>{''.join(recent) or '<tr><td colspan="13">没有调用</td></tr>'}</tbody></table></div></section></main></div>{bfcache_script(nonce)}</html>"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--state", type=Path, required=True)
    p.add_argument("--admin-password-file", type=Path, required=True)
    p.add_argument("--port", type=int, default=8775)
    p.add_argument("--upstream-key-file", type=Path, default=UPSTREAM_KEY_FILE)
    p.add_argument("--ready-file", type=Path)
    a = p.parse_args()
    os.umask(0o077)
    a.state.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    password = a.admin_password_file.read_text().strip()
    if len(password.encode()) > 200 or len(password) < 20:
        p.error("admin password must be 20+ characters and at most 200 bytes")
    with Path(str(a.state) + ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            p.error("another gateway owns this state")
        with App(a.port, a.state, password, a.upstream_key_file) as server:
            port = server.server_port
            print(f"gateway admin http://127.0.0.1:{port}/admin [PROD REAL]", flush=True)
            if a.ready_file:
                a.ready_file.write_text(str(port), encoding="ascii")
            server.serve_forever()


if __name__ == "__main__":
    main()
