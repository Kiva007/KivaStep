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
import queue
import re
import secrets
import signal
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
from urllib.parse import parse_qs, urlencode, urlsplit
from types import MappingProxyType
from zoneinfo import ZoneInfo

from asr_adapter import ASRError, DONE as ASR_DONE, MAX_BODY as ASR_MAX_BODY, MODEL as ASR_MODEL, open_stream as asr_open_stream, prepare as asr_prepare
from audio_chat import MODEL as AUDIO_MODEL, AudioChatError, prepare_audio_parts
from tts_adapter import MODEL as TTS_MODEL, TTSError, prepare as tts_prepare, synthesize as tts_synthesize
from ledger import INT_MAX_BUDGET, Ledger, Rejected
from media_validation import MediaError, validate_media
from messages_usage import MessagesObservation
from model_catalog_view import render_model_catalog
from panel_analytics import overview_metrics, render_model_analytics
from realtime_route import handle_realtime
from stepfun_worker import GoWorkerCanary, GoWorkerFailure
from stepfun_adapter import PLAN_PRICES, Observation, StepPlan, bucket_delta, quota_snapshot, quote, tokens

MODELS = tuple(PLAN_PRICES)
# Realtime (stepaudio-2.5-realtime) is a valid model (it is in
# PLAN_PRICES, so /v1/models lists it and quote() prices it) but it
# is NOT a chat model: the chat route must never accept it — it has
# its own WebSocket route, /v1/realtime (realtime_route.py).
CHAT_MODELS = tuple(m for m in MODELS if m != "stepaudio-2.5-realtime")
# Catalog "active" set: MODELS plus the audio models whose routes exist in
# this gateway (ASR /v1/audio/asr/sse, TTS /v1/audio/speech). Derived from
# the adapter MODEL constants so a rename there flows through; MODELS
# itself stays the chat admission whitelist. step-router-v1 has no route
# and stays out; stepaudio-2.5-realtime is in MODELS via PLAN_PRICES
# and has the /v1/realtime route, so it is active too.
CATALOG_ACTIVE_MODELS = (*MODELS, ASR_MODEL, TTS_MODEL)
# All times shown on the panel are Beijing time (Asia/Shanghai, UTC+8).
# Storage (requests.at, probe snapshots) stays UTC; only rendering converts.
BEIJING = ZoneInfo("Asia/Shanghai")
# Messages (native Anthropic protocol, Step Plan only): first batch.
MESSAGES_MODELS = ("step-5", "step-3.7-flash")
BUDGET_UNITS = {"K": 1_000, "M": 1_000_000}
MAX_BODY = 65536
MAX_CHAT_BODY = 16 * 1024 * 1024
STOP = "[DONE]"


class _DownstreamWriteError(Exception):
    """Socket error while writing to the client; never an upstream failure.
    Lets the handlers tell a client disconnect apart from an upstream
    read failure, which otherwise raise the same OSError types."""


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()

# Credits 按 B2 r3 的官方价目精算（stepfun_adapter.PLAN_PRICES）。
# Step Plan 订阅桶不收峰时加价（owner 2026-12-08：12-04 高峰实测三笔均 1 倍，
# 931 行生产账本复核各小时探针/非峰帧价中位数均为 1.000），一律按 peak_policy
# "exempt" 平价结算。quote() 在超长调用等情形返回 None 时，按同一价目表手工
# 精算，不猜价格。返回 Decimal 字符串（Credits），或 None（无法计价）。
def credits_for(model, counts, start, end):
    if counts is None:
        return None
    value = quote(model, counts, start, end, "exempt")
    if value is not None:
        return value
    price = PLAN_PRICES.get(model)
    if price is None:
        return None
    uncached, cached, output = (Decimal(p) for p in price)
    hit = counts["cached_input"] or 0
    with localcontext() as ctx:
        ctx.prec = 64
        total = ((counts["input"] - hit) * uncached + hit * cached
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

# Per-request admission hold cap (owner decision 2026-12-05, raised from
# 100,000 to 200,000 Credits the same day): the hold is capped at 200,000
# Credits however large the worst-case estimate is.
# Forwarding (max_tokens) and settlement (actual usage, full booking even
# when it exceeds the hold) are unchanged.
MAX_HOLD_CREDITS = 200_000

# Fallback output bound for the reservation estimate only (owner decision
# 2026-12-06: the gateway no longer validates max_tokens). Used when the
# client sends no max_tokens and the model has no configured cap (the
# Flash models). Never forwarded to the upstream. 32,000 is the owner's
# estimate of the Flash models' max output.
DEFAULT_OUTPUT_LIMIT = 32_000


def prompt_msg_hashes(messages):
    """Privacy-safe fingerprint of a prompt: one 8-char SHA-256 per
    message, in order, comma-joined. A hash, not content: it cannot be
    reversed to recover the prompt. Comparing two rows' lists
    element-by-element shows exactly where their prompts diverge
    (longest common prefix). Used to tell a request-side cache miss
    (prefix changed) from an upstream-side one (prefix stable)."""
    out = []
    for m in messages or []:
        try:
            blob = json.dumps(m, sort_keys=True, separators=(",", ":"),
                              ensure_ascii=False).encode()
        except (TypeError, ValueError):
            blob = repr(m).encode()
        out.append(hashlib.sha256(blob).hexdigest()[:8])
    return ",".join(out)


def reserve_credits(model, req, limit):
    """Conservative admission estimate, not a provider token count."""
    if req.get("max_tokens") is not None and limit != req.get("max_tokens"):
        raise ValueError("reservation must use the forwarded output cap")
    messages = req["messages"]
    has_media = False
    audio_parts = []
    for message in messages:
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if not isinstance(part, dict) or not isinstance(part.get("type"), str):
                    raise Rejected(400, "invalid_content_part")
                kind = part["type"]
                if kind == "input_audio":
                    audio_parts.append(part)
                elif kind in MEDIA_TYPES:
                    has_media = True
                elif kind != "text":
                    raise Rejected(400, "unpriced_content_type")

    # Audio input tokens cannot be computed from Base64 bytes: the
    # wire-byte proxy would count ~1 token per byte and pin the hold
    # at MAX_HOLD_CREDITS for a 7 s clip that costs ~1,891 Credits.
    # Instead, validate the MP3, measure its real duration, and
    # reserve on a conservative per-second token bound; the Base64
    # bytes are excluded from the byte proxy below. input_audio is
    # only valid on the audio model.
    audio_tokens = 0
    audio_b64_bytes = 0
    if audio_parts:
        if model != AUDIO_MODEL:
            raise Rejected(400, "audio_content_unsupported")
        try:
            audio_tokens, audio_b64_bytes = prepare_audio_parts(audio_parts)
        except AudioChatError as exc:
            raise Rejected(400, exc.code)

    if has_media:
        if model not in MEDIA_CONTEXT:
            raise Rejected(400, "media_budget_unsupported")
        input_est = MEDIA_CONTEXT[model]
    else:
        # Count tool schemas, response format and other fields in addition to
        # messages. Use the adapter's JSON encoding plus a templating margin.
        # Audio Base64 bytes are excluded (priced by duration above).
        wire_bytes = len(json.dumps(req, allow_nan=False, separators=(",", ":")).encode())
        input_est = ((wire_bytes - audio_b64_bytes) + audio_tokens + 64
                     + 16 * (len(messages) + len(req.get("tools", []))))
    uncached, _, output = (Decimal(p) for p in PLAN_PRICES[model])
    with localcontext() as ctx:
        ctx.prec = 64
        estimate = (input_est * uncached + limit * output)  # Step Plan subscription is peak-exempt (owner 2026-12-08): flat rate, no peak multiplier.
    return max(1, min(math.ceil(estimate), MAX_HOLD_CREDITS))


def reserve_messages_credits(model, req, limit):
    """Conservative admission estimate for Messages, same math as chat.

    Content blocks are Anthropic-shaped: image/video blocks reserve the
    model's full context (neither URL nor Base64 length bounds visual
    tokens); every other block type (text, tool_use, tool_result, ...) is
    priced in through the whole-package byte count, so unknown future
    block types are accepted rather than falsely rejected — the byte
    proxy already covers their cost. Both first-batch models are in
    MEDIA_CONTEXT; the media check stays for safety."""
    if req.get("max_tokens") is not None and limit != req.get("max_tokens"):
        raise ValueError("reservation must use the forwarded output cap")
    messages = req["messages"]
    has_media = False
    for message in messages:
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if not isinstance(part, dict) or not isinstance(part.get("type"), str):
                    raise Rejected(400, "invalid_content_part")
                if part["type"] in {"image", "video"}:
                    has_media = True
                # Media preflight (MEDIA-ROLLOUT.md): images nested in a
                # tool_result block get the same full-context hold as a
                # direct image block — validate_media scans them too, so
                # the reservation must recognize them or the hold would
                # understate the request (byte-proxy estimate only).
                if part["type"] == "tool_result" and isinstance(part.get("content"), list):
                    for sub in part["content"]:
                        if isinstance(sub, dict) and sub.get("type") in {"image", "video"}:
                            has_media = True
    if has_media:
        if model not in MEDIA_CONTEXT:
            raise Rejected(400, "media_budget_unsupported")
        input_est = MEDIA_CONTEXT[model]
    else:
        wire_bytes = len(json.dumps(req, allow_nan=False, separators=(",", ":")).encode())
        input_est = wire_bytes + 64 + 16 * (len(messages) + len(req.get("tools", [])))
    uncached, _, output = (Decimal(p) for p in PLAN_PRICES[model])
    with localcontext() as ctx:
        ctx.prec = 64
        estimate = (input_est * uncached + limit * output)  # Step Plan subscription is peak-exempt (owner 2026-12-08): flat rate, no peak multiplier.
    return max(1, min(math.ceil(estimate), MAX_HOLD_CREDITS))


MAX_REPLY = 1024 * 1024
MAX_EVENT = 65536
MAX_STREAM = 4 * MAX_REPLY
# Only populate with confirmed limits for the official Step Plan endpoint.
# Self-hosted checkpoint limits and context lengths are not API output caps.
def parse_output_limits(raw):
    value = json.loads(raw)
    if not isinstance(value, dict) or any(
        model not in MODELS or type(cap) is not int or not 1 <= cap <= INT_MAX_BUDGET
        for model, cap in value.items()
    ):
        raise ValueError("expected a JSON object of Step Plan models and positive output caps")
    return value

# Bulk panel actions (2026-12-06): at most this many ids per request;
# each must match the caller's id pattern, duplicates collapse.
MAX_BULK_IDS = 200


def _bulk_ids(values, pattern):
    """Validate a repeated form field (checkboxes) into a deduped id
    list. Anything off-pattern is a tampered request, not a skip."""
    ids = []
    for value in values or []:
        if value in ids:
            continue
        if not re.fullmatch(pattern, value):
            raise Rejected(400, "invalid_bulk_id")
        ids.append(value)
        if len(ids) > MAX_BULK_IDS:
            raise Rejected(400, "too_many_bulk_ids")
    return ids

# Global concurrency cap: the official account holds a single Pro
# subscription, so the whole gateway may never have more than 8 requests
# in flight at once, whatever the per-member limits say.
GLOBAL_MAX_CONCURRENCY = 8

# Public panel origin (Dot 02:22): on the public path Nginx forwards the
# browser's Origin untouched and overwrites X-Forwarded-Host with the
# public host, so only this exact origin is accepted there.
PUBLIC_HOST = "api.kivaspace.com"
PUBLIC_ORIGIN = "https://" + PUBLIC_HOST
PUBLIC_STEP_PLAN = PUBLIC_ORIGIN + "/step_plan"
PANEL_SHARED_LINKS = (("keys", "key", "API Key"), ("connection", "layers", "接入与模型"),
                      ("logs", "list", "使用日志"))
PANEL_MEMBER_LINKS = (("overview", "home", "数据看板"), *PANEL_SHARED_LINKS)
PANEL_ADMIN_LINKS = (PANEL_MEMBER_LINKS[0], ("members", "users", "成员与预算"),
                     *PANEL_SHARED_LINKS)
MODEL_CATALOG = (
    ("step-3.7-flash", "对话",
     "输入 1.35 / 缓存 0.27 / 输出 8.1 元/百万 tokens<br>≈ 1.35 / 0.27 / 8.1 Credits/token",
     "上下文 256K · 文本/图片/视频"),
    ("step-router-v1", "模型路由", "按命中引擎计费（无独立定价）",
     "上下文 1M / 256K（随命中引擎）· 智能路由：Preview 决策 / 3.7 执行，仅 Step Plan 通道"),
    ("stepaudio-2.5-chat", "语音对话",
     "输入 13.00 / 缓存 3.00 / 输出 32.00 元/百万 tokens<br>≈ 13 / 3 / 32 Credits/token",
     "语音对话"),
    ("stepaudio-2.5-tts", "语音合成", "580 元/百万字符<br>≈ 580 Credits/字符", "语音合成"),
    ("stepaudio-2.5-asr", "语音识别", "0.45 元/小时<br>≈ 450,000 Credits/小时", "语音识别"),
    ("stepaudio-2.5-realtime", "实时语音",
     "输入 13.00 / 缓存 3.00 / 输出 90.00 元/百万 tokens<br>≈ 13 / 3 / 90 Credits/token",
     "实时语音"),
    ("step-3.5-flash-2603", "对话",
     "输入 0.7 / 缓存 0.14 / 输出 2.1 元/百万 tokens<br>≈ 0.7 / 0.14 / 2.1 Credits/token",
     "上下文 256K · 纯文本"),
    ("step-3.5-flash", "对话",
     "输入 0.7 / 缓存 0.14 / 输出 2.1 元/百万 tokens<br>≈ 0.7 / 0.14 / 2.1 Credits/token",
     "上下文 256K · 纯文本"),
    ("step-5", "对话",
     "输入 7 / 缓存 0.70 / 输出 20 元/百万 tokens<br>≈ 7 / 0.70 / 20 Credits/token；官方峰时 ×2：14 / 1.4 / 40（订阅账号按谷价，不受峰时限制）",
     "上下文 1M · 最大输出 64K · 文本/图片/视频"),
    ("step-5-preview", "对话",
     "输入 7 / 缓存 0.70 / 输出 20 元/百万 tokens<br>≈ 7 / 0.70 / 20 Credits/token；官方峰时 ×2：14 / 1.4 / 40（订阅账号按谷价，不受峰时限制）",
     "上下文 1M · 最大输出 64K · 文本/图片/视频"),
)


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
# Key-encryption key file (2026-12-06 02:43, owner decision per Dot
# 02:23): 32 random bytes, mode 0600, owned by the service user.
# It lives OUTSIDE the database; losing it makes every stored Key
# ciphertext undecryptable (recovery: create a new Key or rotate).
KEY_ENCRYPTION_FILE = Path("/etc/kivastep-prod/key-encryption.key")
UPSTREAM_USAGE_URL = "https://api.stepfun.com/step_plan/v1/usage"
UPSTREAM_TIMEOUT = 15
# Non-streaming upstream hard deadline (Dot 2026-12-07 04:47): 110 s for
# the WHOLE upstream segment (connect + response headers + JSON body),
# not a per-read socket timeout. A per-read timeout alone cannot bound
# the segment: a server dribbling a byte every few seconds keeps every
# recv short and the total runs past any per-read limit (the 120 s
# socket-timeout candidate had exactly this hole). The deadline is
# enforced in the adapter: the header read re-arms the socket timeout
# to the remaining budget before every read, and so does the body read.
# NONSTREAM_TIMEOUT is the per-read socket backstop (same value);
# NONSTREAM_DEADLINE is the hard total. Streaming keeps UPSTREAM_TIMEOUT
# (15 s) + the 100 s first-event budget, untouched.
NONSTREAM_TIMEOUT = 110
NONSTREAM_DEADLINE = 110
# First-event budget (Dot 2026-12-05; raised to 100 s by the owner
# 2026-12-06 19:30): 100 s from the adapter call start to the first
# complete SSE data event. A hard total budget, not a per-read timeout:
# no extra allowance, no floor. Connect stays 15 s and mid-stream
# reads stay 15 s idle after the first event.
FIRST_EVENT_TIMEOUT = 100
# Cut-stream billing probe (temporary, 2026-12-05): when this is set to a
# member id, that member's chat/Messages requests are bracketed by two
# upstream usage snapshots (pre-forward, post-stream) so the bucket delta
# of one request can be measured. Observability only: it never feeds
# admission or settlement, and other members are unaffected. Unset the
# variable (and restart) to turn the probe off.
PROBE_MEMBER_ID = os.environ.get("KIVASTEP_PROBE_MEMBER_ID", "").strip()
PROBE_USAGE_TIMEOUT = 5
# Audio chat grayscale allowlist (Dot 2026-12-07 04:24): comma-separated
# member IDs allowed to use stepaudio-2.5-chat. Empty/unset = nobody
# (fail closed). The grayscale deploy sets it to the test member only;
# full rollout sets it to every member (or the gate is removed).
AUDIO_CHAT_MEMBER_IDS = frozenset(
    x.strip() for x in os.environ.get("KIVASTEP_AUDIO_CHAT_MEMBERS", "").split(",")
    if x.strip())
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
    """Subscription expiry as 'YYYY-MM-DD HH:MM:SS' (Beijing time, no tz suffix); '未提供' when absent."""
    plan = payload.get("plan")
    if isinstance(plan, dict):
        sub = plan.get("subscription")
        if isinstance(sub, dict):
            ms = sub.get("expires_at_ms")
            if type(ms) is int:
                from datetime import datetime, timezone
                return datetime.fromtimestamp(ms / 1000, timezone.utc).astimezone(BEIJING).strftime("%Y-%m-%d %H:%M:%S")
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


def _probe_quota_snapshot(key):
    """Raw upstream usage snapshot for the billing probe, validated by
    quota_snapshot(). Short timeout; None on any failure (the probe never
    blocks forwarding or the client response)."""
    req = urllib.request.Request(UPSTREAM_USAGE_URL, headers={
        "Authorization": "Bearer " + key,
        "User-Agent": UPSTREAM_UA,
        "Accept": "application/json",
    }, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=PROBE_USAGE_TIMEOUT) as resp:
            raw = resp.read(MAX_REPLY + 1)
            status = resp.status
    except Exception:
        return None
    if status != 200 or len(raw) > MAX_REPLY:
        return None
    try:
        payload = json.loads(raw)
    except (UnicodeError, ValueError):
        return None
    try:
        return quota_snapshot(payload)
    except (ValueError, KeyError, TypeError):
        return None


def _probe_remaining(snapshot):
    """Total remaining Credits across buckets; None when the snapshot is not known."""
    if not isinstance(snapshot, dict) or snapshot.get("state") != "known":
        return None
    try:
        return sum(int(b["remaining"]) for b in snapshot["buckets"])
    except (KeyError, TypeError, ValueError):
        return None


def _probe_active(mid):
    # Probe is global since 2026-12-06 (owner): every member is observed.
    # KIVASTEP_PROBE_MEMBER_ID is kept as a global on/off switch
    # (set = on for all, unset = off); its member-id value is no
    # longer used to select a member.
    return bool(PROBE_MEMBER_ID)


def _probe_start(key):
    """Pre-forward usage snapshot for a probe-member request.
    None when the snapshot fails: the request still goes through, unprobed."""
    try:
        snap = _probe_quota_snapshot(key)
    except Exception:
        return None
    if snap is None:
        return None
    remaining = _probe_remaining(snap)
    if remaining is None:
        return None
    return {"before": snap, "pre_remaining": remaining,
            "pre_observed_at_ms": snap["observed_at_ms"],
            "pre_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}


def _probe_finish(ledger, rid, probe, key):
    """Post-stream usage snapshot + attribution correction. Never raises and
    never blocks the client response: any probe failure just leaves the row
    unmeasured (or marked with the failure code)."""
    try:
        post_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            after = _probe_quota_snapshot(key)
        except Exception:
            after = None
        if after is None:
            ledger.record_probe(rid, pre_remaining=probe["pre_remaining"],
                                pre_observed_at_ms=probe["pre_observed_at_ms"],
                                status="usage_error")
            return
        post_remaining = _probe_remaining(after)
        if after["observed_at_ms"] <= probe["pre_observed_at_ms"]:
            # Snapshot did not advance: a delta from stale snapshots would
            # be meaningless, so the measurement is marked invalid.
            ledger.record_probe(rid, pre_remaining=probe["pre_remaining"],
                                post_remaining=post_remaining,
                                pre_observed_at_ms=probe["pre_observed_at_ms"],
                                post_observed_at_ms=after["observed_at_ms"],
                                status="stale_snapshot")
            return
        try:
            diffs = bucket_delta(probe["before"], after)
        except Exception:
            diffs = None
        if diffs is None:
            ledger.record_probe(rid, pre_remaining=probe["pre_remaining"],
                                post_remaining=post_remaining,
                                pre_observed_at_ms=probe["pre_observed_at_ms"],
                                post_observed_at_ms=after["observed_at_ms"],
                                status="unmeasurable")
            return
        delta = int(sum((Decimal(d["decrease"]) for d in diffs), Decimal(0)))
        # Correct for other gateway traffic in the same window. Traffic
        # outside the gateway cannot be corrected; measure in a quiet window.
        other = ledger.settled_credits_in_window(probe["pre_at"], post_at, rid)
        ledger.record_probe(rid, pre_remaining=probe["pre_remaining"],
                            post_remaining=post_remaining,
                            pre_observed_at_ms=probe["pre_observed_at_ms"],
                            post_observed_at_ms=after["observed_at_ms"],
                            delta=delta, other_credits=other, status="ok")
    except Exception:
        return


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


def budget_credits(value, unit):
    if unit:
        multiplier = BUDGET_UNITS.get(unit)
        if multiplier is None or not re.fullmatch(r"(?:[0-9]{1,13}(?:\.[0-9]{1,6})?|\.[0-9]{1,6})", value):
            raise Rejected(400, "invalid_budget")
        amount = Decimal(value) * multiplier
        if amount != amount.to_integral_value():
            raise Rejected(400, "invalid_budget")
    else:
        # Existing clients may still send integer Credits with no unit.
        if not re.fullmatch(r"[0-9]{1,13}", value):
            raise Rejected(400, "invalid_budget")
        amount = int(value)
    if amount > INT_MAX_BUDGET:
        raise Rejected(400, "invalid_budget")
    return int(amount)


def key_budget_value(value):
    """Per-Key Credits cap from a panel form field: empty = unlimited
    (None); otherwise a non-negative integer up to INT_MAX_BUDGET.
    Plain Credits only — no K/M units, so the number on the form is
    exactly the number enforced. Anything else is a 400."""
    value = (value or "").strip()
    if value == "":
        return None
    if not re.fullmatch(r"[0-9]{1,13}", value):
        raise Rejected(400, "invalid_key_budget")
    amount = int(value)
    if amount > INT_MAX_BUDGET:
        raise Rejected(400, "invalid_key_budget")
    return amount


def panel_key_limit_cell(key):
    """One Key's cap + this period's usage, for the Key tables.
    NULL cap renders as 不限额; used counts settled consumed plus
    inflight/unknown reservations (same formula as admission).
    A capped Key shows its remaining share on its own first line,
    then the cap / used numbers on the second line (owner
    2026-12-06); an unlimited Key stays as-is."""
    limit = key.get("key_budget")
    used = key.get("key_used") or 0
    if limit is None:
        return f"不限额 / 已用 {used:,}"
    remaining = max(0, limit - used)
    rem_pct = remaining / limit * 100 if limit else 0
    return f"{rem_pct:.1f}%<br>{limit:,} / 已用 {used:,}"


def panel_key_edit_button(key):
    """'编辑' button for a Key row: opens that row's edit dialog."""
    return (f'<button type="button" data-key-edit-dialog="key-edit-{html.escape(key["id"], quote=True)}">编辑</button>')


def panel_key_edit_dialog(key, hidden, action, view=None):
    """Edit dialog for one Key: rename (1-64 chars) and/or change the
    Credits cap (empty = unlimited). Posts action=edit_key to the same
    panel action endpoint as the other Key forms (CSRF + Origin already
    enforced there). The dialog lives outside the table so the markup
    stays valid; the panel script wires the button via
    data-key-edit-dialog, like the member drawers."""
    limit = key.get("key_budget")
    value = "" if limit is None else str(limit)
    view_field = (f'<input type="hidden" name="view" value="{html.escape(view, quote=True)}">'
                  if view else "")
    return (f'<dialog class="ks-key-edit-dialog" id="key-edit-{html.escape(key["id"], quote=True)}" aria-label="编辑 Key">'
            f'<form method="dialog"><button>关闭</button></form>'
            f'<form method="post" action="{action}">{hidden}'
            f'<input type="hidden" name="key_id" value="{html.escape(key["id"], quote=True)}">{view_field}'
            f'<label>Key 名称 <input name="name" maxlength="64" required value="{html.escape(key["label"] or "", quote=True)}"></label>'
            f'<label>限额 Credits（可选） <input name="key_budget" type="number" min="0" max="1000000000000" step="1" value="{html.escape(value, quote=True)}" placeholder="空 = 不限额"></label>'
            f'<small>按预留做准入，按实际结算。</small>'
            f'<button name="action" value="edit_key">保存</button></form></dialog>')


def chat_reasoning_effort(req):
    """Thinking intensity for the log (2026-12-08): the client's
    reasoning_effort verbatim when it sent a non-empty string
    (capped, display only), else "default" for step-5/step-5-preview
    (nothing received; the upstream default applies), else None
    (panel shows the bare model name). The gateway never adds or
    changes the value sent upstream; this only records what the
    request asked for."""
    effort = req.get("reasoning_effort")
    if isinstance(effort, str) and effort.strip():
        return effort.strip()[:16]
    if req.get("model") in ("step-5", "step-5-preview"):
        return "default"
    return None


# Temporary probe (owner 2026-12-08 15:51): record what reasoning fields
# a Chat request actually carried, to diagnose why the Hermes client
# shows default (nothing received). One JSON line per validated Chat intake,
# reasoning fields only -- never the prompt, messages, or full body.
# Best-effort: any failure is swallowed so logging can never break a
# request. Remove once a Hermes sample is captured.
REASONING_PROBE_PATH = "/var/lib/kivastep-prod/reasoning_probe.jsonl"


def _probe_field(value):
    """Short JSON-safe summary of a raw reasoning field (or None)."""
    if value is None:
        return None
    try:
        text = json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        text = repr(value)
    return text[:200]


def log_reasoning_probe(req, member_id, client=None, path=REASONING_PROBE_PATH):
    """Append one probe line for a validated Chat request."""
    try:
        line = {
            "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "member": member_id,
            "model": req.get("model"),
            "client": client,
            "reasoning_effort": _probe_field(req.get("reasoning_effort")),
            "reasoning": _probe_field(req.get("reasoning")),
            "recorded": chat_reasoning_effort(req),
        }
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(line, ensure_ascii=False) + "\n")
    except Exception:
        pass


def validated(raw, output_limits=None):
    try:
        req = json.loads(raw, parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite")))
    except (UnicodeError, ValueError, RecursionError):
        raise Rejected(400, "invalid_json")
    if not isinstance(req, dict) or not isinstance(req.get("model"), str) or req["model"] not in CHAT_MODELS:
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
    cap = (output_limits or {}).get(req["model"])
    named = "max_completion_tokens" if "max_completion_tokens" in req else "max_tokens"
    # Owner decision 2026-12-06: the gateway no longer validates
    # max_tokens. The upstream validates it, and the admission hold is
    # capped at MAX_HOLD_CREDITS regardless. A client value is forwarded
    # as-is (even above the configured cap). When the client sends none,
    # the configured cap is forwarded; when neither exists, nothing is
    # forwarded (upstream applies its own default) and the reservation
    # estimate uses DEFAULT_OUTPUT_LIMIT.
    limit = req.get(named, cap)
    if limit is not None and (type(limit) is not int or not 1 <= limit <= INT_MAX_BUDGET):
        raise Rejected(400, "invalid_output_limit")
    if type(req.get("n", 1)) is not int or req.get("n", 1) != 1:
        raise Rejected(400, "n_must_be_1")
    # Audio chat v1 (Dot 2026-12-06): stepaudio-2.5-chat only, text
    # output only, non-streaming. The client must pass max_tokens
    # explicitly: the official max output is unverified, so there is
    # no cap to fall back on (a configured cap is a site trial limit,
    # never presented as official, and is not substituted here).
    # Streaming, voice output (modalities containing 'audio', or the
    # 'audio' voice param) are not verified yet and are rejected,
    # not silently dropped.
    if req.get("model") == AUDIO_MODEL:
        if req.get("stream") is True:
            raise Rejected(400, "audio_stream_unsupported")
        if "audio" in req:
            raise Rejected(400, "audio_output_unsupported")
        mods = req.get("modalities")
        if mods is not None and mods != ["text"]:
            raise Rejected(400, "audio_output_unsupported")
        if "max_tokens" not in req and "max_completion_tokens" not in req:
            raise Rejected(400, "audio_output_limit_required")
    # Normalize both caller aliases to the one field sent to StepFun.
    req.pop("max_completion_tokens", None)
    if limit is not None:
        req["max_tokens"] = limit
    else:
        req.pop("max_tokens", None)
        limit = DEFAULT_OUTPUT_LIMIT
    include_usage = req.get("stream_options", {}).get("include_usage", False)
    if type(include_usage) is not bool:
        raise Rejected(400, "invalid_stream_option")
    # Media preflight (MEDIA-ROLLOUT.md): after member auth and the
    # bounded body/JSON/schema checks above, before the admission
    # estimate (reserve_credits) and any budget reservation or upstream
    # dispatch. A failure here leaves no ledger row and no upstream call.
    # No member file registry exists, so stepfile:// references are
    # rejected by default (owned_stepfiles=None).
    try:
        validate_media(req, protocol="chat")
    except MediaError as exc:
        raise Rejected(400, str(exc))
    try:
        return req, reserve_credits(req["model"], req, limit), include_usage
    except (UnicodeError, ValueError, RecursionError):
        raise Rejected(400, "invalid_json")


def validated_messages(raw, output_limits=None):
    """Validate a native Messages request. max_tokens is optional: when
    the client sends it, it is both the reservation bound and the
    forwarded cap (not validated against any configured cap -- the
    upstream validates it). When absent, nothing is forwarded (the
    upstream applies its own default) and the reservation estimate uses
    the configured cap when present, else DEFAULT_OUTPUT_LIMIT. Unlike
    chat, no cap is substituted into the forwarded request. Unknown
    fields are forwarded verbatim to the upstream (no protocol
    conversion)."""
    try:
        req = json.loads(raw, parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite")))
    except (UnicodeError, ValueError, RecursionError):
        raise Rejected(400, "invalid_json")
    if not isinstance(req, dict) or not isinstance(req.get("model"), str) or req["model"] not in MESSAGES_MODELS:
        raise Rejected(400, "unsupported_model")
    if not isinstance(req.get("messages"), list) or not req["messages"] or not all(
        isinstance(m, dict) and isinstance(m.get("role"), str)
        and (isinstance(m.get("content"), str)
             or (isinstance(m.get("content"), list) and all(
                 isinstance(p, dict) and isinstance(p.get("type"), str) for p in m["content"])))
        for m in req["messages"]
    ):
        raise Rejected(400, "invalid_messages")
    if "system" in req and not (isinstance(req["system"], str) or (
            isinstance(req["system"], list) and all(
                isinstance(p, dict) and isinstance(p.get("type"), str) for p in req["system"]))):
        raise Rejected(400, "invalid_system")
    if "stream" in req and type(req["stream"]) is not bool:
        raise Rejected(400, "invalid_stream_option")
    if "tools" in req and (not isinstance(req["tools"], list) or not all(
        isinstance(t, dict) and isinstance(t.get("name"), str)
        and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", t["name"])
        for t in req["tools"]
    )):
        raise Rejected(400, "invalid_tools")
    # Owner decision 2026-12-06: no gateway-side max_tokens validation
    # (see validated_chat). A client value is forwarded as-is. When the
    # client sends none, nothing is forwarded and the reservation
    # estimate uses the configured cap when present, else
    # DEFAULT_OUTPUT_LIMIT.
    cap = (output_limits or {}).get(req["model"])
    limit = req.get("max_tokens", cap)
    if limit is not None and (type(limit) is not int or not 1 <= limit <= INT_MAX_BUDGET):
        raise Rejected(400, "invalid_output_limit")
    if limit is None:
        limit = DEFAULT_OUTPUT_LIMIT
    # Media preflight (MEDIA-ROLLOUT.md): same position as chat — after
    # the schema checks above, before reserve_messages_credits and any
    # budget reservation or upstream dispatch. Images nested in
    # tool_result blocks are scanned by validate_media as well.
    try:
        validate_media(req, protocol="messages")
    except MediaError as exc:
        raise Rejected(400, str(exc))
    try:
        return req, reserve_messages_credits(req["model"], req, limit)
    except (UnicodeError, ValueError, RecursionError):
        raise Rejected(400, "invalid_json")


class App(ThreadingHTTPServer):
    def __init__(self, port, state, admin_password,
                 upstream_key_file=UPSTREAM_KEY_FILE, *, output_limits=None,
                 key_encryption_file=KEY_ENCRYPTION_FILE, go_worker_demo=None,
                 go_worker_canary=None, go_worker_nonstream_candidate=None,
                 go_worker_messages_stream_candidate=None, go_worker_messages_nonstream_candidate=None,
                 go_worker_tts_candidate=None, go_worker_asr_candidate=None,
                 go_worker_audio_chat_candidate=None, go_worker_realtime_candidate=None):
        if go_worker_demo is not None and any(c is not None for c in (
                go_worker_canary, go_worker_nonstream_candidate, go_worker_messages_stream_candidate,
                go_worker_messages_nonstream_candidate, go_worker_tts_candidate,
                go_worker_asr_candidate, go_worker_audio_chat_candidate, go_worker_realtime_candidate)):
            raise ValueError("demo and production worker cannot share a gateway")
        self.go_worker_demo = go_worker_demo
        self._go_worker_canary = go_worker_canary
        # Phase 2A integration injection only, not reachable from CLI/env.
        self._go_worker_nonstream_candidate = go_worker_nonstream_candidate
        self._go_worker_messages_stream_candidate = go_worker_messages_stream_candidate
        self._go_worker_messages_nonstream_candidate = go_worker_messages_nonstream_candidate
        self._go_worker_tts_candidate = go_worker_tts_candidate
        self._go_worker_asr_candidate = go_worker_asr_candidate
        self._go_worker_audio_chat_candidate = go_worker_audio_chat_candidate
        self._go_worker_realtime_candidate = go_worker_realtime_candidate
        self._go_worker_lock = threading.Lock()
        self._go_worker_selected_active = 0
        self.output_limits = MappingProxyType(dict(output_limits or {}))
        self.upstream_key_file = upstream_key_file
        self.ledger = Ledger(state, key_encryption_file)
        self.limiter = ConcurrencyLimiter()
        self.admin_hash = hashlib.sha256(("admin:" + admin_password).encode()).digest()
        self.csrf_secret = secrets.token_bytes(32)
        self._panel_quota_cache = None
        super().__init__(("127.0.0.1", port), Handler)

    @contextmanager
    def go_worker_admission(self, member_id, payload, *, messages=False, tts=False, asr=False, realtime=False):
        streamed = payload.get("stream") is True
        if realtime:
            # Phase 3D transport fixture only; no CLI or environment gate.
            canary = self._go_worker_realtime_candidate
            option = "go_worker_realtime_candidate"
        elif asr:
            # Phase 3B isolation injection only. No production CLI/env hook.
            canary = self._go_worker_asr_candidate
            option = "go_worker_asr_candidate"
        elif tts:
            # Phase 3A isolation injection only. No production CLI/env hook.
            canary = self._go_worker_tts_candidate
            option = "go_worker_tts_candidate"
        elif messages:
            # Phase 2B/C isolation injection only. No production CLI/env hook.
            canary = (self._go_worker_messages_stream_candidate if streamed
                      else self._go_worker_messages_nonstream_candidate)
            option = "go_worker_messages_candidate"
        elif payload.get("model") == AUDIO_MODEL:
            # Phase 3C isolation injection only, after ordinary audio gray admission.
            canary = self._go_worker_audio_chat_candidate
            option = "go_worker_audio_chat_candidate"
        else:
            canary = self._go_worker_canary if streamed else self._go_worker_nonstream_candidate
            option = "go_worker_production" if streamed else "go_worker_nonstream_candidate"
        selected = {}
        if canary is not None:
            # Count also requests that have selected Go but have not yet
            # reached IPC (reserve, upstream Key read, quota probe).
            with self._go_worker_lock:
                if canary.choose(member_id, payload):
                    self._go_worker_selected_active += 1
                    selected[option] = canary.socket_path
        try:
            yield selected
        finally:
            if selected:
                with self._go_worker_lock:
                    self._go_worker_selected_active -= 1

    def install_go_worker_drain_reporter(self):
        # SIGUSR1 merely queues a signal-safe CPython SimpleQueue notification.
        # Snapshot under the admission lock in a normal thread: if the
        # marker just disappeared, even a selection which observed it
        # immediately before unlink must be counted in the drain report.
        requested = queue.SimpleQueue()

        def report():
            while True:
                requested.get()
                with self._go_worker_lock:
                    selected = self._go_worker_selected_active
                try:
                    os.write(2, f"go_worker_selected_active={selected}\n".encode("ascii"))
                except OSError:
                    pass

        threading.Thread(target=report, daemon=True, name="go-worker-drain-report").start()
        signal.signal(signal.SIGUSR1, lambda _signum, _frame: requested.put(True))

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

    def panel_path(self):
        return "/dashboard" if self.headers.get("X-Forwarded-Host") == PUBLIC_HOST else "/admin"

    def redirect_admin(self, view, *, upstream=False):
        self.send_response(303)
        self.send_header("Location", self.panel_path() + "?" + urlencode({"view": view, **({"upstream": "1"} if upstream else {})}))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def body(self, limit=MAX_BODY):
        if self.headers.get("Transfer-Encoding"):
            raise Rejected(400, "transfer_encoding_unsupported")
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            raise Rejected(400, "invalid_content_length")
        if size > limit:
            raise Rejected(413, "body_too_large")
        if size <= 0:
            raise Rejected(400, "body_required")
        raw = self.rfile.read(size)
        if len(raw) != size:
            raise Rejected(400, "incomplete_body")
        return raw

    def client_ua(self):
        """Request client (User-Agent) for the ledger log. Missing or
        blank stores NULL; capped at 512 chars. Display only — never
        feeds admission or settlement."""
        ua = self.headers.get("User-Agent")
        if not ua:
            return None
        ua = ua.strip()
        return ua[:512] if ua else None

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

    def member_messages(self):
        """Member Key for Messages: Authorization: Bearer or x-api-key.
        Either one alone works; both present with different values is a
        conflict (400). Only the member Key is authenticated here — the
        deployed upstream Key is what gets forwarded, never this token."""
        auth = self.headers.get("Authorization", "")
        api_key = self.headers.get("x-api-key", "")
        bearer = None
        if auth:
            if not auth.startswith("Bearer "):
                raise Rejected(401, "invalid_member_key")
            bearer = auth[7:]
        if bearer and api_key and bearer != api_key:
            raise Rejected(400, "conflicting_credentials")
        token = bearer or api_key
        if not token:
            raise Rejected(401, "invalid_member_key")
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
            url = urlsplit(self.path)
            path = url.path
            if path == "/healthz":
                self.raw(200, encode({"status": "ok", "mode": "prod-real"}))
            elif path in {"/logout", "/admin/logout"}:
                self.logout_page()
            elif path in {"/admin", "/admin/"}:
                role, mid = self.require_unified()
                try:
                    query = parse_qs(url.query, max_num_fields=16)
                except ValueError:
                    raise Rejected(400, "invalid_panel_query")
                view = query.get("view", ["overview"])[0]
                if role == "admin" and view == "upstream":
                    self.redirect_admin("overview", upstream=True)
                    return
                links = PANEL_ADMIN_LINKS if role == "admin" else PANEL_MEMBER_LINKS
                if view not in {item[0] for item in links}:
                    view = "overview"
                if role == "admin":
                    self.admin_page(view=view, query=query)
                else:
                    self.user_page(mid, view=view, query=query)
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
            elif path == "/v1/realtime":
                # Realtime (stepaudio-2.5-realtime): manual single-round,
                # VAD OFF. The member Key is authenticated and the
                # concurrency slot taken BEFORE the 101 handshake, and
                # the upstream Key is read before it too, so a bad Key /
                # missing upstream Key is a clean HTTP error, not a
                # broken socket. handle_realtime() takes over the raw
                # socket for WebSocket frames; this handler thread
                # blocks in it until the round ends, then the
                # connection closes.
                # HTTP/1.1 for this route: the gateway's Handler
                # speaks HTTP/1.0 by default, but a WebSocket client
                # cannot parse an HTTP/1.0 handshake response, so a
                # 401/429/502 here must be HTTP/1.1 for the client to
                # see the status at all (per-connection override).
                self.protocol_version = "HTTP/1.1"
                mid, token = self.member()
                member = self.server.ledger.get_member(mid)
                limit = (member or {}).get("concurrency_limit") or 8
                if not self.server.limiter.try_acquire(mid, limit):
                    raise Rejected(429, "concurrency_limit_exceeded")
                try:
                    key = read_upstream_key(self.server.upstream_key_file)
                    if key is None:
                        raise Rejected(502, "upstream_key_not_set")
                    with self.server.go_worker_admission(mid, {"model": "stepaudio-2.5-realtime"},
                                                         realtime=True) as worker_opt:
                        handle_realtime(self, mid, token, key, **worker_opt)
                finally:
                    self.server.limiter.release(mid)
                    self.close_connection = True
            else:
                self.error(404, "not_found")
        except Rejected as exc:
            self.error(exc.code, exc.error, ask_admin=(exc.error == "admin_login_required"),
                       ask_member=(exc.error == "member_login_required"),
                       ask_panel=(exc.error == "panel_login_required"))

    def do_POST(self):
        try:
            # Inbound timing (2026-12-06): the gateway received the
            # request here; chat()/messages() measure up to the
            # upstream send from this timestamp.
            received_at = time.monotonic()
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
                    req, bound, include_usage = validated(
                        self.body(MAX_CHAT_BODY), self.server.output_limits)
                    log_reasoning_probe(req, mid, client=self.client_ua())
                    # Audio chat grayscale (Dot 2026-12-07 04:24):
                    # stepaudio-2.5-chat is open only to the member IDs
                    # in KIVASTEP_AUDIO_CHAT_MEMBERS. Rejected before any
                    # reservation or upstream call; a non-enabled member
                    # never reaches the upstream and leaves no ledger row.
                    if req["model"] == AUDIO_MODEL and mid not in AUDIO_CHAT_MEMBER_IDS:
                        raise Rejected(403, "audio_member_not_enabled")
                    with self.server.go_worker_admission(mid, req) as worker_opt:
                        rid = self.server.ledger.reserve(mid, token, req["model"], bound, client=self.client_ua(),
                                                         reasoning_effort=chat_reasoning_effort(req))
                        self.chat(req, mid, rid, include_usage, received_at, **worker_opt)
                finally:
                    # Released on every exit path: success, stream break,
                    # upstream error, validation/reserve rejection.
                    self.server.limiter.release(mid)
            elif path == "/v1/messages":
                mid, token = self.member_messages()
                if self.headers.get_content_type() != "application/json":
                    raise Rejected(415, "expected_json")
                # Same concurrency gate as chat: rejected requests never
                # reach the upstream and leave no ledger row.
                member = self.server.ledger.get_member(mid)
                limit = (member or {}).get("concurrency_limit") or 8
                if not self.server.limiter.try_acquire(mid, limit):
                    raise Rejected(429, "concurrency_limit_exceeded")
                try:
                    req, bound = validated_messages(
                        self.body(MAX_CHAT_BODY), self.server.output_limits)
                    with self.server.go_worker_admission(mid, req, messages=True) as worker_opt:
                        rid = self.server.ledger.reserve(mid, token, req["model"], bound, client=self.client_ua())
                        self.messages(req, mid, rid, received_at, **worker_opt)
                finally:
                    self.server.limiter.release(mid)
            elif path == "/v1/audio/asr/sse":
                # StepAudio 2.5 ASR, first release (Dot 2026-12-06): SSE
                # only, 16 kHz mono PCM16, Base64. Order per ASR-ROLLOUT.md:
                # authenticate and validate the body first, then take the
                # concurrency slot, reserve the full prepared credits (no
                # chat hold cap), then call the upstream. A rejected
                # request never reaches the upstream and leaves no ledger row.
                mid, token = self.member()
                if self.headers.get_content_type() != "application/json":
                    raise Rejected(415, "expected_json")
                try:
                    payload = json.loads(self.body(ASR_MAX_BODY),
                                         parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite")))
                except (UnicodeError, ValueError, RecursionError):
                    raise Rejected(400, "invalid_json")
                try:
                    prepared = asr_prepare(payload)
                except ASRError as exc:
                    raise Rejected(400, str(exc))
                member = self.server.ledger.get_member(mid)
                limit = (member or {}).get("concurrency_limit") or 8
                if not self.server.limiter.try_acquire(mid, limit):
                    raise Rejected(429, "concurrency_limit_exceeded")
                try:
                    with self.server.go_worker_admission(mid, {"model": ASR_MODEL}, asr=True) as worker_opt:
                        rid = self.server.ledger.reserve(mid, token, ASR_MODEL, prepared.credits, client=self.client_ua())
                        self.asr(prepared, mid, rid, **worker_opt)
                finally:
                    self.server.limiter.release(mid)
            elif path == "/v1/audio/speech":
                # StepAudio 2.5 TTS, first release (Dot 2026-12-06): sync MP3
                # only. Order per TTS-ROLLOUT.md: authenticate and validate
                # the body first, then take the concurrency slot, reserve
                # the full prepared credits (no chat hold cap), then call
                # the upstream. A rejected request never reaches the
                # upstream and leaves no ledger row.
                mid, token = self.member()
                if self.headers.get_content_type() != "application/json":
                    raise Rejected(415, "expected_json")
                try:
                    payload = json.loads(self.body(MAX_BODY),
                                         parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite")))
                except (UnicodeError, ValueError, RecursionError):
                    raise Rejected(400, "invalid_json")
                try:
                    prepared = tts_prepare(payload)
                except TTSError as exc:
                    raise Rejected(400, str(exc))
                member = self.server.ledger.get_member(mid)
                limit = (member or {}).get("concurrency_limit") or 8
                if not self.server.limiter.try_acquire(mid, limit):
                    raise Rejected(429, "concurrency_limit_exceeded")
                try:
                    with self.server.go_worker_admission(mid, {"model": TTS_MODEL}, tts=True) as worker_opt:
                        rid = self.server.ledger.reserve(mid, token, TTS_MODEL, prepared.credits, client=self.client_ua())
                        self.tts(prepared, mid, rid, **worker_opt)
                finally:
                    # Released on every exit path: success, upstream
                    # error, validation/reserve rejection.
                    self.server.limiter.release(mid)
            elif path == "/user/keys":
                self.member_action()
            elif path == "/user/key":
                self.fetch_key_member()
            elif path == "/admin/members":
                self.require_admin()
                self.admin_action()
            elif path == "/admin/key":
                self.require_admin()
                self.fetch_key_admin()
            else:
                self.error(404, "not_found")
        except Rejected as exc:
            self.error(exc.code, exc.error, ask_admin=(exc.error == "admin_login_required"))

    def chat(self, req, mid, rid, include_usage, received_at=None, *, go_worker_production=None,
             go_worker_nonstream_candidate=None, go_worker_audio_chat_candidate=None):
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
        # Inbound/outbound timing (2026-12-06): inbound is gateway
        # receipt -> upstream send (body read, auth, budget, probe);
        # outbound is first upstream byte (stream) or full response
        # (non-stream) -> downstream write done. Both are recorded
        # after the flow via record_io_timing; a milestone never
        # reached stays NULL, never invented.
        inbound_start = received_at if received_at is not None else started
        inbound_ms = None
        outbound_ms = None
        outbound_start = None
        outbound_acc = [0.0]  # seconds actually spent writing to the client
        start_dt = datetime.now(timezone.utc)
        # First-event budget (Dot 2026-12-05; extended to preview by
        # the owner 2026-12-05 23:59; extended to all members by the
        # owner 2026-12-06 17:24): every member's step-5 /
        # step-5-preview streaming chat gets the 100 s first-event
        # budget (raised from 45 s by the owner 2026-12-06 19:30).
        # Everything else keeps the 15 s per-read socket timeout.
        first_event_timeout = (FIRST_EVENT_TIMEOUT
                               if streamed and req.get("model") in ("step-5", "step-5-preview")
                               else None)
        key = read_upstream_key(self.server.upstream_key_file)
        if key is None:
            self.server.ledger.finish(rid, "released", latency_ms=0,
                                      settle_reason="upstream_key_missing")
            self.error(502, "upstream_key_not_set", rid=rid)
            return
        try:
            # Non-streaming uses the 110 s hard deadline for the whole
            # upstream segment (Dot 2026-12-07 04:47); streaming keeps
            # the 15 s connect/idle timeout + the first-event budget.
            adapter = StepPlan(key, timeout=(NONSTREAM_TIMEOUT if not streamed
                                             else UPSTREAM_TIMEOUT),
                               first_event_timeout=first_event_timeout,
                               nonstream_deadline=(NONSTREAM_DEADLINE if not streamed
                                                   else None))
        except ValueError:
            self.server.ledger.finish(rid, "released", latency_ms=0,
                                      settle_reason="upstream_key_invalid")
            self.error(502, "upstream_key_invalid", rid=rid)
            return
        obs = Observation(rid, mid, req["model"], start_dt)
        # Desensitized frame-level observation (Dot 2026-12-05, extended
        # to step-5-preview for the probe member only, Dot 21:21): only
        # All members' step-5 / step-5-preview streaming chat
        # requests are observed (probe global since 2026-12-06); the adapter records frame numbers, event
        # kinds and usage numbers only — never prompt/output text or Keys.
        # The step-5-only zero-frame placeholder rule in the adapter is
        # untouched: a zero frame on preview is still a usage_rollback.
        if streamed and req.get("model") in ("step-5", "step-5-preview") and _probe_active(mid):
            obs.observe_frames = True
        settled = False
        ttft_ms = None  # ms from request start to the first upstream frame
        # Billing probe (temporary): bracket every request with usage
        # snapshots (probe global since 2026-12-06). Observability only.
        probe_ms = None  # ms from request start to the pre-forward probe snapshot
        probe = _probe_start(key) if _probe_active(mid) else None
        if probe is not None:
            probe_ms = int((time.monotonic() - started) * 1000)

        def downstream_write(data):
            _t0 = time.monotonic()
            try:
                self.wfile.write(data)
                self.wfile.flush()
            except OSError:
                raise _DownstreamWriteError()
            finally:
                outbound_acc[0] += time.monotonic() - _t0

        def record_frames_once():
            # No-op unless this request was observed; never raises, so
            # observation cannot break settlement. An observed request with
            # zero frames still writes its summary row, so a no-frames cut
            # is positively identifiable instead of looking like "not observed".
            if not obs.observe_frames:
                return
            try:
                self.server.ledger.record_frame_observations(
                    rid, obs.frames, obs.frames_summary())
            except Exception:
                return

        def finish_once(complete, reason=None):
            nonlocal settled
            if settled:
                return
            settled = True
            if probe is not None:
                _probe_finish(self.server.ledger, rid, probe, key)
            row = obs.row(datetime.now(timezone.utc), complete=complete,
                          peak_policy="exempt")
            latency = int((time.monotonic() - started) * 1000)
            # Non-streaming has no separate first frame: TTFT is the
            # total latency. Streaming without any frame keeps NULL.
            ttft = ttft_ms if streamed else latency
            # First-event timing (Dot 2026-12-05): ms from the request
            # start to the probe snapshot, the upstream response headers
            # and the first complete SSE event; None where the milestone
            # never happened (a header-phase timeout leaves headers_ms
            # None; a cut before any data leaves first_event_ms None).
            # Non-streaming never has a first event. budget_ms is the
            # budget that actually applied to this request: the
            # first-event budget when gated, else the non-streaming
            # hard deadline (110 s, Dot 2026-12-07 04:47), else the
            # 15 s per-read socket timeout.
            timing = obs.timing
            timing_json = json.dumps({
                "probe_ms": probe_ms,
                "headers_ms": (int((timing["headers_at"] - started) * 1000)
                               if timing["headers_at"] is not None else None),
                "first_event_ms": (int((timing["first_event_at"] - started) * 1000)
                                   if timing["first_event_at"] is not None else None),
                "budget_ms": (FIRST_EVENT_TIMEOUT * 1000
                              if first_event_timeout is not None
                              else (NONSTREAM_DEADLINE * 1000 if not streamed
                                    else UPSTREAM_TIMEOUT * 1000)),
                "msg_hashes": prompt_msg_hashes(req.get("messages")),
                "msg_count": len(req.get("messages") or []),
                **({"chat_transport": "go_stepplan_audio_chat_v8"} if go_worker_audio_chat_candidate
                   else {"chat_transport": "go_stepplan_nonstream_v3"} if go_worker_nonstream_candidate
                   else {"chat_transport": "go_stepplan_v2"} if go_worker_production else {}),
            }, separators=(",", ":"))
            counts = row["usage_tokens"]
            # Prefer the protocol-level response id (chatcmpl-...), fall
            # back to the transport x-request-id header.
            upstream_id = row.get("upstream_response_id") or row.get("upstream_request_id")
            if row["billing_status"] == "estimated" and counts is not None:
                estimate = Decimal(row["estimated_credits"])
                self.server.ledger.finish(
                    rid, "settled", math.ceil(estimate),
                    prompt_tokens=counts["input"],
                    completion_tokens=counts["output"],
                    cached_input_tokens=counts["cached_input"],
                    latency_ms=latency, ttft_ms=ttft, credits=float(estimate),
                    settle_reason="stream_done_usage" if streamed else "complete_usage",
                    upstream_request_id=upstream_id, timing_json=timing_json)
                record_frames_once()
                return
            # Owner 2026-12-06: a client disconnect whose charge is
            # directly calculable settles at the last observed usage
            # instead of staying unknown. row()["usage_tokens"] is the
            # last valid cumulative snapshot — None when a conflict or
            # an unrecovered zero placeholder makes it unconfirmed —
            # and row()["estimated_credits"] is None when the model is
            # unpriced or the cached count is missing. (Peak multiplier
            # is always 1 now: Step Plan subscription is peak-exempt.)
            # The cached count must be explicit: tokens() already guarantees
            # input+output==total and cached<=input, but a missing
            # cached field yields cached_input None, and quote() only
            # tolerates that when input is 0. Settle reason stays
            # client_disconnect: no [DONE] arrived, so this is not
            # stream_done_usage.
            if reason == "client_disconnect" and counts is not None:
                estimate = row["estimated_credits"]
                if (estimate is not None
                        and counts.get("cached_input") is not None):
                    estimate = Decimal(estimate)
                    self.server.ledger.finish(
                        rid, "settled", math.ceil(estimate),
                        prompt_tokens=counts["input"],
                        completion_tokens=counts["output"],
                        cached_input_tokens=counts["cached_input"],
                        latency_ms=latency, ttft_ms=ttft, credits=float(estimate),
                        settle_reason="client_disconnect",
                        upstream_request_id=upstream_id, timing_json=timing_json)
                    record_frames_once()
                    return
            # Unknown: record exactly which step is missing, without
            # guessing a charge. An explicit reason (exception paths)
            # overrides the observation-derived one.
            if reason is None:
                if obs.conflict:
                    reason = "usage_conflict"
                elif obs.zero_pending:
                    # Dot 2026-12-05: an all-zero usage frame was seen but
                    # the stream never recovered to its watermark (or never
                    # got [DONE]); the usage is unconfirmed, so the row
                    # stays unknown under its own reason, not done_no_usage.
                    reason = "zero_usage_unrecovered"
                elif streamed and obs.saw_done:
                    reason = "done_no_usage"
                elif streamed and ttft_ms is not None:
                    reason = "stream_cut_no_usage"
                elif streamed:
                    reason = "no_frames_no_usage"
                else:
                    reason = "complete_no_usage"
            self.server.ledger.finish(rid, "unknown", latency_ms=latency, ttft_ms=ttft,
                                      settle_reason=reason, upstream_request_id=upstream_id,
                                      timing_json=timing_json)
            record_frames_once()

        def release_once(reason=None):
            nonlocal settled
            if settled:
                return
            settled = True
            self.server.ledger.finish(
                rid, "released",
                latency_ms=int((time.monotonic() - started) * 1000),
                settle_reason=reason)

        headers_sent = False
        worker_socket = (self.server.go_worker_demo[0]
                         if self.server.go_worker_demo and streamed and first_event_timeout
                         and self.server.go_worker_demo[1] == mid else None)
        # Inbound ends here: the upstream send is the `with` below.
        upstream_start = time.monotonic()
        inbound_ms = int((upstream_start - inbound_start) * 1000)
        try:
            worker_opt = ({"go_worker_audio_chat_candidate": go_worker_audio_chat_candidate}
                          if go_worker_audio_chat_candidate
                          else {"go_worker_nonstream_candidate": go_worker_nonstream_candidate}
                          if go_worker_nonstream_candidate
                          else {"go_worker_production": go_worker_production} if go_worker_production
                          else {"go_worker_demo": worker_socket} if worker_socket else {})
            with adapter.chat(req, obs, **worker_opt) as payload:
                # Non-streaming: the full response arrived with the
                # `with` entry. Streaming: the stream is ready; the
                # first byte arrives with the first frame below.
                response_at = time.monotonic()
                if not streamed:
                    # payload is the complete JSON object; usage already
                    # observed by StepPlan.chat via Observation.event.
                    outbound_start = response_at
                    finish_once(True)
                    headers_sent = True
                    self.raw(200, encode(payload), rid=rid)
                    if outbound_start is not None:
                        outbound_ms = int((time.monotonic() - outbound_start) * 1000)
                    return
                # Stream: forward frame by frame. usage-only frames are hidden
                # from the client unless it asked for usage; accounting still
                # reads them through Observation (r3 cumulative logic).
                headers_sent = True
                try:
                    self.begin(200, "text/event-stream", rid=rid, is_stream=True)
                except OSError:
                    raise _DownstreamWriteError()
                for frame in payload:
                    if ttft_ms is None:
                        # First SSE data frame received from the upstream.
                        ttft_ms = int((time.monotonic() - started) * 1000)
                    if frame == b"[DONE]":
                        # Upstream completion is authoritative even if delivery fails.
                        finish_once(True)
                        downstream_write(b"data: [DONE]\n\n")
                        continue
                    if not include_usage:
                        try:
                            value = json.loads(frame)
                        except (UnicodeError, ValueError):
                            value = None
                        if (isinstance(value, dict) and value.get("usage") is not None
                                and not value.get("choices")):
                            continue
                    downstream_write(b"data: " + frame + b"\n\n")
                # Outbound is only the time actually spent writing to
                # the client (gateway -> user), accumulated in
                # downstream_write; upstream generation between frames is
                # not outbound. Measure before settlement bookkeeping so
                # DB work is not counted.
                outbound_ms = int(outbound_acc[0] * 1000)
                finish_once(True)
        except _DownstreamWriteError:
            finish_once(False, reason="client_disconnect")
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read(MAX_REPLY + 1)
            except Exception:
                raw = b""
            if not headers_sent:
                release_once(f"upstream_http_{exc.code}")
                status = exc.code if 400 <= exc.code < 600 else 502
                body = raw[:MAX_REPLY] if raw else encode(
                    {"error": {"message": "upstream_error", "code": "upstream_error"}})
                self.raw(status, body, rid=rid)
            else:
                finish_once(False, reason=f"upstream_http_{exc.code}_midstream")
        except (OSError, ValueError, http.client.HTTPException, urllib.error.URLError) as exc:
            if isinstance(exc, GoWorkerFailure):
                reason = exc.reason
            elif isinstance(exc, TimeoutError) or (
                    isinstance(exc, urllib.error.URLError)
                    and isinstance(exc.reason, TimeoutError)):
                reason = "upstream_timeout"
            elif isinstance(exc, ConnectionResetError):
                reason = "connection_reset"
            elif isinstance(exc, ValueError):
                reason = "upstream_bad_response"
            else:
                reason = "upstream_unavailable"
            if not headers_sent:
                finish_once(False, reason=reason)
                self.error(502, "upstream_unavailable", rid=rid)
            else:
                finish_once(False, reason=reason)
        finally:
            finish_once(False)
            # Inbound/outbound timing is observational only; a write
            # failure here must never break the response.
            if inbound_ms is not None or outbound_ms is not None:
                try:
                    self.server.ledger.record_io_timing(
                        rid, inbound_ms=inbound_ms, outbound_ms=outbound_ms)
                except Exception:
                    pass

    def messages(self, req, mid, rid, received_at=None, *, go_worker_messages_candidate=None):
        """Native Step Plan Messages via the B2 adapter transport.

        - Non-stream: complete only with a terminal message + valid usage
          (MessagesObservation.result()); settle before answering.
        - Stream: forward native frames verbatim; settle before the
          message_stop frame is written downstream, so a downstream
          write failure cannot undo the settlement (exactly once).
        - cache_creation > 0 (or an omitted cache count): the 3-tier
          price table cannot be applied, so the row stays unknown with
          the observed usage recorded, uncharged, until Dot confirms
          the write-cache pricing. Never invent a zero.
        - Upstream HTTP rejection (4xx/5xx): not charged, reservation released.
        - Network/parse failure or truncation: unknown, held for reconciliation.
        A debit is never inferred from a missing or partial usage report."""
        streamed = req.get("stream", False)
        started = time.monotonic()
        # Inbound/outbound timing (2026-12-06): same definitions as
        # chat() — inbound is receipt -> upstream send, outbound is
        # first upstream byte (stream) or full response (non-stream)
        # -> downstream write done. Milestones never reached stay NULL.
        inbound_start = received_at if received_at is not None else started
        inbound_ms = None
        outbound_ms = None
        outbound_start = None
        outbound_acc = [0.0]  # seconds actually spent writing to the client
        start_dt = datetime.now(timezone.utc)
        key = read_upstream_key(self.server.upstream_key_file)
        if key is None:
            self.server.ledger.finish(rid, "released", latency_ms=0,
                                      settle_reason="upstream_key_missing")
            self.error(502, "upstream_key_not_set", rid=rid)
            return
        # First-event budget (owner 2026-12-06 19:39): same 100 s gate
        # as chat(), extended to Messages. Only streaming requests
        # on the Messages models get it; everything else keeps the
        # 15 s per-read socket timeout.
        first_event_timeout = (FIRST_EVENT_TIMEOUT
                               if streamed and req.get("model") in MESSAGES_MODELS
                               else None)
        try:
            # Non-streaming uses the 110 s hard deadline for the whole
            # upstream segment (Dot 2026-12-07 04:47); streaming keeps
            # the 15 s connect/idle timeout + the first-event budget.
            adapter = StepPlan(key, timeout=(NONSTREAM_TIMEOUT if not streamed
                                             else UPSTREAM_TIMEOUT),
                               first_event_timeout=first_event_timeout,
                               nonstream_deadline=(NONSTREAM_DEADLINE if not streamed
                                                   else None))
        except ValueError:
            self.server.ledger.finish(rid, "released", latency_ms=0,
                                      settle_reason="upstream_key_invalid")
            self.error(502, "upstream_key_invalid", rid=rid)
            return
        obs = MessagesObservation(req["model"])
        settled = False
        ttft_ms = None  # ms from request start to the first upstream frame
        saw_stop = False  # a message_stop frame arrived (even without usage)
        # Billing probe (temporary): same bracketing as chat().
        probe = _probe_start(key) if _probe_active(mid) else None

        def downstream_write(data):
            _t0 = time.monotonic()
            try:
                self.wfile.write(data)
                self.wfile.flush()
            except OSError:
                raise _DownstreamWriteError()
            finally:
                outbound_acc[0] += time.monotonic() - _t0

        def finish_once(complete, reason=None):
            nonlocal settled
            if settled:
                return
            settled = True
            if probe is not None:
                _probe_finish(self.server.ledger, rid, probe, key)
            end = datetime.now(timezone.utc)
            latency = int((time.monotonic() - started) * 1000)
            # Non-streaming has no separate first frame: TTFT is the
            # total latency. Streaming without any frame keeps NULL.
            ttft = ttft_ms if streamed else latency
            usage = obs.result() if complete else None
            # Prefer the protocol-level message id (msg_...), fall back
            # to the transport x-request-id header.
            upstream_id = obs.message_id or obs.request_header_id
            if usage is not None:
                counts = usage.for_chat_price_table()
                if counts is not None:
                    value = credits_for(req["model"], counts, start_dt, end)
                    if value is not None:
                        estimate = Decimal(value)
                        self.server.ledger.finish(
                            rid, "settled", math.ceil(estimate),
                            prompt_tokens=counts["input"],
                            completion_tokens=counts["output"],
                            cached_input_tokens=counts["cached_input"],
                            latency_ms=latency, ttft_ms=ttft, credits=float(estimate),
                            settle_reason="message_stop_usage",
                            upstream_request_id=upstream_id)
                        return
                # Observed usage that cannot be priced yet: record the
                # numbers, stay unknown, charge nothing.
                self.server.ledger.finish(
                    rid, "unknown", latency_ms=latency, ttft_ms=ttft,
                    prompt_tokens=usage.uncached_input + (usage.cache_read or 0),
                    completion_tokens=usage.output,
                    cached_input_tokens=usage.cache_read,
                    cache_creation_tokens=usage.cache_creation,
                    usage_observed=True,
                    settle_reason="cache_creation_unpriced",
                    upstream_request_id=upstream_id)
                return
            # Unknown: record exactly which step is missing, without
            # guessing a charge. An explicit reason (exception paths)
            # overrides the observation-derived one.
            if reason is None:
                if obs.invalid:
                    reason = "message_invalid"
                elif streamed and saw_stop:
                    reason = "message_stop_no_usage"
                elif streamed and ttft_ms is not None:
                    reason = "stream_cut_no_usage"
                elif streamed:
                    reason = "no_frames_no_usage"
                else:
                    reason = "complete_no_usage"
            # Diagnostic recording point (Dot 2026-12-06, widened 2026-12-06
            # 21:24): streaming Messages rows only, and only when the
            # observation recorded a first issue (diagnostic().reason is
            # non-empty) — this now covers parser failures (bad JSON,
            # truncated frames) as well as observer rejections, which the
            # original message_invalid-only point missed. msg_diag is
            # MERGED into timing_json (an existing TEXT column) rather
            # than replacing it: timing_json is built as a dict and
            # msg_diag added as one key, so any other timing fields
            # survive alongside the diagnostic (this handler writes no
            # other timing fields today, so the merged object currently
            # holds msg_diag alone). The gateway request UUID is the row
            # id (rid). Only the first-rejected reason + event ordinal +
            # event name + whether message_stop was seen is stored. No
            # prompt, body, or Key is ever recorded. Settlement
            # classification is unchanged: this only adds the diagnostic
            # record. Degrades to no diagnostic if the observation has
            # no diagnostic() (e.g. unpatched module) or diagnostic()
            # raises; settlement, budget, and routing are untouched.
            # finish_once runs at most once per request (guarded by
            # `settled` above), so at most one diagnostic is recorded.
            timing_json = None
            if streamed:
                try:
                    diag = obs.diagnostic()
                except Exception:
                    diag = None
                if isinstance(diag, dict) and diag.get("reason"):
                    try:
                        timing = {"msg_diag": diag}
                        timing_json = json.dumps(timing, separators=(",", ":"))
                    except Exception:
                        timing_json = None
            self.server.ledger.finish(rid, "unknown", latency_ms=latency, ttft_ms=ttft,
                                      settle_reason=reason, upstream_request_id=upstream_id,
                                      timing_json=timing_json)

        def release_once(reason=None):
            nonlocal settled
            if settled:
                return
            settled = True
            self.server.ledger.finish(
                rid, "released",
                latency_ms=int((time.monotonic() - started) * 1000),
                settle_reason=reason)

        headers_sent = False
        # Inbound ends here: the upstream send is the `with` below.
        upstream_start = time.monotonic()
        inbound_ms = int((upstream_start - inbound_start) * 1000)
        try:
            worker_opt = ({"go_worker_messages_candidate": go_worker_messages_candidate}
                          if go_worker_messages_candidate else {})
            with adapter.messages(req, obs, **worker_opt) as payload:
                # Non-streaming: the full message arrived with the
                # `with` entry. Streaming: the first byte arrives
                # with the first frame below.
                response_at = time.monotonic()
                if not streamed:
                    # payload is the complete message object; usage already
                    # observed by StepPlan.messages via MessagesObservation.
                    outbound_start = response_at
                    finish_once(True)
                    headers_sent = True
                    self.raw(200, encode(payload), rid=rid)
                    if outbound_start is not None:
                        outbound_ms = int((time.monotonic() - outbound_start) * 1000)
                    return
                # Stream: forward native frames verbatim, event names and
                # line endings included. No [DONE] is appended: the native
                # message_stop frame is the terminal event.
                headers_sent = True
                try:
                    self.begin(200, "text/event-stream", rid=rid, is_stream=True)
                except OSError:
                    raise _DownstreamWriteError()
                for kind, raw in payload:
                    if ttft_ms is None:
                        # First upstream frame received.
                        ttft_ms = int((time.monotonic() - started) * 1000)
                    if kind == "message_stop":
                        # Upstream completion is authoritative even if delivery fails.
                        saw_stop = True
                        finish_once(True)
                        downstream_write(raw)
                        continue
                    if kind == "error":
                        finish_once(False, reason="upstream_error_event")
                        downstream_write(raw)
                        continue
                    downstream_write(raw)
                # Outbound is only the time actually spent writing to
                # the client (gateway -> user), accumulated in
                # downstream_write; upstream generation between frames is
                # not outbound. Measure before settlement bookkeeping so
                # DB work is not counted.
                outbound_ms = int(outbound_acc[0] * 1000)
                finish_once(True)
        except _DownstreamWriteError:
            finish_once(False, reason="client_disconnect")
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read(MAX_REPLY + 1)
            except Exception:
                raw = b""
            if not headers_sent:
                release_once(f"upstream_http_{exc.code}")
                status = exc.code if 400 <= exc.code < 600 else 502
                body = raw[:MAX_REPLY] if raw else encode(
                    {"error": {"message": "upstream_error", "code": "upstream_error"}})
                self.raw(status, body, rid=rid)
            else:
                finish_once(False, reason=f"upstream_http_{exc.code}_midstream")
        except (OSError, ValueError, http.client.HTTPException, urllib.error.URLError) as exc:
            if isinstance(exc, GoWorkerFailure):
                reason = exc.reason
            elif isinstance(exc, TimeoutError) or (
                    isinstance(exc, urllib.error.URLError)
                    and isinstance(exc.reason, TimeoutError)):
                reason = "upstream_timeout"
            elif isinstance(exc, ConnectionResetError):
                reason = "connection_reset"
            elif isinstance(exc, ValueError):
                reason = "upstream_bad_response"
            else:
                reason = "upstream_unavailable"
            if not headers_sent:
                finish_once(False, reason=reason)
                self.error(502, "upstream_unavailable", rid=rid)
            else:
                finish_once(False, reason=reason)
        finally:
            finish_once(False)
            # Inbound/outbound timing is observational only; a write
            # failure here must never break the response.
            if inbound_ms is not None or outbound_ms is not None:
                try:
                    self.server.ledger.record_io_timing(
                        rid, inbound_ms=inbound_ms, outbound_ms=outbound_ms)
                except Exception:
                    pass


    def asr(self, prepared, mid, rid, *, go_worker_asr_candidate=None):
        """StepAudio 2.5 ASR via asr_adapter (first release, Dot 2026-12-06).

        - Settle exactly once, only on a valid transcript.text.done,
          BEFORE writing the terminal event downstream, so a downstream
          write failure cannot undo the settlement. consumed = ceil
          (samples/16000) x 125, token counters NULL, samples + billed
          seconds in timing_json as {"asr_samples": N,
          "asr_seconds_billed": S}. Seconds are never encoded into
          token counts.
        - Truncation / EOF without the terminal event / malformed event /
          upstream SSE error: not settled, reservation stays held
          (unknown), no retry.
        - Upstream HTTP rejection (4xx/5xx): not charged, reservation released.
        - A bad upstream Key is provably pre-dispatch: released, no
          upstream call. Transport errors after dispatch stay unknown.
        - Never log audio, transcript, error bodies or credentials."""
        started = time.monotonic()
        key = read_upstream_key(self.server.upstream_key_file)
        if key is None:
            self.server.ledger.finish(rid, "released", latency_ms=0,
                                      settle_reason="upstream_key_missing")
            self.error(502, "upstream_key_not_set", rid=rid)
            return
        settled = False
        ttft_ms = None

        def settle_once(status, consumed=None, reason=None, credits=None):
            nonlocal settled
            if settled:
                return
            settled = True
            latency = int((time.monotonic() - started) * 1000)
            ttft = ttft_ms if ttft_ms is not None else latency
            timing = json.dumps({"asr_samples": prepared.samples,
                                 "asr_seconds_billed": prepared.seconds_billed},
                                separators=(",", ":"))
            self.server.ledger.finish(
                rid, status, consumed, latency_ms=latency, ttft_ms=ttft,
                credits=credits, settle_reason=reason, timing_json=timing)

        def downstream_write(data):
            try:
                self.wfile.write(data)
                self.wfile.flush()
            except OSError:
                raise _DownstreamWriteError()

        headers_sent = False
        try:
            worker_opt = {"go_worker_asr_candidate": go_worker_asr_candidate} if go_worker_asr_candidate else {}
            with asr_open_stream(prepared, key, **worker_opt) as stream:
                headers_sent = True
                try:
                    self.begin(200, "text/event-stream", rid=rid, is_stream=True)
                except OSError:
                    raise _DownstreamWriteError()
                for event in stream:
                    if ttft_ms is None:
                        # First SSE event received from the upstream.
                        ttft_ms = int((time.monotonic() - started) * 1000)
                    if event.kind == ASR_DONE:
                        # Terminal event is authoritative even if delivery fails.
                        settle_once("settled", prepared.credits, "asr_complete",
                                    credits=float(prepared.credits))
                        downstream_write(event.wire)
                        return
                    downstream_write(event.wire)
                # events() returns only after DONE; reaching here without
                # it means the generator ended abnormally (defensive).
                settle_once("unknown", reason="asr_incomplete_stream")
        except _DownstreamWriteError:
            settle_once("unknown", reason="client_disconnect")
        except ASRError as exc:
            if str(exc) == "upstream_key_invalid":
                settle_once("released", reason="upstream_key_invalid")
                if not headers_sent:
                    self.error(502, "upstream_key_invalid", rid=rid)
            else:
                settle_once("unknown", reason=str(exc))
                if not headers_sent:
                    self.error(502, "upstream_unavailable", rid=rid)
        except urllib.error.HTTPError as exc:
            try:
                exc.close()
            except Exception:
                pass
            if not headers_sent:
                settle_once("released", reason=f"upstream_http_{exc.code}")
                status = exc.code if 400 <= exc.code < 600 else 502
                self.error(status, "upstream_error", rid=rid)
            else:
                settle_once("unknown", reason=f"upstream_http_{exc.code}_midstream")
        except (OSError, http.client.HTTPException, urllib.error.URLError) as exc:
            if isinstance(exc, GoWorkerFailure):
                reason = exc.reason
            elif isinstance(exc, TimeoutError) or (
                    isinstance(exc, urllib.error.URLError)
                    and isinstance(exc.reason, TimeoutError)):
                reason = "upstream_timeout"
            elif isinstance(exc, ConnectionResetError):
                reason = "connection_reset"
            else:
                reason = "upstream_unavailable"
            settle_once("unknown", reason=reason)
            if not headers_sent:
                self.error(502, "upstream_unavailable", rid=rid)
        finally:
            settle_once("unknown", reason="asr_incomplete_stream")
    def tts(self, prepared, mid, rid, *, go_worker_tts_candidate=None):
        """StepAudio 2.5 TTS via tts_adapter (first release: sync MP3 only).

        - Complete valid audio: settle exactly once (consumed = chars x
          580, token counters NULL, char count in timing_json as
          {"tts_chars": N}) BEFORE writing the bytes downstream, so a
          downstream write failure cannot undo the settlement.
          The exact upstream bytes go back as audio/mpeg with an
          explicit length and no-store.
        - Upstream HTTP rejection (4xx/5xx): nothing was produced, not
          charged, reservation released (same rule as chat/Messages).
          The upstream error body is never surfaced.
        - A bad upstream Key is provably pre-dispatch: released, no
          upstream call. Any transport error or incomplete/invalid
          audio after dispatch stays unknown, no retry; the reservation
          stays held for reconciliation.
        - Never log inputs, audio bytes or credentials."""
        started = time.monotonic()
        key = read_upstream_key(self.server.upstream_key_file)
        if key is None:
            self.server.ledger.finish(rid, "released", latency_ms=0,
                                      settle_reason="upstream_key_missing")
            self.error(502, "upstream_key_not_set", rid=rid)
            return
        settled = False

        def settle_once(status, consumed=None, reason=None, credits=None):
            nonlocal settled
            if settled:
                return
            settled = True
            latency = int((time.monotonic() - started) * 1000)
            timing = json.dumps({"tts_chars": prepared.chars},
                                separators=(",", ":"))
            self.server.ledger.finish(
                rid, status, consumed, latency_ms=latency, ttft_ms=latency,
                credits=credits, settle_reason=reason, timing_json=timing)

        try:
            worker_opt = {"go_worker_tts_candidate": go_worker_tts_candidate} if go_worker_tts_candidate else {}
            audio = tts_synthesize(prepared, key, **worker_opt)
        except urllib.error.HTTPError as exc:
            try:
                exc.close()
            except Exception:
                pass
            settle_once("released", reason=f"upstream_http_{exc.code}")
            status = exc.code if 400 <= exc.code < 600 else 502
            self.error(status, "upstream_error", rid=rid)
            return
        except TTSError as exc:
            if str(exc) == "upstream_key_invalid":
                # Validated before any network call: provably pre-dispatch.
                settle_once("released", reason="upstream_key_invalid")
                self.error(502, "upstream_key_invalid", rid=rid)
            else:
                # Upstream answered but the audio is incomplete, invalid
                # or otherwise unexpected: dispatched, outcome unknown.
                settle_once("unknown", reason=str(exc))
                self.error(502, "upstream_unavailable", rid=rid)
            return
        except (OSError, http.client.HTTPException, urllib.error.URLError) as exc:
            if isinstance(exc, GoWorkerFailure):
                reason = exc.reason
            elif isinstance(exc, TimeoutError) or (
                    isinstance(exc, urllib.error.URLError)
                    and isinstance(exc.reason, TimeoutError)):
                reason = "upstream_timeout"
            elif isinstance(exc, ConnectionResetError):
                reason = "connection_reset"
            else:
                reason = "upstream_unavailable"
            settle_once("unknown", reason=reason)
            self.error(502, "upstream_unavailable", rid=rid)
            return
        # Complete valid audio: settle once, then write the exact bytes.
        settle_once("settled", prepared.credits, "tts_complete",
                    credits=float(prepared.credits))
        try:
            self.raw(200, audio.data, content_type="audio/mpeg", rid=rid)
        except OSError:
            # Already settled; a client disconnect after settlement
            # cannot undo it, same as the final frame in chat/Messages.
            pass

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

    def _fetch_key(self, principal, member_id):
        """Shared checks + lookup for the per-permission single-fetch
        copy endpoint (stop-loss 2026-12-06 01:55; encrypted 2026-12-06
        02:43): POST only (so the Key never enters a URL or a log),
        form-encoded, same-origin Origin + CSRF, key_id format-checked.
        Admin passes member_id=None (any Key); a member passes their
        own id (only their Keys). Returns the full text, decrypted on
        demand from the stored ciphertext, or raises 404 when no
        ciphertext is stored for the Key."""
        if self.headers.get_content_type() != "application/x-www-form-urlencoded":
            raise Rejected(415, "expected_form")
        if not self._origin_ok():
            raise Rejected(403, "invalid_origin")
        try:
            form = parse_qs(self.body().decode(), max_num_fields=16, strict_parsing=True)
        except (UnicodeError, ValueError):
            raise Rejected(400, "invalid_form")
        if any(len(v) != 1 for v in form.values()):
            raise Rejected(400, "repeated_form_value")

        def field(name):
            return form.get(name, [""])[0]

        if not self.server.valid_csrf(field("csrf"), principal):
            raise Rejected(403, "invalid_csrf")
        key_id = field("key_id")
        if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
            raise Rejected(400, "invalid_key_id")
        plain = self.server.ledger.get_key(key_id, member_id=member_id)
        if plain is None:
            raise Rejected(404, "key_unavailable")
        return plain

    def fetch_key_admin(self):
        """Admin single-fetch: any Key's stored ciphertext, decrypted
        once per click; nothing is cached or logged."""
        plain = self._fetch_key("admin", None)
        self.raw(200, encode({"key": plain}))

    def fetch_key_member(self):
        """Member single-fetch: only their own Keys' stored ciphertext,
        decrypted once per click; nothing is cached or logged."""
        mid = self.require_member()
        plain = self._fetch_key("member:" + mid, mid)
        self.raw(200, encode({"key": plain}))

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
            form = parse_qs(self.body().decode(), max_num_fields=512, strict_parsing=True)
        except (UnicodeError, ValueError):
            raise Rejected(400, "invalid_form")
        # key_ids is the one repeated field (bulk checkboxes); every
        # other field must still appear exactly once.
        if any(len(v) != 1 for k, v in form.items() if k != "key_ids"):
            raise Rejected(400, "repeated_form_value")

        def field(name):
            return form.get(name, [""])[0]

        if not self.server.valid_csrf(field("csrf"), "member:" + mid):
            raise Rejected(403, "invalid_csrf")
        action = field("action")
        if action in {"bulk_delete_keys", "bulk_disable_keys", "bulk_enable_keys"}:
            # Bulk self-service: only the member's own Keys move. The
            # ledger skips ids owned by someone else (a forged
            # cross-member id changes nothing); an empty selection is
            # a no-op that just returns to the Keys view.
            ids = _bulk_ids(form.get("key_ids", []), r"(legacy-)?[a-f0-9]{16}")
            if ids:
                if action == "bulk_delete_keys":
                    self.server.ledger.bulk_delete_keys(ids, member_id=mid)
                else:
                    self.server.ledger.bulk_set_keys_enabled(
                        ids, 0 if action == "bulk_disable_keys" else 1, member_id=mid)
            self.redirect_admin("keys")
            return
        if action == "create_key":
            token = self.server.ledger.create_key(
                mid, field("name"), key_budget_value(field("key_budget")))
            self.user_page(mid, new_token=token, view="keys")
            return
        if action == "edit_key":
            # Member renames one of their own Keys and/or changes its
            # cap (empty = clear to unlimited). The ledger validates the
            # name (1-64 chars) and the cap, and enforces ownership
            # (403 otherwise).
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.edit_key(
                key_id, field("name"), key_budget_value(field("key_budget")), member_id=mid)
            self.redirect_admin("keys")
            return
        if action == "revoke_key":
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.revoke_key(key_id, member_id=mid)
            self.redirect_admin("keys")
            return
        if action == "delete_key":
            # Hard-delete one of the member's own Keys: the row is gone
            # and the Key stops working at once. Call history is booked
            # per member, so it is untouched.
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.delete_key(key_id, member_id=mid)
            self.redirect_admin("keys")
            return
        raise Rejected(400, "invalid_member_action")

    def admin_action(self):
        if self.headers.get_content_type() != "application/x-www-form-urlencoded":
            raise Rejected(415, "expected_form")
        if not self._origin_ok():
            raise Rejected(403, "invalid_origin")
        try:
            form = parse_qs(self.body().decode(), max_num_fields=512, strict_parsing=True)
        except (UnicodeError, ValueError):
            raise Rejected(400, "invalid_form")
        # key_ids / member_ids are the repeated fields (bulk
        # checkboxes); every other field must still appear once.
        if any(len(v) != 1 for k, v in form.items() if k not in {"key_ids", "member_ids"}):
            raise Rejected(400, "repeated_form_value")

        def field(name):
            return form.get(name, [""])[0]

        if not self.server.valid_csrf(field("csrf"), "admin"):
            raise Rejected(403, "invalid_csrf")
        action, name, mid = field("action"), field("name").strip(), field("member_id")
        if action in {"create", "update"}:
            budget = budget_credits(field("budget"), field("budget_unit"))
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
                name, budget, login=login or None,
                password=password or None, concurrency_limit=int(conc))
            self.admin_page(new_token=token, view="members")
            return
        if action == "release":
            # Release a held 'unknown' request: its reservation stops occupying
            # the member's budget. CSRF + admin login already checked above.
            rid = field("request_id")
            if not re.fullmatch(r"[a-f0-9]{32}", rid):
                raise Rejected(400, "invalid_request_id")
            self.server.ledger.release(rid)
            self.redirect_admin("logs")
            return
        if action == "save_upstream_key":
            # Official upstream key: file only, never SQLite, never logged.
            # The input never echoes the stored value back.
            key = field("upstream_key").strip()
            if not 1 <= len(key) <= 512 or any(ord(c) <= 32 or ord(c) == 127 for c in key):
                raise Rejected(400, "invalid_upstream_key")
            write_upstream_key(self.server.upstream_key_file, key)
            self.server._panel_quota_cache = None
            self.redirect_admin("overview", upstream=True)
            return
        if action == "clear_upstream_key":
            clear_upstream_key(self.server.upstream_key_file)
            self.server._panel_quota_cache = None
            self.redirect_admin("overview", upstream=True)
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
            self.admin_page(upstream_result=result, query={"upstream": ["1"]})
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
            self.redirect_admin("members")
            return
        if action == "create_key":
            if not re.fullmatch(r"[a-f0-9]{16}", mid):
                raise Rejected(400, "invalid_member_id")
            token = self.server.ledger.create_key(
                mid, field("name"), key_budget_value(field("key_budget")))
            self.admin_page(new_token=token, view="members")
            return
        if action == "edit_key":
            # Admin renames any member's Key and/or sets its cap (empty
            # = clear to unlimited). The ledger validates the name
            # (1-64 chars) and the cap.
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.edit_key(
                key_id, field("name"), key_budget_value(field("key_budget")))
            self.redirect_admin("keys" if field("view") == "keys" else "members")
            return
        if action == "revoke_key":
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.revoke_key(key_id)
            self.redirect_admin("keys" if field("view") == "keys" else "members")
            return
        if action == "delete_key":
            # Admin may delete any member's Key. The row is removed at
            # once (revoked ones too); history is per member and stays.
            key_id = field("key_id")
            if not re.fullmatch(r"(legacy-)?[a-f0-9]{16}", key_id):
                raise Rejected(400, "invalid_key_id")
            self.server.ledger.delete_key(key_id)
            self.redirect_admin("keys" if field("view") == "keys" else "members")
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
            self.redirect_admin("members")
            return
        if action in {"bulk_delete_members", "bulk_disable_members", "bulk_enable_members"}:
            # Bulk member actions from the members-table checkboxes.
            # Empty selection is a no-op that returns to the view.
            ids = _bulk_ids(form.get("member_ids", []), r"[a-f0-9]{16}")
            if ids:
                if action == "bulk_delete_members":
                    self.server.ledger.bulk_delete_members(ids)
                else:
                    self.server.ledger.bulk_set_members_enabled(
                        ids, 0 if action == "bulk_disable_members" else 1)
            self.redirect_admin("members")
            return
        if action in {"bulk_delete_keys", "bulk_disable_keys", "bulk_enable_keys"}:
            # Bulk Key actions from the Keys-table checkboxes (admin
            # scope: any member's Keys, same as the single-Key forms).
            ids = _bulk_ids(form.get("key_ids", []), r"(legacy-)?[a-f0-9]{16}")
            if ids:
                if action == "bulk_delete_keys":
                    self.server.ledger.bulk_delete_keys(ids)
                else:
                    self.server.ledger.bulk_set_keys_enabled(
                        ids, 0 if action == "bulk_disable_keys" else 1)
            self.redirect_admin("keys")
            return
        if not re.fullmatch(r"[a-f0-9]{16}", mid):
            raise Rejected(400, "invalid_member_id")
        if action == "update" and field("enabled") in {"0","1"}:
            conc = field("concurrency_limit")
            if not re.fullmatch(r"[1-8]", conc or ""):
                raise Rejected(400, "invalid_concurrency_limit")
            self.server.ledger.update(mid, budget=budget, enabled=int(field("enabled")),
                                      concurrency_limit=int(conc))
        elif action == "rotate":
            token = self.server.ledger.update(mid, rotate=True)
            self.admin_page(new_token=token, view="members")
            return
        else:
            raise Rejected(400, "invalid_admin_action")
        self.redirect_admin("members")

    def panel_data(self, view, query, member_id=None):
        ledger = self.server.ledger
        data = ledger.summary(member_id, include_recent=False)
        query = query or {}
        if view == "overview":
            data["model_usage"] = ledger.model_usage(member_id)
            if member_id is None:
                with ledger.connection() as db:
                    data["overview_metrics"] = overview_metrics(db)
        elif view == "members" and member_id is None:
            msort = query.get("msort", ["name"])[0]
            mdir = query.get("mdir", ["asc"])[0]
            if msort not in {"name", "budget", "consumed", "remaining", "created"}:
                msort = "name"
            if mdir not in {"asc", "desc"}:
                mdir = "asc"
            data["members"] = ledger.members_sorted(msort, mdir)
            data["msort"], data["mdir"] = msort, mdir
            # Drawer Key lists copy via the single-fetch endpoint, so
            # they must NOT carry plaintext; summary() never does either.
            data["keys"] = ledger.list_keys(None)
        elif view == "keys":
            ksort = query.get("ksort", ["created"])[0]
            kdir = query.get("kdir", ["asc"])[0]
            if ksort not in {"member", "created", "status"}:
                ksort = "created"
            if kdir not in {"asc", "desc"}:
                kdir = "asc"
            data["keys"] = ledger.list_keys(member_id, ksort, kdir)
            data["ksort"], data["kdir"] = ksort, kdir
        elif view == "logs":
            page = query.get("page", ["1"])[0]
            model = query.get("model", [""])[0]
            # Member filter: admin only; the member view is already scoped.
            fmember = ""
            if member_id is None:
                fmember = query.get("member", [""])[0]
                if not re.fullmatch(r"[a-f0-9]{16}", fmember or ""):
                    fmember = ""
            # Key filter: a Key id from the dropdown. It must be one
            # of the Keys in scope for the current member selection;
            # anything else (including the old mask-prefix values)
            # falls back to all Keys.
            key_scope = member_id if member_id is not None else (fmember or None)
            key_options = ledger.key_filter_options(key_scope)
            fkey = query.get("key", [""])[0].strip()
            if fkey not in {o["id"] for o in key_options}:
                fkey = ""
            # Client filter: case-insensitive substring of the
            # request's User-Agent; empty means no filter.
            fclient = query.get("client", [""])[0].strip()[:128]
            # Status filter: exact ledger status; anything else means all.
            fstatus = query.get("status", [""])[0]
            if fstatus not in {"settled", "released", "unknown", "inflight"}:
                fstatus = ""
            sort = query.get("sort", ["time"])[0]
            direction = query.get("dir", ["desc"])[0]
            if sort not in {"time", "latency", "credits", "ttft", "tps", "inbound", "outbound"}:
                sort = "time"
            if direction not in {"asc", "desc"}:
                direction = "desc"
            history = ledger.request_history(
                member_id if member_id is not None else (fmember or None),
                model=model if re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", model) else "",
                page=int(page) if re.fullmatch(r"[1-9][0-9]{0,8}", page) else 1,
                key_id=fkey or None, client=fclient or None,
                status=fstatus or None, sort=sort, direction=direction,
            )
            history["member"] = fmember
            history["members"] = ledger.member_filter_options() if member_id is None else []
            history["keys"] = key_options
            data["history"] = history
            data["recent"] = history["rows"]
        return data

    def user_page(self, mid, new_token=None, *, view="overview", query=None):
        # Member view: only this member's own budget, usage, calls and
        # Keys. No upstream key, no connectivity test, no other members,
        # no management actions of any kind.
        data = self.panel_data(view, query, mid)
        member = data["members"][0] if data["members"] else None
        if member is None:
            raise Rejected(404, "member_not_found")
        counts = self.server.limiter.counts()
        nonce = secrets.token_urlsafe(16)
        page = render_user(member, data, self.server.issue_csrf("member:" + mid),
                           new_token, nonce=nonce,
                           inflight=counts["per_member"].get(mid, 0),
                           global_inflight=counts["global"], view=view, panel_path=self.panel_path())
        self.raw(200, page.encode(), "text/html; charset=utf-8", nonce=nonce)

    def admin_page(self, new_token=None, upstream_result=None, *, view="overview", query=None):
        # Quota section reads the REAL official usage endpoint (one GET, no
        # chat request, no credits spent). When the page is rendered right
        # after an explicit connectivity test, reuse that result.
        key = read_upstream_key(self.server.upstream_key_file) if view in {"overview", "upstream"} else None
        if upstream_result is not None:
            quota = upstream_result
        elif key is None:
            quota = None
        else:
            quota = test_upstream(key)
        stale_quota = None
        if key is not None and quota is not None:
            key_id = hashlib.sha256(key.encode()).digest()
            if quota["ok"]:
                quota = {**quota, "checked_at": datetime.now(BEIJING).strftime("%Y-%m-%d %H:%M:%S")}
                self.server._panel_quota_cache = key_id, quota
            else:
                last = self.server._panel_quota_cache
                if last is not None and last[0] == key_id:
                    stale_quota = last[1]
        data = self.panel_data(view, query)
        counts = self.server.limiter.counts()
        nonce = secrets.token_urlsafe(16)
        page = render(data, quota, self.server.issue_csrf("admin"), new_token,
                      key_tail=upstream_key_tail(key), test_result=upstream_result,
                      inflight=counts, nonce=nonce, view=view, panel_path=self.panel_path(),
                      stale_quota=stale_quota, open_upstream=(query or {}).get("upstream") == ["1"])
        self.raw(200, page.encode(), "text/html; charset=utf-8", nonce=nonce)


PANEL_STYLE = """
:root {
  color-scheme: light;
  --ink:#14253a; --muted:#54667b; --line:#dce6ef; --surface:#fff;
  --canvas:#f4f7fa; --accent:#087e70; --accent-dark:#056457; --tint:#e1f5f0;
  --blue:#225fc5; --blue-tint:#e9f1ff; --amber:#8a530b; --amber-tint:#fff3df;
  --danger:#ab3041; --danger-tint:#fff0f2;
  font: 14px/1.55 "Segoe UI Variable", "Microsoft YaHei UI", "PingFang SC", sans-serif;
}
*,*::before,*::after { box-sizing:border-box; }
body { margin:0; color:var(--ink); background:var(--canvas); }
.ks-shell { display:grid; grid-template-columns:clamp(190px, 13.2vw, 280px) minmax(0,1fr); min-height:100vh; }
.ks-member { --accent:var(--blue); --accent-dark:#194fa8; --tint:var(--blue-tint); }
.ks-sidebar {
  position:sticky; top:0; height:100vh; height:100dvh; min-height:0; overflow:auto;
  display:flex; flex-direction:column; gap:28px; padding:21px 14px;
  background:linear-gradient(160deg,#f7fbfd,#eef5f7); border-right:1px solid var(--line);
}
.ks-brand { display:flex; align-items:center; gap:11px; color:var(--ink); padding:0 10px; font-weight:780; font-size:1.4rem; }
.ks-brand-mark {
  display:grid; place-items:center; flex:none; width:36px; height:36px; color:#fff;
  background:linear-gradient(155deg,#1bc3b1,var(--accent)); border-radius:11px;
}
.ks-icon { display:inline-block; width:1.25rem; height:1.25rem; vertical-align:middle; flex:none; }
.ks-brand-mark .ks-icon { width:24px; height:24px; }
.ks-nav { display:grid; gap:5px; }
.ks-nav a { display:flex; gap:12px; align-items:center; padding:11px 12px; border-radius:9px; color:#40566c; font-weight:650; text-decoration:none; white-space:nowrap; }
.ks-nav a:hover,.ks-nav .active { color:var(--accent-dark); background:var(--tint); }
.ks-main { min-width:0; padding:clamp(16px, 1.6vw, 34px); container:panel / inline-size; }
.ks-page-head { display:grid; grid-template-columns:minmax(0,1fr) auto; align-items:start; gap:14px 20px; margin-bottom:20px; }
h1,h2 { margin:0; line-height:1.24; overflow-wrap:anywhere; }
h1 { font-size:clamp(1.55rem, 2.05vw, 2.6rem); letter-spacing:-.035em; }
h2 { font-size:1.23rem; }
p { margin:.45rem 0 .8rem; color:var(--muted); overflow-wrap:anywhere; }
a { color:var(--accent-dark); text-underline-offset:.2em; }
.ks-page-head p { max-width:84ch; margin-bottom:0; }
.ks-main.ks-main-admin { padding-block-start:clamp(10px,1vw,16px); }
.ks-page-name { position:absolute; width:1px; height:1px; margin:-1px; padding:0;
  overflow:hidden; clip-path:inset(50%); white-space:nowrap; border:0; }
.ks-identity { min-width:0; text-align:right; }
.ks-identity small { display:block; margin-top:4px; color:var(--muted); overflow-wrap:anywhere; }
.ks-account { position:relative; }
.ks-account summary {
  display:inline-flex; gap:7px; align-items:center; min-height:38px; max-width:100%;
  padding:6px 10px; border:1px solid var(--line); border-radius:9px;
  background:#f2f6fa; color:var(--ink); font-weight:650; cursor:pointer; list-style:none;
}
.ks-account summary::-webkit-details-marker { display:none; }
.ks-account summary:hover { background:var(--tint); }
.ks-account summary span { max-width:14rem; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.ks-chevron { width:14px; height:14px; transition:transform .18s; }
.ks-sidebar-foot { margin-block-start:auto; flex:none; min-width:0; padding-top:9px;
  border-top:1px solid var(--line); }
.ks-sidebar-foot .ks-identity { text-align:left; }
.ks-sidebar-foot .ks-account summary { display:flex; width:100%; padding:7px; gap:9px;
  border:0; background:transparent; }
.ks-sidebar-foot .ks-account summary:hover { background:var(--tint); }
.ks-sidebar-foot .ks-account summary .ks-account-profile { flex:1; min-width:0; }
.ks-account-profile small { margin-top:0; font-weight:500; }
.ks-sidebar-foot .ks-account .ks-account-avatar { display:grid; place-items:center; flex:none;
  width:34px; height:34px; background:var(--tint); color:var(--accent-dark); border-radius:9px; }
.ks-sidebar-foot .ks-account-menu { inset-inline:0; inset-block-start:auto; inset-block-end:calc(100% + 5px);
  min-width:0; }
.ks-sidebar-foot .ks-account-menu small { padding:3px 6px; }
@media(max-width:760px) {
  .ks-sidebar-foot { margin-block-start:0; padding-top:2px; }
  .ks-sidebar-foot .ks-account-menu { position:static; margin-top:5px; }
}
details[open]>summary .ks-chevron { transform:rotate(180deg); }
.ks-account-menu {
  position:absolute; z-index:2; inset-inline-end:0; inset-block-start:calc(100% + 6px);
  min-width:148px; padding:5px; background:var(--surface); border:1px solid var(--line);
  border-radius:10px; box-shadow:0 9px 26px #243d5522; text-align:left;
}
.ks-account-menu .ks-logout { width:100%; justify-content:flex-start; border:0; color:var(--danger); background:transparent; }
.ks-account-menu .ks-logout:hover { background:var(--danger-tint); }
.ks-status {
  display:inline-flex; align-items:center; gap:5px; padding:3px 9px; border-radius:999px;
  color:#116646; background:#e3f5ec; font-weight:680; font-size:.85rem; white-space:nowrap;
}
.ks-status .ks-icon { width:14px; height:14px; }
.ks-status.off { color:var(--danger); background:var(--danger-tint); }
.ks-status.pending { color:var(--amber); background:var(--amber-tint); }
.ks-status.released { color:#526276; background:#eaf0f5; }
.ks-status.running { color:var(--blue); background:var(--blue-tint); }
.ks-main section,.ks-once {
  min-width:0; margin:0 0 16px; padding:clamp(14px,1.5vw,24px);
  border:1px solid var(--line); border-radius:14px; background:var(--surface);
  box-shadow:0 3px 10px #172c3d09;
}
.ks-once { background:var(--tint); overflow-wrap:anywhere; }
.ks-section-head { display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:8px 14px; margin-bottom:7px; }
.ks-section-head h2 { display:flex; align-items:center; gap:9px; }
.ks-section-head h2 .ks-icon { color:var(--accent); width:21px; height:21px; }
.ks-kpis { display:grid; gap:10px; grid-template-columns:repeat(4,minmax(0,1fr)); margin-bottom:16px; }
.ks-member .ks-kpis { grid-template-columns:repeat(7,minmax(0,1fr)); margin:.95rem 0 0; }
.ks-kpi {
  min-width:0; display:flex; align-items:flex-start; gap:clamp(7px,1vw,15px);
  padding:clamp(10px,1vw,17px); border:1px solid var(--line); border-radius:11px;
  background:linear-gradient(145deg,#fff,#f5fafa);
}
.ks-member .ks-kpi { background:#fff; }
.ks-kpi-icon {
  display:grid; place-items:center; flex:none; width:clamp(32px,2.6vw,48px); aspect-ratio:1;
  color:var(--accent); background:var(--tint); border-radius:50%;
}
.ks-kpi-icon .ks-icon { width:53%; height:53%; }
.ks-kpi-icon.blue { color:var(--blue); background:var(--blue-tint); }
.ks-kpi-icon.amber { color:var(--amber); background:var(--amber-tint); }
.ks-kpi-icon.green { color:#087d56; background:#e3f5ec; }
.ks-kpi-label { display:block; color:var(--muted); font-weight:650; }
.ks-kpi-value { display:block; font-size:clamp(1.12rem,1.4vw,1.8rem); font-weight:800; line-height:1.2; font-variant-numeric:tabular-nums; margin-top:4px; overflow-wrap:anywhere; }
.ks-member .ks-kpi-value { font-size:clamp(1rem,1.25vw,1.48rem); }
.ks-kpi-note { display:block; color:var(--muted); font-size:.82rem; margin-top:3px; overflow-wrap:anywhere; }
.ks-ring { width:85%; height:85%; transform:rotate(-90deg); }
.ks-ring circle:first-child { stroke:#dceee6; }
.ks-ring circle:last-child { stroke:#209967; }
.ks-warning { display:block; color:var(--danger); font-weight:700; font-size:.85rem; }
.ks-del { margin-inline-end:6px; }
.ks-two-col { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:16px; }
.ks-two-col table { min-width:28rem; }
.ks-table-scroll { max-width:100%; overflow:auto; overscroll-behavior-x:contain; border:1px solid var(--line); border-radius:9px; }
table { border-collapse:separate; border-spacing:0; width:100%; min-width:37rem; font-size:.91rem; font-variant-numeric:tabular-nums; }
.ks-calls table { min-width:69rem; }
thead th { background:#eef3f8; color:#354c63; white-space:nowrap; }
th,td { padding:.65rem .73rem; text-align:left; vertical-align:middle; border-bottom:1px solid #e5edf4; }
tbody tr:nth-child(even) { background:#f8fbfd; }
tbody tr:last-child>* { border-bottom:0; }
tbody tr:hover { background:#f0f7fa; }
td code,td time { white-space:nowrap; }
code { font-family:"Cascadia Mono", Consolas, monospace; overflow-wrap:anywhere; }
.ks-empty,.ks-calls tbody td[colspan] { padding:16px; color:var(--muted); }
form { min-width:0; margin:.55rem 0; }
label { color:var(--muted); font-size:.88rem; }
input:not([type=hidden]),select,button,.ks-button {
  min-height:36px; min-width:0; max-width:100%; padding:6px 10px;
  border:1px solid #cad9e6; border-radius:8px; background:#fff; color:var(--ink); font:inherit;
}
button,.ks-button { display:inline-flex; align-items:center; justify-content:center; gap:6px; font-weight:650; text-decoration:none; cursor:pointer; background:#edf4fa; }
button:hover,.ks-button:hover { background:var(--tint); }
.ks-primary { color:#fff; background:var(--accent); border-color:var(--accent); }
.ks-primary:hover { background:var(--accent-dark); }
button:is([value=revoke_key],[value=delete_key],[value=delete_member],[value=clear_upstream_key],[value=bulk_delete_keys],[value=bulk_delete_members]) { color:var(--danger); border-color:#e8c2ca; background:#fff; }
button:is([value=revoke_key],[value=delete_key],[value=delete_member],[value=clear_upstream_key],[value=bulk_delete_keys],[value=bulk_delete_members]):hover { background:var(--danger-tint); }
.ks-bulk-bar { display:flex; align-items:center; flex-wrap:wrap; gap:8px; margin:0 0 10px; }
.ks-bulk-bar button:disabled { opacity:.45; cursor:not-allowed; }
.ks-bulk-hint { color:var(--muted); font-size:12px; }
th a.ks-sort { color:inherit; text-decoration:none; white-space:nowrap; }
th a.ks-sort:hover { text-decoration:underline; }
:is(a,button,input,select,summary,.ks-table-scroll):focus-visible { outline:2px solid #2666c4; outline-offset:2px; }
.ks-inline { display:inline; }
.ks-create { display:grid; grid-template-columns:minmax(8rem,1.4fr) minmax(8.5rem,1fr) repeat(2,minmax(8rem,1.1fr)) minmax(5.4rem,.7fr) auto; gap:9px; align-items:end; margin:14px 0; padding:10px; background:#f2f6fa; border:1px solid var(--line); border-radius:9px; }
.ks-create label { display:grid; gap:3px; min-width:0; }
.ks-create input { width:100%; }
.ks-budget-field { min-width:0; display:grid; grid-template-columns:minmax(0,1fr) 3.65rem; gap:5px; align-items:end; }
.ks-budget-field label { display:grid; gap:3px; min-width:0; }
.ks-budget-field input,.ks-budget-field select { width:100%; }
.ks-budget-field select { padding-inline:7px; }
.ks-key-form { display:flex; align-items:end; gap:8px; max-width:690px; margin:12px 0; }
.ks-key-form label { display:grid; flex:1; gap:3px; min-width:0; }
.ks-key-form button,.ks-create button { white-space:nowrap; }
.ks-key-settings { display:flex; align-items:end; flex-wrap:wrap; gap:7px; }
.ks-key-settings label { display:grid; flex:1 1 11rem; gap:3px; }
.ks-members table { min-width:48rem; }
.ks-members tbody td { white-space:nowrap; }
.ks-member-name { width:24%; min-width:11.5rem; max-width:22rem; overflow-wrap:anywhere; font-weight:700; }
.ks-member-name small { display:block; font-weight:400; color:var(--muted); }
.ks-member-drawer, .ks-request-drawer {
  position:fixed; inset:0 0 0 auto; margin:0; padding:0; width:min(100%,36rem);
  height:100vh; height:100dvh; max-width:100%; max-height:none; color:var(--ink);
  border:0; border-left:1px solid var(--line); background:var(--canvas);
  box-shadow:-12px 0 40px #182e4330; overflow:auto; overscroll-behavior:contain;
}
.ks-member-drawer:not([open]), .ks-request-drawer:not([open]) { display:none; }
.ks-member-drawer::backdrop, .ks-request-drawer::backdrop { background:#13263663; }
.ks-member-drawer-head, .ks-request-drawer-head {
  position:sticky; z-index:1; top:0; display:flex; align-items:start; justify-content:space-between;
  gap:12px; padding:16px 20px; border-bottom:1px solid var(--line); background:var(--surface);
}
.ks-member-drawer-head div, .ks-request-drawer-head div { min-width:0; }
.ks-member-drawer-head small, .ks-request-drawer-head small { display:block; margin-top:5px; color:var(--muted); overflow-wrap:anywhere; }
.ks-member-drawer-head form, .ks-request-drawer-head form { flex:none; margin:0; }
.ks-member-drawer-body, .ks-request-drawer-body { padding:14px 20px; display:grid; gap:12px; }
.ks-member-group { padding:14px; border:1px solid var(--line); border-radius:10px; background:var(--surface); }
.ks-member-group h3 { margin:0 0 8px; font-size:1rem; }
.ks-member-group form { margin:0; }
.ks-member-fields { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(100%,8rem),1fr)); gap:8px; margin-bottom:8px; }
.ks-member-fields label,.ks-member-key-create label { display:grid; gap:3px; min-width:0; }
.ks-member-key-create { display:flex; flex-wrap:wrap; gap:8px; align-items:end; }
.ks-member-key-create label { flex:1 1 10rem; }
.ks-member-keys { list-style:none; margin:8px 0; padding:0; }
.ks-member-keys li { display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:6px 10px; padding:6px 0; border-bottom:1px solid var(--line); }
.ks-member-keys .ks-key-meta { min-width:0; flex:1 1 13rem; overflow-wrap:anywhere; }
.ks-member-danger { border-color:#e8c2ca; }
@media (max-width:480px) {
  .ks-member-drawer-head,.ks-member-drawer-body,.ks-request-drawer-head,.ks-request-drawer-body { padding-inline:12px; }
  .ks-member-fields { grid-template-columns:repeat(2,minmax(0,1fr)); }
}
.ks-request-detail { display:grid; grid-template-columns:auto minmax(0,1fr); gap:5px 12px; margin:0; }
.ks-request-detail dt { color:var(--muted); white-space:nowrap; }
.ks-request-detail dd { margin:0; min-width:0; overflow-wrap:anywhere; }
.ks-request-detail dd code { overflow-wrap:anywhere; }
.ks-request-detail dd button { vertical-align:middle; }
.ks-overview-grid { display:grid; grid-template-columns:minmax(0,1fr) minmax(245px,28%); gap:16px; align-items:start; }
.ks-overview-aside { min-width:0; }
.ks-overview-aside .ks-api-endpoint + .ks-api-endpoint { margin-top:10px; }
@container panel (min-width:851px) {
  .ks-admin-overview-grid { align-items:stretch; margin-bottom:16px; }
  .ks-admin-overview-grid > .ks-analytics,
  .ks-admin-overview-grid > .ks-overview-aside > section { margin-bottom:0; }
  .ks-admin-overview-grid > .ks-overview-aside {
    align-self:start; display:flex; flex-direction:column; gap:16px;
  }
  .ks-admin-overview-grid > .ks-overview-aside > section { flex:none; }
}
.ks-upstream-card { min-width:0; }
.ks-upstream-card .ks-section-head { flex-wrap:wrap; }
.ks-upstream-card .ks-upstream-label { margin:0; font-weight:650; }
.ks-upstream-balance { font-size:clamp(1.55rem, 2vw, 2rem); font-weight:780; line-height:1.2; }
.ks-upstream-balance small { font-size:.8rem; font-weight:600; color:var(--muted); }
.ks-upstream-actions { display:flex; flex-wrap:wrap; justify-content:flex-end; gap:6px; margin-left:auto; }
.ks-upstream-actions > * { white-space:nowrap; }
.ks-upstream-facts { display:grid; grid-template-columns:auto minmax(0,1fr); gap:5px 10px;
  margin:12px 0 0; padding-top:11px; border-top:1px solid var(--line); font-size:.87rem; }
.ks-upstream-facts dt { color:var(--muted); }
.ks-upstream-facts dd { margin:0; min-width:0; text-align:right; overflow-wrap:anywhere;
  font-variant-numeric:tabular-nums; }
.ks-upstream-stale { color:#815313; font-weight:650; }
.ks-upstream-key-form { display:grid; gap:8px; margin-top:10px; }
.ks-upstream-key-form input { width:100%; }
.ks-upstream-drawer .ks-member-group p { margin:.45rem 0; }
.ks-upstream-danger button { color:#982b43; }
.ks-api-preview h3,.ks-connection-grid h3 { margin:0; font-size:1rem; }
.ks-api-preview .ks-button { margin-top:8px; }
.ks-api-url { display:flex; flex-wrap:wrap; align-items:center; gap:6px 10px; margin:7px 0; }
.ks-api-url code { min-width:0; flex:1 1 12em; border-radius:7px; padding:8px; background:#eef4f8; }
.ks-api-url button[hidden] { display:none; }
.ks-connection-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:12px; }
.ks-connection-grid article { min-width:0; padding:12px; border:1px solid var(--line); border-radius:9px; background:#f9fbfd; }
.ks-connection-grid article p { margin:.35rem 0; }
.ks-model-catalog table { min-width:54rem; }
.ks-log-filter { display:flex; align-items:end; flex-wrap:wrap; gap:8px; margin:12px 0; }
.ks-log-filter label { display:grid; gap:4px; }
.ks-log-filter select { width:min(18rem,100%); }
.ks-pager,.ks-pager nav { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:8px 12px; }
.ks-pager { margin-top:12px; color:var(--muted); font-size:.88rem; }
.ks-page-disabled { opacity:.66; padding:5px; }
.ks-analytics { container:analysis / inline-size; }
.ks-analytics-grid { position:relative; display:grid; grid-template-columns:minmax(0,1fr) auto; gap:14px; }
.ks-analytics-title { align-self:center; }
.ks-analytics-title p { margin:.25rem 0 0; font-size:.86rem; }
.ks-chart-radio { position:absolute; width:1px; height:1px; min-height:0; padding:0; clip-path:inset(50%); }
.ks-chart-switch { display:grid; grid-template-columns:repeat(4,auto); gap:4px; align-self:center; padding:4px; background:#f0f4f8; border-radius:10px; }
.ks-chart-switch label { padding:6px 9px; text-align:center; border-radius:7px; white-space:nowrap; cursor:pointer; font-weight:650; }
.ks-chart-switch label:hover { background:#e4edf5; }
#ks-model-spend:checked ~ .ks-chart-switch label[for="ks-model-spend"],
#ks-model-trend:checked ~ .ks-chart-switch label[for="ks-model-trend"],
#ks-model-share:checked ~ .ks-chart-switch label[for="ks-model-share"],
#ks-model-rank:checked ~ .ks-chart-switch label[for="ks-model-rank"] { background:var(--surface); color:var(--accent-dark); box-shadow:0 1px 4px #21374c1a; }
#ks-model-spend:focus-visible ~ .ks-chart-switch label[for="ks-model-spend"],
#ks-model-trend:focus-visible ~ .ks-chart-switch label[for="ks-model-trend"],
#ks-model-share:focus-visible ~ .ks-chart-switch label[for="ks-model-share"],
#ks-model-rank:focus-visible ~ .ks-chart-switch label[for="ks-model-rank"] { outline:2px solid #2666c4; outline-offset:1px; }
.ks-chart-panel { display:none; min-width:0; grid-column:1/-1; border-top:1px solid var(--line); padding-top:14px; }
#ks-model-spend:checked ~ .ks-chart-spend,#ks-model-trend:checked ~ .ks-chart-trend,
#ks-model-share:checked ~ .ks-chart-share,#ks-model-rank:checked ~ .ks-chart-rank { display:block; }
.ks-chart-panel h3 { margin:0; font-size:1.08rem; }
.ks-chart-stat { margin:.25rem 0 .9rem; font-variant-numeric:tabular-nums; }
.ks-chart-empty { display:grid; place-items:center; min-height:138px; margin:0; padding:14px; border:1px dashed var(--line); border-radius:9px; background:#f8fafc; text-align:center; }
.ks-chart-time {
  display:grid; grid-template-columns:3.6rem minmax(0,1fr); grid-template-rows:clamp(150px,15vw,245px) auto;
  gap:6px 9px; padding-block:7px; font-size:.82rem; color:var(--muted); font-variant-numeric:tabular-nums;
}
.ks-chart-axis { display:flex; flex-direction:column; justify-content:space-between; text-align:right; line-height:1; }
.ks-chart-plot { display:block; width:100%; height:100%; overflow:visible; }

.ks-design-shell { display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:12px; margin-bottom:16px; }
.ks-design-shell .ks-kpi { align-items:flex-start; min-width:0; }
.ks-design-shell .ks-kpi > div:last-child { min-width:0; }
.ks-design-shell .ks-kpi-value { overflow-wrap:anywhere; font-variant-numeric:tabular-nums; }
.ks-design-shell .ks-kpi-note { display:block; margin-top:4px; }
.ks-design-left { min-width:0; }
.ks-design-left > section { margin-bottom:0; }
.ks-design-left > section + section { margin-top:16px; }
.ks-design-insight .ks-section-head { margin-bottom:10px; }
.ks-design-insight .ks-section-head small { color:var(--muted); }
.ks-design-insight table { min-width:28rem; font-variant-numeric:tabular-nums; }
.ks-design-insight td:not(:first-child),.ks-design-insight th:not(:first-child) { text-align:right; white-space:nowrap; }
.ks-design-insight .ks-table-scroll { margin:0; }
.ks-design-insight > p { color:var(--muted); font-size:.82rem; margin:9px 0 0; }
.ks-design-eyebrow { display:block; color:var(--accent-dark); font-size:.78rem; font-weight:750; letter-spacing:.09em; margin-bottom:3px; }
@container panel (max-width:850px) {
  .ks-design-left > section:last-child { margin-bottom:16px; }
}
/* Keep the same icon, padding, type and background as the other KPI cards. */
.ks-throughput-values { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:12px; margin-top:4px; }
.ks-throughput-values span { display:block; color:var(--muted); font-size:.76rem; font-weight:600; }
.ks-throughput-values strong { display:block; color:var(--ink); font-size:clamp(1rem,1.42vw,1.38rem); white-space:nowrap; }
.ks-design-shell .ks-kpi > .ks-throughput-body { flex:1; }
@container panel (max-width:1010px) {
  .ks-design-shell { grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px; }
}
@container panel (max-width:520px) {
  .ks-design-shell { grid-template-columns:minmax(0,1fr); gap:8px; }
}

.ks-chart-gridline { stroke:var(--line); vector-effect:non-scaling-stroke; }
.ks-chart-area { fill:var(--tint); }
.ks-chart-line { stroke:var(--accent); stroke-width:2.5; stroke-linejoin:round; stroke-linecap:round; fill:none; vector-effect:non-scaling-stroke; }
.ks-chart-dates { grid-column:2; display:grid; grid-template-columns:repeat(7,minmax(0,1fr)); text-align:center; }
.ks-chart-legend,.ks-chart-ranking { display:grid; gap:6px; list-style:none; padding:0; margin:8px 0 0; }
.ks-chart-spend .ks-chart-legend { grid-template-columns:repeat(auto-fit,minmax(min(100%,225px),1fr)); }
.ks-chart-legend li { display:grid; grid-template-columns:12px minmax(0,1fr) auto auto; align-items:center; gap:7px; padding:6px 8px; border-radius:7px; background:#f4f7fa; font-size:.86rem; overflow-wrap:anywhere; }
.ks-chart-dot { width:12px; height:12px; }
.ks-chart-percent { color:var(--muted); font-variant-numeric:tabular-nums; }

.ks-chart-time { padding-top:21px; color:inherit; }
.ks-chart-axis,.ks-chart-dates { color:var(--muted); }
.ks-day-total { font-size:13px; font-weight:700; fill:currentColor; stroke:none; }
.ks-chart-sr { position:absolute; width:1px; height:1px; overflow:hidden; clip-path:inset(50%); }
.ks-chart-mobile-totals { display:none; }
@container analysis (max-width:475px) {
  .ks-chart-time { padding-top:9px; grid-template-rows:clamp(150px,15vw,245px) auto auto; }
  .ks-day-total { display:none; }
  .ks-chart-mobile-totals { grid-column:2; display:grid; grid-template-columns:repeat(7,minmax(0,1fr));
    text-align:center; font-size:.64rem; font-weight:700; color:inherit; }
}
.ks-chart-split { display:grid; grid-template-columns:minmax(140px,215px) minmax(0,1fr); align-items:center; gap:15px 24px; max-width:760px; }
.ks-chart-donut { width:100%; max-width:215px; height:auto; justify-self:center; }
.ks-chart-ranking { max-width:900px; }
.ks-chart-ranking li { display:grid; grid-template-columns:2ch minmax(0,1fr) auto; align-items:center; gap:0 10px; padding:5px 0; }
.ks-chart-rank-number { color:var(--muted); font-variant-numeric:tabular-nums; }
.ks-chart-ranking meter { grid-column:2/-1; width:100%; height:9px; }
.ks-chart-ranking meter::-webkit-meter-bar { border:0; background:#edf2f7; }
.ks-chart-ranking meter::-webkit-meter-optimum-value { background:var(--accent); }
.ks-chart-ranking meter::-moz-meter-bar { background:var(--accent); }
@container panel (max-width:1100px) { .ks-member .ks-kpis { grid-template-columns:repeat(4,minmax(0,1fr)); } }
@container panel (max-width:850px) {
  .ks-create { grid-template-columns:repeat(3,minmax(0,1fr)); }
  .ks-two-col,.ks-overview-grid { grid-template-columns:minmax(0,1fr); gap:0; }
}
@container panel (max-width:660px) {
  .ks-kpis,.ks-member .ks-kpis { grid-template-columns:repeat(2,minmax(0,1fr)); }
  .ks-connection-grid { grid-template-columns:minmax(0,1fr); }
}
@container analysis (max-width:620px) {
  .ks-analytics-grid { grid-template-columns:minmax(0,1fr); }
  .ks-chart-switch { grid-template-columns:repeat(2,minmax(0,1fr)); }
  .ks-chart-split { grid-template-columns:minmax(0,1fr); }
  .ks-chart-donut { max-width:148px; }
  .ks-chart-time { grid-template-columns:2.65rem minmax(0,1fr); gap:6px 4px; }
  .ks-chart-dates { font-size:.74rem; }
}
@container panel (max-width:415px) { .ks-create { grid-template-columns:repeat(2,minmax(0,1fr)); } .ks-create button { grid-column:1/-1; } .ks-account summary span { max-width:6.5rem; } }
@media (max-width:760px) {
  .ks-shell { display:block; }
  .ks-sidebar { position:static; height:auto; gap:10px; padding:10px 14px; border:0; border-bottom:1px solid var(--line); }
  .ks-brand { padding:0; font-size:1.12rem; }
  .ks-brand-mark { width:29px; height:29px; border-radius:8px; }
  .ks-brand-mark .ks-icon { width:20px; height:20px; }
  .ks-nav { display:flex; overflow:auto; }
  .ks-nav a { padding:6px 8px; gap:6px; }
  .ks-nav a .ks-icon { width:15px; height:15px; }
  .ks-page-head { gap:8px; }
}
@media (prefers-reduced-motion:reduce) { .ks-chevron { transition:none; } }
"""


PANEL_ICONS = {
    "cube": '<path d="m12 2 9 5v10l-9 5-9-5V7l9-5Z"/><path d="m3 7 9 5 9-5M12 12v10M7.5 4.5l9 5"/>',
    "home": '<path d="m3 10 9-7 9 7v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2Z"/><path d="M9 21v-7h6v7"/>',
    "users": '<circle cx="9" cy="8" r="3"/><path d="M2 21v-2a5 5 0 0 1 5-5h4a5 5 0 0 1 5 5v2M17 5a3 3 0 0 1 0 6m2 4a4 4 0 0 1 3 4v2"/>',
    "person": '<circle cx="12" cy="8" r="4"/><path d="M4 21v-1a6 6 0 0 1 6-6h4a6 6 0 0 1 6 6v1Z"/>',
    "key": '<path d="M15.5 4a5.5 5.5 0 0 0-5.2 7.3L3 18.6V21h3l1.1-1.1v-2h2v-2h2l1.7-1.7A5.5 5.5 0 1 0 15.5 4Z"/><path d="M16 8h.01"/>',
    "database": '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 4 16 4 16 0V5M4 12c0 4 16 4 16 0"/>',
    "list": '<rect x="4" y="3" width="16" height="18" rx="2"/><path d="M8 8h.01M8 12h.01M8 16h.01M12 8h4m-4 4h4m-4 4h4"/>',
    "calendar": '<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M7 3v4m10-4v4M3 10h18m-13 6 2 2 4-4"/>',
    "layers": '<path d="m2 8 10-5 10 5-10 5-10-5Zm0 4 10 5 10-5M2 16l10 5 10-5"/>',
    "clock": '<path d="M6 3h12M6 21h12M7 3v4l5 5-5 5v4m10-18v4l-5 5 5 5v4"/>',
    "activity": '<path d="M3 12h4l3-6 4 12 3-6h4"/>',
    "check": '<path d="m5 12 4 4L19 6"/>',
    "down": '<path d="m6 9 6 6 6-6"/>',
    "exit": '<path d="M10 17l5-5-5-5m5 5H3m9-9h6a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2h-6"/>',
    "reload": '<path d="M20 11a8 8 0 0 0-14-5L3 9m0-5v5h5m-4 4a8 8 0 0 0 14 5l3-3m0 5v-5h-5"/>',
}


def panel_icon(name, extra_class=""):
    return (f'<svg class="ks-icon {extra_class}" viewBox="0 0 24 24" fill="none" '
            f'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
            f'stroke-linejoin="round" aria-hidden="true">{PANEL_ICONS[name]}</svg>')


def panel_sidebar(label, links, view, path, *, account):
    items = []
    for target, icon, title in links:
        current = ' class="active" aria-current="page"' if target == view else ""
        items.append(f'<a href="{path}?view={target}"{current}>{panel_icon(icon)}{title}</a>')
    return (f'<aside class="ks-sidebar"><div class="ks-brand">'
            f'<span class="ks-brand-mark">{panel_icon("cube")}</span>KivaStep</div>'
            f'<nav class="ks-nav" aria-label="{label}">{"".join(items)}</nav>'
            f'<footer class="ks-sidebar-foot">{account}</footer></aside>')


def panel_account(label, member_id=None, *, path="/admin"):
    identity = f'<small>ID：{html.escape(str(member_id))}</small>' if member_id is not None else ""
    return f"""<div class="ks-identity"><details class="ks-account">
<summary><span class="ks-account-avatar">{panel_icon("person")}</span>
<span class="ks-account-profile">{html.escape(label)}<small>当前登录</small></span>{panel_icon("down", "ks-chevron")}</summary>
<div class="ks-account-menu">{identity}<button type="button" class="ks-logout" data-logout-url="{path}/logout">{panel_icon("exit")}退出登录</button></div>
</details></div>"""


def panel_metric(symbol, label, value, note="", tone=""):
    note_html = f'<span class="ks-kpi-note">{note}</span>' if note else ""
    return f"""<div class="ks-kpi"><div class="ks-kpi-icon {tone}">{symbol}</div>
<div><span class="ks-kpi-label">{label}</span><strong class="ks-kpi-value">{value}</strong>{note_html}</div></div>"""


def panel_call_time(value):
    """Render a stored UTC timestamp as Beijing time for display.
    Values without a tz suffix are UTC. The <time> datetime attribute
    keeps the UTC machine-readable value; the visible text is Beijing."""
    try:
        stamp = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return html.escape(str(value)) if value is not None else "—"
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    utc_iso = stamp.astimezone(timezone.utc).isoformat(timespec="seconds")
    bj = stamp.astimezone(BEIJING)
    return f'<time datetime="{utc_iso}">{bj:%Y-%m-%d %H:%M:%S}</time>'


def panel_key_cell(row):
    """Log Key cell: Key name with the mask in small print underneath;
    mask only when the Key was deleted (no name row left); '—' when the
    row predates key_mask."""
    mask = row.get("key_mask")
    if not mask:
        return "<td>—</td>"
    code = f"<code>ksm_…{html.escape(mask)}</code>"
    name = row.get("key_name")
    if name:
        return f"<td>{html.escape(name)}<br><small>{code}</small></td>"
    return f"<td>{code}</td>"


def panel_client_cell(row):
    """Log client cell: the request's User-Agent, wrapped to at most two
    lines: the first 18 chars on line one, the next 18 chars on line
    two with '…' appended when more remains (full value in a title
    tooltip); '—' when the row predates the field or the request
    carried no User-Agent. Display only."""
    client = row.get("client")
    if not client:
        return "<td>—</td>"
    first, rest = client[:18], client[18:]
    if not rest:
        shown = html.escape(first)
    elif len(rest) <= 18:
        shown = html.escape(first) + "<br>" + html.escape(rest)
    else:
        shown = html.escape(first) + "<br>" + html.escape(rest[:18]) + "…"
    return (f'<td title="{html.escape(client, quote=True)}">'
            f"{shown}</td>")


def panel_request_drawer(row, hidden="", *, admin=False):
    """Right-side detail drawer for one log row (2026-12-08): the full
    request record, since the 请求 ID column is hidden from the table.
    One <dialog> per row, rendered outside #ks-logs so the 30 s
    auto-refresh swaps it as a whole; opened by [data-request-dialog]
    (delegated, so it survives refresh). Admins also get the release
    form here for unknown rows (it used to sit in the table's 操作
    column). Display only, except the admin release form."""
    esc = lambda v: html.escape(str(v), quote=True)
    labels = {"settled": "已结算", "unknown": "待核对", "released": "已释放", "inflight": "处理中"}
    num = lambda v: f"{v:,}" if v is not None else "—"
    rid = row["id"]
    latency = f"{row['latency_ms'] / 1000:.1f} 秒" if row.get("latency_ms") is not None else "—"
    ttft = panel_ttft(row)
    ttft_text = f"{ttft} 秒" if ttft != "—" else "—"
    inbound = panel_ms(row.get("inbound_ms"))
    inbound_text = f"{inbound} 秒" if inbound != "—" else "—"
    outbound = panel_ms(row.get("outbound_ms"))
    outbound_text = f"{outbound} 秒" if outbound != "—" else "—"
    reason = settle_reason_label(row.get("settle_reason")) if row.get("settle_reason") else ""
    probe = row.get("probe_delta")
    probe_text = f"{probe:,} · {row.get('probe_status') or '—'}" if probe is not None else "—"
    timing = None
    try:
        timing = json.loads(row.get("timing_json") or "")
    except (ValueError, TypeError):
        timing = None
    if not isinstance(timing, dict):
        timing = None
    timeline = ""
    if timing:
        parts = []
        for key, label in (("probe_ms", "探针"), ("headers_ms", "上游响应头"),
                           ("first_event_ms", "首帧"), ("budget_ms", "首帧预算")):
            value = timing.get(key)
            parts.append(f"<dt>{label}</dt><dd>{f'{value:,} ms' if isinstance(value, int) else '—'}</dd>")
        timeline = f"""<div class="ks-member-group"><h3>首帧时间线</h3><dl class="ks-request-detail">{''.join(parts)}</dl></div>"""
    key_name = row.get("key_name")
    key_text = esc(key_name) if key_name else ""
    mask = row.get("key_mask")
    if mask:
        key_text += (f"<br><small><code>ksm_…{esc(mask)}</code></small>" if key_text
                     else f"<code>ksm_…{esc(mask)}</code>")
    if not key_text:
        key_text = "—"
    member_row = f"<dt>成员</dt><dd>{esc(row.get('name') or '—')}</dd>" if admin else ""
    release = ""
    if admin and row.get("status") == "unknown":
        release = f"""<div class="ks-member-group"><h3>释放预留</h3><form method="post" action="/admin/members">{hidden}
<input type="hidden" name="request_id" value="{esc(rid)}">
<button name="action" value="release">释放</button></form></div>"""
    return f"""<dialog class="ks-request-drawer" id="req-{esc(rid)}" aria-label="调用详情">
<header class="ks-request-drawer-head"><div><h2>调用详情</h2><small>{esc(row['model'])} · {panel_call_time(row['at'])}</small></div>
<form method="dialog"><button autofocus>关闭</button></form></header>
<div class="ks-request-drawer-body">
<div class="ks-member-group"><h3>基本信息</h3><dl class="ks-request-detail">
<dt>请求 ID</dt><dd><code>{esc(rid)}</code> <button type="button" data-copy-url="{esc(rid)}" hidden>复制</button></dd>
<dt>时间</dt><dd>{panel_call_time(row['at'])}</dd>
{member_row}<dt>Key</dt><dd>{key_text}</dd>
<dt>模型</dt><dd>{esc(row['model'])}</dd>
<dt>客户端</dt><dd>{esc(row.get('client') or '—')}</dd>
<dt>思考强度</dt><dd>{esc(row.get('reasoning_effort') or '—')}</dd>
</dl></div>
<div class="ks-member-group"><h3>用量与结算</h3><dl class="ks-request-detail">
<dt>输入</dt><dd>{panel_compact_tokens(row.get('prompt_tokens'))}</dd>
<dt>缓存</dt><dd>{panel_compact_tokens(row.get('cached_input_tokens'))}</dd>
<dt>输出</dt><dd>{num(row.get('completion_tokens'))}</dd>
<dt>状态</dt><dd>{labels[row['status']]}{f" · {esc(reason)}" if reason else ""}</dd>
<dt>Credits</dt><dd>{panel_credits_cell(row)}</dd>
<dt>预留</dt><dd>{num(row.get('reserved'))}</dd>
</dl></div>
<div class="ks-member-group"><h3>耗时</h3><dl class="ks-request-detail">
<dt>TTFT</dt><dd>{ttft_text}</dd>
<dt>TPS</dt><dd>{panel_tps(row)}</dd>
<dt>入站</dt><dd>{inbound_text}</dd>
<dt>出站</dt><dd>{outbound_text}</dd>
<dt>总耗时</dt><dd>{latency}</dd>
</dl></div>
<div class="ks-member-group"><h3>上游与探针</h3><dl class="ks-request-detail">
<dt>上游请求</dt><dd>{esc(row.get('upstream_request_id') or '—')}</dd>
<dt>探针差额</dt><dd>{probe_text}</dd>
</dl></div>
{timeline}{release}</div>
</dialog>"""


def panel_model_cell(row):
    """Log model cell: model name with the recorded thinking intensity
    in parentheses when one exists, e.g. step-5 (medium); bare model
    name when no intensity was recorded (old rows, or models without
    such a setting). Display only."""
    model = row.get("model") or ""
    effort = row.get("reasoning_effort")
    if not effort:
        return f"<td>{html.escape(str(model))}</td>"
    return f"<td>{html.escape(str(model))} ({html.escape(str(effort))})</td>"


def panel_ttft(row):
    """Time to first token in seconds, one decimal; '—' when the row predates the field."""
    value = row.get("ttft_ms")
    return f"{value / 1000:.1f}" if value is not None else "—"


def panel_ms(value):
    """Milliseconds as seconds, one decimal; '—' when None. Same
    display format as TTFT (inbound/outbound timing, 2026-12-06)."""
    return f"{value / 1000:.1f}" if value is not None else "—"


def panel_credits_cell(row):
    """One log row's Credits, with its share of the Key cap (owner 2026-12-06).
    Capped Key: percentage on its own first line, Credits number below.
    Unlimited Key (key_budget NULL), old row without key_id, or no Credits:
    just the number (or '—'). Display only; settlement and admission untouched."""
    credits = row.get("credits")
    if credits is None:
        return "—"
    # Preserve fractional Credits and do not abbreviate actionable values.
    text = f"{Decimal(str(credits)):,f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    budget = row.get("key_budget")
    if budget is None or budget <= 0:
        return text
    return f"{credits / budget * 100:.1f}%<br>{text}"


def panel_compact_tokens(value):
    """Input/cache tokens: 0-999 as-is, >=1000 in thousands with one decimal,
    trailing '.0' stripped (1000 -> 1k, 75415 -> 75.4k); None stays '—'.
    Output/TPS/Credits are never compressed."""
    if value is None:
        return "—"
    if value < 1000:
        return f"{value:,}"
    return f"{value / 1000:.1f}".rstrip("0").rstrip(".") + "k"


def panel_bucket_name(name):
    """Display name for an upstream bucket: the subscription bucket is the Pro Plan."""
    return "Pro Plan" if name == "subscription" else name


def panel_remaining_cell(limit, remaining):
    """Remaining as a one-decimal percent with the absolute value in small text."""
    if type(limit) is int and type(remaining) is int and limit:
        return f"{remaining / limit * 100:.1f}%<br><small>{remaining:,}</small>"
    if type(remaining) is int:
        return f"—<br><small>{remaining:,}</small>"
    return "—"


def panel_tps(row):
    """Output tokens per second, one decimal. Streaming divides by the
    seconds after the first frame; non-streaming (or rows without a
    first-frame time) by the total seconds. '—' with no output or no
    elapsed time, so there is never a division by zero."""
    completion = row.get("completion_tokens")
    latency = row.get("latency_ms")
    if not completion or not latency:
        return "—"
    ttft = row.get("ttft_ms")
    if ttft is not None and ttft < latency:
        value = completion * 1000.0 / (latency - ttft)
    else:
        value = completion * 1000.0 / latency
    return f"{value:.1f}"


# Desensitized settlement reasons (Dot 2026-12-05): short fixed codes
# stored in requests.settle_reason, never a prompt, body or Key.
# upstream_http_<code> / upstream_http_<code>_midstream are built
# dynamically; everything else is in this table.
SETTLE_REASON_LABELS = {
    "stream_done_usage": "收到 [DONE]，有用量",
    "complete_usage": "完整响应，有用量",
    "message_stop_usage": "收到 message_stop，有用量",
    "stream_cut_no_usage": "流提前结束，无用量",
    "done_no_usage": "收到 [DONE]，无用量",
    "complete_no_usage": "响应完整，无用量",
    "message_stop_no_usage": "收到 message_stop，无用量",
    "no_frames_no_usage": "未收到任何帧",
    "usage_conflict": "用量自相矛盾",
    "zero_usage_unrecovered": "全零用量未恢复",
    "message_invalid": "消息无效",
    "cache_creation_unpriced": "含缓存写入，待定价",
    "upstream_error_event": "上游 error 事件",
    "asr_complete": "ASR 已完成",
    "asr_incomplete_stream": "ASR 流中断",
    "asr_upstream_error": "ASR 上游 error 事件",
    "asr_invalid_event": "ASR 事件无效",
    "asr_unexpected_response": "ASR 响应异常",
    "asr_response_too_large": "ASR 响应过大",
    "tts_complete": "TTS 已完成",
    "tts_incomplete_audio": "TTS 音频不完整",
    "tts_invalid_audio": "TTS 音频无效",
    "tts_unexpected_response": "TTS 响应异常",
    "tts_invalid_length": "TTS 音频长度异常",
    "upstream_timeout": "上游超时",
    "upstream_unavailable": "上游不可用",
    "upstream_bad_response": "上游响应异常",
    "connection_reset": "连接被重置",
    "client_disconnect": "客户端断开",
    "upstream_key_missing": "未配置上游 Key",
    "upstream_key_invalid": "上游 Key 无效",
}


def settle_reason_label(code):
    """Chinese label for a settle_reason code; unknown codes pass through."""
    if not code:
        return ""
    if code.startswith("upstream_http_"):
        rest = code[len("upstream_http_"):]
        midstream = rest.endswith("_midstream")
        num = rest[:-len("_midstream")] if midstream else rest
        if num.isdigit():
            return f"上游 HTTP {num}" + ("（流中）" if midstream else "")
    return SETTLE_REASON_LABELS.get(code, code)


def panel_settle_reason(row):
    """Status-cell extras for a log row. Unknown/released rows show the
    desensitized reason visibly (that is the point: an unknown row's cause
    must be readable at a glance); settled rows keep the table compact
    and carry the reason only as a hover title. The upstream request id,
    when recorded, rides in the same hover title for support queries.
    Returns (visible_html, title_attr)."""
    code = row.get("settle_reason")
    label = settle_reason_label(code) if code else ""
    upid = row.get("upstream_request_id")
    title = label
    if upid:
        title = f"{title} · 上游请求 {upid}" if title else f"上游请求 {upid}"
    visible = ""
    if label and row.get("status") in ("unknown", "released"):
        visible = f"<br><small>{html.escape(label)}</small>"
    title_attr = f' title="{html.escape(title, quote=True)}"' if title else ""
    return visible, title_attr


def panel_url(address):
    url = html.escape(address, quote=True)
    return f'<div class="ks-api-url"><code>{url}</code><button type="button" data-copy-url="{url}" hidden>复制</button></div>'


def panel_api_preview(path, *, anthropic=False):
    anthropic_address = (f'<div class="ks-api-endpoint"><h3>Anthropic SDK Base URL</h3>'
                         f'{panel_url(PUBLIC_STEP_PLAN)}</div>') if anthropic else ""
    return f"""<section class="ks-api-preview"><div class="ks-section-head"><h2>{panel_icon("key")}API 信息</h2></div>
<p>Step Plan · 消耗套餐 Credits</p>
<div class="ks-api-endpoint"><h3>OpenAI SDK Base URL</h3>
{panel_url(PUBLIC_STEP_PLAN + "/v1")}</div>
{anthropic_address}<a class="ks-button" href="{path}?view=connection">查看接入地址和模型</a></section>"""


def panel_connection():
    routes = (
        ("OpenAI SDK Base URL", PUBLIC_STEP_PLAN + "/v1", "OpenAI 兼容", ""),
        ("Claude Code / Anthropic SDK Base URL", PUBLIC_STEP_PLAN, "Anthropic 兼容",
         "填入 ANTHROPIC_BASE_URL。客户端会自动追加 /v1/messages，请勿填写完整请求地址。"),
        ("Chat Completions", PUBLIC_STEP_PLAN + "/v1/chat/completions", "OpenAI 兼容 · 完整请求地址", ""),
        ("Messages", PUBLIC_STEP_PLAN + "/v1/messages", "Anthropic 兼容 · 完整请求地址", ""),
    )
    cards = []
    for name, address, detail, note in routes:
        note_html = f"<p>{note}</p>" if note else ""
        cards.append(f'<article><h3>{name}</h3><p>{detail}</p>{panel_url(address)}{note_html}</article>')
    catalog = render_model_catalog(
        [(model, kind) for model, kind, _, _ in MODEL_CATALOG],
        CATALOG_ACTIVE_MODELS, icon=panel_icon("layers"), hold_cap=MAX_HOLD_CREDITS)
    return f"""<section><div class="ks-section-head"><h2>{panel_icon("key")}Step Plan 接入信息</h2></div>
<p>Step Plan · 消耗套餐 Credits</p><div class="ks-connection-grid">{''.join(cards)}</div></section>
{catalog}"""


def panel_sort_link(path, view, extra, sort_param, dir_param, current_sort, current_dir, key, label, default_dir="desc"):
    """GET sort link for a table header. Sorting is a plain GET, changes
    no state, and keeps the no-store / bfcache behaviour. Clicking the
    active column flips direction (arrow shows the current one);
    clicking another column uses its default direction. extra carries
    the filters to preserve; the page is reset to 1."""
    if current_sort == key:
        direction = "asc" if current_dir == "desc" else "desc"
        arrow = " ↓" if current_dir == "desc" else " ↑"
    else:
        direction = default_dir
        arrow = ""
    query = {"view": view, **extra, sort_param: key, dir_param: direction}
    return (f'<a class="ks-sort" href="{path}?{html.escape(urlencode(query), quote=True)}">'
            f'{label}{arrow}</a>')


def panel_log_filters(history, path):
    model = history["model"]
    models = dict.fromkeys((*MODELS, *(item[0] for item in MODEL_CATALOG), model))
    options = "".join(f'<option value="{html.escape(item, quote=True)}"{" selected" if item == model else ""}>'
                      f'{html.escape(item)}</option>' for item in models if item)
    member_html = ""
    members = history.get("members") or []
    if members:
        selected = history.get("member", "")
        member_options = "".join(
            f'<option value="{html.escape(m["id"], quote=True)}"'
            f'{" selected" if m["id"] == selected else ""}>'
            f'{html.escape(m["name"])}{"（已删除）" if m["deleted"] else ""}</option>'
            for m in members)
        member_html = (f'<label>成员 <select name="member">'
                       f'<option value="">全部成员</option>{member_options}</select></label>')
    key_html = ""
    keys = history.get("keys") or []
    if keys:
        selected = history.get("key", "")
        key_options = "".join(
            f'<option value="{html.escape(k["id"], quote=True)}"'
            f'{" selected" if k["id"] == selected else ""}>'
            f'{html.escape(k["label"] or "—")}（ksm_…{html.escape(k["key_prefix"])}）'
            f'{"（已删除成员）" if k.get("member_deleted") else ""}</option>'
            for k in keys)
        key_html = (f'<label>Key <select name="key">'
                    f'<option value="">全部 Key</option>{key_options}</select></label>')
    client_value = html.escape(history.get("client", ""), quote=True)
    status_labels = (("settled", "已结算"), ("unknown", "待核对"),
                     ("released", "已释放"), ("inflight", "处理中"))
    selected_status = history.get("status", "")
    status_options = "".join(
        f'<option value="{value}"{" selected" if value == selected_status else ""}>{label}</option>'
        for value, label in status_labels)
    return f"""<form class="ks-log-filter" method="get" action="{path}">
<input type="hidden" name="view" value="logs">{member_html}{key_html}
<label>模型 <select name="model">
<option value="">全部模型</option>{options}</select></label>
<label>状态 <select name="status">
<option value="">全部状态</option>{status_options}</select></label>
<label>客户端 <input name="client" maxlength="128" placeholder="如 codex" value="{client_value}"></label>
<input type="hidden" name="sort" value="{history["sort"]}"><input type="hidden" name="dir" value="{history["dir"]}">
<button class="ks-primary" type="submit">查询</button><a class="ks-button" href="{path}?view=logs">重置</a><button type="button" class="ks-button" id="ks-logs-refresh-now">立即刷新</button></form>"""


def panel_log_pager(history, path):
    page, pages, total = history["page"], history["pages"], history["total"]
    offset = history["offset"]

    def link(label, destination):
        if not 1 <= destination <= pages:
            return f'<span class="ks-page-disabled">{label}</span>'
        query = {"view": "logs", "page": destination}
        for field in ("model", "member", "key", "client", "status", "sort", "dir"):
            if history.get(field):
                query[field] = history[field]
        return f'<a class="ks-button" href="{path}?{html.escape(urlencode(query), quote=True)}">{label}</a>'

    count = f"第 {offset + 1:,} – {offset + len(history['rows']):,} 条，共 {total:,} 条" if total else "共 0 条"
    return f"""<footer class="ks-pager" id="ks-logs-pager"><span>{count}</span><nav aria-label="使用日志分页">
{link("上一页", page - 1)}<span>{page:,} / {pages:,}</span>{link("下一页", page + 1)}</nav></footer>"""


def panel_copy_button(key, fetch_path):
    """Copy button for a Key row. The table still shows only the mask
    (ksm_...xxxx) and the page never carries a Key's full text:
    clicking fetches the Key once from fetch_path (POST,
    per-permission), decrypting the stored ciphertext on demand; when
    no ciphertext is stored the fetch 404s and the button prompts to
    create a new Key or rotate instead of silently copying the mask
    (2026-12-06 02:43, owner decision per Dot 02:23)."""
    return (f'<button type="button" data-fetch-key="{html.escape(key["id"], quote=True)}" '
            f'data-fetch-url="{fetch_path}" hidden>复制</button>')


def panel_bulk_bar(form_id, action, hidden, delete_value, disable_value, enable_value):
    """One bulk-action bar: delete / disable / enable for the checked
    rows. Buttons start disabled; the panel script enables them once
    at least one checkbox is ticked. The checkboxes live in the table
    below and join this form via the HTML form attribute, so no form
    is ever nested inside another."""
    return (f'<form id="{form_id}" class="ks-bulk-bar" method="post" action="{action}" '
            f'data-bulk-delete>{hidden}'
            f'<button name="action" value="{delete_value}" disabled>批量删除</button>'
            f'<button name="action" value="{disable_value}" disabled>批量禁用</button>'
            f'<button name="action" value="{enable_value}" disabled>批量启用</button>'
            f'<span class="ks-bulk-hint">请先勾选要操作的行</span></form>')


def panel_bulk_check(form_id, field, value):
    return (f'<input type="checkbox" class="ks-bulk-check" name="{field}" '
            f'value="{html.escape(value, quote=True)}" form="{form_id}" '
            f'data-bulk-form="{form_id}" aria-label="选择此行">')


def panel_select_all(form_id):
    return f'<input type="checkbox" data-select-all="{form_id}" aria-label="全选">'


def panel_admin_keys(keys, hidden, path, ksort="created", kdir="asc"):
    entries = []
    dialogs = []
    for key in keys:
        active = key["enabled"]
        state = '<span class="ks-status">启用</span>' if active else '<span class="ks-status off">已作废</span>'
        mask = f"ksm_…{html.escape(key['key_prefix'])}"
        actions = []
        if active:
            actions.append(f'<form class="ks-inline" method="post" action="/admin/members">{hidden}'
                           f'<input type="hidden" name="key_id" value="{html.escape(key["id"], quote=True)}">'
                           '<input type="hidden" name="view" value="keys"><button name="action" value="revoke_key">作废</button></form>')
        actions.append(f'<form class="ks-inline ks-key-delete-form" method="post" action="/admin/members" data-key-mask="{mask}">{hidden}'
                       f'<input type="hidden" name="key_id" value="{html.escape(key["id"], quote=True)}">'
                       '<input type="hidden" name="view" value="keys"><button name="action" value="delete_key">删除</button></form>')
        actions.insert(0, panel_copy_button(key, "/admin/key"))
        actions.insert(1, panel_key_edit_button(key))
        dialogs.append(panel_key_edit_dialog(key, hidden, "/admin/members", view="keys"))
        entries.append(f"""<tr><td>{panel_bulk_check("ks-bulk-keys", "key_ids", key["id"])}</td><td>{html.escape(key['member_name'])}</td><td>{html.escape(key['label'] or '—')}</td><td><code>{mask}</code></td><td>{panel_key_limit_cell(key)}</td><td>{panel_call_time(key['created_at'])}</td><td>{state}</td><td>{' '.join(actions)}</td></tr>""")
    sort = lambda col, label, default="desc": panel_sort_link(
        path, "keys", {}, "ksort", "kdir", ksort, kdir, col, label, default)
    bulk = panel_bulk_bar("ks-bulk-keys", "/admin/members", hidden,
                          "bulk_delete_keys", "bulk_disable_keys", "bulk_enable_keys")
    return f"""<section><div class="ks-section-head"><h2>{panel_icon("key")}成员 API Key</h2>
<a class="ks-button" href="{path}?view=members">到成员页新建 Key</a></div>
{bulk}
<div class="ks-table-scroll" tabindex="0" role="region" aria-label="成员 API Key">
<table><thead><tr><th>{panel_select_all("ks-bulk-keys")}</th><th>{sort("member", "成员", "asc")}</th><th>名称</th><th>Key（掩码）</th><th title="空限额表示不限额；按预留准入、按实际用量结算。">限额 / 已用</th><th>{sort("created", "创建时间")}</th><th>{sort("status", "状态")}</th><th>操作</th></tr></thead>
<tbody>{''.join(entries) or '<tr><td class="ks-empty" colspan="8">没有 Key</td></tr>'}</tbody></table></div></section>{''.join(dialogs)}"""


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
            "document.querySelectorAll('[data-member-dialog]').forEach(function(b){"
            "var dialog=document.getElementById(b.dataset.memberDialog);"
            "b.addEventListener('click',function(){dialog.showModal();});});"
            "document.querySelectorAll('[data-key-edit-dialog]').forEach(function(b){"
            "var dialog=document.getElementById(b.dataset.keyEditDialog);"
            "b.addEventListener('click',function(){dialog.showModal();});});"
            "document.addEventListener('click',function(e){"
            "var b=e.target.closest?e.target.closest('[data-request-dialog]'):null;"
            "if(!b){return;}"
            "var dialog=document.getElementById(b.dataset.requestDialog);"
            "if(dialog){dialog.showModal();}"
            "});"
            "document.addEventListener('click',function(e){"
            "var d=e.target.closest?e.target.closest('dialog.ks-request-drawer'):null;"
            "if(d&&e.target===d){d.close();}"
            "});"
            "document.querySelectorAll('form.ks-delete-form').forEach(function(f){"
            "f.addEventListener('submit',function(e){"
            "var n=f.getAttribute('data-member-name')||'';"
            "if(!window.confirm('确定要删除成员「'+n+'」吗？该成员的全部 Key 立即失效，登录禁用；过去的调用记录保留原名、带已删除标记。')){e.preventDefault();}"
            "});});"
            "document.querySelectorAll('form.ks-key-delete-form').forEach(function(f){"
            "f.addEventListener('submit',function(e){"
            "var m=f.getAttribute('data-key-mask')||'';"
            "if(!window.confirm('确定要删除 Key '+m+' 吗？删除后该 Key 立即失效，不可恢复；该成员的历史调用记录不受影响。')){e.preventDefault();}"
            "});});"
            "function hide(){document.documentElement.style.display='none';}"
            "window.addEventListener('pagehide',function(){clearOnce();hide();});"
            "window.addEventListener('pageshow',function(e){"
            "if(e.persisted){clearOnce();hide();location.reload();}"
            "else{document.documentElement.style.display='';}});"
            "if(navigator.clipboard){document.querySelectorAll('[data-copy-url]').forEach(function(b){"
            "b.hidden=false;b.addEventListener('click',function(){"
            "navigator.clipboard.writeText(b.dataset.copyUrl).then(function(){b.textContent='已复制';},"
            "function(){b.textContent='请手动复制';});"
            "});});}"
            "if(navigator.clipboard){document.querySelectorAll('[data-fetch-key]').forEach(function(b){"
            "b.hidden=false;b.addEventListener('click',function(){"
            "function done(t){navigator.clipboard.writeText(t).then(function(){b.textContent='已复制';"
            "setTimeout(function(){b.textContent='复制';},2000);},"
            "function(){b.textContent='请手动复制';});}"
            "var csrf=(document.querySelector('input[name=csrf]')||{}).value||'';"
            "var body='key_id='+encodeURIComponent(b.dataset.fetchKey)+'&csrf='+encodeURIComponent(csrf);"
            "fetch(b.dataset.fetchUrl,{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:body})"
            ".then(function(r){if(!r.ok){throw 0;}return r.json();})"
            ".then(function(j){done(j.key);})"
            ".catch(function(){b.textContent='无法再次复制';b.disabled=true;"
            "window.alert('此 Key 无法再次复制，请新建或轮换。');});"
            "});});}"
            "function syncBulk(fid){"
            "var form=document.getElementById(fid);if(!form){return;}"
            "var any=false;"
            "document.querySelectorAll('.ks-bulk-check[data-bulk-form=\"'+fid+'\"]').forEach(function(c){if(c.checked){any=true;}});"
            "form.querySelectorAll('button[name=\"action\"]').forEach(function(b){b.disabled=!any;});}"
            "document.querySelectorAll('[data-select-all]').forEach(function(all){"
            "var fid=all.getAttribute('data-select-all');"
            "all.addEventListener('change',function(){"
            "document.querySelectorAll('.ks-bulk-check[data-bulk-form=\"'+fid+'\"]').forEach(function(c){c.checked=all.checked;});"
            "syncBulk(fid);});});"
            "document.querySelectorAll('.ks-bulk-check').forEach(function(c){"
            "c.addEventListener('change',function(){syncBulk(c.getAttribute('data-bulk-form'));});});"
            "document.querySelectorAll('form[data-bulk-delete]').forEach(function(f){"
            "syncBulk(f.id);"
            "f.addEventListener('submit',function(e){"
            "var n=0;document.querySelectorAll('.ks-bulk-check[data-bulk-form=\"'+f.id+'\"]').forEach(function(c){if(c.checked){n++;}});"
            "if(n===0){e.preventDefault();return;}"
            "var b=document.activeElement;"
            "if(b&&b.value&&b.value.indexOf('delete')!==-1){"
            "if(!window.confirm('确定要批量删除选中的 '+n+' 项吗？删除后不可恢复。')){e.preventDefault();}"
            "}});});"
            "document.querySelectorAll('[data-copy-key]').forEach(function(b){"
            "b.addEventListener('click',function(){"
            "var box=b.closest('.ks-once');var code=box?box.querySelector('code'):null;"
            "var text=code?code.textContent:'';"
            "function done(ok){b.textContent=ok?'已复制':'请手动复制';"
            "setTimeout(function(){b.textContent='复制';},2000);"
            "if(!ok&&code){var r=document.createRange();r.selectNodeContents(code);"
            "var s=window.getSelection();s.removeAllRanges();s.addRange(r);}}"
            "if(navigator.clipboard&&navigator.clipboard.writeText){"
            "navigator.clipboard.writeText(text).then(function(){done(true);},function(){done(false);});"
            "}else{done(false);}"
            "});});"
            "document.querySelectorAll('.ks-logout').forEach(function(b){""b.addEventListener('click',function(){""var lurl=b.dataset.logoutUrl;""var done=false;var once=function(){if(!done){done=true;location.href=lurl;}};""try{var x=new XMLHttpRequest();""x.open('GET',lurl,true,'logout','logout-'+Math.random().toString(36).slice(2));""x.timeout=3000;x.onload=once;x.onerror=once;x.ontimeout=once;x.send();""setTimeout(once,3500);}catch(e){once();}""});});""})();</script>")


def panel_refresh_script(nonce):
    """Auto-refresh for the logs view and the overview metrics (CSP
    nonce, no unsafe-inline). Every 30 s it fetches the current page
    URL (view/filters/sort/page preserved) and swaps only the live
    regions present on this page: the log table + pager (#ks-logs,
    #ks-logs-pager) and the metrics row (#ks-kpis, which carries the
    in-flight / available-budget numbers). The top bar, filter form,
    sort state and page scroll position are untouched; a failed fetch
    is silently skipped, never a full-page reload; while the user is
    typing in the filter form the round is skipped so an in-progress
    filter is never disturbed. The '立即刷新' button
    (#ks-logs-refresh-now) sits in the filter form next to 查询/重置
    (owner 2026-12-06 04:37) and calls the same tick() on click
    (disabled while a fetch is in flight); it does not reset or
    disturb the 30 s timer. The typing guard only skips when an
    input/select/textarea inside the form has focus, so a focused
    button still refreshes. The button only exists on the logs view;
    on the overview the 30 s timer alone refreshes the metrics, so
    the in-flight count updates without a manual full-page reload
    (owner 2026-12-06 05:52)."""
    if not nonce:
        return ""
    return (f'<script nonce="{nonce}">'
            "(function(){"
            "var box=document.getElementById('ks-logs');"
            "var drawers=document.getElementById('ks-request-drawers');"
            "var pager=document.getElementById('ks-logs-pager');"
            "var kpis=document.getElementById('ks-kpis');"
            "var btn=document.getElementById('ks-logs-refresh-now');"
            "if(!box&&!kpis){return;}"
            "var busy=false;"
            "function tick(){"
            "if(busy){return;}"
            "if(document.querySelector('.ks-request-drawer[open]')){return;}"
            "var form=document.querySelector('form.ks-log-filter');"
            "var ae=document.activeElement;"
            "if(form&&ae&&form.contains(ae)&&/^(INPUT|SELECT|TEXTAREA)$/.test(ae.tagName)){return;}"
            "busy=true;"
            "if(btn){btn.disabled=true;}"
            "fetch(location.href,{credentials:'same-origin'})"
            ".then(function(r){if(!r.ok){throw new Error('http '+r.status);}return r.text();})"
            ".then(function(html){"
            "var doc=new DOMParser().parseFromString(html,'text/html');"
            "if(box){var next=doc.getElementById('ks-logs');"
            "if(next){var sl=box.scrollLeft,st=box.scrollTop;box.innerHTML=next.innerHTML;box.scrollLeft=sl;box.scrollTop=st;}}"
            "if(pager){var np=doc.getElementById('ks-logs-pager');"
            "if(np){pager.innerHTML=np.innerHTML;}}"
            "if(drawers){var nd=doc.getElementById('ks-request-drawers');"
            "if(nd){drawers.innerHTML=nd.innerHTML;}}"
            "if(kpis){var nk=doc.getElementById('ks-kpis');"
            "if(nk){kpis.innerHTML=nk.innerHTML;}}"
            "})"
            ".catch(function(){})"
            ".finally(function(){busy=false;if(btn){btn.disabled=false;}});"
            "}"
            "if(btn){btn.addEventListener('click',function(){tick();});}"
            "setInterval(tick,30000);"
            "})();</script>")


def render_user(member, data, csrf="", new_token=None, inflight=0, global_inflight=0, nonce="", *, view="overview", panel_path="/admin"):
    """Member panel: own budget/usage, own Keys, and own calls only."""
    esc = lambda v: html.escape(str(v), quote=True)
    hidden = f'<input type="hidden" name="csrf" value="{esc(csrf)}">'
    token_box = (f'<aside class="ks-once"><strong>新 Key 仅显示一次</strong><br><code>{esc(new_token)}</code> '
                 f'<button type="button" data-copy-key>复制</button><br>'
                 f'请妥善保存，刷新后不再显示。</aside>') if new_token else ""
    key_rows = []
    key_dialogs = []
    for key in data.get("keys", []):
        status = "启用" if key["enabled"] else "已作废"
        status_class = "on" if key["enabled"] else "off"
        mask = f"ksm_…{esc(key['key_prefix'])}"
        actions = []
        if key["enabled"]:
            actions.append(panel_copy_button(key, "/user/key"))
        actions.append(f"""<form method="post" action="/user/keys" class="ks-inline">{hidden}"""
                           f"""<input type="hidden" name="key_id" value="{esc(key['id'])}">"""
                           f"""<button name="action" value="revoke_key">作废</button></form>""")
        actions.append(f"""<form method="post" action="/user/keys" class="ks-inline ks-key-delete-form" data-key-mask="{mask}">{hidden}"""
                       f"""<input type="hidden" name="key_id" value="{esc(key['id'])}">"""
                       f"""<button name="action" value="delete_key">删除</button></form>""")
        actions.insert(1, panel_key_edit_button(key))
        key_dialogs.append(panel_key_edit_dialog(key, hidden, "/user/keys"))
        key_rows.append(f"""<tr><td>{panel_bulk_check("ks-bulk-mykeys", "key_ids", key["id"])}</td><td>{esc(key['label'] or '—')}</td><td><code>{mask}</code></td>
<td>{panel_key_limit_cell(key)}</td>
<td>{panel_call_time(key['created_at'])}</td><td><span class="ks-status {status_class}">{status}</span></td><td>{' '.join(actions)}</td></tr>""")
    labels = {"settled": "已结算", "unknown": "待核对", "released": "已释放", "inflight": "处理中"}
    status_classes = {"settled": "on", "unknown": "pending", "released": "released", "inflight": "running"}
    remaining = max(0, member["budget"] - member["consumed"] - member["held_unknown"] - member["inflight"])
    used = member["consumed"] + member["held_unknown"] + member["inflight"]
    pct = (used / member["budget"] * 100) if member["budget"] else 0
    rem_pct = (remaining / member["budget"] * 100) if member["budget"] else 0
    available_arc = max(0, 100 - pct) if member["budget"] else 0
    ring = f"""<svg class="ks-ring" viewBox="0 0 40 40" fill="none" stroke-width="4" aria-hidden="true">
<circle cx="20" cy="20" r="16"/><circle cx="20" cy="20" r="16" pathLength="100" stroke-dasharray="{available_arc:.2f} 100"/></svg>"""
    pct_note = f'<span class="ks-warning">已用 {pct:.1f}%</span>' if pct >= 80 else ""
    status = ["停用", "启用"][member["enabled"]]
    status_class = "on" if member["enabled"] else "off"
    rows = []
    for row in data["recent"]:
        num = lambda v: f"{v:,}" if v is not None else "—"
        latency = f"{row['latency_ms'] / 1000:.1f}" if row.get("latency_ms") is not None else "—"
        reason_html, reason_title = panel_settle_reason(row)
        rows.append(f"""<tr><td>{panel_call_time(row['at'])}</td>{panel_key_cell(row)}{panel_model_cell(row)}{panel_client_cell(row)}
<td>{panel_compact_tokens(row.get('prompt_tokens'))}</td><td>{panel_compact_tokens(row.get('cached_input_tokens'))}</td><td>{num(row.get('completion_tokens'))}</td>
<td>{panel_ttft(row)}</td><td>{panel_tps(row)}</td><td>{panel_ms(row.get("inbound_ms"))}</td><td>{panel_ms(row.get("outbound_ms"))}</td><td>{latency}</td>
<td><span class="ks-status {status_classes[row['status']]}"{reason_title}>{labels[row['status']]}</span>{reason_html}</td>
<td>{panel_credits_cell(row)}</td><td><button type="button" data-request-dialog="req-{esc(row['id'])}">查看详情</button></td></tr>""")
    request_drawers = "".join(panel_request_drawer(row, hidden) for row in data["recent"])
    sidebar = panel_sidebar("成员面板导航", PANEL_MEMBER_LINKS, view, panel_path,
                            account=panel_account(member["name"], member["id"], path=panel_path))
    if view == "keys":
        title, description = "我的 API Key", "管理用于调用网关的个人 Key。"
        content = f"""<section id="keys"><div class="ks-section-head"><h2>{panel_icon("key")}我的 Key</h2></div>
<p>新建和作废立即生效。新建的 Key 明文会显示一次；之后仍可从表里复制全文。限额修改立即生效，无需重启；空限额表示不限额，只受成员预算约束。限额按预留做准入、按实际结算。</p>
<form class="ks-key-form" method="post" action="/user/keys">{hidden}
<label>Key 名称 <input name="name" maxlength="64" placeholder="如：本地开发、备用" required></label>
<label>限额 Credits（可选） <input name="key_budget" type="number" min="0" max="1000000000000" step="1" placeholder="空 = 不限额"></label>
<button class="ks-primary" name="action" value="create_key">{panel_icon("key")}新建 Key</button></form>
{panel_bulk_bar("ks-bulk-mykeys", "/user/keys", hidden, "bulk_delete_keys", "bulk_disable_keys", "bulk_enable_keys")}
<div class="ks-table-scroll" tabindex="0" role="region" aria-label="我的 Key（可横向滚动）"><table><thead><tr><th>{panel_select_all("ks-bulk-mykeys")}</th><th>名称</th><th>Key（前缀）</th><th>限额 / 已用</th><th>{panel_sort_link(panel_path, "keys", {}, "ksort", "kdir", data.get("ksort", "created"), data.get("kdir", "asc"), "created", "创建时间")}</th><th>{panel_sort_link(panel_path, "keys", {}, "ksort", "kdir", data.get("ksort", "created"), data.get("kdir", "asc"), "status", "状态")}</th><th>操作</th></tr></thead>
<tbody>{''.join(key_rows) or '<tr><td class="ks-empty" colspan="7">没有 Key</td></tr>'}</tbody></table></div></section>{''.join(key_dialogs)}"""
    elif view == "logs":
        title, description = "使用日志", "查看本人调用、结算和缓存记录。"
        history = data["history"]
        log_extra = {}
        for field in ("model", "key", "client", "status"):
            if history.get(field):
                log_extra[field] = history[field]
        log_sort = lambda col, label, default="desc": panel_sort_link(
            panel_path, "logs", log_extra, "sort", "dir",
            history["sort"], history["dir"], col, label, default)
        content = f"""<section class="ks-calls" id="calls"><div class="ks-section-head"><h2>{panel_icon("list")}使用日志</h2></div>
{panel_log_filters(history, panel_path)}
<p>缓存已计入输入 tokens。0 表示未命中，— 表示无记录。TTFT、入站、出站与总耗时以秒显示（一位小数）。TTFT 为首帧耗时，非流式等于总耗时；TPS 为每秒输出 tokens；入站为网关收到请求到发出上游请求的时间；出站为网关写响应给客户端累计花的时间；总耗时为网关收到请求到完成的总时间。思考强度显示在模型名后，如 step-5 (medium)，未传时 step-5 系列记 default（上游默认），没有记录时只显示模型名；点“查看详情”从右侧展开完整记录，点抽屉外空白处也可关闭。日志每 30 秒自动刷新。</p>
<div class="ks-table-scroll" id="ks-logs" tabindex="0" role="region" aria-label="我的最近调用（可横向滚动）"><table><thead><tr><th>{log_sort("time", "时间")}</th><th>Key</th><th>模型</th><th>客户端</th><th>输入</th><th>缓存</th><th>输出</th><th>{log_sort("ttft", "TTFT/s")}</th><th>{log_sort("tps", "TPS")}</th><th>{log_sort("inbound", "入站/s")}</th><th>{log_sort("outbound", "出站/s")}</th><th>{log_sort("latency", "总耗时/s")}</th><th>状态</th><th>{log_sort("credits", "Credits")}</th><th>操作</th></tr></thead>
<tbody>{''.join(rows) or '<tr><td colspan="15">没有调用</td></tr>'}</tbody></table></div>
{panel_log_pager(history, panel_path)}<div id="ks-request-drawers">{request_drawers}</div></section>"""
    elif view == "connection":
        title, description = "接入与模型", "查看客户端配置、请求地址和模型目录。"
        content = panel_connection()
    else:
        title, description = "我的用量", "查看月度预算和最近 7 天的模型使用数据。"
        status_badge = f'<span class="ks-status {status_class}">{status}</span>'
        concurrency_note = f"当前在途 {inflight} · 全局 {global_inflight} / 8"
        content = f"""<section id="budget"><div class="ks-section-head"><h2>{panel_icon("calendar")}我的月度预算</h2></div>
<p>周期 {esc(data['period'])}，单位为 Credits。所有 Key 共用成员并发上限。</p>
<div class="ks-kpis" id="ks-kpis">
{panel_metric(panel_icon("activity"), "状态", status_badge, tone="green")}
{panel_metric(panel_icon("layers"), "月预算", f"{member['budget']:,}")}
{panel_metric(panel_icon("check"), "已结算", f"{member['consumed']:,}", tone="green")}
{panel_metric(panel_icon("clock"), "待核对保留", f"{member['held_unknown']:,}", tone="amber")}
{panel_metric(panel_icon("reload"), "在途", f"{member['inflight']:,}")}
{panel_metric(ring, "可用预算", f"{rem_pct:.1f}%<br>{remaining:,}", pct_note, tone="green")}
{panel_metric(panel_icon("layers"), "并发上限", member["concurrency_limit"], concurrency_note)}
</div></section>
<div class="ks-overview-grid">
{render_model_analytics(data.get("model_usage"))}
{panel_api_preview(panel_path)}
</div>"""
    refresh_script = panel_refresh_script(nonce) if view in ("logs", "overview") else ""
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>KivaStep · {title}</title><link rel="icon" href="/favicon.ico"><style nonce="{nonce}">{PANEL_STYLE}</style>
<div class="ks-shell ks-member">{sidebar}<main class="ks-main" id="top">
<header class="ks-page-head"><div><h1>{title}</h1><p>{description}</p></div></header>
{token_box}{content}</main></div>{bfcache_script(nonce)}{refresh_script}</html>"""


def panel_budget_field(credits, label="月预算"):
    unit = "M" if credits >= BUDGET_UNITS["M"] else "K"
    value = Decimal(credits) / BUDGET_UNITS[unit]
    options = "".join(f'<option value="{key}"{" selected" if key == unit else ""}>{key}</option>'
                      for key in BUDGET_UNITS)
    return f"""<div class="ks-budget-field">
<label>{label} <input name="budget" type="number" min="0" step="any" required value="{value:f}"></label>
<select name="budget_unit" aria-label="预算单位" title="K = 1,000 Credits，M = 1,000,000 Credits">{options}</select></div>"""


def panel_members(data, hidden, inflight, path="/admin"):
    esc = lambda value: html.escape(str(value), quote=True)
    keys_by_member = {}
    for key in data.get("keys", []):
        keys_by_member.setdefault(key["member_id"], []).append(key)

    rows = []
    drawers = []
    key_dialogs = []
    per_member_live = inflight.get("per_member", {})
    for member in data["members"]:
        mid = esc(member["id"])
        name = esc(member["name"])
        login = esc(member.get("login") or "")
        account = f"账号：{login}" if login else '<span class="ks-warning">未设登录账号</span>'
        status = "启用" if member["enabled"] else "停用"
        status_class = "" if member["enabled"] else "off"
        used = member["consumed"] + member["held_unknown"] + member["inflight"]
        remaining = max(0, member["budget"] - used)
        pct = used / member["budget"] * 100 if member["budget"] else 0
        rem_pct = remaining / member["budget"] * 100 if member["budget"] else 0
        warn = f'<span class="ks-warning">已用 {pct:.0f}%</span>' if pct >= 80 else ""
        live = per_member_live.get(member["id"], 0)
        drawer_id = f"member-{mid}"
        member_fields = f'{hidden}<input type="hidden" name="member_id" value="{mid}">'
        rows.append(f"""<tr><td>{panel_bulk_check("ks-bulk-members", "member_ids", member["id"])}</td><th scope="row" class="ks-member-name">{name}<small>{mid}</small><small>{account}</small></th>
<td><span class="ks-status {status_class}">{status}</span></td><td>{member['budget']:,}</td><td>{member['consumed']:,}</td>
<td>{member['held_unknown']:,} / {member['inflight']:,}</td><td>{rem_pct:.1f}%<br>{remaining:,}{warn}</td>
<td>{member['concurrency_limit']}（在途 {live}）</td>
<td><button type="button" aria-label="管理 {name}" aria-haspopup="dialog" aria-controls="{drawer_id}" data-member-dialog="{drawer_id}">管理成员</button></td>
</tr>""")
        key_items = []
        for key in keys_by_member.get(member["id"], []):
            key_status = ('<span class="ks-status">启用</span>' if key["enabled"]
                          else '<span class="ks-status off">已作废</span>')
            mask = f"ksm_…{esc(key['key_prefix'])}"
            key_actions = []
            if key["enabled"]:
                key_actions.append(f"""<form method="post" action="/admin/members">{hidden}
<input type="hidden" name="key_id" value="{esc(key['id'])}">
<button name="action" value="revoke_key">作废</button></form>""")
            key_actions.append(f"""<form method="post" action="/admin/members" class="ks-key-delete-form" data-key-mask="{mask}">{hidden}
<input type="hidden" name="key_id" value="{esc(key['id'])}">
<button name="action" value="delete_key">删除</button></form>""")
            key_actions.insert(0, panel_copy_button(key, "/admin/key"))
            key_actions.insert(1, panel_key_edit_button(key))
            key_dialogs.append(panel_key_edit_dialog(key, hidden, "/admin/members", view="members"))
            key_items.append(f"""<li><div class="ks-key-meta"><code>{mask}</code>
{esc(key['label'] or '—')} · {panel_call_time(key['created_at'])} · {panel_key_limit_cell(key)}</div>{key_status}{' '.join(key_actions)}</li>""")
        keys_html = f'<ul class="ks-member-keys">{"".join(key_items)}</ul>' if key_items else "<p>没有 Key</p>"
        drawers.append(f"""<dialog class="ks-member-drawer" id="{drawer_id}" aria-labelledby="{drawer_id}-title">
<header class="ks-member-drawer-head"><div><h2 id="{drawer_id}-title">{name}</h2><small>ID：{mid} · {account}</small></div>
<form method="dialog"><button autofocus>关闭</button></form></header>
<div class="ks-member-drawer-body">
<div class="ks-member-group"><h3>预算与状态</h3><form method="post" action="/admin/members">{member_fields}
<div class="ks-member-fields">
{panel_budget_field(member['budget'], "预算")}
<label>并发上限 <input name="concurrency_limit" type="number" min="1" max="8" required value="{member['concurrency_limit']}"></label>
<label>状态 <select name="enabled"><option value="1" {'selected' if member['enabled'] else ''}>启用</option>
<option value="0" {'selected' if not member['enabled'] else ''}>停用</option></select></label>
</div><button class="ks-primary" name="action" value="update">保存</button></form></div>
<div class="ks-member-group"><h3>登录账号</h3><form method="post" action="/admin/members">{member_fields}
<div class="ks-member-fields">
<label>登录账号 <input name="login" maxlength="64" placeholder="成员登录账号" value="{login}"></label>
<label>登录密码 <input name="password" type="password" autocomplete="new-password" minlength="8" maxlength="128" placeholder="至少 8 位"></label>
</div><button name="action" value="set_login">设置账号密码</button></form></div>
<div class="ks-member-group"><h3>API Key</h3>
<form class="ks-member-key-create" method="post" action="/admin/members">{member_fields}
<label>Key 名称 <input name="name" maxlength="64" placeholder="如：备用" required></label>
<label>限额 Credits（可选） <input name="key_budget" type="number" min="0" max="1000000000000" step="1" placeholder="空 = 不限额"></label>
<button class="ks-primary" name="action" value="create_key">新建 Key</button></form>
{keys_html}<form method="post" action="/admin/members">{member_fields}
<button name="action" value="rotate">轮换 Key（作废全部旧 Key）</button></form></div>
<div class="ks-member-group ks-member-danger"><h3>删除成员</h3>
<form method="post" action="/admin/members" class="ks-delete-form" data-member-name="{name}">{member_fields}
<button name="action" value="delete_member">删除成员</button></form></div>
</div></dialog>""")
    msort, mdir = data.get("msort", "name"), data.get("mdir", "asc")
    member_sort = lambda col, label, default="desc": panel_sort_link(
        path, "members", {}, "msort", "mdir", msort, mdir, col, label, default)
    bulk = panel_bulk_bar("ks-bulk-members", "/admin/members", hidden,
                          "bulk_delete_members", "bulk_disable_members", "bulk_enable_members")
    return f"""<section id="members"><div class="ks-section-head"><h2>{panel_icon("users")}成员与预算</h2></div>
<p>周期 {esc(data['period'])}。1 K = 1,000 Credits，1 M = 1,000,000 Credits。</p>
<form class="ks-create" method="post" action="/admin/members">{hidden}<label>名称 <input name="name" maxlength="80" placeholder="输入成员名称" required></label>
{panel_budget_field(10_000)}
<label>登录账号 <input name="login" maxlength="64" placeholder="成员登录账号"></label>
<label>登录密码 <input name="password" type="password" autocomplete="new-password" minlength="8" maxlength="128" placeholder="至少 8 位"></label>
<label>并发上限 <input name="concurrency_limit" type="number" min="1" max="8" value="8" required></label>
<button class="ks-primary" name="action" value="create">添加成员并生成 Key</button></form>
{bulk}
<div class="ks-table-scroll ks-members" tabindex="0" role="region" aria-label="成员与预算（可横向滚动）"><table><thead><tr><th>{panel_select_all("ks-bulk-members")}</th><th>{member_sort("name", "成员", "asc")}</th><th>状态</th><th>{member_sort("budget", "月预算")}</th><th>{member_sort("consumed", "已结算")}</th><th>待核对 / 在途</th><th>{member_sort("remaining", "可用预算")}</th><th>并发</th><th>管理</th></tr></thead>
<tbody>{''.join(rows) or '<tr><td class="ks-empty" colspan="9">没有成员</td></tr>'}</tbody></table></div></section>{''.join(drawers)}{''.join(key_dialogs)}"""


def panel_overview_cards(metrics, settled, held, inflight, live):
    def token(value):
        if value is None:
            return "—"
        if value >= 1_000_000:
            return f"{value / 1_000_000:,.1f}".removesuffix(".0") + "M"
        if value >= 1_000:
            return f"{value / 1_000:,.1f}".removesuffix(".0") + "k"
        return f"{value:,.1f}".removesuffix(".0")

    def seconds(value):
        return f"{value / 1000:.2f} s" if value is not None else "—"

    tokens = (metrics.get("input"), metrics.get("output"))
    known_tokens = sum(n for n in tokens if n is not None) if any(n is not None for n in tokens) else None
    spend = panel_metric(panel_icon("database"), "本月已结算",
                         panel_overview_credits(metrics.get("credits", settled)),
                         f"Credits · 待核对 / 在途预留 {held:,} / {inflight:,}")
    usage = panel_metric(panel_icon("layers"), "本月 Tokens", token(known_tokens),
                         f'输入 {token(tokens[0])}（其中缓存 {token(metrics.get("cached"))}）<br>输出 {token(tokens[1])}',
                         tone="blue")
    health = panel_metric(panel_icon("clock"), "中转健康 · 近 24 小时",
                          f"{live} / 8<small> 并发</small>",
                          f'入站 P90 {seconds(metrics.get("input_p90"))} · 出站 P90 {seconds(metrics.get("output_p90"))}'
                          f'<br>近 24 小时仍待核对 {metrics.get("unknown", 0):,} 笔', tone="blue")
    rpm = metrics.get("rpm")
    rpm_label = "—" if rpm is None else ("&lt;0.01" if 0 < rpm < 0.01 else f"{rpm:,.2f}")
    tpm = metrics.get("tpm")
    tpm_label = "&lt;0.1" if tpm is not None and 0 < tpm < 0.1 else token(tpm)
    throughput = f"""<div class="ks-kpi"><div class="ks-kpi-icon blue">{panel_icon("activity")}</div>
<div class="ks-throughput-body"><span class="ks-kpi-label">吞吐量 · 近 24 小时</span>
<div class="ks-throughput-values">
<div><span>平均 RPM</span><strong>{rpm_label}</strong></div>
<div><span>平均 TPM</span><strong>{tpm_label}</strong></div></div>
<span class="ks-kpi-note">已结算请求 · TPM 按已记录 Tokens</span></div></div>"""
    return '<div class="ks-design-shell" id="ks-kpis" aria-label="网关概览">' + spend + usage + health + throughput + '</div>'


def panel_model_performance(rows):
    records = "".join(
        f'<tr><th scope="row">{html.escape(model)}</th><td>{ttft / 1000:.2f} s</td>'
        f'<td>{speed:,.1f}</td><td>{count:,}</td></tr>' for model, ttft, speed, count in rows)
    if not records:
        records = '<tr><td colspan="4">暂无可计算的流式样本</td></tr>'
    return f"""<section class="ks-design-insight" aria-labelledby="ks-performance">
<div class="ks-section-head"><h2 id="ks-performance">模型性能</h2><small>近 24 小时 · 已结算流式调用</small></div>
<div class="ks-table-scroll" role="region" aria-label="模型性能（可横向滚动）" tabindex="0"><table><thead>
<tr><th scope="col">模型</th><th scope="col" title="首帧耗时第 90 百分位">TTFT P90</th>
<th scope="col" title="每秒输出 Tokens 的中位数">TPS 中位数</th><th scope="col">样本数</th></tr>
</thead><tbody>{records}</tbody></table></div></section>"""


def panel_overview_credits(value):
    if value is None:
        return "—"
    exact = f"{value:,}"
    if value < 1_000_000:
        return exact
    compact = f"{value / 1_000_000:,.1f}".removesuffix(".0") + "M"
    return f'<span title="{exact} Credits" aria-label="{exact} Credits">{compact}</span>'


def panel_upstream_card(quota, stale, path):
    q = quota if quota and quota["ok"] else stale
    marked_stale = q is not None and quota is not q
    quote_time = html.escape(q.get("checked_at", "—")) if q else "—"
    expire = html.escape(q.get("expires") or "—") if q else "—"
    bucket = next((b for b in q["buckets"] if b["name"] == "subscription"), None) if q else None
    if bucket is None and q and len(q["buckets"]) == 1:
        bucket = q["buckets"][0]
    def num(v):
        return f"{v:,}" if type(v) is int else "—"
    percentage, remaining, total, used = "—", "—", "—", "—"
    if bucket:
        limit, left = bucket["limit"], bucket["remaining"]
        remaining, total, used = panel_overview_credits(left), num(limit), num(bucket["used"])
        if type(limit) is int and limit > 0 and type(left) is int:
            percentage = f"{left / limit:.1%}"
    caution = ""
    if marked_stale:
        caution = '<p class="ks-upstream-stale" role="status">刷新失败 · 上次成功快照（非实时）</p>'
    elif quota and not quota["ok"]:
        caution = '<p class="ks-upstream-stale" role="status">额度读取失败，暂无成功快照。</p>'
    elif quota is None:
        caution = "<p>设置上游密钥后可查看套餐额度。</p>"
    elif bucket is None:
        caution = "<p>官方未返回可显示的套餐额度桶。</p>"
    return f"""<section class="ks-upstream-card" id="quota">
<div class="ks-section-head"><h2>{panel_icon("database")}上游额度</h2>
<div class="ks-upstream-actions">
<a class="ks-button" href="{path}?view=overview#quota">{panel_icon("reload")}刷新</a>
<button type="button" aria-haspopup="dialog" aria-controls="ks-manage-upstream" data-upstream-open>管理上游</button></div></div>
<p class="ks-upstream-label">{html.escape(panel_bucket_name(bucket["name"])) if bucket else "Step Plan"}</p>
<div class="ks-upstream-balance">{percentage} <small>剩余</small></div>
<p><strong>{remaining}</strong> Credits<br>重置时间：{expire}</p>{caution}
<dl class="ks-upstream-facts">
<dt>剩余额度</dt><dd>{num(bucket["remaining"]) if bucket else "—"} Credits</dd>
<dt>总额</dt><dd>{total} Credits</dd>
<dt>已用</dt><dd>{used} Credits</dd>
<dt>最近成功检查</dt><dd>{quote_time}</dd>
<dt>查询耗时</dt><dd>{num(q.get("latency_ms") if q else None)} ms</dd>
</dl></section>"""


def panel_upstream_script(nonce):
    return """<script nonce="%s">
(() => {
  const dialog = document.getElementById('ks-manage-upstream');
  if (!dialog) return;
  document.querySelectorAll('[data-upstream-open]').forEach(button =>
    button.addEventListener('click', () => dialog.showModal()));
  if (dialog.dataset.autoOpen === '1') dialog.showModal();
  dialog.addEventListener('click', event => { if (event.target === dialog) dialog.close(); });
  dialog.addEventListener('close', () => {
    const url = new URL(location.href);
    if (url.searchParams.has('upstream')) {
      url.searchParams.delete('upstream');
      try { history.replaceState(null, '', url.href); } catch (_) {}
    }
    document.querySelector('[data-upstream-open]')?.focus({preventScroll:true});
  });
  dialog.querySelector('[data-clear-upstream]').addEventListener('submit', event => {
    if (!confirm('清除后，依赖此密钥的成员请求会失败。确定清除上游密钥？')) event.preventDefault();
  });
})();
</script>""" % nonce


def render(data, quota, csrf, new_token, key_tail=None, test_result=None, inflight=None, nonce="", *,
           view="overview", panel_path="/admin", stale_quota=None, open_upstream=False):
    esc = lambda v: html.escape(str(v), quote=True)
    hidden = f'<input type="hidden" name="csrf" value="{esc(csrf)}">'
    token_box = f'<aside class="ks-once">Key 仅显示一次： <code>{esc(new_token)}</code> <button type="button" data-copy-key>复制</button><br>请勿发群聊。<a href="{panel_path}?view=members">返回成员管理</a></aside>' if new_token else ""
    inflight = inflight or {}
    recent = []
    labels = {"settled":"已结算","unknown":"待核对","released":"已释放","inflight":"处理中"}
    status_classes = {"settled":"", "unknown":"pending", "released":"released", "inflight":"running"}
    for row in data["recent"]:
        num = lambda v: f"{v:,}" if v is not None else "—"
        latency = f"{row['latency_ms'] / 1000:.1f}" if row.get("latency_ms") is not None else "—"
        name_html = esc(row['name'])
        if row.get('deleted'):
            name_html = '<span class="ks-status released ks-del">已删除</span>' + name_html
        reason_html, reason_title = panel_settle_reason(row)
        recent.append(f"""<tr><td>{panel_call_time(row['at'])}</td><td>{name_html}</td>{panel_key_cell(row)}{panel_model_cell(row)}{panel_client_cell(row)}
<td>{panel_compact_tokens(row.get('prompt_tokens'))}</td><td>{panel_compact_tokens(row.get('cached_input_tokens'))}</td><td>{num(row.get('completion_tokens'))}</td>
<td>{panel_ttft(row)}</td><td>{panel_tps(row)}</td><td>{panel_ms(row.get("inbound_ms"))}</td><td>{panel_ms(row.get("outbound_ms"))}</td><td>{latency}</td>
<td><span class="ks-status {status_classes[row['status']]}"{reason_title}>{labels[row['status']]}</span>{reason_html}</td>
<td>{panel_credits_cell(row)}</td>
<td><button type="button" data-request-dialog="req-{esc(row['id'])}">查看详情</button></td></tr>""")
    request_drawers = "".join(panel_request_drawer(row, hidden, admin=True) for row in data["recent"])
    key_status = f"已设置（尾号 …{esc(key_tail)}）" if key_tail else "未设置"
    if test_result is None:
        test_html = "<p>尚未测试。测试只调用官方额度接口，不发聊天请求、不消耗调用额度。</p>"
    elif not test_result["ok"]:
        code = f"状态码 {test_result['status']}" if test_result["status"] else "无状态码"
        test_html = (f"<p><strong>连通失败：</strong>{esc(code)} · {esc(test_result['reason'])}"
                     f" · 耗时 {test_result['latency_ms']:,} ms</p>")
    else:
        num = lambda v: f"{v:,}" if type(v) is int else "—"
        reset_text = test_result["expires"]
        bucket_rows = "".join(f"""<tr><th scope="row">{esc(panel_bucket_name(b['name']))}</th><td>{num(b['limit'])}</td>"""
                             f"""<td>{num(b['used'])}</td><td>{panel_remaining_cell(b['limit'], b['remaining'])}</td>"""
                             f"""<td>{esc(reset_text)}</td></tr>""" for b in test_result["buckets"])
        buckets_html = (f"""<div class="ks-table-scroll" tabindex="0" role="region" aria-label="StepFun 连通性额度明细（可横向滚动）"><table><thead><tr><th>额度桶</th><th>总额</th><th>已用</th><th>剩余</th>"""
                        f"""<th>重置时间</th></tr></thead><tbody>{bucket_rows}</tbody></table></div>"""
                        if bucket_rows else "<p>官方未返回额度桶。</p>")
        checked_at = datetime.now(BEIJING).strftime("%Y-%m-%d %H:%M:%S")
        test_html = (f"<p><strong>连通成功</strong> · 检测时间：{checked_at}"
                     f" · 耗时 {test_result['latency_ms']:,} ms</p>{buckets_html}")
    settled_total = sum(m["consumed"] for m in data["members"])
    held_total = sum(m["held_unknown"] for m in data["members"])
    inflight_reserved = sum(m["inflight"] for m in data["members"])
    global_live = inflight.get("global", 0)
    sidebar = panel_sidebar("管理台导航", PANEL_ADMIN_LINKS, view, panel_path,
                            account=panel_account("管理员", path=panel_path))
    key_html = f"""<dialog class="ks-member-drawer ks-upstream-drawer" id="ks-manage-upstream"
aria-labelledby="ks-manage-upstream-title" data-auto-open="{int(open_upstream)}">
<header class="ks-member-drawer-head"><div><h2 id="ks-manage-upstream-title">管理上游</h2>
<small>StepFun Step Plan · 管理员设置</small></div><form method="dialog"><button autofocus>关闭</button></form></header>
<div class="ks-member-drawer-body">
<div class="ks-member-group"><h3>上游官方密钥</h3><p>{key_status}</p>
<details><summary>{"更换密钥" if key_tail else "设置密钥"}</summary>
<form method="post" action="/admin/members" class="ks-upstream-key-form">{hidden}
<label>官方密钥 <input name="upstream_key" type="password" autocomplete="new-password" maxlength="512" required></label>
<div><button class="ks-primary" name="action" value="save_upstream_key">保存密钥</button></div></form></details></div>
<div class="ks-member-group"><h3>连通性</h3>
<form method="post" action="/admin/members">{hidden}<button name="action" value="test_upstream">测试连通性</button></form>
{test_html}</div>
<div class="ks-member-group ks-member-danger ks-upstream-danger"><h3>清除密钥</h3>
<p>清除后将暂停使用此密钥的请求，直到设置新密钥。</p>
<form method="post" action="/admin/members" data-clear-upstream>{hidden}
<button name="action" value="clear_upstream_key"{"" if key_tail else " disabled"}>清除密钥</button></form></div>
</div></dialog>"""
    if view == "members":
        title = "成员与预算"
        content = panel_members(data, hidden, inflight, panel_path)
    elif view == "keys":
        title = "API Key"
        content = panel_admin_keys(data["keys"], hidden, panel_path,
                                   data.get("ksort", "created"), data.get("kdir", "asc"))
    elif view == "logs":
        title = "使用日志"
        history = data["history"]
        log_extra = {}
        for field in ("model", "member", "key", "client", "status"):
            if history.get(field):
                log_extra[field] = history[field]
        log_sort = lambda col, label, default="desc": panel_sort_link(
            panel_path, "logs", log_extra, "sort", "dir",
            history["sort"], history["dir"], col, label, default)
        content = f"""<section class="ks-calls" id="calls"><div class="ks-section-head"><h2>{panel_icon("list")}使用日志</h2></div>
{panel_log_filters(history, panel_path)}
<p>缓存已计入输入 tokens。0 表示未命中，— 表示无记录。仅待核对的调用可释放预留预算。TTFT、入站、出站与总耗时以秒显示（一位小数）。TTFT 为首帧耗时，非流式等于总耗时；TPS 为每秒输出 tokens；入站为网关收到请求到发出上游请求的时间；出站为网关写响应给客户端累计花的时间；总耗时为网关收到请求到完成的总时间。思考强度显示在模型名后，如 step-5 (medium)，未传时 step-5 系列记 default（上游默认），没有记录时只显示模型名；点“查看详情”从右侧展开完整记录，点抽屉外空白处也可关闭。日志每 30 秒自动刷新。</p>
<div class="ks-table-scroll" id="ks-logs" tabindex="0" role="region" aria-label="最近调用和账单（可横向滚动）"><table><thead><tr><th>{log_sort("time", "时间")}</th><th>成员</th><th>Key</th><th>模型</th><th>客户端</th><th>输入</th><th>缓存</th><th>输出</th><th>{log_sort("ttft", "TTFT/s")}</th><th>{log_sort("tps", "TPS")}</th><th>{log_sort("inbound", "入站/s")}</th><th>{log_sort("outbound", "出站/s")}</th><th>{log_sort("latency", "总耗时/s")}</th><th>状态</th><th>{log_sort("credits", "Credits")}</th><th>操作</th></tr></thead>
<tbody>{''.join(recent) or '<tr><td colspan="16">没有调用</td></tr>'}</tbody></table></div>
{panel_log_pager(history, panel_path)}<div id="ks-request-drawers">{request_drawers}</div></section>"""
    elif view == "connection":
        title = "接入与模型"
        content = panel_connection()
    else:
        title = "数据看板"
        metrics = data.get("overview_metrics", {})
        content = f"""{panel_overview_cards(metrics, settled_total, held_total, inflight_reserved, global_live)}
<div class="ks-overview-grid ks-admin-overview-grid">
<div class="ks-design-left">{render_model_analytics(data.get("model_usage"))}
{panel_model_performance(metrics.get("performance", ()))}</div>
<aside class="ks-overview-aside" aria-label="接入与上游">{panel_api_preview(panel_path, anthropic=True)}
{panel_upstream_card(quota, stale_quota, panel_path)}</aside>
</div>{key_html}"""
    refresh_script = panel_refresh_script(nonce) if view in ("logs", "overview") else ""
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title} · KivaStep</title><link rel="icon" href="/favicon.ico"><style nonce="{nonce}">{PANEL_STYLE}</style>
<div class="ks-shell">{sidebar}<main class="ks-main ks-main-admin" id="top" aria-labelledby="ks-page-name">
<h1 id="ks-page-name" class="ks-page-name">{title}</h1>
{token_box}{content}</main></div>{bfcache_script(nonce)}{refresh_script}{panel_upstream_script(nonce) if view == "overview" else ""}</html>"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--state", type=Path, required=True)
    p.add_argument("--admin-password-file", type=Path, required=True)
    p.add_argument("--port", type=int, default=8775)
    p.add_argument("--upstream-key-file", type=Path, default=UPSTREAM_KEY_FILE)
    p.add_argument("--key-encryption-file", type=Path, default=KEY_ENCRYPTION_FILE)
    p.add_argument("--ready-file", type=Path)
    a = p.parse_args()
    try:
        output_limits = parse_output_limits(os.environ.get("KIVASTEP_OUTPUT_LIMITS", "{}"))
    except ValueError:
        p.error("invalid KIVASTEP_OUTPUT_LIMITS: expected JSON mapping from Step Plan model to output cap")
    member_id = os.environ.get("KIVASTEP_GO_CHAT_CANARY_MEMBER_ID", "").strip()
    try:
        canary = GoWorkerCanary(member_id) if member_id else None
    except ValueError:
        # A canary typo must never take the existing gateway offline.
        canary = None
        print("invalid Go chat canary configuration; Python transport retained", flush=True)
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
        with App(a.port, a.state, password, a.upstream_key_file, output_limits=output_limits,
                 key_encryption_file=a.key_encryption_file, go_worker_canary=canary) as server:
            port = server.server_port
            print(f"gateway admin http://127.0.0.1:{port}/admin [PROD REAL]", flush=True)
            if a.ready_file:
                a.ready_file.write_text(str(port), encoding="ascii")
            if canary is not None:
                server.install_go_worker_drain_reporter()
            server.serve_forever()


if __name__ == "__main__":
    main()
