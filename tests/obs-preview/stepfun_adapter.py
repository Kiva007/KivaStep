"""Step Plan upstream adapter; local accounting is deliberately not provider settlement."""
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import json
import re
import time
from urllib.request import Request, build_opener, HTTPRedirectHandler
from zoneinfo import ZoneInfo

ROOT = "https://api.stepfun.com/step_plan/v1/"
MAX_JSON = 2**20
MAX_EVENT = 2**16
PLAN_PRICES = {
    "step-5": ("7", "0.70", "20"),
    "step-5-preview": ("7", "0.70", "20"),
    "step-3.7-flash": ("1.35", "0.27", "8.1"),
    "step-3.5-flash": ("0.7", "0.14", "2.1"),
    "step-3.5-flash-2603": ("0.7", "0.14", "2.1"),
}
PEAK_MODELS = {"step-5", "step-5-preview"}
PRICE_VERSION = "stepfun-list-2026-12-04"
MAX_STREAM = 16 * MAX_JSON
# Desensitized frame-level observation (Dot 2026-12-05): at most this many
# frame rows per observed request; past the cap, further text frames are
# counted (not stored) while usage/done/error/change frames are still kept.
MAX_FRAME_OBS = 50000
BEIJING = ZoneInfo("Asia/Shanghai")


def known_int(x):
    return type(x) is int and 0 <= x <= 2**31 - 1


def utc_text(dt):
    if dt.utcoffset() is None:
        raise ValueError("naive timestamp")
    return dt.astimezone(timezone.utc).isoformat()


def is_peak(dt):
    if dt.utcoffset() is None:
        raise ValueError("naive timestamp")
    dt = dt.astimezone(BEIJING)
    m = dt.hour * 60 + dt.minute
    return dt.weekday() < 5 and (540 <= m < 720 or 840 <= m < 1080)


def peak_multiplier(model, start, end, policy):
    if model not in PEAK_MODELS or policy == "exempt":
        return 1
    if policy != "standard" or end < start:
        return None
    # Exact provider choice of timestamp for calls straddling a boundary is unconfirmed.
    if (end - start).total_seconds() >= 3600 or is_peak(start) != is_peak(end):
        return None
    return 2 if is_peak(start) else 1


def tokens(obj):
    if not isinstance(obj, dict):
        return None
    p, c, t = (obj.get(k) for k in ("prompt_tokens", "completion_tokens", "total_tokens"))
    if not (known_int(p) and known_int(c) and known_int(t) and p + c == t):
        return None
    detail = obj.get("prompt_tokens_details")
    nested = detail.get("cached_tokens") if isinstance(detail, dict) else None
    flat = obj.get("cached_tokens")
    reads = [v for v in (nested, flat) if v is not None]
    if any(not known_int(v) or v > p for v in reads) or len(set(reads)) > 1:
        return None
    return {"input": p, "output": c, "cached_input": reads[0] if reads else None}


def quote(model, counts, start, end, policy=None, preview_cache_rate="0.70"):
    if model not in PLAN_PRICES or counts is None:
        return None
    uncached, cached, output = PLAN_PRICES[model]
    if model == "step-5-preview":
        if preview_cache_rate not in {"0.35", "0.70"}:
            raise ValueError("unknown preview cache profile")
        cached = preview_cache_rate
    hit = counts["cached_input"]
    if hit is None:
        if counts["input"] != 0:
            return None
        hit = 0
    mult = peak_multiplier(model, start, end, policy)
    if mult is None:
        return None
    with localcontext() as ctx:
        ctx.prec = 64
        d = mult * ((counts["input"] - hit) * Decimal(uncached) + hit * Decimal(cached) +
                    counts["output"] * Decimal(output))
        return format(d, "f")


def amount(x):
    if not isinstance(x, str) or not re.fullmatch(r"[0-9]{1,28}(?:\.[0-9]{1,12})?", x):
        raise ValueError("invalid Credit amount")
    return Decimal(x)


def quota_snapshot(raw):
    if not isinstance(raw, dict) or type(raw.get("schema_version")) is not int or raw.get("schema_version") != 1 or raw.get("scope") != "personal_account":
        raise ValueError("unsupported quota schema")
    obs = raw.get("observed_at_ms")
    if type(obs) is not int or obs < 0:
        raise ValueError("invalid snapshot timestamp")
    q = raw.get("quota")
    if not isinstance(q, dict) or q.get("state") != "known" or type(q.get("allowed")) is not bool:
        return {"observed_at_ms": obs, "state": "unknown", "buckets": []}
    buckets = q.get("credit_buckets")
    if not isinstance(buckets, list) or not buckets:
        raise ValueError("missing Credit buckets")
    safe = []
    for b in buckets:
        typ = b["type"]
        if not isinstance(typ, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", typ):
            raise ValueError("invalid bucket type")
        if amount(b["remaining"]) > amount(b["total"]):
            raise ValueError("bucket remaining exceeds total")
        for dt in ("resets_at_ms", "expires_at_ms"):
            if b.get(dt) is not None and (type(b[dt]) is not int or b[dt] < 0):
                raise ValueError("invalid bucket timestamp")
        safe.append({k: b.get(k) for k in ("type", "total", "remaining", "resets_at_ms", "expires_at_ms")})
    return {"observed_at_ms": obs, "state": "known", "allowed": q["allowed"], "buckets": safe}


def bucket_delta(before, after):
    """Aggregate observation only. Never attribute the result to an individual request."""
    if not before or not after or before.get("state") != "known" or after.get("state") != "known":
        return None
    if after["observed_at_ms"] <= before["observed_at_ms"]:
        return None
    def index(snapshot):
        out = {}
        for b in snapshot["buckets"]:
            key = (b["type"], b["expires_at_ms"], b["resets_at_ms"], b["total"])
            if key in out:
                raise ValueError("ambiguous buckets")
            out[key] = b
        return out
    try:
        a,b = index(before),index(after)
        if a.keys() != b.keys():
            return None
        with localcontext() as c:
            c.prec = 64
            result = []
            for k in a:
                for expiry in k[1:3]:
                    if expiry is not None and before["observed_at_ms"] < expiry <= after["observed_at_ms"]:
                        return None
                diff = amount(a[k]["remaining"]) - amount(b[k]["remaining"])
                if diff < 0:
                    return None
                result.append({"type": k[0], "decrease": format(diff,"f")})
            return result
    except (KeyError, ValueError, TypeError):
        return None


class Observation:
    """One per reserved gateway request. Does not store prompt/completion content."""
    def __init__(self, request_id, member_id, requested_model, start):
        self.request_id, self.member_id = request_id, member_id
        self.start = start
        self.requested_model = requested_model
        self.model = self.response_id = self.request_header_id = self.usage = None
        self.conflict = False
        self.is_stream = False
        self.saw_done = False
        self._last_known_cached_input = None
        # Dot 2026-12-05 (row 57): a mid-stream all-zero cumulative usage
        # snapshot on step-5 chat streaming is a candidate placeholder,
        # not a rollback. While one is pending, the last valid snapshot
        # is the watermark; only a later snapshot at or above it clears
        # the pending state. row() refuses to settle while pending.
        self.zero_pending = False
        self._zero_watermark = None
        # Desensitized frame-level observation (Dot 2026-12-05): only
        # populated when the gateway sets observe_frames (me + step-5
        # streaming chat only). Frames hold frame numbers, event kinds
        # and usage numbers only — never prompt/output text or Keys.
        self.observe_frames = False
        self.frames = []
        self.frame_seq = 0
        self.text_skipped = 0
        self._last_frame_resp_id = None
        self._last_frame_model = None

    def event(self, v, *, cumulative=False):
        """Observe one upstream JSON object. Returns the conflict codes
        this object triggered (empty when clean). The return value is
        new; the conflict-flag semantics below are unchanged."""
        codes = []
        if cumulative:
            self.is_stream = True
        if not isinstance(v, dict) or v.get("error") is not None:
            codes.append("invalid_frame" if not isinstance(v, dict) else "error_event")
            self.conflict = True
            return codes
        for k, name in (("id","response_id"),("model","model")):
            got = v.get(k)
            if isinstance(got,str) and re.fullmatch(r"[a-zA-Z0-9_.:-]{1,160}",got):
                old = getattr(self,name)
                if old is not None and old != got:
                    codes.append("id_change" if k == "id" else "model_change")
                    self.conflict = True
                setattr(self,name,got)
        if v.get("usage") is not None:
            got = tokens(v["usage"])
            if got is None:
                codes.append("invalid_usage")
                self.conflict = True
                return codes
            if not cumulative:
                if self.usage is not None and self.usage != got:
                    codes.append("usage_change")
                    self.conflict = True
            else:
                # SSE events can carry cumulative accounting snapshots, not deltas.
                # Check progress but keep only the last valid snapshot for pricing.
                if self.usage is not None and any(got[k] < self.usage[k] for k in ("input", "output")):
                    if (self.requested_model == "step-5"
                            and got["input"] == 0 and got["output"] == 0
                            and got["cached_input"] == 0):
                        # Dot 2026-12-05 (row 57): mid-stream all-zero
                        # snapshot, step-5 chat streaming only. tokens()
                        # guarantees total == 0 (the field is required and
                        # p + c == t) and cached <= input when a cached
                        # count is present — but a missing cached field
                        # yields cached_input None, not 0. Dot 19:45: the
                        # placeholder needs all four counts explicitly
                        # zero; input/output == 0 alone does not define
                        # the all-zero frame. A zero frame with no cached
                        # field falls through to usage_rollback below.
                        # Hold the watermark: no conflict, no cached update,
                        # and the snapshot itself is never stored as usage.
                        # A zero frame with no prior watermark is not a
                        # rollback at all — it is simply the first snapshot.
                        codes.append("zero_placeholder")
                        if not self.zero_pending:
                            self.zero_pending = True
                            self._zero_watermark = dict(self.usage)
                        return codes
                    codes.append("usage_rollback")
                    self.conflict = True
                elif (self.zero_pending and self._zero_watermark is not None
                        and got["input"] >= self._zero_watermark["input"]
                        and got["output"] >= self._zero_watermark["output"]):
                    # Recovered to (or past) the pre-zero watermark.
                    self.zero_pending = False
                    self._zero_watermark = None
                cached = got["cached_input"]
                if cached is not None:
                    if self._last_known_cached_input is not None and cached < self._last_known_cached_input:
                        codes.append("cached_rollback")
                        self.conflict = True
                    self._last_known_cached_input = cached
            self.usage = got
        return codes

    def row(self, end, *, complete, snapshot=None, peak_policy=None, preview_cache_rate="0.70"):
        complete = bool(complete and (not self.is_stream or self.saw_done))
        # A zero placeholder that never recovered to its watermark is not
        # settled either: the last valid snapshot is unconfirmed, so the
        # row stays pending for reconciliation like a conflict.
        counts = None if (self.conflict or self.zero_pending) else self.usage
        estimate = quote(self.model, counts, self.start, end, peak_policy, preview_cache_rate)
        state = "estimated" if complete and estimate is not None else "pending_reconciliation"
        return dict(request_id=self.request_id, member_id=self.member_id,
                    request_started_at=utc_text(self.start), response_finished_at=utc_text(end),
                    requested_model=self.requested_model, actual_model=self.model,
                    usage_tokens=counts, upstream_response_id=self.response_id,
                    upstream_request_id=self.request_header_id,
                    pricing_version=PRICE_VERSION, peak_policy=peak_policy,
                    peak_multiplier=peak_multiplier(self.model,self.start,end,peak_policy),
                    estimated_credits=estimate, official_charge_credits=None,
                    official_balance_snapshot=snapshot, billing_status=state,
                    completed_upstream=complete, usage_conflict=self.conflict)

    def frames_summary(self):
        """Totals for the frame_observations summary row (frame_no 0):
        total logical frames, text frames (recorded + skipped by the
        cap), usage frames, whether [DONE] arrived, the distinct
        conflict codes seen, and how many text frames the cap dropped."""
        kinds = {}
        for f in self.frames:
            kinds[f["kind"]] = kinds.get(f["kind"], 0) + 1
        codes = []
        for f in self.frames:
            for c in (f.get("conflict_code") or "").split(","):
                if c and c not in codes:
                    codes.append(c)
        return {"frames": self.frame_seq,
                "text": kinds.get("text", 0) + self.text_skipped,
                "usage": kinds.get("usage", 0),
                "done": self.saw_done,
                "conflict": ",".join(codes) if codes else None,
                "text_skipped": self.text_skipped}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class StepPlan:
    def __init__(self, credential, timeout=15):
        if not isinstance(credential,str) or not re.fullmatch(r"[A-Za-z0-9_.+=/-]{20,512}",credential):
            raise ValueError("invalid credential")
        self._credential = credential
        self.timeout = timeout
        self._opener = build_opener(NoRedirect)

    @contextmanager
    def _open(self, route, body=None):
        request = Request(ROOT + route, data=None if body is None else
                          json.dumps(body,allow_nan=False,separators=(",",":")).encode(),
                          headers={"Authorization":"Bearer "+self._credential,
                                   "Content-Type":"application/json",
                                   "Accept":"application/json, text/event-stream"})
        with self._opener.open(request, timeout=self.timeout) as response:
            yield response

    @staticmethod
    def _json(response):
        data = response.read(MAX_JSON + 1)
        if len(data) > MAX_JSON:
            raise ValueError("upstream response oversized")
        v = json.loads(data)
        if not isinstance(v, dict):
            raise ValueError("invalid upstream object")
        return v

    def quota(self):
        with self._open("usage") as response:
            return quota_snapshot(self._json(response))

    @contextmanager
    def chat(self, body, observation):
        # The caller must already have persisted a unique Credit reservation.
        # No automatic model fallback, redirects or application-level retries.
        payload = dict(body)
        if payload.get("stream") is True:
            observation.is_stream = True
            payload["stream_options"] = dict(payload.get("stream_options") or {}, include_usage=True)
        with self._open("chat/completions", payload) as response:
            got = response.headers.get("x-request-id")
            if got and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}",got):
                observation.request_header_id = got
            if payload.get("stream") is not True:
                value = self._json(response)
                observation.event(value)
                yield value
                return
            if response.headers.get_content_type() != "text/event-stream":
                raise ValueError("upstream is not SSE")
            yield sse_data(response, observation)

    @contextmanager
    def messages(self, body, observation):
        """Native Step Plan Messages, with no version/protocol conversion.

        Pass a fresh MessagesObservation. A non-stream response is observed
        before being yielded. Stream yields (event_name, raw_frame) with the
        observation updated first; finish the ledger before forwarding the
        message_stop frame. Never infer completion on EOF.
        """
        with self._open("messages", body) as response:
            got = response.headers.get("x-request-id")
            if got and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", got):
                observation.request_header_id = got
            if body.get("stream") is not True:
                value = self._json(response)
                observation.observe_message(value)
                yield value
                return
            if response.headers.get_content_type() != "text/event-stream":
                raise ValueError("upstream is not Messages SSE")
            yield messages_sse_frames(response, observation)


def messages_sse_frames(response, observation):
    """Yield complete native frames, retaining event names and line endings."""
    frame, data, kind, size, total = [], [], None, 0, 0
    while True:
        line = response.readline(MAX_EVENT + 1)
        if not line:
            return  # A truncated last frame never becomes a terminal event.
        size += len(line)
        total += len(line)
        if size > MAX_EVENT or total > MAX_STREAM or not line.endswith(b"\n"):
            raise ValueError("invalid or oversized Messages SSE frame")
        frame.append(line)
        field = line.rstrip(b"\r\n")
        if not field:
            raw = b"".join(frame)
            if data:
                payload = json.loads(b"\n".join(data))
                if not isinstance(payload, dict) or kind is None or payload.get("type") != kind:
                    observation.invalid = True
                    raise ValueError("invalid Messages SSE event")
                observation.observe_event(kind, payload)
                yield kind, raw
                if kind in ("message_stop", "error"):
                    return
            else:
                yield None, raw  # Includes comment-only keep-alives.
            frame, data, kind, size = [], [], None, 0
            continue
        name, sep, value = field.partition(b":")
        if sep:
            if value.startswith(b" "):
                value = value[1:]
            if name == b"event":
                kind = value.decode("ascii")
            elif name == b"data":
                data.append(value)


def _raw_usage_numbers(v):
    """Raw usage numbers as seen on one frame (ints only, else None).
    Used for the frame record even when the frame fails validation —
    the raw numbers are the evidence. Never returns content."""
    if not isinstance(v, dict):
        return None
    u = v.get("usage")
    if not isinstance(u, dict):
        return None
    def _int(x):
        return x if type(x) is int else None
    detail = u.get("prompt_tokens_details")
    nested = detail.get("cached_tokens") if isinstance(detail, dict) else None
    cached = nested if nested is not None else u.get("cached_tokens")
    return {"input": _int(u.get("prompt_tokens")),
            "output": _int(u.get("completion_tokens")),
            "total": _int(u.get("total_tokens")),
            "cached": _int(cached)}


def _record_sse_frame(observation, data):
    """Record one SSE data frame for an observed stream and return the
    parsed object. A JSON failure is recorded as kind 'invalid' and
    then re-raised, so the gateway's existing error path is unchanged.
    Only frame numbers, event kinds, usage numbers and conflict codes
    are stored — never prompt/output text or Keys."""
    observation.frame_seq += 1
    now_ms = int(time.time() * 1000)
    try:
        value = json.loads(data)
    except (UnicodeError, ValueError):
        observation.frames.append({
            "frame_no": observation.frame_seq, "kind": "invalid",
            "usage_input": None, "usage_output": None, "usage_total": None,
            "usage_cached": None, "prev_input": None, "prev_output": None,
            "prev_cached": None, "conflict_code": "invalid_frame",
            "resp_id": None, "model": None, "observed_at_ms": now_ms})
        raise
    before_usage = dict(observation.usage) if observation.usage else None
    before_cached = observation._last_known_cached_input
    codes = observation.event(value, cumulative=True)
    raw = _raw_usage_numbers(value)
    if isinstance(value, dict) and value.get("error") is not None:
        kind = "error"
    elif raw is not None:
        kind = "usage"
    elif isinstance(value, dict):
        kind = "text"
    else:
        kind = "invalid"
    resp_id = observation.response_id if observation.response_id != observation._last_frame_resp_id else None
    model = observation.model if observation.model != observation._last_frame_model else None
    observation._last_frame_resp_id, observation._last_frame_model = observation.response_id, observation.model
    if kind == "text" and len(observation.frames) >= MAX_FRAME_OBS:
        observation.text_skipped += 1
        return value
    observation.frames.append({
        "frame_no": observation.frame_seq, "kind": kind,
        "usage_input": raw["input"] if raw else None,
        "usage_output": raw["output"] if raw else None,
        "usage_total": raw["total"] if raw else None,
        "usage_cached": raw["cached"] if raw else None,
        "prev_input": before_usage["input"] if before_usage else None,
        "prev_output": before_usage["output"] if before_usage else None,
        "prev_cached": before_cached,
        "conflict_code": ",".join(codes) if codes else None,
        "resp_id": resp_id, "model": model, "observed_at_ms": now_ms})
    return value


def _record_done_frame(observation):
    observation.frame_seq += 1
    observation.frames.append({
        "frame_no": observation.frame_seq, "kind": "done",
        "usage_input": None, "usage_output": None, "usage_total": None,
        "usage_cached": None, "prev_input": None, "prev_output": None,
        "prev_cached": None, "conflict_code": None,
        "resp_id": None, "model": None,
        "observed_at_ms": int(time.time() * 1000)})


def sse_data(response, observation):
    """Observe and yield each data item. Caller must persist state in finally."""
    observation.is_stream = True
    parts, size, total = [], 0, 0
    while True:
        line = response.readline(MAX_EVENT + 1)
        if not line: return   # no synthetic DONE on truncation
        size += len(line)
        total += len(line)
        if total > MAX_STREAM or size > MAX_EVENT or not line.endswith(b"\n"):
            raise ValueError("invalid or oversized SSE event")
        line = line.rstrip(b"\r\n")
        if not line:
            if parts:
                data = b"\n".join(parts)
                if data == b"[DONE]":
                    observation.saw_done = True
                    if observation.observe_frames:
                        _record_done_frame(observation)
                    yield data
                    return
                if observation.observe_frames:
                    _record_sse_frame(observation, data)
                else:
                    observation.event(json.loads(data), cumulative=True)
                yield data
            parts, size = [], 0
        elif line.startswith(b"data:"):
            data = line[5:]
            parts.append(data[1:] if data.startswith(b" ") else data)
