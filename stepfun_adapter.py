"""Step Plan upstream adapter; local accounting is deliberately not provider settlement."""
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import http.client
import json
import re
import time
from urllib.request import HTTPHandler, HTTPSHandler, Request, build_opener, HTTPRedirectHandler
from zoneinfo import ZoneInfo

from stepfun_worker import open_worker

ROOT = "https://api.stepfun.com/step_plan/v1/"
MAX_JSON = 2**20
MAX_EVENT = 2**16
PLAN_PRICES = {
    "step-5": ("7", "0.70", "20"),
    "step-5-preview": ("7", "0.70", "20"),
    "step-3.7-flash": ("1.35", "0.27", "8.1"),
    "step-3.5-flash": ("0.7", "0.14", "2.1"),
    "step-3.5-flash-2603": ("0.7", "0.14", "2.1"),
    # Audio chat v1 (Dot 2026-12-06): 13 / 3 / 32 Credits per token.
    # Not in PEAK_MODELS, so peak_multiplier() is always 1 for it.
    "stepaudio-2.5-chat": ("13", "3", "32"),
    # Realtime v1 (Dot 2026-12-07 05:14): 13 / 3 / 90. Output at 90,
    # NOT 32 — verified by the 2026-12-07 subscription reconciliation
    # (usage 119/112/12 -> bucket delta 1,507 = (119-112)*13 + 112*3
    # + 12*90). Also not in PEAK_MODELS, multiplier always 1.
    "stepaudio-2.5-realtime": ("13", "3", "90"),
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
        # First-event timing (Dot 2026-12-05): monotonic seconds for the
        # adapter call start, the upstream response headers, and the
        # first complete SSE data event. The gateway converts these to
        # ms from the request start for the ledger timing record. None
        # until the milestone happens: a header-phase timeout leaves
        # headers_at None; a cut before any data leaves first_event_at
        # None. Non-streaming never sets first_event_at (no SSE event).
        self.timing = {"t0": None, "headers_at": None, "first_event_at": None}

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


def _first_event_connection(base, first_event_timeout):
    """HTTP(S)Connection that keeps the connect timeout but widens the
    socket timeout for the first-event read once connected.

    urllib's opener.open(request, timeout=T) uses T for both the TCP/TLS
    connect and every later read. Dot 2026-12-05: the connect stays 15 s
    while the first-event wait gets 45 s. The widening happens in
    connect(), after the TCP connect and (for HTTPS) the TLS handshake
    — both still run under the 15 s connect timeout.

    The same connect() also arms an absolute monotonic deadline for
    the response-header read (Dot 22:12): a socket timeout alone
    cannot bound the header phase, because a server dribbling header
    bytes keeps every recv short and the header read would run past
    the 45 s budget. The deadline is armed at connect time — the
    probe + request serialization before connect add ~30 ms, the same
    offset the silent-server case already had (F3 measured 45.08 s
    for a 45 s budget). _DeadlineResponse.begin() enforces it through
    _HeaderDeadlineReader and unwraps the fp once the headers are in,
    so the SSE body reads keep their existing deadline
    (_readline_deadline) under the same absolute budget.
    """
    class _DeadlineResponse(http.client.HTTPResponse):
        # Absolute monotonic deadline for the header read, armed by
        # _Conn.connect(). A fresh class is built per request (the
        # handlers call _first_event_connection on every open), so
        # this is per-request state, never shared across connections.
        _header_deadline = None

        def begin(self):
            deadline = type(self)._header_deadline
            if self.headers is not None or deadline is None:
                return super().begin()
            original_fp = self.fp
            # The deadline reader re-arms the socket timeout to the
            # remaining budget on every header byte; once the headers
            # are in, put the timeout back to what connect() set (the
            # full first-event budget), so the socket state after the
            # header phase is exactly what the pre-fix code left
            # behind (U24 asserts gettimeout() == 45).
            sock = _upstream_socket(original_fp)
            prior_timeout = sock.gettimeout() if sock is not None else None
            self.fp = _HeaderDeadlineReader(original_fp, deadline)
            try:
                super().begin()
            finally:
                self.fp = original_fp
            if sock is not None and prior_timeout is not None:
                sock.settimeout(prior_timeout)

    class _Conn(base):
        response_class = _DeadlineResponse

        def connect(self):
            super().connect()
            if first_event_timeout is not None and self.sock is not None:
                self.sock.settimeout(first_event_timeout)
                _DeadlineResponse._header_deadline = time.monotonic() + first_event_timeout
    return _Conn


class _FirstEventHTTPHandler(HTTPHandler):
    """Plain-HTTP handler using the first-event connection class."""
    def __init__(self, first_event_timeout):
        super().__init__()
        self._first_event_timeout = first_event_timeout

    def http_open(self, req):
        return self.do_open(
            _first_event_connection(http.client.HTTPConnection, self._first_event_timeout), req)


class _FirstEventHTTPSHandler(HTTPSHandler):
    """HTTPS handler using the first-event connection class."""
    def __init__(self, first_event_timeout):
        super().__init__()
        self._first_event_timeout = first_event_timeout

    def https_open(self, req):
        return self.do_open(
            _first_event_connection(http.client.HTTPSConnection, self._first_event_timeout),
            req, context=self._context)


def _build_opener(first_event_timeout, nonstream_deadline=None):
    # The header-deadline budget: the streaming first-event budget when
    # set, else the non-streaming hard deadline (Dot 2026-12-07 04:47).
    # Only one applies per StepPlan instance — the gateway constructs a
    # fresh adapter per request and passes exactly one of them. Both arm
    # the same _DeadlineResponse header deadline (the handler names are
    # historical: the mechanism predates the non-streaming use, and the
    # header phase needs exactly the same discipline — a dribbled header
    # must not run past the budget).
    header_budget = (first_event_timeout if first_event_timeout is not None
                     else nonstream_deadline)
    if header_budget is None:
        return build_opener(NoRedirect)
    return build_opener(NoRedirect,
                        _FirstEventHTTPHandler(header_budget),
                        _FirstEventHTTPSHandler(header_budget))


def _upstream_socket(response):
    """The live socket behind a urllib response, or None.

    Verified on CPython 3.12: opener.open() returns the HTTPResponse
    itself, whose .fp is a BufferedReader over a SocketIO whose _sock
    is the socket. (The plan's longer path, response.fp.fp.raw._sock,
    assumed an addinfourl wrapper and does not resolve here.) The
    walk below tolerates either shape; BytesIO / test fakes have no
    socket and yield None.
    """
    obj = response
    for _ in range(3):
        raw = getattr(obj, "raw", None)
        if raw is not None:
            sock = getattr(raw, "_sock", None)
            if sock is not None:
                return sock
        obj = getattr(obj, "fp", None)
        if obj is None:
            return None
    return None


class _HeaderDeadlineReader:
    """BufferedReader stand-in that reads one header line under a hard
    monotonic deadline.

    CPython's HTTPResponse.begin() reads the status line and every
    header through fp.readline(); a per-recv socket timeout cannot
    bound that phase — a server dribbling one header byte every 2 s
    keeps every recv short and the header read would run far past the
    45 s first-event budget (Dot 22:12: the header-dribble case). This
    wrapper reads byte by byte through the same BufferedReader (its
    internal buffer is preserved, so no bytes are lost and the later
    SSE reads continue from exactly where the headers ended) and
    checks the monotonic deadline after every byte, with the socket
    timeout reset to the remaining budget before every read — the
    same discipline as _readline_deadline. A socket timeout is never
    retried (CPython's SocketIO refuses further reads after one), so
    either trigger raises TimeoutError at once and the whole request
    aborts; the response is never reused. Only readline() is deadline
    bound (that is all begin() uses); every other attribute delegates
    to the wrapped reader.
    """
    def __init__(self, fp, deadline):
        self._fp = fp
        self._deadline = deadline
        self._sock = _upstream_socket(fp)

    def readline(self, limit=-1):
        buf = bytearray()
        while True:
            now = time.monotonic()
            if now >= self._deadline:
                raise TimeoutError("first event timeout")
            if self._sock is not None:
                self._sock.settimeout(self._deadline - now)
            try:
                b = self._fp.read(1)
            except TimeoutError:
                raise TimeoutError("first event timeout")
            if not b:
                return bytes(buf)
            buf += b
            if b == b"\n":
                return bytes(buf)
            if limit is not None and limit >= 0 and len(buf) >= limit:
                return bytes(buf)
            if len(buf) > MAX_EVENT + 1:
                raise ValueError("invalid or oversized SSE event")

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_fp"), name)


class _BodyDeadlineReader:
    """BufferedReader stand-in that reads a non-streaming response body
    under a hard monotonic deadline (Dot 2026-12-07 04:47).

    A per-recv socket timeout cannot bound the body phase: a server
    dribbling a byte every few seconds keeps every recv short and the
    body read would run past any per-read limit — the 120 s
    socket-timeout candidate had exactly this hole (a slow body that
    keeps resetting the read timeout). This wrapper re-arms the socket
    timeout to the remaining budget before every underlying read and
    checks the monotonic deadline before every read, so a dribble
    cannot stall past the deadline. It reads via read1() (at most one
    recv per call) so each iteration moves at most one socket read's
    worth of bytes and the timeout is re-armed between recvs; when
    data is already buffered the reads return from the buffer and cost
    nothing. A socket timeout is never retried (CPython's SocketIO
    refuses further reads after one), so either trigger raises
    TimeoutError at once and the whole request aborts; the response is
    never reused. Only read()/readline() are deadline-bound (that is
    all HTTPResponse.read() uses, chunked included); every other
    attribute delegates to the wrapped reader.
    """
    def __init__(self, fp, deadline):
        self._fp = fp
        self._deadline = deadline
        self._sock = _upstream_socket(fp)

    def _arm(self):
        now = time.monotonic()
        if now >= self._deadline:
            raise TimeoutError("non-streaming deadline")
        if self._sock is not None:
            self._sock.settimeout(self._deadline - now)

    def read(self, n=-1):
        # Mirror BufferedReader.read: up to n bytes, fewer at EOF.
        # n<0 reads all (used by HTTPResponse for length-less bodies).
        if n is None or n < 0:
            buf = bytearray()
            while True:
                self._arm()
                chunk = self._read1(8192)
                if not chunk:
                    break
                buf += chunk
            return bytes(buf)
        buf = bytearray()
        while len(buf) < n:
            self._arm()
            chunk = self._read1(min(8192, n - len(buf)))
            if not chunk:
                break
            buf += chunk
        return bytes(buf)

    def _read1(self, n):
        # At most one recv per call (BufferedReader.read1); fall back to
        # a 1-byte read when the wrapped reader has no read1 (always
        # deadline-safe, just slower).
        read1 = getattr(self._fp, "read1", None)
        if read1 is not None:
            try:
                return read1(n)
            except TimeoutError:
                raise TimeoutError("non-streaming deadline")
        try:
            return self._fp.read(1)
        except TimeoutError:
            raise TimeoutError("non-streaming deadline")

    def readline(self, limit=-1):
        # Same byte-by-byte discipline as _HeaderDeadlineReader (the
        # chunk-size lines of a chunked body are read this way). No
        # MAX_EVENT cap here: the caller (_get_chunk_left) passes its
        # own _MAXLINE limit, and a malformed chunk-size line fails
        # parsing downstream.
        buf = bytearray()
        while True:
            now = time.monotonic()
            if now >= self._deadline:
                raise TimeoutError("non-streaming deadline")
            if self._sock is not None:
                self._sock.settimeout(self._deadline - now)
            try:
                b = self._fp.read(1)
            except TimeoutError:
                raise TimeoutError("non-streaming deadline")
            if not b:
                return bytes(buf)
            buf += b
            if b == b"\n":
                return bytes(buf)
            if limit is not None and limit >= 0 and len(buf) >= limit:
                return bytes(buf)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_fp"), name)


def _readline_deadline(response, deadline):
    """Read one SSE line (with trailing \\n) enforcing a monotonic
    deadline. Returns b'' on EOF before any byte; a partial line at
    EOF is returned as-is so the caller's endswith check still fires.
    Raises TimeoutError when the deadline passes and ValueError when a
    line exceeds MAX_EVENT without a newline.

    A socket timeout alone is a per-recv budget: a server dribbling a
    byte every few seconds would keep readline() alive past any
    per-recv limit. This loop reads byte by byte through the
    response's own BufferedReader (no bytes are lost: the reader keeps
    its internal buffer for later readline() calls) and checks the
    monotonic deadline after every byte, so a dribble cannot stall
    past the deadline. For a silent server the socket timeout itself
    is set to the full remaining budget, so the recv wakes exactly at
    the deadline. A socket timeout is never retried: CPython's
    SocketIO refuses any further read once a recv has timed out
    ("cannot read from timed out object"), so the buffered reader is
    dead after the first timeout — a timeout here means the deadline
    is reached and we raise at once.
    """
    buf = bytearray()
    sock = _upstream_socket(response)
    while True:
        now = time.monotonic()
        if now >= deadline:
            raise TimeoutError("first event timeout")
        if sock is not None:
            # Full remaining budget, not a short wake-up slice (see
            # the docstring: a timeout is never retried).
            sock.settimeout(deadline - now)
        try:
            b = response.read(1)
        except TimeoutError:
            # Silent server: the recv ran out the full remaining
            # budget, so the deadline is reached (up to a few ms of
            # skew between the timeout and this check).
            raise TimeoutError("first event timeout")
        if not b:
            return bytes(buf)
        buf += b
        if len(buf) > MAX_EVENT + 1:
            raise ValueError("invalid or oversized SSE event")
        if b == b"\n":
            return bytes(buf)


class StepPlan:
    def __init__(self, credential, timeout=15, first_event_timeout=None,
                 nonstream_deadline=None):
        if not isinstance(credential,str) or not re.fullmatch(r"[A-Za-z0-9_.+=/-]{20,512}",credential):
            raise ValueError("invalid credential")
        if first_event_timeout is not None and (
                type(first_event_timeout) not in (int, float) or first_event_timeout <= 0):
            raise ValueError("invalid first_event_timeout")
        if nonstream_deadline is not None and (
                type(nonstream_deadline) not in (int, float) or nonstream_deadline <= 0):
            raise ValueError("invalid nonstream_deadline")
        self._credential = credential
        self.timeout = timeout
        self.first_event_timeout = first_event_timeout
        # Hard deadline (seconds) for the WHOLE non-streaming upstream
        # segment (connect + headers + JSON body), Dot 2026-12-07 04:47.
        # None keeps the old behaviour (per-read socket timeout only).
        # The header phase is bounded by the opener's _DeadlineResponse
        # (armed at connect to connect-time + this budget); the body
        # phase is bounded by _json's deadline reader (armed to the
        # call start + this budget — a few ms tighter, conservative).
        self.nonstream_deadline = nonstream_deadline
        self._opener = _build_opener(first_event_timeout, nonstream_deadline)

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
    def _json(response, deadline=None):
        # deadline: absolute monotonic time by which the whole body must
        # be read (non-streaming hard deadline, Dot 2026-12-07 04:47).
        # The body is read through a deadline reader that re-arms the
        # socket timeout to the remaining budget before every read, so
        # a dribbled body cannot run past the deadline. None keeps the
        # old behaviour (plain response.read, per-read socket timeout).
        # The wrapper is removed in a finally so a timeout leaves the
        # response exactly as the old code left it (dead socket either
        # way — the gateway treats it as upstream_timeout).
        if deadline is not None and response.fp is not None:
            original_fp = response.fp
            response.fp = _BodyDeadlineReader(original_fp, deadline)
            try:
                data = response.read(MAX_JSON + 1)
            finally:
                response.fp = original_fp
        else:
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
    def chat(self, body, observation, *, go_worker_demo=None, go_worker_production=None,
             go_worker_nonstream_candidate=None, go_worker_audio_chat_candidate=None):
        # The caller must already have persisted a unique Credit reservation.
        # No automatic model fallback, redirects or application-level retries.
        payload = dict(body)
        t0 = time.monotonic()
        observation.timing["t0"] = t0
        streamed = payload.get("stream") is True
        # First-event budget (Dot 2026-12-05): 45 s from this call to the
        # first complete SSE data event, gated to me + step-5 + streaming
        # chat by the gateway. None keeps the old behaviour (15 s socket
        # timeout per read). No extra allowance: the deadline is enforced
        # exactly, with no floor. The budget covers the response headers
        # AND the first complete data event (data line + terminating
        # blank line); a data line without its blank line does not
        # satisfy it (Dot 20:56).
        first_event = self.first_event_timeout
        deadline = t0 + first_event if (first_event is not None and streamed) else None
        # Non-streaming hard deadline (Dot 2026-12-07 04:47): the whole
        # upstream segment (connect + headers + body) must finish within
        # nonstream_deadline seconds of t0. The header phase is bounded
        # by the opener's _DeadlineResponse (armed at connect to
        # connect-time + the same budget); the body phase is bounded by
        # _json's deadline reader below. t0 is a few ms before connect,
        # so this deadline is a few ms tighter than the header one —
        # conservative, and the gap is negligible against a 110 s budget.
        ns_deadline = (t0 + self.nonstream_deadline
                       if (self.nonstream_deadline is not None and not streamed)
                       else None)
        if streamed:
            observation.is_stream = True
            payload["stream_options"] = dict(payload.get("stream_options") or {}, include_usage=True)
        if go_worker_audio_chat_candidate is not None or go_worker_nonstream_candidate is not None:
            if go_worker_audio_chat_candidate is not None:
                if go_worker_nonstream_candidate is not None or payload.get("model") != "stepaudio-2.5-chat":
                    raise ValueError("isolated audio-chat worker requires StepAudio Chat JSON")
                worker, operation = go_worker_audio_chat_candidate, "audio_chat"
                # Exact serialized bytes as in _open(), including non-ASCII escaping.
                wire_payload = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode()
            else:
                if payload.get("model") not in PEAK_MODELS:
                    raise ValueError("isolated nonstream worker requires Step-5/Preview JSON")
                worker, operation, wire_payload = go_worker_nonstream_candidate, "chat_nonstream", payload
            if streamed or ns_deadline is None:
                raise ValueError("isolated worker requires nonstream Chat deadline")
            with open_worker(worker, payload["model"], wire_payload, self.nonstream_deadline,
                             credential=self._credential, operation=operation) as (request_id, complete_body):
                observation.timing["headers_at"] = time.monotonic()
                observation.request_header_id = request_id
                # Same raw-byte parsing and object check as _json, no
                # second parser or interpretation of usage in Go.
                value = json.loads(complete_body())
                if not isinstance(value, dict):
                    raise ValueError("invalid upstream object")
                observation.event(value)
                yield value
            return
        worker = go_worker_production or go_worker_demo
        if worker is not None:
            if not streamed or first_event is None or payload.get("model") not in PEAK_MODELS:
                raise ValueError("transport worker requires Step-5/Preview streaming")
            # _credential is the same resolved value the HTTP handler uses
            # for its pre/post probes; neither worker nor adapter rereads it.
            credential = self._credential if go_worker_production is not None else None
            with open_worker(worker, payload["model"], payload, first_event,
                             credential=credential) as (request_id, frames):
                observation.timing["headers_at"] = time.monotonic()
                observation.request_header_id = request_id

                def worker_frames():
                    for data in frames:
                        if observation.timing["first_event_at"] is None:
                            observation.timing["first_event_at"] = time.monotonic()
                        _observe_chat_data(observation, data)
                        yield data

                yield worker_frames()
            return
        with self._open("chat/completions", payload) as response:
            observation.timing["headers_at"] = time.monotonic()
            if deadline is not None and time.monotonic() >= deadline:
                # Headers arrived after the budget. Normally unreachable:
                # _DeadlineResponse.begin() enforces the same budget
                # during the header read, so a dribbled header raises
                # inside _open instead; this stays as a backstop for
                # the gap between begin() returning and this check.
                raise TimeoutError("first event timeout")
            got = response.headers.get("x-request-id")
            if got and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}",got):
                observation.request_header_id = got
            if payload.get("stream") is not True:
                value = self._json(response, deadline=ns_deadline)
                observation.event(value)
                yield value
                return
            if response.headers.get_content_type() != "text/event-stream":
                raise ValueError("upstream is not SSE")
            yield sse_data(response, observation,
                           first_event_deadline=deadline, idle_timeout=self.timeout)

    @contextmanager
    def messages(self, body, observation, *, go_worker_messages_candidate=None):
        """Native Step Plan Messages, with no version/protocol conversion.

        Pass a fresh MessagesObservation. A non-stream response is observed
        before being yielded. Stream yields (event_name, raw_frame) with the
        observation updated first; finish the ledger before forwarding the
        message_stop frame. Never infer completion on EOF.
        """
        # Non-streaming hard deadline (Dot 2026-12-07 04:47): same whole-
        # segment deadline as chat() — see the comment there.
        t0 = time.monotonic()
        ns_deadline = (t0 + self.nonstream_deadline
                       if (self.nonstream_deadline is not None
                           and body.get("stream") is not True)
                       else None)
        if go_worker_messages_candidate is not None:
            streamed = body.get("stream") is True
            timeout = self.first_event_timeout if streamed else self.nonstream_deadline
            if timeout is None or body.get("model") not in ("step-5", "step-3.7-flash"):
                raise ValueError("isolated Messages worker requires an allowed model and transport budget")
            operation = "messages_stream" if streamed else "messages_nonstream"
            # Same exact per-request credential as Python's quota probes.
            # Messages request fields pass unchanged; no forced Chat usage.
            with open_worker(go_worker_messages_candidate, body["model"], body, timeout,
                             credential=self._credential, operation=operation) as (request_id, payload):
                observation.request_header_id = request_id
                if streamed:
                    if not payload.is_sse:
                        raise ValueError("upstream is not Messages SSE")
                    yield messages_sse_frames(payload, observation)
                else:
                    value = json.loads(payload())
                    if not isinstance(value, dict):
                        raise ValueError("invalid upstream object")
                    observation.observe_message(value)
                    yield value
            return
        with self._open("messages", body) as response:
            got = response.headers.get("x-request-id")
            if got and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", got):
                observation.request_header_id = got
            if body.get("stream") is not True:
                value = self._json(response, deadline=ns_deadline)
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
            observation.parser_issue("partial_frame_eof" if frame else "eof_before_stop")
            return  # A truncated last frame never becomes a terminal event.
        size += len(line)
        total += len(line)
        if size > MAX_EVENT or total > MAX_STREAM or not line.endswith(b"\n"):
            observation.parser_issue("event_size_limit" if size > MAX_EVENT else
                                     "stream_size_limit" if total > MAX_STREAM else "partial_line")
            raise ValueError("invalid or oversized Messages SSE frame")
        frame.append(line)
        field = line.rstrip(b"\r\n")
        if not field:
            raw = b"".join(frame)
            if data:
                try:
                    payload = json.loads(b"\n".join(data))
                except (ValueError, RecursionError):
                    observation.parser_issue("invalid_json")
                    raise
                if not isinstance(payload, dict) or kind is None or payload.get("type") != kind:
                    observation.parser_issue("payload_not_object" if not isinstance(payload, dict)
                                             else "event_name_missing" if kind is None
                                             else "event_type_mismatch")
                    observation.invalid = True
                    raise ValueError("invalid Messages SSE event")
                observation.parser_event(kind)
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
                try:
                    kind = value.decode("ascii")
                except UnicodeDecodeError:
                    observation.parser_issue("invalid_event_name_encoding")
                    raise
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


def _observe_chat_data(observation, data):
    # Both transports must apply exactly the same Python usage and frame rules.
    if data == b"[DONE]":
        observation.saw_done = True
        if observation.observe_frames:
            _record_done_frame(observation)
    elif observation.observe_frames:
        _record_sse_frame(observation, data)
    else:
        observation.event(json.loads(data), cumulative=True)


def sse_data(response, observation, first_event_deadline=None, idle_timeout=15):
    """Observe and yield each data item. Caller must persist state in finally.

    first_event_deadline (monotonic seconds, or None): while the first
    complete SSE data event is still pending, lines are read through
    _readline_deadline, so the deadline is a hard total budget — a
    server dribbling bytes cannot stall past it, and a bare data: line
    without its terminating blank line does not satisfy it (Dot
    20:56). Comment-only keep-alives do not satisfy it either. Once
    the first complete event is yielded, the socket timeout is reset
    to idle_timeout (15 s) and later reads use plain readline, so
    mid-stream gaps are judged by the 15 s idle rule. With no
    deadline this is the old behaviour exactly.
    """
    observation.is_stream = True
    parts, size, total = [], 0, 0
    first_pending = first_event_deadline is not None

    def read_line():
        if first_pending:
            return _readline_deadline(response, first_event_deadline)
        return response.readline(MAX_EVENT + 1)

    while True:
        line = read_line()
        if not line: return   # no synthetic DONE on truncation
        size += len(line)
        total += len(line)
        if total > MAX_STREAM or size > MAX_EVENT or not line.endswith(b"\n"):
            raise ValueError("invalid or oversized SSE event")
        line = line.rstrip(b"\r\n")
        if not line:
            if parts:
                data = b"\n".join(parts)
                if first_pending:
                    # First complete event (data line + terminating blank
                    # line). Record the time and drop the socket timeout
                    # back to the idle budget before yielding, so the
                    # next read is judged by the 15 s idle rule.
                    observation.timing["first_event_at"] = time.monotonic()
                    sock = _upstream_socket(response)
                    if sock is not None:
                        sock.settimeout(idle_timeout)
                    first_pending = False
                _observe_chat_data(observation, data)
                yield data
                if data == b"[DONE]":
                    return
            parts, size = [], 0
        elif line.startswith(b"data:"):
            data = line[5:]
            parts.append(data[1:] if data.startswith(b" ") else data)
