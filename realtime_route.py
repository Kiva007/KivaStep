"""Realtime route (stepaudio-2.5-realtime) — ISOLATED gateway only.

Dot 2026-12-07 05:14: wire the ISOLATED gateway first, do NOT open
production. v1 = manual single-round ONLY, VAD OFF. Settle ONLY on
complete usage from response.done (verified by the 2026-12-07 05:12
subscription reconciliation: usage 119/112/12 -> 1,507 Credits at
13/3/90, output at 90, cached_tokens real).

Design — the gateway is a relay (sync/threaded, like the rest of
this gateway; no asyncio):
  client --ws--> gateway --ws--> upstream (subscription endpoint)

  1. Client opens a WebSocket to the gateway (/v1/realtime) with a
     member Key (Authorization: Bearer). The gateway authenticates,
     takes a concurrency slot, and reads the upstream Key — all
     before the 101 handshake, so a bad Key or missing upstream Key
     is a clean HTTP error, not a broken socket.
  2. The client sends session.update (VAD OFF). The gateway
     validates it, opens the upstream WebSocket to the PINNED
     subscription URL (wss://api.stepfun.com/step_plan/v1/realtime,
     no redirect following, no /v1 fallback), forwards the update,
     and relays session.updated.
  3. The client streams audio (input_audio_buffer.append, base64
     pcm16 24 kHz mono). The gateway validates each chunk (base64,
     even byte length, 60 s / 4,000,000-byte caps) and accumulates
     the duration — but it does NOT forward the audio yet. The
     audio is BUFFERED in the gateway until response.create
     reserves successfully; only then are the buffered appends,
     the commit, and the create forwarded to the upstream, in
     order. If the reservation fails (429) or the create is
     rejected for any other reason, the buffered audio is
     discarded and NEVER submitted to the upstream: a budget
     failure must not let pending audio through (Dot 2026-12-07
     05:49:37). "No upstream inference" is therefore proven by
     the mock receiving no audio at all, not just by counting
     response.create.
  4. On response.create the gateway validates (single round only)
     and reserves. max_output_tokens is OPTIONAL and is a
     RESERVATION parameter only, not a client contract and not an
     upstream-enforced limit: StepFun's realtime docs (2026-11-05)
     show only a bare response.create sample and give the field
     no definition at all, so neither its placement (top level of
     response.create vs nested under "response") nor its
     enforcement can be settled from the contract; the gateway
     accepts either placement (conflicting values are rejected)
     and forwards the message verbatim. When the client declares
     no cap, the reservation uses DEFAULT_OUTPUT_LIMIT (32,000,
     the chat gateway's estimate default) — the hold is still
     capped at 200,000. The hold is computed from the measured
     duration (50 tokens/s, the audio-chat reservation-estimate
     rate) plus the cap at 13/3/90. A 429 means no inference and
     no audio submission: the response.create is NOT forwarded,
     the buffered audio is discarded, no charge, no ledger row
     beyond the rejected reservation attempt (reserve raises
     before writing a row). Settlement is on the ACTUAL trusted
     usage of a completed response.done, whether or not it exceeds
     the declared cap — the cap bounds the reservation, not the
     settlement.
  5. Upstream events are relayed verbatim. A RealtimeObservation
     decides settlement ONLY from a response.done with status
     "completed" carrying a trusted usage: missing usage ->
     unknown (never zero), audio.done alone -> never settles,
     inconsistent usage -> unknown, non-completed status
     (cancelled / failed / incomplete) -> unknown even with a
     well-formed usage. On response.done the gateway settles,
     sends a realtime.settlement event, and closes the session
     (single round). A late or duplicate terminal event after
     the first is ignored: _settle() is exactly-once (guarded by
     the settled flag), so a response.done and a
     response.cancelled racing each other settle the row once.

Out of scope for v1 (rejected with a clear 400-class error event,
no upstream call, no ledger row):
  - server VAD (turn_detection.type == "server_vad")
    -> realtime_vad_unsupported (VAD is locked off; see §10/§11)
  - a second response.create in one connection
    -> realtime_multi_round_unsupported
  - audio-only output modalities (session.update or response.create
    with modalities == ["audio"]) -> realtime_voice_output_unsupported
    (v1 only supports the verified text+audio single round; a
    voice-only streaming session is unverified)
  - audio appends / commit / clear after the round started
    -> realtime_buffer_after_round
  - a response.create with a non-integer / out-of-range
    max_output_tokens -> realtime_invalid_output_limit
  - bad / empty audio, audio over the caps
    -> realtime_invalid_audio / realtime_empty_audio /
       realtime_audio_too_long / realtime_audio_too_large

Reservation parameters, not actual-usage hard caps (Dot
2026-12-07 05:49:37): AUDIO_TOKENS_PER_SECOND (50) is only the
rate used to ESTIMATE the input tokens for the admission hold;
REALTIME_MAX_HOLD_CREDITS (200,000) only caps the HOLD (the
reservation), mirroring the chat route. Neither limits what the
upstream may actually consume — the real charge is whatever the
trusted usage of a completed response.done says, and a
consumed-above-reserved row is an overrun, recorded like the
chat route's, not a cap violation.

Privacy: the gateway never stores audio, transcripts, prompts, or
Keys. The observer records only event types, counts, and the first
issue (see realtime_usage.py).
"""

import json
import math
import select
import time
from datetime import datetime, timezone
from decimal import Decimal

from audio_chat import (
    AUDIO_TOKENS_PER_SECOND,
    MAX_AUDIO_B64_BYTES,
    MAX_AUDIO_DURATION_S,
)
from ledger import INT_MAX_BUDGET, Rejected
from realtime_usage import RealtimeObservation
from stepfun_worker import GoWorkerFailure, open_realtime_fixture
from realtime_ws import (
    WSClosed,
    WSError,
    WSConnection,
    WSTimeout,
    connect_upstream,
    ws_accept_key,
)

MODEL = "stepaudio-2.5-realtime"

# Pinned subscription endpoint. The ONLY upstream realtime URL the
# gateway ever dials. No redirect following, no bare /v1 fallback:
# connect_upstream() raises on any non-101, and this constant is
# never rewritten at runtime.
UPSTREAM_REALTIME_URL = (
    "wss://api.stepfun.com/step_plan/v1/realtime"
    "?model=stepaudio-2.5-realtime"
)

# Reservation: the audio-chat conservative bound (50 tokens/s, 2.5x
# the worst observed rate) plus a fixed allowance for the session
# instructions. No cache assumption (a cache hit only lowers the
# real charge). Output is the client's declared max_output_tokens,
# or DEFAULT_OUTPUT_LIMIT when the client declares none.
SESSION_ALLOWANCE_TOKENS = 64
# Default output bound for the reservation estimate when the client
# declares no max_output_tokens — the SAME value and rule as the
# chat gateway's DEFAULT_OUTPUT_LIMIT (gateway.py:113): an estimate
# for the hold only, never forwarded, never an upstream limit, and
# not a client contract (Dot 2026-12-07 05:49:37).
DEFAULT_OUTPUT_LIMIT = 32_000
# Hold cap, mirroring the chat route's MAX_HOLD_CREDITS (200,000).
# It caps the RESERVATION only, not the actual usage.
REALTIME_MAX_HOLD_CREDITS = 200_000
# Audio format: pcm16, 24 kHz mono (the format the reconciliation
# used; the gateway measures duration from the byte count).
AUDIO_SAMPLE_RATE = 24000
# Whole-session deadline from the 101 handshake (a 60 s clip plus a
# spoken reply is far inside this; it bounds a hung session).
SESSION_TIMEOUT_S = 300.0
# Idle bound: no frame on either socket for this long ends the session.
IDLE_TIMEOUT_S = 120.0
# Per-recv deadline inside the relay loop (the loop re-checks the
# session deadline each iteration, so a long recv cannot overrun it).
RECV_DEADLINE_S = 5.0


class RealtimeError(Exception):
    """400-class rejection with the gateway error code in .code."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


def pcm16_duration_seconds(raw, sample_rate=AUDIO_SAMPLE_RATE):
    """Duration of a pcm16 mono blob, or None if it is not one."""
    if not isinstance(raw, (bytes, bytearray)) or len(raw) == 0:
        return None
    if len(raw) % 2 != 0:
        return None
    return (len(raw) // 2) / float(sample_rate)


def _is_vad_on(session):
    td = session.get("turn_detection")
    return isinstance(td, dict) and td.get("type") == "server_vad"


def validate_session_update(session):
    """Validate a client session.update. Raises RealtimeError."""
    if not isinstance(session, dict):
        raise RealtimeError("realtime_invalid_session")
    if _is_vad_on(session):
        raise RealtimeError("realtime_vad_unsupported")
    mods = session.get("modalities")
    if mods is not None and mods == ["audio"]:
        raise RealtimeError("realtime_voice_output_unsupported")


def reserve_estimate(duration_s, max_output_tokens):
    """Admission hold (Credits) for one round, from the measured
    audio duration and the declared output cap. No peak multiplier
    (realtime is not in PEAK_MODELS); no cache assumption."""
    input_est = math.ceil(duration_s * AUDIO_TOKENS_PER_SECOND) + SESSION_ALLOWANCE_TOKENS
    estimate = input_est * 13 + max_output_tokens * 90
    return max(1, min(math.ceil(estimate), REALTIME_MAX_HOLD_CREDITS))


def _error_event(code, message=""):
    return {"type": "error", "event_id": "evt_gw_err",
            "error": {"type": "invalid_request_error", "code": code,
                      "message": message or code}}


def handle_realtime(handler, mid, token, upstream_key, upstream_url=None, *, go_worker_realtime_candidate=None):
    """Entry point from Handler.do_GET. Performs the server-side
    WebSocket handshake, then runs one realtime session in this
    handler thread. Raises Rejected(400) when the request is not a
    WebSocket upgrade; the do_GET handler turns that into an HTTP
    error response. The caller holds the concurrency slot and closes
    the connection when this returns."""
    upgrade = handler.headers.get("Upgrade", "")
    connection = handler.headers.get("Connection", "")
    ws_key = handler.headers.get("Sec-WebSocket-Key", "")
    version = handler.headers.get("Sec-WebSocket-Version", "")
    if (upgrade.lower() != "websocket"
            or "upgrade" not in connection.lower()
            or not ws_key or version != "13"):
        raise Rejected(400, "realtime_websocket_required")
    accept = ws_accept_key(ws_key)
    # The gateway's Handler speaks HTTP/1.0 by default, but a WebSocket
    # 101 must be HTTP/1.1 (a strict client rejects an HTTP/1.0 101).
    # This is a per-connection override on this handler instance only;
    # the connection is a WebSocket from here and closes with it.
    handler.protocol_version = "HTTP/1.1"
    handler.send_response(101, "Switching Protocols")
    handler.send_header("Upgrade", "websocket")
    handler.send_header("Connection", "Upgrade")
    handler.send_header("Sec-WebSocket-Accept", accept)
    handler.end_headers()
    # From here the raw socket is a WebSocket. The handler thread
    # blocks in the session loop until the round ends or a socket
    # closes; do_GET then closes the connection.
    client_ws = WSConnection(handler.connection, mask_outgoing=False,
                             recv_timeout=IDLE_TIMEOUT_S)
    session = RealtimeSession(handler, mid, token, upstream_key,
                              handler.server.ledger, upstream_url,
                              go_worker_realtime_candidate=go_worker_realtime_candidate)
    session.run(client_ws)


class RealtimeSession:
    """One manual single-round realtime session (one WebSocket)."""

    def __init__(self, handler, mid, token, upstream_key, ledger,
                 upstream_url=None, *, go_worker_realtime_candidate=None):
        self.handler = handler
        self.mid = mid
        self.token = token
        self.upstream_key = upstream_key
        self.ledger = ledger
        self.upstream_url = upstream_url or UPSTREAM_REALTIME_URL
        self.go_worker_realtime_candidate = go_worker_realtime_candidate
        self.client_ws = None
        self.upstream_ws = None
        self.obs = RealtimeObservation()
        self.rid = None
        self.settled = False
        self.end_reason = None  # set when a client error ends the session
        self.round_started = False
        self.round_done = False
        self.session_configured = False
        self.audio_duration = 0.0
        self.audio_b64_bytes = 0
        self.audio_parts = 0
        self.committed = False
        # Buffered client audio messages (append / commit, in order)
        # NOT yet forwarded to the upstream. They are forwarded only
        # after response.create reserves successfully; on any
        # rejection they are discarded, so a failed reservation
        # never submits pending audio upstream (Dot 2026-12-07
        # 05:49:37).
        self.pending_msgs = []
        self.start_dt = datetime.now(timezone.utc)
        self.round_started_at = None
        self.round_start_dt = None
        self.first_event_at = None
        self.deadline = time.monotonic() + SESSION_TIMEOUT_S

    # --- helpers ---------------------------------------------------

    def _send_client(self, obj):
        self.client_ws.send_text(json.dumps(obj, ensure_ascii=False))

    def _send_client_error(self, code):
        try:
            self._send_client(_error_event(code))
        except WSError:
            pass

    def _settle(self, reason_override=None):
        """Settle the ledger row exactly once, from the observer."""
        if self.settled or self.rid is None:
            return
        self.settled = True
        end_dt = datetime.now(timezone.utc)
        start_dt = self.round_start_dt or self.start_dt
        outcome, counts, price, reason = self.obs.decision(start_dt, end_dt)
        latency_ms = int((time.monotonic() - (self.round_started_at or time.monotonic())) * 1000)
        ttft_ms = (int((self.first_event_at - self.round_started_at) * 1000)
                   if self.first_event_at is not None and self.round_started_at is not None
                   else None)
        timing = json.dumps({
            "round_ms": latency_ms,
            "ttft_ms": ttft_ms,
            "audio_duration_s": round(self.audio_duration, 3),
            "events": self.obs.event_count,
            "solicited": self.obs.solicited,
        }, separators=(",", ":"))
        upstream_id = self.obs.response_id
        if outcome == "settled":
            # A complete trusted usage settles even if the session
            # ended for another reason (e.g. a late client error):
            # the usage is the charge, whatever ended the session.
            estimate = Decimal(price)
            self.ledger.finish(
                self.rid, "settled", math.ceil(estimate),
                prompt_tokens=counts["input"],
                completion_tokens=counts["output"],
                cached_input_tokens=counts["cached_input"],
                latency_ms=latency_ms, ttft_ms=ttft_ms,
                credits=float(estimate),
                settle_reason="complete_usage",
                upstream_request_id=upstream_id, timing_json=timing)
            self._send_settlement("settled", math.ceil(estimate), None)
        else:
            self.ledger.finish(
                self.rid, "unknown", latency_ms=latency_ms, ttft_ms=ttft_ms,
                settle_reason=reason_override or reason,
                upstream_request_id=upstream_id, timing_json=timing)
            self._send_settlement("unknown", None, reason_override or reason)

    def _send_settlement(self, status, credits, reason):
        try:
            self._send_client({
                "type": "realtime.settlement", "event_id": "evt_gw_settle",
                "status": status, "credits": credits, "reason": reason})
        except WSError:
            pass

    def _close_both(self):
        for ws in (self.upstream_ws, self.client_ws):
            if ws is not None:
                try:
                    ws.close()
                except WSError:
                    pass

    # --- client messages -------------------------------------------

    def _handle_client_message(self, msg):
        """Process one client JSON message. Returns True when the
        session should end. Raises RealtimeError for a 400-class
        rejection (the caller sends the error event and ends it)."""
        if not isinstance(msg, dict) or not isinstance(msg.get("type"), str):
            raise RealtimeError("realtime_invalid_message")
        etype = msg["type"]
        if etype == "session.update":
            session = msg.get("session")
            validate_session_update(session)
            self.session_configured = True
            self.upstream_ws.send_text(json.dumps(msg, ensure_ascii=False))
            return False
        if etype == "input_audio_buffer.append":
            if self.round_started:
                raise RealtimeError("realtime_buffer_after_round")
            raw_b64 = msg.get("audio")
            if not isinstance(raw_b64, str) or not raw_b64:
                raise RealtimeError("realtime_invalid_audio")
            if len(raw_b64) > MAX_AUDIO_B64_BYTES or \
                    self.audio_b64_bytes + len(raw_b64) > MAX_AUDIO_B64_BYTES:
                raise RealtimeError("realtime_audio_too_large")
            try:
                import base64
                import binascii
                raw = base64.b64decode(raw_b64, validate=True)
            except (ValueError, binascii.Error):
                raise RealtimeError("realtime_invalid_audio")
            duration = pcm16_duration_seconds(raw)
            if duration is None:
                raise RealtimeError("realtime_invalid_audio")
            if self.audio_duration + duration > MAX_AUDIO_DURATION_S:
                raise RealtimeError("realtime_audio_too_long")
            self.audio_duration += duration
            self.audio_b64_bytes += len(raw_b64)
            self.audio_parts += 1
            # Buffer, do NOT forward yet: the audio is submitted to
            # the upstream only after response.create reserves
            # (a failed reservation must not let pending audio
            # through).
            self.pending_msgs.append(msg)
            return False
        if etype == "input_audio_buffer.commit":
            if self.round_started:
                raise RealtimeError("realtime_buffer_after_round")
            if self.audio_parts == 0 or self.audio_duration <= 0:
                raise RealtimeError("realtime_empty_audio")
            self.committed = True
            # Buffer, do NOT forward yet (see append).
            self.pending_msgs.append(msg)
            return False
        if etype == "input_audio_buffer.clear":
            if self.round_started:
                raise RealtimeError("realtime_buffer_after_round")
            self.audio_duration = 0.0
            self.audio_b64_bytes = 0
            self.audio_parts = 0
            self.committed = False
            # Nothing was ever forwarded upstream (audio is only
            # forwarded at response.create), so there is nothing to
            # clear upstream — just drop the buffered audio.
            self.pending_msgs = []
            return False
        if etype == "response.create":
            if self.round_started:
                raise RealtimeError("realtime_multi_round_unsupported")
            mods = msg.get("modalities")
            if mods is not None and mods == ["audio"]:
                raise RealtimeError("realtime_voice_output_unsupported")
            # Output cap: a RESERVATION parameter only, not a client
            # contract and not an upstream-enforced limit (Dot
            # 2026-12-07 05:49:37). StepFun's own realtime docs list
            # no fields for response.create at all, and
            # max_output_tokens appears nowhere on that page — the
            # contract does not settle top-level vs nested, and only
            # a real call could tell "enforced" from "ignored" (no
            # real call is sent; a minimal test needs separate
            # approval — see REPORT.md §11). Accept EITHER placement
            # (top-level wins when both agree); conflicting values
            # are a client error, not a guess. When the client
            # declares no cap, the reservation uses
            # DEFAULT_OUTPUT_LIMIT (32,000, the chat gateway's
            # estimate default). The message is forwarded verbatim
            # either way, so the upstream sees exactly what the
            # client sent. Settlement is on the ACTUAL trusted usage
            # of a completed response.done, whether or not it exceeds
            # the declared cap.
            limit = msg.get("max_output_tokens")
            nested = msg.get("response")
            nested_limit = (nested.get("max_output_tokens")
                            if isinstance(nested, dict) else None)
            if limit is None:
                limit = nested_limit
            elif nested_limit is not None and nested_limit != limit:
                raise RealtimeError("realtime_invalid_output_limit")
            if limit is None:
                limit = DEFAULT_OUTPUT_LIMIT
            if type(limit) is not int or not 1 <= limit <= INT_MAX_BUDGET:
                raise RealtimeError("realtime_invalid_output_limit")
            hold = reserve_estimate(self.audio_duration, limit)
            try:
                self.rid = self.ledger.reserve(self.mid, self.token, MODEL, hold)
            except Rejected as exc:
                # No inference and NO audio submission: the
                # response.create is NOT forwarded and the buffered
                # audio is discarded, no charge, and reserve()
                # raised before writing a row.
                raise RealtimeError(exc.error)
            self.round_started = True
            self.round_started_at = time.monotonic()
            self.round_start_dt = datetime.now(timezone.utc)
            # Reservation succeeded: submit the buffered audio
            # (appends, then commit) and then the create, in order.
            for pending in self.pending_msgs:
                self.upstream_ws.send_text(json.dumps(pending, ensure_ascii=False))
            self.pending_msgs = []
            self.upstream_ws.send_text(json.dumps(msg, ensure_ascii=False))
            return False
        if etype == "response.cancel":
            if self.round_started and not self.round_done:
                self.upstream_ws.send_text(json.dumps(msg, ensure_ascii=False))
            return False
        if etype in ("conversation.item.create", "conversation.item.delete"):
            self.upstream_ws.send_text(json.dumps(msg, ensure_ascii=False))
            return False
        raise RealtimeError("realtime_unknown_event")

    # --- upstream events -------------------------------------------

    def _handle_upstream_event(self, ev):
        """Observe one upstream event and relay it. Returns True when
        the session should end (settled, error, or cancelled)."""
        if not isinstance(ev, dict):
            return False
        self.obs.observe(ev)
        if self.round_started and self.first_event_at is None:
            self.first_event_at = time.monotonic()
        try:
            self._send_client(ev)
        except WSError:
            return True  # client is gone; end the session
        etype = ev.get("type")
        if etype == "response.done":
            self.round_done = True
            self._settle()
            return True
        if etype == "error":
            # An upstream error ends the round: nothing trustworthy
            # to price (the observer records it as realtime_error).
            self.round_done = True
            self._settle()
            return True
        if etype == "response.cancelled":
            # A cancelled round has no complete usage; settle unknown
            # rather than wait for a response.done that may never come.
            self.round_done = True
            self._settle(reason_override="realtime_response_cancelled")
            return True
        return False

    # --- session lifecycle -----------------------------------------

    def run(self, client_ws):
        self.client_ws = client_ws
        try:
            self._run()
        finally:
            # A reserved row must never be left inflight: if the
            # session ended (client error, disconnect, timeout) before
            # the round settled, finish it unknown. _settle() still
            # settles on a complete usage if one already arrived.
            if self.rid is not None and not self.settled:
                self._settle(reason_override=self.end_reason
                             or "realtime_session_ended")
            self._close_both()

    def _run(self):
        # 1. First client message must be session.update (VAD OFF).
        #    Validated before any upstream connection exists.
        try:
            op, payload = self.client_ws.recv_message(
                deadline=time.monotonic() + IDLE_TIMEOUT_S)
        except (WSClosed, WSTimeout, WSError):
            return
        if op != 1:  # text
            self._send_client_error("realtime_invalid_message")
            return
        try:
            first = json.loads(payload.decode("utf-8"))
        except (UnicodeError, ValueError):
            self._send_client_error("realtime_invalid_json")
            return
        if not isinstance(first, dict) or first.get("type") != "session.update":
            self._send_client_error("realtime_session_update_required")
            return
        try:
            validate_session_update(first.get("session"))
        except RealtimeError as exc:
            self._send_client_error(exc.code)
            return
        self.session_configured = True

        # 2. Open the upstream WebSocket (pinned subscription URL).
        #    A non-101 (including any redirect) is an error, never
        #    followed, and no frame is ever sent to a bare /v1 URL.
        try:
            if self.go_worker_realtime_candidate is not None:
                sock = open_realtime_fixture(self.go_worker_realtime_candidate, self.upstream_key)
                self.upstream_ws = WSConnection(sock, mask_outgoing=True, recv_timeout=15.0)
            else:
                self.upstream_ws = connect_upstream(
                    self.upstream_url, self.upstream_key, timeout=15.0)
        except (WSError, GoWorkerFailure):
            self._send_client_error("realtime_upstream_unavailable")
            return
        try:
            self.upstream_ws.send_text(json.dumps(first, ensure_ascii=False))
        except WSError:
            self._send_client_error("realtime_upstream_unavailable")
            return

        # 3. Relay loop: client messages one way, upstream events the
        #    other, until the round settles or a socket closes.
        self._relay_loop()

    def _relay_loop(self):
        while time.monotonic() < self.deadline:
            # Do NOT block in select when a COMPLETE frame is
            # already buffered: a previous recv() may have read
            # several frames at once, and the rest sit in _buf.
            # Blocking for the 1 s select timeout would stall the
            # session by up to a second per burst — and, worse, lets
            # a client cancel catch up with the create it was meant
            # to follow (the create sits in _buf while the cancel
            # arrives, so the mock sees them back-to-back and its
            # playback task never gets to start). Poll instead.
            # Boundary (Dot 2026-12-07 06:37:05): poll with a 0
            # timeout ONLY when _buf holds at least one complete
            # frame. A HALF frame (header or payload still
            # arriving) waits in select with the normal 1 s timeout:
            # diving into recv_message on a half frame would stall
            # the other direction for up to the recv deadline while
            # the rest of the frame arrives, and select(0) on
            # bytes that cannot complete a frame yet is a spin.
            buffered = (self.client_ws.has_complete_frame()
                        or self.upstream_ws.has_complete_frame())
            try:
                r, _, _ = select.select(
                    [self.client_ws.sock, self.upstream_ws.sock], [], [],
                    0.0 if buffered else 1.0)
            except (OSError, ValueError):
                break
            readable = set(r)
            for ws, is_upstream in ((self.client_ws, False),
                                    (self.upstream_ws, True)):
                # A socket with only a half frame buffered and
                # nothing readable is skipped this round: there is
                # nothing to drain yet, and recv_message on it would
                # block on the rest of the frame instead of letting
                # the other direction through.
                if ws.sock not in readable and not ws.has_complete_frame():
                    continue
                try:
                    op, payload = ws.recv_message(
                        deadline=time.monotonic() + RECV_DEADLINE_S)
                except WSTimeout:
                    continue  # partial frame; wait for the rest
                except WSClosed as exc:
                    self._peer_closed(is_upstream, exc)
                    return
                except WSError:
                    self._peer_closed(is_upstream, None)
                    return
                if is_upstream:
                    if op != 1:
                        continue  # upstream audio is JSON deltas, not binary
                    try:
                        ev = json.loads(payload.decode("utf-8"))
                    except (UnicodeError, ValueError):
                        continue  # a malformed upstream event is ignored
                    if self._handle_upstream_event(ev):
                        return
                else:
                    if op != 1:
                        self._send_client_error("realtime_binary_unsupported")
                        return
                    try:
                        msg = json.loads(payload.decode("utf-8"))
                    except (UnicodeError, ValueError):
                        self._send_client_error("realtime_invalid_json")
                        return
                    try:
                        if self._handle_client_message(msg):
                            return
                    except RealtimeError as exc:
                        self.end_reason = exc.code
                        self._send_client_error(exc.code)
                        return
        # Session deadline reached.
        if self.rid is not None and not self.settled:
            self._settle(reason_override="realtime_session_timeout")

    def _peer_closed(self, is_upstream, exc):
        """A socket closed (or failed) mid-session."""
        if self.rid is None or self.settled:
            return
        if self.round_done:
            # response.done already arrived; settle on what we have.
            self._settle()
            return
        if is_upstream:
            # Upstream went away before response.done: the observer's
            # reason (no done / error / invalid usage) is the record.
            self._settle()
        else:
            # The client went away mid-round. Settle on observed usage
            # if a complete usage already arrived, else unknown with
            # a client-disconnect reason (no guessing).
            outcome, _, _, _ = self.obs.decision(
                self.round_start_dt or self.start_dt,
                datetime.now(timezone.utc))
            if outcome == "settled":
                self._settle()
            else:
                self._settle(reason_override="realtime_client_disconnect")
