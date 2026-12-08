"""StepAudio 2.5 Realtime session observation — mock only, no billing route.

Dot 2026-12-06 21:51:54 billing boundaries, encoded as the settlement
rule for one realtime response (one response.create round):

  (a) response.done may carry NO usage — it cannot be settled as zero.
      A done event without a trusted usage is unknown, never settled,
      and never priced at 0.
  (b) response.audio.done is NOT a settlement credential. Audio
      completing says nothing about tokens consumed; only a trusted
      usage event settles.
  (c) With server VAD on, input_audio_buffer.append may trigger
      inference (an unsolicited response). The first isolated version
      keeps VAD OFF and verifies one manual round; the observer still
      records an unsolicited response if one arrives, and the same
      usage rule applies to it.
  (d) No formal billing route is opened until the real usage fields
      are verified against the live upstream.

Usage shape (ASSUMPTION, unverified against live upstream): the
OpenAI-style realtime usage object carried on response.done as
``response.usage``:
    {"total_tokens": int, "input_tokens": int, "output_tokens": int,
     "input_token_details": {"cached_tokens": int, ...}, ...}
The official StepFun realtime docs (2026-11-05) list response.done
fields as id / object / status / output only — NO usage field is
documented. That is exactly why (a) exists: a real response.done
may arrive with no usage at all, and the field names / nesting
(if usage exists) are unconfirmed until a real call is observed.

Trust rules, mirroring stepfun_adapter.tokens() / quote():
  - all three token counts must be non-negative ints, input+output
    must equal total;
  - cached_tokens must be present and an int <= input, unless
    input == 0 (then it defaults to 0). A missing cache count is
    NOT an observed zero — it makes the usage untrusted.
  - pricing is the adapter's quote() at 13 / 3 / 90, peak
    multiplier 1 (realtime is not in PEAK_MODELS).

Settlement rule (Dot 2026-12-07 05:49:37, refined): ONLY a
response.done whose status is "completed" AND whose usage is
trusted settles, exactly once. A done with status "cancelled" /
"failed" / "incomplete" — even with a well-formed usage — is NOT
a trusted completion state and stays unknown (for review); a
cancel or disconnect without a trusted completed done also stays
unknown.

The client's declared max_output_tokens is a RESERVATION
parameter only: the gateway uses it (or a default when it is
absent) to size the admission hold. It is NOT an upstream-
enforced limit and NOT a client contract — StepFun's own
realtime docs (2026-11-05) show only a bare response.create
sample and give max_output_tokens no field at all, so neither
its placement (top level vs nested under "response") nor its
enforcement can be settled from the contract; only a real call
could distinguish "enforced" from "ignored", and no real call
is sent under Dot's rule (the previous authorisation is used
up). Settlement is therefore on the ACTUAL trusted usage of a
completed response.done, whether or not it exceeds the declared
cap. If no upstream-enforceable cap can be found, production
stays closed (see REPORT.md §11).

Privacy: the observer never stores audio, transcripts, prompts, or
keys. It records only event types, ids, counts, and the first
issue (reason + event ordinal), like the Messages observer.
"""

from datetime import datetime, timezone

from stepfun_adapter import quote

MODEL = "stepaudio-2.5-realtime"

# Settlement reasons for unknown realtime rows (same style as the
# gateway's settle_reason values).
REASON_DONE_NO_USAGE = "realtime_done_no_usage"
REASON_NO_DONE = "realtime_no_done"
REASON_USAGE_INVALID = "realtime_usage_invalid"
REASON_ERROR = "realtime_error"
# The upstream returned a response.done whose status is not
# "completed" (cancelled / failed / incomplete). Even with a
# well-formed usage it is not a trusted completion state, so it
# never settles automatically — it stays unknown for review.
# (Dot 2026-12-07 05:49:37: only a received, trusted-usage
# completed settles once.)
REASON_NOT_COMPLETED = "realtime_response_not_completed"


def _is_int(x):
    return type(x) is int and 0 <= x <= 2**31 - 1


def parse_usage(usage):
    """Validate a realtime usage object into adapter counts, or None.

    Accepts the OpenAI-style shape (input_tokens / output_tokens /
    total_tokens, cached_tokens under input_token_details, or flat
    as cached_tokens). Returns {"input", "output", "cached_input"}
    or None when the object is missing, malformed, self-inconsistent,
    or has no usable cache count while input > 0. Never guesses.
    """
    if not isinstance(usage, dict):
        return None
    p = usage.get("input_tokens")
    c = usage.get("output_tokens")
    t = usage.get("total_tokens")
    if not (_is_int(p) and _is_int(c) and _is_int(t) and p + c == t):
        return None
    detail = usage.get("input_token_details")
    nested = detail.get("cached_tokens") if isinstance(detail, dict) else None
    flat = usage.get("cached_tokens")
    reads = [v for v in (nested, flat) if v is not None]
    if any(not _is_int(v) or v > p for v in reads) or len(set(reads)) > 1:
        return None
    if not reads:
        if p != 0:
            return None  # missing cache count is not an observed zero
        return {"input": p, "output": c, "cached_input": 0}
    return {"input": p, "output": c, "cached_input": reads[0]}


class RealtimeObservation:
    """Observe one realtime session's server events; decide settlement.

    Use one observer per response round (one response.create). Feed
    it every server event in arrival order. decision() is meaningful
    once the response has reached a terminal state (response.done
    seen) or the stream has ended; before that it reports
    "not_terminal" so nothing is settled early.
    """

    def __init__(self, model=MODEL):
        self.model = model
        self.session_id = None
        self.vad_on = False
        self.response_id = None
        self.response_status = None
        self.saw_done = False
        self.saw_audio_done = False
        self.saw_transcript = False
        self.solicited = True  # False if the response was VAD-triggered
        self.counts = None
        self.usage_invalid = False
        self.error = None
        self.event_count = 0
        self.first_issue = None

    def _note(self, reason, event_type=None):
        if self.first_issue is None:
            self.first_issue = {
                "reason": reason,
                "event_ordinal": self.event_count,
                "event": event_type,
            }

    def observe(self, event):
        """Consume one decoded server event dict."""
        if not isinstance(event, dict):
            self._note("event_not_object")
            return
        self.event_count += 1
        etype = event.get("type")
        if etype == "session.created":
            session = event.get("session") or {}
            self.session_id = session.get("id")
            td = session.get("turn_detection")
            self.vad_on = isinstance(td, dict) and td.get("type") == "server_vad"
        elif etype == "session.updated":
            session = event.get("session") or {}
            td = session.get("turn_detection")
            if td is not None:
                self.vad_on = isinstance(td, dict) and td.get("type") == "server_vad"
        elif etype == "response.created":
            self.response_id = event.get("response", {}).get("id") or event.get("id")
            self.response_status = "in_progress"
        elif etype == "response.audio.done":
            # NOT a settlement credential: record only that audio
            # finished. Settlement waits for a trusted usage event.
            self.saw_audio_done = True
        elif etype == "response.audio_transcript.done":
            self.saw_transcript = True  # seen only; text never stored
        elif etype == "conversation.item.input_audio_transcription.completed":
            self.saw_transcript = True
        elif etype == "input_audio_buffer.speech_started":
            if not self.vad_on:
                self._note("speech_started_without_vad", etype)
        elif etype == "response.done":
            resp = event.get("response") or {}
            self.response_id = resp.get("id") or self.response_id
            self.response_status = resp.get("status")
            self.saw_done = True
            usage = resp.get("usage")
            if usage is None:
                # Boundary (a): done without usage. Not an error by
                # itself — the response finished — but there is
                # nothing trustworthy to price.
                self._note("done_no_usage", etype)
            else:
                counts = parse_usage(usage)
                if counts is None:
                    self.usage_invalid = True
                    self._note("usage_invalid", etype)
                else:
                    self.counts = counts
        elif etype == "error":
            err = event.get("error") or {}
            self.error = err.get("code") or "error_event"
            self._note("error_event", etype)

    def mark_unsolicited(self):
        """The response was triggered without a response.create
        (server VAD). The same usage rule still applies to it."""
        self.solicited = False

    def decision(self, start, end, stream_ended=False):
        """Return (outcome, counts, price_str, reason).

        outcome is "settled" only when a response.done with status
        "completed" carried a trusted usage. A done with any other
        status (cancelled / failed / incomplete), a done without
        usage, or an untrusted usage is "unknown" with a reason
        code and no price — never a zero price. While the response
        is still in flight (no response.done yet and the stream is
        open), the outcome is "not_terminal" so nothing settles
        early; once the stream has ended without a response.done,
        pass stream_ended=True and it resolves to unknown
        (realtime_no_done).
        """
        if self.error is not None:
            return ("unknown", None, None, REASON_ERROR)
        if not self.saw_done:
            if stream_ended:
                return ("unknown", None, None, REASON_NO_DONE)
            return ("not_terminal", None, None, REASON_NO_DONE)
        if self.response_status != "completed":
            # Not a trusted completion state: a cancelled / failed /
            # incomplete done never settles automatically, even with
            # a well-formed usage (its tokens may still be real, but
            # only a completed round settles — the row stays unknown
            # for review). A missing status is also not "completed".
            self._note("response_not_completed", "response.done")
            return ("unknown", None, None, REASON_NOT_COMPLETED)
        if self.counts is None:
            if self.usage_invalid:
                return ("unknown", None, None, REASON_USAGE_INVALID)
            return ("unknown", None, None, REASON_DONE_NO_USAGE)
        price = quote(self.model, self.counts, start, end)
        if price is None:
            return ("unknown", None, None, REASON_USAGE_INVALID)
        return ("settled", dict(self.counts), price, None)

    def diagnostic(self):
        """First issue only, for logging — no content, no ids beyond
        the response id already in the ledger row."""
        return {
            "reason": self.first_issue["reason"] if self.first_issue else None,
            "event_ordinal": self.first_issue["event_ordinal"] if self.first_issue else None,
            "event": self.first_issue["event"] if self.first_issue else None,
            "saw_audio_done": self.saw_audio_done,
            "saw_done": self.saw_done,
            "solicited": self.solicited,
            "status": self.response_status,
        }


def now_utc():
    return datetime.now(timezone.utc)
