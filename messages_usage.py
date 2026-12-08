"""Step Plan Messages usage observation, independent of transport and price policy."""
from dataclasses import dataclass

_FIELDS = ("input_tokens", "output_tokens", "cache_read_input_tokens",
           "cache_creation_input_tokens")
_FINAL_REASONS = {"end_turn", "stop_sequence", "tool_use", "max_tokens"}


@dataclass(frozen=True)
class MessagesUsage:
    uncached_input: int
    output: int
    cache_read: int | None
    cache_creation: int | None

    def for_chat_price_table(self):
        """Only use the existing 3-tier table for explicit counts and zero writes.

        Assumes disjoint Anthropic-style input components. Confirm against the
        Step Plan bucket before enabling this normalization for live settlement.
        An omitted cache count is not an observed zero.
        """
        if self.cache_read is None or self.cache_creation != 0:
            return None
        return {"input": self.uncached_input + self.cache_read,
                "output": self.output, "cached_input": self.cache_read}


_EVENTS = frozenset({"ping", "message_start", "message_delta", "message_stop",
                     "content_block_start", "content_block_delta", "content_block_stop",
                     "error"})


class MessagesObservation:
    """Observe decoded whole SSE events or a whole non-streaming message.

    Use a fresh observer per request. Calling result before an upstream terminal
    event gives None. Finish the ledger before delivering the terminal SSE frame
    downstream; a delivery error must not undo completed upstream accounting.
    """
    def __init__(self, model):
        self.model = model
        self.counts = {}
        self.started = self.terminal_delta = self.done = self.invalid = False
        # Upstream identifiers only (message id / x-request-id), for
        # settlement diagnosis. Never a prompt, body or Key.
        self.message_id = None
        self.request_header_id = None
        self.complete_events = 0
        self.parser_saw_stop = False
        self.first_issue = None
        self._event = None

    def _note(self, stage, reason, field=None, ordinal=None):
        if self.first_issue is None:
            event = self._event if isinstance(self._event, str) and self._event in _EVENTS else (
                "other" if self._event is not None else None)
            self.first_issue = (stage, reason, self.complete_events if ordinal is None else ordinal,
                                event, field if field in _FIELDS else None)

    def _reject(self, reason, field=None):
        self._note("observer", reason, field)
        self.invalid = True

    def parser_event(self, event):
        self.complete_events += 1
        self.parser_saw_stop |= event == "message_stop"

    def parser_issue(self, reason):
        self._event = None
        self._note("parser", reason, ordinal=self.complete_events + 1)

    def diagnostic(self):
        issue = self.first_issue
        return {"stage": issue[0] if issue else None,
                "reason": issue[1] if issue else None,
                "event_ordinal": issue[2] if issue else None,
                "event": issue[3] if issue else None,
                "field": issue[4] if issue else None,
                "complete_events": self.complete_events,
                "parser_saw_stop": self.parser_saw_stop,
                "observer_done": self.done}

    def _identity(self, msg):
        return (isinstance(msg, dict) and msg.get("type") == "message"
                and msg.get("role") == "assistant" and msg.get("model") == self.model
                and isinstance(msg.get("id"), str) and bool(msg["id"]))

    def _update(self, usage, allow_input_growth=False):
        # Anthropic streaming usage is cumulative: the terminal
        # message_delta may restate input_tokens at its final value
        # (Dot 2026-12-07). Only the terminal delta may grow it, only
        # explicitly, only without regression; the last value wins, it is
        # never summed. Any other counter change still rejects.
        if not isinstance(usage, dict):
            self._reject("usage_not_object")
            return
        for field in _FIELDS:
            if field not in usage:
                continue
            val = usage[field]
            if type(val) is not int or not 0 <= val <= 2**31 - 1:
                self._reject("invalid_counter", field)
                return
            old = self.counts.get(field)
            if old is not None and val < old:
                self._reject("counter_decrease", field)
                return
            if (old is not None and old != val and field != "output_tokens"
                    and not (allow_input_growth and field == "input_tokens")):
                self._reject("fixed_counter_changed", field)
                return
            self.counts[field] = val

    def observe_message(self, message):
        if self.started or self.done or self.invalid or not self._identity(message):
            self._reject("invalid_message_identity_or_state")
            return
        self.message_id = message.get("id")
        reason = message.get("stop_reason")
        if not isinstance(reason, str) or reason not in _FINAL_REASONS:
            self._reject("unsupported_stop_reason")
            return
        self._update(message.get("usage"))
        self.done = True

    def observe_event(self, event, data):
        if self.invalid:
            return
        self._event = event
        if not isinstance(data, dict) or data.get("type") != event or self.done:
            self._reject("event_after_stop" if self.done else "invalid_event_shape")
            return
        if event == "ping":
            return
        if event == "message_start":
            msg = data.get("message")
            if self.started or not self._identity(msg):
                if self.started:
                    reason = "duplicate_start"
                elif not isinstance(msg, dict) or msg.get("type") != "message":
                    reason = "invalid_start_message"
                elif msg.get("role") != "assistant":
                    reason = "invalid_start_role"
                elif msg.get("model") != self.model:
                    reason = "start_model_mismatch"
                else:
                    reason = "invalid_start_id"
                self._reject(reason)
                return
            self.message_id = msg.get("id")
            self.started = True
            self._update(msg.get("usage"))
        elif not self.started or event == "error":
            self._reject("upstream_error_event" if event == "error" else "event_before_start")
        elif event == "message_delta":
            delta, usage = data.get("delta"), data.get("usage")
            if not isinstance(delta, dict) or not isinstance(usage, dict):
                self._reject("delta_not_object" if not isinstance(delta, dict) else "usage_not_object")
                return
            reason = delta.get("stop_reason")
            if reason is not None:
                if (not isinstance(reason, str) or reason not in _FINAL_REASONS
                        or self.terminal_delta or "output_tokens" not in usage):
                    if not isinstance(reason, str) or reason not in _FINAL_REASONS:
                        self._reject("unsupported_stop_reason")
                    elif self.terminal_delta:
                        self._reject("duplicate_terminal_delta")
                    else:
                        self._reject("terminal_output_missing", "output_tokens")
                    return
                self.terminal_delta = True
            elif self.terminal_delta:
                self._reject("delta_after_terminal_delta")
                return
            # At this point terminal_delta is True exactly when this delta
            # is the terminal one, so only it may grow input_tokens.
            self._update(usage, allow_input_growth=self.terminal_delta)
        elif event == "message_stop":
            self.done = self.terminal_delta
            if not self.done:
                self._reject("stop_without_terminal_delta")
        elif event not in {"content_block_start", "content_block_delta", "content_block_stop"} or self.terminal_delta:
            self._reject("unknown_event" if event not in _EVENTS else "content_after_terminal_delta")

    def result(self):
        if self.invalid or not self.done or any(f not in self.counts for f in _FIELDS[:2]):
            return None
        return MessagesUsage(*(self.counts.get(f) for f in _FIELDS))
