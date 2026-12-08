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

    def _identity(self, msg):
        return (isinstance(msg, dict) and msg.get("type") == "message"
                and msg.get("role") == "assistant" and msg.get("model") == self.model
                and isinstance(msg.get("id"), str) and bool(msg["id"]))

    def _update(self, usage):
        if not isinstance(usage, dict):
            self.invalid = True
            return
        for field in _FIELDS:
            if field not in usage:
                continue
            val = usage[field]
            if type(val) is not int or not 0 <= val <= 2**31 - 1:
                self.invalid = True
                return
            old = self.counts.get(field)
            if old is not None and (val < old or (field != "output_tokens" and old != val)):
                self.invalid = True
                return
            self.counts[field] = val

    def observe_message(self, message):
        if self.started or self.done or self.invalid or not self._identity(message):
            self.invalid = True
            return
        self.message_id = message.get("id")
        reason = message.get("stop_reason")
        if not isinstance(reason, str) or reason not in _FINAL_REASONS:
            self.invalid = True
            return
        self._update(message.get("usage"))
        self.done = True

    def observe_event(self, event, data):
        if self.invalid:
            return
        if not isinstance(data, dict) or data.get("type") != event or self.done:
            self.invalid = True
            return
        if event == "ping":
            return
        if event == "message_start":
            msg = data.get("message")
            if self.started or not self._identity(msg):
                self.invalid = True
                return
            self.message_id = msg.get("id")
            self.started = True
            self._update(msg.get("usage"))
        elif not self.started or event == "error":
            self.invalid = True
        elif event == "message_delta":
            delta, usage = data.get("delta"), data.get("usage")
            if not isinstance(delta, dict) or not isinstance(usage, dict):
                self.invalid = True
                return
            reason = delta.get("stop_reason")
            if reason is not None:
                if (not isinstance(reason, str) or reason not in _FINAL_REASONS
                        or self.terminal_delta or "output_tokens" not in usage):
                    self.invalid = True
                    return
                self.terminal_delta = True
            elif self.terminal_delta:
                self.invalid = True
                return
            self._update(usage)
        elif event == "message_stop":
            self.done = self.terminal_delta
            self.invalid = not self.done
        elif event not in {"content_block_start", "content_block_delta", "content_block_stop"} or self.terminal_delta:
            self.invalid = True

    def result(self):
        if self.invalid or not self.done or any(f not in self.counts for f in _FIELDS[:2]):
            return None
        return MessagesUsage(*(self.counts.get(f) for f in _FIELDS))
