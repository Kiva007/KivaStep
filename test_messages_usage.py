import unittest
from messages_usage import MessagesObservation


def message(**usage):
    return {"type":"message", "id":"msg_test", "role":"assistant", "model":"step-5",
            "stop_reason":"end_turn", "usage":usage}


class MessagesTests(unittest.TestCase):
    def put(self, obs, event, **fields):
        obs.observe_event(event, {"type": event, **fields})

    def start(self, obs, **usage):
        self.put(obs, "message_start", message=message(**usage))

    def delta(self, obs, count, reason=None, **usage):
        self.put(obs, "message_delta", delta={"stop_reason": reason},
                 usage={"output_tokens": count, **usage})

    def test_complete_cache(self):
        obs = MessagesObservation("step-5")
        obs.observe_message(message(input_tokens=20, output_tokens=12,
                                    cache_read_input_tokens=100, cache_creation_input_tokens=0))
        self.assertEqual(obs.result().for_chat_price_table(),
                         {"input":120, "output":12, "cached_input":100})

    def test_missing_cache_and_positive_writes_never_invent_prices(self):
        for cache in ({}, {"cache_read_input_tokens": 0},
                      {"cache_read_input_tokens": 0, "cache_creation_input_tokens": 9}):
            obs = MessagesObservation("step-5")
            obs.observe_message(message(input_tokens=20, output_tokens=12, **cache))
            self.assertIsNone(obs.result().for_chat_price_table())

    def test_stream_counts_cumulative_and_no_done_no_settlement(self):
        obs = MessagesObservation("step-5")
        self.start(obs, input_tokens=20, output_tokens=0,
                   cache_read_input_tokens=5, cache_creation_input_tokens=0)
        self.put(obs, "ping")
        self.put(obs, "content_block_delta", delta={"type":"input_json_delta"})
        self.delta(obs, 5)
        self.delta(obs, 12, "tool_use")
        self.assertIsNone(obs.result())
        self.put(obs, "message_stop")
        self.assertEqual(obs.result().for_chat_price_table(),
                         {"input":25, "output":12, "cached_input":5})

    def test_invalid_terminal_or_usage(self):
        for end in ({}, {"output_tokens": 1, "input_tokens": 1},
                    {"output_tokens": 1}, {"output_tokens": True}):
            obs = MessagesObservation("step-5")
            self.start(obs, input_tokens=20, output_tokens=2)
            self.put(obs, "message_delta", delta={"stop_reason":"end_turn"}, usage=end)
            self.put(obs, "message_stop")
            self.assertIsNone(obs.result())

    def test_stop_without_final_delta_or_error(self):
        for event in ("message_stop", "error"):
            obs = MessagesObservation("step-5")
            self.start(obs, input_tokens=20, output_tokens=0)
            self.put(obs, event)
            self.assertIsNone(obs.result())

    def test_non_stream_wrong_model_or_no_final_reason(self):
        for overrides in ({"model":"step-3.7-flash"}, {"stop_reason":None}):
            obs = MessagesObservation("step-5")
            obs.observe_message(dict(message(input_tokens=20, output_tokens=12), **overrides))
            self.assertIsNone(obs.result())
