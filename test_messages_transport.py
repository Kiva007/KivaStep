import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import stepfun_adapter as adapter
from messages_usage import MessagesObservation


def sse(event, **kwargs):
    return (b"event: " + event.encode() + b"\r\ndata: "
            + json.dumps({"type": event, **kwargs}).encode() + b"\r\n\r\n")


USAGE = dict(input_tokens=20, output_tokens=12,
             cache_read_input_tokens=8, cache_creation_input_tokens=0)
MESSAGE = dict(id="msg_1", type="message", role="assistant", model="step-5",
               stop_reason="end_turn", content=[], usage=USAGE)
REQUEST = {"model":"step-5","max_tokens":32,"messages":[{"role":"user","content":"ping"}],
           "tools":[{"name":"todo","description":"save test","input_schema":{"type":"object"}}]}


class MessagesTransport(unittest.TestCase):
    def setUp(self):
        self.stream_fixture = b""
        self.redirect = False
        self.arrivals = []
        parent = self

        class Mock(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_POST(self):
                value = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                parent.arrivals.append((self.path, self.headers["Authorization"], value))
                if parent.redirect:
                    self.send_response(302)
                    self.send_header("Location", "/must-not-follow")
                    self.end_headers()
                    return
                stream = value.get("stream", False)
                body = parent.stream_fixture if stream else json.dumps(MESSAGE).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            def do_GET(self):
                parent.arrivals.append(("unexpected-redirect", self.path))
                self.send_response(404)
                self.end_headers()

        server = ThreadingHTTPServer(("127.0.0.1",0), Mock)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": .01}, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        self.enterContext(patch.object(adapter,"ROOT",
                          f"http://127.0.0.1:{server.server_port}/step_plan/v1/"))
        self.api = adapter.StepPlan("local-fixture-only-not-a-real-key")
        self.obs = MessagesObservation("step-5")

    def test_native_messages_wire_and_usage(self):
        with self.api.messages(REQUEST, self.obs) as value:
            self.assertEqual(value, MESSAGE)
            self.assertEqual(self.obs.result().for_chat_price_table(),
                             {"input":28, "output":12, "cached_input":8})
        self.assertEqual(self.arrivals,
                         [("/step_plan/v1/messages","Bearer local-fixture-only-not-a-real-key", REQUEST)])

    def test_stream_keeps_frames_and_observes_stop_before_delivery(self):
        req = dict(REQUEST, stream=True)
        start = sse("message_start",message=dict(MESSAGE, stop_reason=None,
                                                usage=dict(USAGE, output_tokens=1)))
        tool = sse("content_block_delta",index=0,delta={"type":"input_json_delta","partial_json":"{}"})
        delta = sse("message_delta",delta={"stop_reason":"tool_use"},usage={"output_tokens":12})
        end = sse("message_stop")
        self.stream_fixture = b": heartbeat\r\n\r\n" + start + tool + delta + end
        with self.api.messages(req, self.obs) as frames:
            emitted = []
            for kind, raw in frames:
                if kind == "message_stop":
                    self.assertEqual(self.obs.result().output,12)
                else:
                    self.assertIsNone(self.obs.result())
                emitted.append(raw)
        self.assertEqual(b"".join(emitted),self.stream_fixture)
        self.assertEqual(self.arrivals[0][2],req)

    def test_truncated_terminal_is_not_synthesized(self):
        self.stream_fixture = (sse("message_start",message=MESSAGE)
                               + sse("message_delta",delta={"stop_reason":"end_turn"},
                                     usage={"output_tokens":12})
                               + sse("message_stop")[:-2])
        with self.api.messages(dict(REQUEST,stream=True),self.obs) as frames:
            self.assertNotIn("message_stop",[kind for kind,_ in frames])
        self.assertIsNone(self.obs.result())

    def test_redirect_not_followed(self):
        self.redirect = True
        with self.assertRaises(HTTPError) as caught:
            with self.api.messages(REQUEST,self.obs):
                self.fail("redirect must not produce a response")
        self.assertEqual(caught.exception.code,302)
        self.assertEqual(len(self.arrivals),1)
        self.assertIsNone(self.obs.result())
