import base64
import io
import json
import shutil
import ssl
import subprocess
import tempfile
import threading
import unittest
from email.message import Message
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler, ProxyHandler, build_opener

import asr_adapter as a

KEY = "a" * 32
DELTA = b'data: {"type":"transcript.text.delta","delta":"hello"}\n\n'
DONE = b'data: {"type":"transcript.text.done","text":"hello"}\n\n'


def body(samples):
    return {"audio": {"data": base64.b64encode(bytes(samples * 2)).decode(),
                      "input": {"format": dict(a.PCM),
                                "transcription": {"model": a.MODEL}}}}


def response(data, content_type="text/event-stream"):
    f = io.BytesIO(data)
    f.headers = Message()
    f.headers["Content-Type"] = content_type
    f.status = 200
    return f


class ASR(unittest.TestCase):
    def test_rounding_boundary(self):
        for samples, seconds, credits in [(1, 1, 125), (111999, 7, 875),
                                          (112000, 7, 875), (112001, 8, 1000)]:
            with self.subTest(samples=samples):
                p = a.prepare(body(samples))
                self.assertEqual((p.samples, p.seconds_billed, p.credits), (samples, seconds, credits))
                self.assertEqual(len(base64.b64decode(json.loads(p.wire)["audio"]["data"])), 2 * samples)
                self.assertNotIn("wire", repr(p))

    def test_size_empty_and_odd(self):
        self.assertEqual(a.prepare(body(a.RATE * a.MAX_SECONDS)).credits, 7500)
        for b in ("", "AA==", "AAB=", "not&base64", body(a.RATE * a.MAX_SECONDS+1)["audio"]["data"]):
            p = body(1)
            p["audio"]["data"] = b
            with self.subTest(length=len(b)), self.assertRaisesRegex(a.ASRError, "^asr_invalid_audio$"):
                a.prepare(p)

    def test_wrong_format_and_model(self):
        for group, field, value in [("format", "rate", 48000), ("format", "channel", True),
                                     ("format", "type", "mp3"), ("transcription", "model", "other")]:
            p = body(1)
            p["audio"]["input"][group][field] = value
            with self.subTest(field=field), self.assertRaises(a.ASRError):
                a.prepare(p)

    def test_no_unpriced_fields(self):
        p = body(1)
        p["audio"]["duration"] = 0
        with self.assertRaises(a.ASRError):
            a.prepare(p)

    def test_stream_success_and_single_terminal(self):
        result = list(a.events(response(DELTA + DONE + DONE)))
        self.assertEqual([e.kind for e in result], [a.DELTA, a.DONE])
        self.assertEqual([e.wire for e in result], [DELTA, DONE])
        self.assertNotIn("hello", repr(result))

    def test_crlf_multiline_and_named_event(self):
        msg = (b": heartbeat\r\nevent: transcript.text.done\r\n"
               b'data: {"type": "transcript.text.done",\r\ndata: "text": ""}\r\n\r\n')
        e, = a.events(response(msg))
        self.assertEqual(e.kind, a.DONE)
        self.assertTrue(e.wire.startswith(b"event: transcript.text.done\n"))

    def test_missing_or_unterminated_done(self):
        for wire in (b"", DELTA, DELTA + DONE.rstrip(), DELTA + DONE[:-1]):
            with self.subTest(wire=wire), self.assertRaisesRegex(a.ASRError, "^asr_incomplete_stream$"):
                list(a.events(response(wire)))

    def test_error_no_response_details(self):
        with self.assertRaisesRegex(a.ASRError, "^asr_upstream_error$"):
            list(a.events(response(DELTA + b'data: {"type":"error","message":"private"}\n\n')))

    def test_reject_bad_done_and_bounds(self):
        for wire in (b'data: [DONE]\n\n',
                     b'data: {"type":"transcript.text.done","text":1}\n\n',
                     b'data: {"type":"error","type":"transcript.text.done","text":""}\n\n',
                     b'event: error\n' + DONE):
            with self.assertRaisesRegex(a.ASRError, "^asr_invalid_event$"):
                list(a.events(response(wire)))
        with self.assertRaisesRegex(a.ASRError, "^asr_response_too_large$"):
            list(a.events(response(b"x" * (a.MAX_LINE + 1))))
        with patch.object(a, "MAX_STREAM", len(DELTA)), self.assertRaisesRegex(a.ASRError, "^asr_response_too_large$"):
            list(a.events(response(DELTA + DONE)))

    def test_reject_non_sse(self):
        with self.assertRaisesRegex(a.ASRError, "^asr_unexpected_response$"):
            list(a.events(response(DONE, "application/json")))


@unittest.skipUnless(shutil.which("openssl"), "openssl required for TLS test")
class TLS(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cert, key = (Path(temp.name) / f"{name}.pem" for name in ("cert", "key"))
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", str(key), "-out", str(cert), "-days", "2",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                auth = self.headers.get("Authorization")
                accept = self.headers.get("Accept")
                wire = self.rfile.read(int(self.headers["Content-Length"]))
                self.server.calls.append((self.path, auth, accept, wire))
                if self.path == "/redirect":
                    self.send_response(307)
                    self.send_header("Location", "/never")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Content-Length", str(len(DELTA + DONE)))
                self.end_headers()
                self.wfile.write(DELTA + DONE)

        cls.server = HTTPServer(("127.0.0.1", 0), Handler)
        cls.server.calls = []
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(str(cert), str(key))
        cls.server.socket = ctx.wrap_socket(cls.server.socket, server_side=True)
        t = threading.Thread(target=cls.server.serve_forever, daemon=True)
        t.start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(t.join, 3)
        cls.addClassCleanup(cls.server.shutdown)
        cls.trusted = ssl.create_default_context(cafile=str(cert))

    def call(self, path="/step_plan/v1/audio/asr/sse", host="localhost", trusted=True):
        ctx = self.trusted if trusted else ssl.create_default_context()
        opener = build_opener(ProxyHandler({}), a.NoRedirect, HTTPSHandler(context=ctx))
        with patch.object(a, "ROUTE", f"https://{host}:{self.server.server_port}{path}"):
            with a.open_stream(a.prepare(body(112001)), KEY, timeout=2, opener=opener) as stream:
                return list(stream)

    def test_tls_single_dispatch(self):
        n = len(self.server.calls)
        self.assertEqual([i.kind for i in self.call()], [a.DELTA, a.DONE])
        self.assertEqual(self.server.calls[n:], [
            ("/step_plan/v1/audio/asr/sse", "Bearer " + KEY, "text/event-stream",
             a.prepare(body(112001)).wire)])

    def test_tls_blocks_wrong_name_and_untrusted(self):
        n = len(self.server.calls)
        for host, trusted in (("127.0.0.1", True), ("localhost", False)):
            with self.subTest(host=host, trusted=trusted), self.assertRaises(URLError) as err:
                self.call(host=host, trusted=trusted)
            self.assertIsInstance(err.exception.reason, ssl.SSLCertVerificationError)
        self.assertEqual(len(self.server.calls), n)

    def test_tls_never_follows_redirect(self):
        n = len(self.server.calls)
        with self.assertRaises(HTTPError) as caught:
            self.call(path="/redirect")
        self.assertEqual(caught.exception.code, 307)
        caught.exception.close()
        self.assertEqual([c[0] for c in self.server.calls[n:]], ["/redirect"])
