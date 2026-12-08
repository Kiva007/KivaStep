import shutil
import ssl
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler, build_opener
from tts_adapter import NoRedirect, prepare, synthesize
from test_tts_adapter import BASE, MP3

@unittest.skipUnless(shutil.which("openssl"), "openssl required for TLS gate")
class TLSTransport(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cert, key = (Path(cls.temp.name) / n for n in ("cert.pem", "key.pem"))
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", str(key), "-out", str(cert), "-days", "2",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def do_POST(self):
                self.server.paths.append(self.path)
                self.rfile.read(int(self.headers["Content-Length"]))
                if self.path == "/redirect":
                    self.send_response(307)
                    self.send_header("Location", "/should-not-hit")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "audio/mpeg")
                self.send_header("Content-Length", str(len(MP3)))
                self.end_headers()
                self.wfile.write(MP3)
        cls.server = HTTPServer(("127.0.0.1", 0), Handler)
        cls.server.paths = []
        listener = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        listener.load_cert_chain(str(cert), str(key))
        cls.server.socket = listener.wrap_socket(cls.server.socket, server_side=True)
        t = threading.Thread(target=cls.server.serve_forever, daemon=True)
        t.start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(t.join, 3)
        cls.addClassCleanup(cls.server.shutdown)
        cls.trusted = ssl.create_default_context(cafile=str(cert))

    def execute(self, path="/step_plan/v1/audio/speech", host="localhost", trust=True):
        ctx = self.trusted if trust else ssl.create_default_context()
        opener = build_opener(NoRedirect, HTTPSHandler(context=ctx))
        with patch("tts_adapter.ROUTE", f"https://{host}:{self.server.server_port}{path}"):
            return synthesize(prepare(BASE), "a"*32, timeout=2, opener=opener)

    def test_valid_tls_posts_once(self):
        n = len(self.server.paths)
        self.assertEqual(self.execute().data, MP3)
        self.assertEqual(self.server.paths[n:], ["/step_plan/v1/audio/speech"])

    def test_reject_untrusted_and_wrong_name(self):
        n = len(self.server.paths)
        for host, trust in [("localhost",False),("127.0.0.1",True)]:
            with self.assertRaises(URLError) as err:
                self.execute(host=host, trust=trust)
            self.assertIsInstance(err.exception.reason, ssl.SSLCertVerificationError)
        self.assertEqual(self.server.paths[n:], [])

    def test_redirect_no_second_request(self):
        n = len(self.server.paths)
        with self.assertRaises(HTTPError) as ex:
            self.execute(path="/redirect")
        self.assertEqual(ex.exception.code, 307)
        ex.exception.close()
        self.assertEqual(self.server.paths[n:], ["/redirect"])
