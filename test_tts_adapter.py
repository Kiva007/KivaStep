import io
import json
import unittest
from email.message import Message
from unittest.mock import Mock
from tts_adapter import MAX_AUDIO, MODEL, ROUTE, TTSError, NoRedirect, prepare, read_mp3, synthesize

BASE = dict(model=MODEL,input="今天天气好",voice="livelybreezy-female")
MP3 = b"ID3test-mp3"

class Response(io.BytesIO):
    def __init__(self, body=MP3, mime="audio/mpeg", length=None, status=200):
        super().__init__(body)
        self.status = status
        self.headers = Message()
        self.headers["Content-Type"] = mime
        if length is not None:
            self.headers["Content-Length"] = str(length)

class Cases(unittest.TestCase):
    def test_known_sample(self):
        p = prepare(BASE)
        self.assertEqual((p.chars, p.credits), (5, 2900))
        self.assertEqual(json.loads(p.wire), dict(BASE, language="zh", response_format="mp3"))
        self.assertNotIn(BASE["input"], repr(p))
    def test_char_bounds(self):
        self.assertEqual(prepare(dict(BASE, input="中"*1000)).credits, 580000)
        for text in ("", " ", "中"*1001, "中A", "中🙂", "中。", 1):
            with self.subTest(text_type=type(text)), self.assertRaises(TTSError):
                prepare(dict(BASE, input=text))
    def test_reject_other_modes(self):
        for extra in (dict(model="stepaudio-3-tts"),dict(voice=""),dict(stream_format="sse"),
                      dict(return_url=True),dict(response_format="wav"),dict(language="en")):
            with self.subTest(extra=extra), self.assertRaises(TTSError):
                prepare(dict(BASE, **extra))
    def test_binary_passthrough(self):
        self.assertEqual(read_mp3(Response(length=len(MP3))).data, MP3)
        self.assertEqual(read_mp3(Response(mime="audio/mp3")).data, MP3)
    def test_bad_audio(self):
        for r in (Response(mime="application/json"),Response(body=b""),
                  Response(length=100),Response(length=MAX_AUDIO+1),
                  Response(body=b"not mp3"),Response(status=206)):
            with self.assertRaises(TTSError):
                read_mp3(r)
    def test_request(self):
        op = Mock()
        op.open.return_value = Response()
        self.assertEqual(synthesize(prepare(BASE), "a"*32, opener=op).data, MP3)
        op.open.assert_called_once()
        req = op.open.call_args.args[0]
        self.assertEqual(req.full_url, ROUTE)
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.get_header("Accept"), "audio/mpeg")
        self.assertIsNone(NoRedirect().redirect_request(None,None,307,None,None,None))
    def test_bad_key_no_network(self):
        op = Mock()
        with self.assertRaises(TTSError):
            synthesize(prepare(BASE), "oops", opener=op)
        op.open.assert_not_called()
    def test_timeout_no_retry(self):
        op = Mock()
        op.open.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            synthesize(prepare(BASE), "x"*32, opener=op)
        op.open.assert_called_once()

if __name__ == "__main__":
    unittest.main()
