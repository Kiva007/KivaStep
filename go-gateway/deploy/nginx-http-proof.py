"""Synthetic HTTP peers and witnesses for the isolated Nginx rehearsal."""
import base64
import contextlib
import json
import sqlite3

MESSAGES = "/step_plan/v1/messages"
ASR = "/step_plan/v1/audio/asr/sse"
TTS = "/step_plan/v1/audio/speech"
CHAT = "/step_plan/v1/chat/completions"
ADMIN = "fixture-admin-SeparatePassword42"
MESSAGE_CONTENT = [
    ("message_start", {"message": {"type": "message", "role": "assistant", "model": "step-5",
     "id": "msg-fixture-native", "usage": {"input_tokens": 12, "output_tokens": 0,
     "cache_read_input_tokens": 8, "cache_creation_input_tokens": 0}}}),
    ("message_delta", {"delta": {"stop_reason": "end_turn"}, "usage": {"input_tokens": 20, "output_tokens": 2}}),
    ("message_stop", {}),
]


def sse(events):
    return "".join(f"event: {kind}\ndata: " + json.dumps(dict(fields, type=kind)) + "\n\n"
                   for kind, fields in events).encode()


def provider_reply(path, body):
    if path == MESSAGES:
        assert body["model"] == "step-5" and body["stream"] is True
        return "messages", "text/event-stream", sse(MESSAGE_CONTENT)
    if path == ASR:
        assert len(base64.b64decode(body["audio"]["data"], validate=True)) == 224002
        return "asr", "text/event-stream", sse([
            ("transcript.text.delta", {"delta": "fixture"}), ("transcript.text.done", {"text": "fixture"})])
    if path == TTS:
        assert body["model"] == "stepaudio-2.5-tts" and body["input"] == "中"
        return "tts", "audio/mpeg", b"ID3synthetic-audio-only"
    if path == CHAT and body.get("model") == "stepaudio-2.5-chat":
        audio = body["messages"][0]["content"][0]["input_audio"]
        assert audio["format"] == "mp3" and len(base64.b64decode(audio["data"], validate=True)) == 288
        return "audio_chat", "application/json", json.dumps({"id": "fixture-audio-answer", "model": "stepaudio-2.5-chat",
            "choices": [{"message": {"content": "fixture-public-output"}}],
            "usage": {"prompt_tokens": 143, "completion_tokens": 7, "total_tokens": 150, "cached_tokens": 0}}).encode()
    return None


def extra_http(g, headers):
    req, db = g["request"], g["state"]
    def rows():
        with contextlib.closing(sqlite3.connect(db.as_uri()+"?mode=ro", uri=True)) as c:
            return c.execute("SELECT status,consumed,settle_reason FROM requests ORDER BY rowid").fetchall()
    before = rows()
    assert len(before) == 2 and all(r == ("settled", 394, "stream_done_usage") for r in before)
    assert req(19091, "GET", "/dashboard?view=logs")[0] == 401
    admin = {"Authorization": "Basic "+base64.b64encode(("admin:"+ADMIN).encode()).decode()}
    code, body = req(19091, "GET", "/dashboard?view=logs", headers=admin)
    assert code == 200 and "使用日志".encode() in body, code
    assert req(19091, "GET", "/step_plan/v1/usage", headers=headers)[0] == 200
    assert req(19091, "GET", "/step_plan/v1/models", headers=headers)[0] == 200
    assert req(19091, "POST", "/step_plan/v1/responses", b"{}", headers)[0] == 404
    asr = {"audio": {"data": base64.b64encode(bytes(224002)).decode(), "input": {
        "format": {"type": "pcm", "codec": "pcm_s16le", "rate": 16000, "bits": 16, "channel": 1},
        "transcription": {"model": "stepaudio-2.5-asr"}}}}
    audio = base64.b64encode(b"\xff\xf3\x88\x00"+bytes(284)).decode()
    talk = {"model": "stepaudio-2.5-chat", "max_completion_tokens": 32, "messages": [
        {"role": "user", "content": [{"type": "input_audio", "input_audio": {"format": "mp3", "data": audio}}]}]}
    checks = [
        ("messages", MESSAGES, {"model": "step-5", "stream": True, "max_tokens": 5,
            "messages": [{"role": "user", "content": "fixture only"}]},
         b"event: message_stop", 186, "message_stop_usage"),
        ("asr", ASR, asr, b"event: transcript.text.done", 1000, "asr_complete"),
        ("tts", TTS, {"model": "stepaudio-2.5-tts", "input": "中", "voice": "voice-fixture"},
         b"ID3synthetic-audio-only", 580, "tts_complete"),
        ("audio_chat", CHAT, talk, b"fixture-public-output", 2083, "complete_usage"),
    ]
    receipts = {}
    for name, path, payload, terminal, credits, why in checks:
        raw = json.dumps(payload).encode()
        old_rows = rows()
        old_calls = len(g["extra_posts"])
        # The admission control is independent of audio size. Use a minimal
        # body here so the early response is not masked by TCP close during
        # post-buffer forwarding of a large unauthorized upload.
        denied, denial = req(19091, "POST", path, b"{}", {"Content-Type": "application/json"})
        assert denied == 401, (name, denied, denial[:200])
        assert rows() == old_rows and len(g["extra_posts"]) == old_calls, name
        code, body = req(19091, "POST", path, raw, headers)
        assert code == 200 and body.count(terminal) == 1, (name, code, body[:200])
        assert g["extra_posts"][old_calls:] == [name], (name, g["extra_posts"])
        assert rows() == old_rows + [("settled", credits, why)], (name, rows())
        receipts[name] = credits
    assert (db.stat().st_dev, db.stat().st_ino) == g["db_identity"]
    return receipts
