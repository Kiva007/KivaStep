"""Step Plan TTS binary MP3 transport. No redirects, retries or billing side effects."""
import json
import re
from dataclasses import dataclass, field
from http.client import IncompleteRead
from urllib.request import HTTPRedirectHandler, Request, build_opener

from stepfun_worker import open_worker

MODEL = "stepaudio-2.5-tts"
ROUTE = "https://api.stepfun.com/step_plan/v1/audio/speech"
CREDITS_PER_CHAR = 580
MAX_AUDIO = 8 * 1024 * 1024
MAX_CHARS = 1000
FIELDS = frozenset(("model", "input", "voice", "language", "response_format"))


class TTSError(ValueError):
    """An allowlisted diagnostic code, never request/response content."""


@dataclass(frozen=True)
class Speech:
    chars: int
    credits: int
    wire: bytes = field(repr=False)


@dataclass(frozen=True)
class Audio:
    data: bytes = field(repr=False)
    content_type: str = "audio/mpeg"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def prepare(payload):
    """First release: synchronous MP3, no URL output or prompt modifiers."""
    if not isinstance(payload, dict) or payload.get("model") != MODEL:
        raise TTSError("tts_model_unsupported")
    if payload.keys() - FIELDS or payload.get("response_format", "mp3") != "mp3":
        raise TTSError("tts_mode_unsupported")
    body = payload["input"] if "input" in payload else None
    if not isinstance(body, str) or not body.strip() or not 1 <= len(body) <= MAX_CHARS:
        raise TTSError("tts_invalid_input")
    # Exact upstream evidence is for plain Han. The first live rollout may
    # relax this only after metering has been reconciled for other character classes.
    if not all("\u4e00" <= c <= "\u9fff" for c in body):
        raise TTSError("tts_char_class_unverified")
    voice = payload.get("voice")
    if not isinstance(voice, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", voice):
        raise TTSError("tts_invalid_voice")
    if "language" in payload and payload["language"] != "zh":
        raise TTSError("tts_language_unverified")
    wire = dict(payload, response_format="mp3", language="zh")
    return Speech(len(body), len(body) * CREDITS_PER_CHAR,
                  json.dumps(wire, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def read_mp3(response):
    if response.status != 200 or response.headers.get_content_type() not in ("audio/mpeg", "audio/mp3"):
        raise TTSError("tts_unexpected_response")
    length = response.headers.get("Content-Length")
    if length is not None and (not re.fullmatch(r"[0-9]{1,12}", length)
                               or not 1 <= int(length) <= MAX_AUDIO):
        raise TTSError("tts_invalid_length")
    try:
        audio = response.read(MAX_AUDIO + 1)
    except IncompleteRead:
        raise TTSError("tts_incomplete_audio") from None
    if not audio or len(audio) > MAX_AUDIO or (length is not None and len(audio) != int(length)):
        raise TTSError("tts_incomplete_audio")
    if len(audio) < 4 or not (audio.startswith(b"ID3") or (audio[0] == 255 and audio[1] & 224 == 224)):
        raise TTSError("tts_invalid_audio")
    return Audio(audio)


def synthesize(prepared, official_key, *, timeout=15, opener=None, go_worker_tts_candidate=None):
    """Return binary audio after full read. Caller owns reservation/settlement."""
    if not isinstance(official_key, str) or not re.fullmatch(r"[A-Za-z0-9_.+=/-]{20,512}", official_key):
        raise TTSError("upstream_key_invalid")
    if go_worker_tts_candidate is not None:
        with open_worker(go_worker_tts_candidate, MODEL, prepared.wire, timeout,
                         credential=official_key, operation="tts") as (_, response):
            return read_mp3(response)
    req = Request(ROUTE, data=prepared.wire, method="POST",
                  headers={"Authorization": "Bearer " + official_key,
                           "Content-Type": "application/json", "Accept": "audio/mpeg"})
    if opener is None:
        opener = build_opener(NoRedirect)
    with opener.open(req, timeout=timeout) as response:
        return read_mp3(response)
