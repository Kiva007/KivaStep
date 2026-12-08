"""Bounded first-phase Step Plan ASR, with duration measured from actual PCM."""
import base64
import binascii
import json
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from urllib.request import HTTPRedirectHandler, Request, build_opener

from stepfun_worker import open_worker

MODEL = "stepaudio-2.5-asr"
ROUTE = "https://api.stepfun.com/step_plan/v1/audio/asr/sse"
RATE, MAX_SECONDS, CREDITS_PER_SECOND = 16000, 60, 125
MAX_PCM = RATE * 2 * MAX_SECONDS
MAX_BASE64 = ((MAX_PCM + 2) // 3) * 4
MAX_BODY = MAX_BASE64 + 4096
MAX_LINE, MAX_STREAM = 128 * 1024, 2 * 1024 * 1024
PCM = {"type": "pcm", "codec": "pcm_s16le", "rate": RATE, "bits": 16, "channel": 1}
DELTA, DONE = "transcript.text.delta", "transcript.text.done"


class ASRError(ValueError):
    """Safe diagnostic code; never contains audio, transcript or credentials."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


@dataclass(frozen=True)
class AudioRequest:
    samples: int
    seconds_billed: int
    credits: int
    wire: bytes = field(repr=False)


@dataclass(frozen=True)
class Event:
    kind: str
    wire: bytes = field(repr=False)


def _object(obj, required, optional=()):
    return isinstance(obj, dict) and set(required) <= obj.keys() <= set(required) | set(optional)


def prepare(payload):
    """Only canonical 16-kHz mono PCM16 LE; no URL input or unpriced formats."""
    if not _object(payload, ("audio",)):
        raise ASRError("asr_invalid_request")
    audio = payload["audio"]
    if not _object(audio, ("data", "input")) or not _object(audio["input"], ("format", "transcription")):
        raise ASRError("asr_invalid_request")
    fmt = audio["input"]["format"]
    if (not _object(fmt, PCM) or fmt != PCM
            or any(type(fmt[k]) is not int for k in ("rate", "bits", "channel"))):
        raise ASRError("asr_format_unsupported")
    tr = audio["input"]["transcription"]
    if not _object(tr, ("model",), ("language",)) or tr["model"] != MODEL:
        raise ASRError("asr_model_unsupported")
    lang = tr.get("language", "zh")
    if lang not in ("zh", "en"):
        raise ASRError("asr_language_unsupported")
    encoded = audio["data"]
    if not isinstance(encoded, str) or not 1 <= len(encoded) <= MAX_BASE64:
        raise ASRError("asr_invalid_audio")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error):
        raise ASRError("asr_invalid_audio") from None
    if not 2 <= len(raw) <= MAX_PCM or len(raw) % 2:
        raise ASRError("asr_invalid_audio")
    canonical = base64.b64encode(raw).decode("ascii")
    if encoded != canonical:
        raise ASRError("asr_invalid_audio")
    samples = len(raw) // 2
    seconds = (samples + RATE - 1) // RATE
    wire = {"audio": {"data": canonical, "input": {
        "format": PCM, "transcription": {"model": MODEL, "language": lang}}}}
    return AudioRequest(samples, seconds, seconds * CREDITS_PER_SECOND,
                        json.dumps(wire, separators=(",", ":")).encode("ascii"))


def _unique_pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate JSON key")
        out[key] = value
    return out


def events(response):
    """Yield complete native SSE events; a clean EOF alone is not success."""
    if response.status != 200 or response.headers.get_content_type() != "text/event-stream":
        raise ASRError("asr_unexpected_response")
    data, total = [], 0
    event_type = None
    while True:
        line = response.readline(MAX_LINE + 1)
        total += len(line)
        if len(line) > MAX_LINE or total > MAX_STREAM:
            raise ASRError("asr_response_too_large")
        if not line or not line.endswith(b"\n"):
            raise ASRError("asr_incomplete_stream")
        line = line.removesuffix(b"\n").removesuffix(b"\r")
        if not line:
            if not data:
                event_type = None
                continue
            try:
                obj = json.loads(b"\n".join(data).decode("utf-8"), object_pairs_hook=_unique_pairs)
            except (UnicodeError, ValueError, RecursionError):
                raise ASRError("asr_invalid_event") from None
            if not isinstance(obj, dict):
                raise ASRError("asr_invalid_event")
            kind = obj.get("type")
            if event_type not in (None, b"message", kind.encode("ascii") if kind in (DELTA, DONE, "error") else None):
                raise ASRError("asr_invalid_event")
            if kind == "error":
                raise ASRError("asr_upstream_error")
            key = "delta" if kind == DELTA else "text"
            if kind not in (DELTA, DONE) or not isinstance(obj.get(key), str):
                raise ASRError("asr_invalid_event")
            prefix = b"event: " + event_type + b"\n" if event_type else b""
            yield Event(kind, prefix + b"".join(b"data: " + d + b"\n" for d in data) + b"\n")
            if kind == DONE:
                return
            data, event_type = [], None
        elif line.startswith(b"data:"):
            data.append(line[5:].removeprefix(b" "))
        elif line.startswith(b"event:"):
            event_type = line[6:].removeprefix(b" ")


@contextmanager
def open_stream(prepared, official_key, *, timeout=15, opener=None, go_worker_asr_candidate=None):
    """One outbound HTTPS POST; the caller owns reservation and settlement."""
    if not isinstance(official_key, str) or not re.fullmatch(r"[A-Za-z0-9_.+=/-]{20,512}", official_key):
        raise ASRError("upstream_key_invalid")
    if go_worker_asr_candidate is not None:
        with open_worker(go_worker_asr_candidate, MODEL, prepared.wire, timeout,
                         credential=official_key, operation="asr") as (_, response):
            yield events(response)
        return
    request = Request(ROUTE, data=prepared.wire, method="POST",
                      headers={"Authorization": "Bearer " + official_key,
                               "Content-Type": "application/json",
                               "Accept": "text/event-stream"})
    if opener is None:
        opener = build_opener(NoRedirect)
    with opener.open(request, timeout=timeout) as response:
        yield events(response)
