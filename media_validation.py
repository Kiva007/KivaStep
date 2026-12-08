"""Local-only media checks for pre-admission; never fetch any media."""
import base64
import binascii
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

MAX_IMAGES = 60
MAX_VIDEOS = 1
MAX_INLINE_BYTES = 16 * 1024 * 1024
MEDIA_MODELS = frozenset({"step-5", "step-5-preview", "step-3.7-flash"})
IMAGE_TYPES = {"image/jpeg", "image/png", "image/gif", "image/webp"}
VIDEO_TYPES = {"video/mp4", "video/quicktime", "video/x-matroska"}
_FILE = re.compile(r"stepfile://([A-Za-z0-9_-]{1,256})\Z", re.ASCII)
_DATA = re.compile(r"data:([A-Za-z0-9/+.-]+);base64,", re.ASCII | re.IGNORECASE)
_CONTROL = re.compile(r"[\x00-\x20\x7f\\]")


class MediaError(ValueError):
    """Fixed safe error code; no URLs, media, or request data in str()."""


@dataclass(frozen=True)
class MediaSummary:
    images: int
    videos: int
    inline_bytes: int
    external_urls: int
    stepfiles: int


def _blocks(payload, messages_api):
    messages = payload.get("messages")
    if not isinstance(messages, list):
        return
    for msg in messages:
        if not isinstance(msg, dict) or not isinstance(msg.get("content"), list):
            continue
        for block in msg["content"]:
            if not isinstance(block, dict):
                continue
            yield block
            if messages_api and block.get("type") == "tool_result" and isinstance(block.get("content"), list):
                yield from (x for x in block["content"] if isinstance(x, dict))


def _gif_subblocks(data, pos):
    while pos < len(data):
        size = data[pos]
        pos += 1
        if not size:
            return pos
        pos += size
    raise MediaError("media_inline_format_mismatch")


def _static_gif(data):
    if len(data) < 14 or data[:6] not in (b"GIF87a", b"GIF89a"):
        raise MediaError("media_inline_format_mismatch")
    pos = 13
    if data[10] & 128:
        pos += 3 * (2 << (data[10] & 7))
    frames = 0
    while pos < len(data):
        tag = data[pos]
        pos += 1
        if tag == 0x3B and frames == 1 and pos == len(data):
            return
        if tag == 0x21 and pos < len(data):
            pos = _gif_subblocks(data, pos + 1)
        elif tag == 0x2C and pos + 9 < len(data):
            frames += 1
            if frames > 1:
                raise MediaError("media_animated_gif")
            packed = data[pos + 8]
            pos += 9
            if packed & 128:
                pos += 3 * (2 << (packed & 7))
            pos = _gif_subblocks(data, pos + 1)
        else:
            break
    raise MediaError("media_inline_format_mismatch")


def _inline(data, mime, kind, remaining):
    if not isinstance(mime, str) or mime not in (IMAGE_TYPES if kind == "image" else VIDEO_TYPES):
        raise MediaError("media_format_unsupported")
    if not isinstance(data, str) or not data:
        raise MediaError("media_invalid_base64")
    if len(data) > ((remaining + 2) // 3) * 4:
        raise MediaError("media_inline_too_large")
    try:
        raw = base64.b64decode(data, validate=True)
    except (ValueError, binascii.Error):
        raise MediaError("media_invalid_base64") from None
    if not raw:
        raise MediaError("media_invalid_base64")
    if len(raw) > remaining:
        raise MediaError("media_inline_too_large")
    if mime == "image/gif":
        _static_gif(raw)
    elif mime == "image/png" and not raw.startswith(b"\x89PNG\r\n\x1a\n"):
        raise MediaError("media_inline_format_mismatch")
    elif mime == "image/jpeg" and not raw.startswith(b"\xff\xd8\xff"):
        raise MediaError("media_inline_format_mismatch")
    elif mime == "image/webp" and not (raw.startswith(b"RIFF") and raw[8:12] == b"WEBP"):
        raise MediaError("media_inline_format_mismatch")
    # Video declaration only: container/codec/duration decoding belongs to upstream.
    return len(raw)


def _ref(url, kind, remaining, owned_stepfiles, *, allow_data):
    if not isinstance(url, str) or not url:
        raise MediaError("media_invalid_reference")
    if url[:5].lower() == "data:":
        match = _DATA.match(url)
        if not allow_data or not match:
            raise MediaError("media_invalid_reference")
        return (_inline(url[match.end():], match[1].lower(), kind, remaining), 0, 0)
    if url[:9].lower() == "stepfile:":
        match = _FILE.fullmatch(url)
        if not match:
            raise MediaError("media_invalid_reference")
        # The gateway, never the request, constructs this allowlist from member ownership
        # records. With no member file registry the default is to reject the reference.
        if owned_stepfiles is None or owned_stepfiles.get(match[1]) != kind:
            raise MediaError("media_file_not_available")
        return (0, 0, 1)
    if len(url) > 16384 or _CONTROL.search(url):
        raise MediaError("media_invalid_reference")
    try:
        parsed = urlsplit(url)
        port = parsed.port
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or port == 0
                or parsed.username is not None or parsed.password is not None):
            raise ValueError()
    except ValueError:
        raise MediaError("media_invalid_reference") from None
    return (0, 1, 0)


def validate_media(payload, *, protocol="chat", owned_stepfiles=None):
    """Return counts without mutating payload. Caller still validates request schema."""
    if not isinstance(payload, dict) or protocol not in ("chat", "messages"):
        raise MediaError("media_invalid_request")
    messages = protocol == "messages"
    image_type, video_type = ("image", "video") if messages else ("image_url", "video_url")
    images = videos = size = external = stepfiles = 0
    media = []
    for block in _blocks(payload, messages):
        typ = block.get("type")
        if typ not in (image_type, video_type):
            continue
        model = payload.get("model")
        if not isinstance(model, str) or model not in MEDIA_MODELS:
            raise MediaError("media_model_unsupported")
        if typ == image_type:
            images += 1
            if images > MAX_IMAGES:
                raise MediaError("media_too_many_images")
            media.append((block, "image"))
        else:
            if messages:
                raise MediaError("media_protocol_unsupported")
            videos += 1
            if videos > MAX_VIDEOS:
                raise MediaError("media_too_many_videos")
            media.append((block, "video"))

    for block, kind in media:
        remaining = MAX_INLINE_BYTES - size
        if messages:
            source = block.get("source")
            if not isinstance(source, dict):
                raise MediaError("media_invalid_reference")
            if source.get("type") == "base64":
                size += _inline(source.get("data"), source.get("media_type"), kind, remaining)
                continue
            if source.get("type") != "url":
                raise MediaError("media_invalid_reference")
            url = source.get("url")
        else:
            ref = block.get(kind + "_url")
            if not isinstance(ref, dict):
                raise MediaError("media_invalid_reference")
            url = ref.get("url")
        b, u, s = _ref(url, kind, remaining, owned_stepfiles, allow_data=not messages)
        size, external, stepfiles = size + b, external + u, stepfiles + s
    return MediaSummary(images, videos, size, external, stepfiles)
