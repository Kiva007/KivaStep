"""StepAudio 2.5 chat (audio-in, text-out) admission helpers — v1, isolated.

Dot 2026-12-06 21:15: wire stepaudio-2.5-chat through the existing
chat/completions route, isolated gateway first, text output only.
Audio input tokens cannot be computed from Base64 bytes, so the
reservation uses a duration-based upper bound (see below). Pricing
13 / 3 / 32 Credits per token, no peak multiplier (Dot 14:39: the
2x peak window is Step 5 / Preview only). The official max output
is unverified: the client must pass max_tokens explicitly; any
pre-set cap is a site trial limit, never presented as official.
"""

import base64
import binascii
import math

MODEL = "stepaudio-2.5-chat"

# Conservative audio-token upper bound, derived from the 2026-12-05
# direct probe: a 7.008 s MP3 cost 143 prompt tokens in total
# (system prompt + text question + audio). Attributing ALL 143
# tokens to the audio gives a worst-case rate of 143 / 7.008 =
# 20.4 tokens/s. 50 tokens/s is a 2.5x margin over that worst case.
# The reservation is admission control only: settlement always uses
# the trusted upstream usage, so an over-estimate costs nothing but
# a larger hold (capped at MAX_HOLD_CREDITS by the caller).
AUDIO_TOKENS_PER_SECOND = 50
# Duration cap (Dot: set a conservative duration cap; 60 s matches
# the ASR one-shot limit already live on this gateway).
MAX_AUDIO_DURATION_S = 60.0
# Base64 byte cap, total across parts: 4,000,000 chars ~ 3,000,000
# raw bytes, which covers 60 s at up to ~400 kbps. The duration cap
# binds first for normal bitrates; this is a backstop against
# absurd payloads. Well inside the chat route's 16 MB body limit.
MAX_AUDIO_B64_BYTES = 4_000_000


class AudioChatError(Exception):
    """400-class rejection with the gateway error code in .code."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


# --- MP3 duration (frame-header walk, Layer III only) ---

_MPEG1_L3_BR = (None, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, None)
_MPEG2_L3_BR = (None, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, None)
_SAMPLE_RATES = {3: (44100, 48000, 32000), 2: (22050, 24000, 16000), 0: (11025, 12000, 8000)}


def _frame_at(data, pos):
    """Parse one MPEG Layer III frame header at pos. Returns
    (frame_length, samples_per_frame, sample_rate) or None."""
    if pos + 4 > len(data) or data[pos] != 0xFF or (data[pos + 1] & 0xE0) != 0xE0:
        return None
    version = (data[pos + 1] >> 3) & 0x3
    layer = (data[pos + 1] >> 1) & 0x3
    if version == 1 or layer != 1:  # reserved version, or not Layer III
        return None
    br_index = (data[pos + 2] >> 4) & 0xF
    sr_index = (data[pos + 2] >> 2) & 0x3
    padding = (data[pos + 2] >> 1) & 0x1
    if br_index in (0, 15) or sr_index == 3:
        return None  # free-format or bad/reserved
    table = _MPEG1_L3_BR if version == 3 else _MPEG2_L3_BR
    bitrate = table[br_index] * 1000
    sample_rate = _SAMPLE_RATES[version][sr_index]
    # Frame length = (samples_per_frame / 8) * bitrate / sample_rate:
    # 1152 samples (MPEG1) -> 144, 576 samples (MPEG2/2.5) -> 72.
    # Using 144 for MPEG2 would double the length, halve the frame
    # count, and halve the measured duration.
    coeff = 144 if version == 3 else 72
    length = coeff * bitrate // sample_rate + padding
    samples = 1152 if version == 3 else 576
    if length <= 0 or pos + length > len(data):
        return None
    return length, samples, sample_rate


def mp3_duration_seconds(data):
    """Duration of an MP3 blob in seconds, or None if no valid
    Layer III frame can be found. Skips an ID3v2 tag; tolerates junk
    between frames (resync scan, capped at 4 KB). Counts real frames,
    so CBR and VBR are both measured, not estimated from file size."""
    if not isinstance(data, (bytes, bytearray)) or len(data) < 4:
        return None
    data = bytes(data)
    pos = 0
    if data[:3] == b"ID3" and len(data) >= 10:
        size = ((data[6] & 0x7F) << 21) | ((data[7] & 0x7F) << 14) | \
               ((data[8] & 0x7F) << 7) | (data[9] & 0x7F)
        pos = min(10 + size, len(data))
    total_samples = 0
    sample_rate = None
    frames = 0
    n = len(data)
    while pos + 4 <= n:
        parsed = _frame_at(data, pos)
        if parsed is None:
            # Resync: scan forward for the next plausible frame start.
            nxt = data.find(b"\xff", pos + 1)
            if nxt == -1 or nxt - pos > 4096:
                break
            pos = nxt
            continue
        length, samples, sr = parsed
        if sample_rate is None:
            sample_rate = sr
        total_samples += samples
        frames += 1
        pos += length
    if frames == 0 or sample_rate is None:
        return None
    return total_samples / sample_rate


def prepare_audio_parts(parts):
    """Validate v1 input_audio parts (MP3 Base64 only) and return
    (audio_tokens, audio_b64_bytes). Raises AudioChatError with a
    400 code string on any violation. Never truncates."""
    total_tokens = 0
    total_b64 = 0
    total_duration = 0.0
    for part in parts:
        if not isinstance(part, dict):
            raise AudioChatError("invalid_audio")
        inner = part.get("input_audio")
        if not isinstance(inner, dict):
            raise AudioChatError("invalid_audio")
        if inner.get("format") != "mp3":
            raise AudioChatError("audio_format_unsupported")
        raw_b64 = inner.get("data")
        if not isinstance(raw_b64, str) or not raw_b64:
            raise AudioChatError("invalid_audio")
        if len(raw_b64) > MAX_AUDIO_B64_BYTES or \
                total_b64 + len(raw_b64) > MAX_AUDIO_B64_BYTES:
            raise AudioChatError("audio_too_large")
        try:
            raw = base64.b64decode(raw_b64, validate=True)
        except (ValueError, binascii.Error):
            raise AudioChatError("invalid_audio")
        duration = mp3_duration_seconds(raw)
        if duration is None:
            raise AudioChatError("invalid_audio")
        total_duration += duration
        if total_duration > MAX_AUDIO_DURATION_S:
            raise AudioChatError("audio_too_long")
        total_b64 += len(raw_b64)
        total_tokens += math.ceil(duration * AUDIO_TOKENS_PER_SECOND)
    return total_tokens, total_b64
