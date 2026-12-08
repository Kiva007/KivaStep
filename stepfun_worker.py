"""Versioned Chat Completions transport bridge; Python owns the ledger.

Demo v1 never includes a provider Key. Production v2 sends the already-resolved
Key only after private same-UID Unix peer validation and the worker's explicit
production protocol acknowledgement.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from email.message import Message
import io
import json
import os
import re
import socket
import stat
import struct
from urllib.error import HTTPError


START, NEXT, HEADERS, DATA, END, FAILURE, HTTP_FAILURE, HELLO, HELLO_ACK, JSON_RESULT, RAW_LINE, AUDIO, PROGRESS = range(1, 14)
_PROD_HELLO = b"kivastep/step-plan/production/chat/v2"
_PROD_NONSTREAM_HELLO = b"kivastep/step-plan/production/chat_nonstream/v3"
_PROD_MESSAGES_STREAM_HELLO = b"kivastep/step-plan/production/messages_stream/v4"
_PROD_MESSAGES_NONSTREAM_HELLO = b"kivastep/step-plan/production/messages_nonstream/v5"
_PROD_TTS_HELLO = b"kivastep/step-plan/production/tts/v6"
_PROD_ASR_HELLO = b"kivastep/step-plan/production/asr/v7"
_AUDIO_CHAT_FIXTURE_HELLO = b"kivastep/step-plan/offline-test-only/audio_chat/v8"
_AUDIO_FIXTURE_KEYS = frozenset(("synthetic-provider-fixture-not-a-secret",
                                     "rotated-provider-fixture-not-a-secret"))
_REALTIME_FIXTURE_HELLO = b"kivastep/step-plan/offline-test-only/realtime_wss/v9"
_TTS_IPC_SLACK = 10
_ASR_IPC_SLACK = 10
_MAX_AUDIO = 8 * 1024 * 1024
_MAX_ASR_UPLOAD = 2_560_000 + 4096
_MAX_ASR_LINE = 128 * 1024
_PROD_SOCKET = "/run/kivastep-go/chat.sock"
_PROD_MARKER = "/run/kivastep-go-switch/enabled"
_MEMBER_ID = re.compile(r"[a-f0-9]{16}")
_CREDENTIAL = re.compile(r"[A-Za-z0-9_.+=/-]{20,512}")
_HEADER = struct.Struct("!BI")
_PEER = struct.Struct("3i")
_MAX_START = 16 * 1024 * 1024 + 64 * 1024
_MAX_FRAME = 64 * 1024
_MAX_REPLY = 1024 * 1024
_MAX_META = 1024
_FAILURES = {"go_worker_ipc_failure", "upstream_timeout", "upstream_bad_response",
             "upstream_unavailable", "connection_reset", "tts_incomplete_audio"}
_SAFE_ID = re.compile(r"[A-Za-z0-9_.:-]{1,160}")


class GoWorkerFailure(OSError):
    def __init__(self, reason="go_worker_ipc_failure"):
        self.reason = reason if reason in _FAILURES else "go_worker_ipc_failure"
        super().__init__(self.reason)


def _operator_enabled(marker_path, *, uid=0):
    # The operator owns both the regular enable marker and its directory.
    # A symlink, mode drift, non-root owner, unavailable file or directory
    # is equivalent to OFF. No path components come from member requests.
    try:
        directory = os.lstat(os.path.dirname(marker_path))
        marker = os.lstat(marker_path)
    except OSError:
        return False
    return (stat.S_ISDIR(directory.st_mode) and directory.st_uid == uid
            and not (stat.S_IMODE(directory.st_mode) & 0o022)
            and stat.S_ISREG(marker.st_mode) and marker.st_uid == uid
            and marker.st_nlink == 1 and not (stat.S_IMODE(marker.st_mode) & 0o022))


@dataclass(frozen=True, slots=True)
class GoWorkerCanary:
    member_id: str
    socket_path: str = _PROD_SOCKET
    marker_path: str = _PROD_MARKER

    def __post_init__(self):
        if (not isinstance(self.member_id, str) or not _MEMBER_ID.fullmatch(self.member_id)
                or not os.path.isabs(self.socket_path) or not os.path.isabs(self.marker_path)):
            raise ValueError("invalid Go worker canary configuration")

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("stream") is True
                and payload.get("model") in ("step-5", "step-5-preview")
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoNonstreamCanary(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/nonstream-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("stream", False) is False
                and payload.get("model") in ("step-5", "step-5-preview")
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoMessagesStreamCandidate(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/messages-stream-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("stream") is True
                and payload.get("model") in ("step-5", "step-3.7-flash")
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoMessagesNonstreamCandidate(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/messages-nonstream-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("stream", False) is False
                and payload.get("model") in ("step-5", "step-3.7-flash")
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoTTSCandidate(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/tts-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("model") == "stepaudio-2.5-tts"
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoASRCandidate(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/asr-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("model") == "stepaudio-2.5-asr"
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoAudioChatCandidate(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/audio-chat-fixture-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("stream", False) is False
                and payload.get("model") == "stepaudio-2.5-chat"
                and _operator_enabled(self.marker_path))


@dataclass(frozen=True, slots=True)
class GoRealtimeCandidate(GoWorkerCanary):
    marker_path: str = "/run/kivastep-go-switch/realtime-fixture-enabled"

    def choose(self, member_id, payload):
        return (member_id == self.member_id and payload.get("model") == "stepaudio-2.5-realtime"
                and _operator_enabled(self.marker_path))


def _connect(path):
    if not os.path.isabs(path) or not hasattr(socket, "SO_PEERCRED"):
        raise GoWorkerFailure()
    directory = os.lstat(os.path.dirname(path))
    file = os.lstat(path)
    uid = os.geteuid()
    if (not stat.S_ISDIR(directory.st_mode) or directory.st_uid != uid
            or stat.S_IMODE(directory.st_mode) != 0o700
            or not stat.S_ISSOCK(file.st_mode) or file.st_uid != uid
            or stat.S_IMODE(file.st_mode) & 0o077):
        raise GoWorkerFailure()
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        conn.settimeout(3)
        conn.connect(path)
        _, peer_uid, _ = _PEER.unpack(conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _PEER.size))
        if peer_uid != uid:
            raise GoWorkerFailure()
        return conn
    except BaseException:
        conn.close()
        raise


def _socket_send(conn, message, body=b""):
    try:
        conn.sendall(_HEADER.pack(message, len(body)) + body)
    except OSError as exc:
        raise GoWorkerFailure() from exc


def _read_exact(conn, n):
    data = bytearray(n)
    view = memoryview(data)
    while view:
        try:
            count = conn.recv_into(view)
        except OSError as exc:
            raise GoWorkerFailure() from exc
        if count == 0:
            raise GoWorkerFailure()
        view = view[count:]
    return bytes(data)


def _receive(conn, allowed, *, progress=False):
    while True:
        msg, n = _HEADER.unpack(_read_exact(conn, _HEADER.size))
        if progress and msg == PROGRESS and n == 0:
            continue
        break
    if msg not in allowed or n > allowed[msg]:
        raise GoWorkerFailure()
    body = _read_exact(conn, n)
    if msg == FAILURE:
        try:
            code = body.decode("ascii")
        except UnicodeDecodeError as exc:
            raise GoWorkerFailure() from exc
        raise GoWorkerFailure(code)
    return msg, body


def _metadata(body):
    try:
        metadata = json.loads(body)
    except (ValueError, TypeError, RecursionError) as exc:
        raise GoWorkerFailure() from exc
    if not isinstance(metadata, dict) or type(metadata.get("status")) is not int:
        raise GoWorkerFailure()
    request_id = metadata.get("request_id")
    if request_id is not None and (not isinstance(request_id, str) or not _SAFE_ID.fullmatch(request_id)):
        raise GoWorkerFailure()
    content_type = metadata.get("content_type")
    if content_type is not None and (not isinstance(content_type, str) or len(content_type) > 128):
        raise GoWorkerFailure()
    content_length = metadata.get("content_length")
    if content_length is not None and (not isinstance(content_length, str) or len(content_length) > 64):
        raise GoWorkerFailure()
    return metadata["status"], request_id, content_type, content_length


def _operation_wire(operation):
    return {
        "chat_nonstream": (3, _PROD_NONSTREAM_HELLO),
        "messages_stream": (4, _PROD_MESSAGES_STREAM_HELLO),
        "messages_nonstream": (5, _PROD_MESSAGES_NONSTREAM_HELLO),
        "tts": (6, _PROD_TTS_HELLO),
        "asr": (7, _PROD_ASR_HELLO),
        "audio_chat": (8, _AUDIO_CHAT_FIXTURE_HELLO),
    }.get(operation)


class _RemoteTTSAudio:
    """Minimal response interface consumed by the existing Python read_mp3."""

    def __init__(self, conn, status, content_type, content_length):
        self._conn = conn
        self.status = status
        self.headers = Message()
        if content_type is not None:
            self.headers["content-type"] = content_type
        if content_length is not None:
            self.headers["content-length"] = content_length

    def read(self, maximum):
        _socket_send(self._conn, NEXT)
        _, audio = _receive(self._conn, {AUDIO: min(_MAX_AUDIO, maximum), FAILURE: 64}, progress=True)
        return audio


class _RemoteASRLines(_RemoteTTSAudio):
    """Minimal response/readline interface consumed by Python ASR events()."""

    def __init__(self, conn, status, content_type, content_length):
        super().__init__(conn, status, content_type, content_length)
        self._ended = False

    def readline(self, maximum):
        if self._ended:
            return b""
        _socket_send(self._conn, NEXT)
        kind, data = _receive(self._conn, {RAW_LINE: min(_MAX_ASR_LINE + 1, maximum),
                                         END: 0, FAILURE: 64}, progress=True)
        if kind == END:
            self._ended = True
            return b""
        if not data:
            raise GoWorkerFailure()
        return data


class _RemoteMessagesLines:
    """Read exactly one bounded upstream raw line on demand."""

    def __init__(self, conn, content_type):
        self._conn = conn
        self._ended = False
        headers = Message()
        if content_type is not None:
            headers["content-type"] = content_type
        self.is_sse = headers.get_content_type() == "text/event-stream"

    def readline(self, limit):
        if self._ended:
            return b""
        _socket_send(self._conn, NEXT)
        msg, wire = _receive(self._conn, {RAW_LINE: min(_MAX_FRAME + 1, limit),
                                          END: 0, FAILURE: 64})
        if msg == END:
            self._ended = True
            return b""
        if not wire:
            raise GoWorkerFailure()  # not a synthetic EOF
        return wire


def _start_wire(model, payload, credential, operation=None):
    operation_wire = _operation_wire(operation)
    version = operation_wire[0] if operation_wire is not None else 2 if credential is not None else 1
    envelope = {"version": version, "model": model}
    if operation in ("tts", "asr", "audio_chat"):
        maximum = {"asr": _MAX_ASR_UPLOAD, "tts": 64 * 1024, "audio_chat": 16 * 1024 * 1024 + 4096}[operation]
        if not isinstance(payload, bytes) or len(payload) > maximum or not payload.startswith(b"{"):
            raise GoWorkerFailure()
    else:
        envelope["body"] = payload
    if operation is not None:
        envelope["operation"] = operation
    if credential is not None:
        if not isinstance(credential, str) or not _CREDENTIAL.fullmatch(credential):
            raise GoWorkerFailure()
        envelope["credential"] = credential
    try:
        # Avoid doubling near-limit CJK requests at the internal boundary.
        # Preserve escaped surrogate values for the original JSON parser.
        wire = json.dumps(envelope, allow_nan=False, ensure_ascii=False,
                          separators=(",", ":")).encode("utf-8", "backslashreplace")
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise GoWorkerFailure() from exc
    if operation in ("tts", "asr", "audio_chat"):
        # Preserve Python prepare()'s already encoded JSON octets rather
        # than parse/reserialize them into a different upstream body.
        wire = wire[:-1] + b',"body":' + payload + b"}"
    if len(wire) > _MAX_START:
        raise GoWorkerFailure()
    return wire


@contextmanager
def open_worker(path, model, payload, timeout, *, credential=None, operation=None):
    """One private socket per admission. No replay after possible dispatch."""
    operation_wire = _operation_wire(operation)
    if operation is not None and (operation_wire is None or credential is None):
        raise GoWorkerFailure()
    if operation == "audio_chat" and credential not in _AUDIO_FIXTURE_KEYS:
        raise GoWorkerFailure()  # An isolation listener can never receive a real credential.
    try:
        conn = _connect(path)
    except (OSError, ValueError) as exc:
        raise GoWorkerFailure() from exc
    with conn:
        if credential is not None:
            # The initial message contains no prompt, member Key, or provider
            # credential. An old demo/misconfigured listener cannot expose it.
            conn.settimeout(3)
            hello = operation_wire[1] if operation_wire is not None else _PROD_HELLO
            _socket_send(conn, HELLO, hello)
            _, ack = _receive(conn, {HELLO_ACK: 128})
            if ack != hello:
                raise GoWorkerFailure()
        # The worker owns upstream deadlines. IPC timeout/EOF is distinctly
        # not provider timeout and not proof of downstream cancellation.
        # Legacy Messages stream budgets headers *after* TCP/TLS, each
        # with up to 15s. Its IPC guard must not silently impose Chat's
        # tighter total clock before the worker reports the true outcome.
        audio = operation in ("tts", "asr")
        slack = {"messages_stream": 40, "tts": _TTS_IPC_SLACK, "asr": _ASR_IPC_SLACK}.get(operation, 10)
        conn.settimeout(timeout + slack)
        _socket_send(conn, START, _start_wire(model, payload, credential, operation))
        msg, head = _receive(conn, {HEADERS: _MAX_META, FAILURE: 64,
                                    HTTP_FAILURE: _MAX_META + 1 + _MAX_REPLY}, progress=audio)
        if msg == HTTP_FAILURE:
            raw, sep, body = head.partition(b"\n")
            if not sep or len(raw) > _MAX_META or len(body) > _MAX_REPLY:
                raise GoWorkerFailure()
            status, _, _, _ = _metadata(raw)
            if not (300 <= status <= 599 or (audio and 100 <= status < 200)):
                raise GoWorkerFailure()
            raise HTTPError("go-worker", status, "upstream HTTP error", {}, io.BytesIO(body))
        status, request_id, content_type, content_length = _metadata(head)
        if not 200 <= status < 300:
            raise GoWorkerFailure()

        if operation == "tts":
            yield request_id, _RemoteTTSAudio(conn, status, content_type, content_length)
            return

        if operation == "asr":
            yield request_id, _RemoteASRLines(conn, status, content_type, content_length)
            return

        if operation == "messages_stream":
            yield request_id, _RemoteMessagesLines(conn, content_type)
            return

        if operation in ("chat_nonstream", "messages_nonstream", "audio_chat"):
            def complete_body():
                _, body = _receive(conn, {JSON_RESULT: _MAX_REPLY, FAILURE: 64})
                return body
            yield request_id, complete_body
            return

        def frames():
            while True:
                _socket_send(conn, NEXT)
                kind, data = _receive(conn, {DATA: _MAX_FRAME, END: 0, FAILURE: 64})
                if kind == END:
                    return
                if data == b"[DONE]":
                    yield data
                    return
                yield data

        yield request_id, frames()


def open_realtime_fixture(path, credential):
    """Transfer a private socket to Python WSConnection after verified WSS.

    After HEADERS (empty ready ack), bytes are raw WebSocket wire, so the
    existing Python frame/control/timeout/parser rules still apply.
    """
    if credential not in _AUDIO_FIXTURE_KEYS:
        raise GoWorkerFailure()
    try:
        conn = _connect(path)
    except (OSError, ValueError) as exc:
        raise GoWorkerFailure() from exc
    try:
        conn.settimeout(3)
        _socket_send(conn, HELLO, _REALTIME_FIXTURE_HELLO)
        _, ack = _receive(conn, {HELLO_ACK: 128})
        if ack != _REALTIME_FIXTURE_HELLO:
            raise GoWorkerFailure()
        _socket_send(conn, START, json.dumps({"version": 9, "credential": credential},
                                             separators=(",", ":")).encode("ascii"))
        # TCP connect, TLS, Upgrade write and Upgrade read each have a 15s
        # bound in the baseline; this is just the IPC guard above those.
        conn.settimeout(65)
        _receive(conn, {HEADERS: 0, FAILURE: 64})
        conn.settimeout(15)
        return conn
    except BaseException:
        conn.close()
        raise
