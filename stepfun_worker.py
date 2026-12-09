"""Versioned Chat Completions transport bridge; Python owns the ledger.

Demo v1 never includes a provider Key. Production v2 sends the already-resolved
Key only after private same-UID Unix peer validation and the worker's explicit
production protocol acknowledgement.
"""
from contextlib import contextmanager
from dataclasses import dataclass, field
import io
import json
import os
import re
import socket
import stat
import struct
from urllib.error import HTTPError


START, NEXT, HEADERS, DATA, END, FAILURE, HTTP_FAILURE, HELLO, HELLO_ACK = range(1, 10)
_PROD_HELLO = b"kivastep/step-plan/production/chat/v2"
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
             "upstream_unavailable", "connection_reset"}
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
    member_id: str | None = field(default=None, repr=False)
    socket_path: str = _PROD_SOCKET
    marker_path: str = _PROD_MARKER
    member_ids: tuple[str, ...] = field(default=(), kw_only=True, repr=False)
    _cohort: frozenset[str] = field(init=False, repr=False)

    def __post_init__(self):
        members = (self.member_id,) if self.member_id is not None else self.member_ids
        if (not isinstance(self.member_ids, tuple)
                or (self.member_id is not None and self.member_ids)
                or not members
                or not all(isinstance(v, str) and _MEMBER_ID.fullmatch(v) for v in members)
                or len(set(members)) != len(members)
                or not os.path.isabs(self.socket_path) or not os.path.isabs(self.marker_path)):
            raise ValueError("invalid Go worker canary configuration")
        object.__setattr__(self, "_cohort", frozenset(members))

    @classmethod
    def from_env(cls, env):
        legacy = env.get("KIVASTEP_GO_CHAT_CANARY_MEMBER_ID", "")
        cohort = env.get("KIVASTEP_GO_CHAT_CANARY_MEMBER_IDS", "")
        if legacy and cohort:
            raise ValueError("conflicting Go worker canary settings")
        if cohort:
            # No trimming or empty entries. Reject the entire setting on
            # malformed/duplicate IDs, never select a valid-looking subset.
            return cls(member_ids=tuple(cohort.split(",")))
        legacy = legacy.strip()  # preserve the existing singular setting
        return cls(legacy) if legacy else None

    def choose(self, member_id, payload):
        return (member_id in self._cohort and payload.get("stream") is True
                and payload.get("model") in ("step-5", "step-5-preview")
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


def _receive(conn, allowed):
    msg, n = _HEADER.unpack(_read_exact(conn, _HEADER.size))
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
    return metadata["status"], request_id


def _start_wire(model, payload, credential):
    envelope = {"version": 2 if credential is not None else 1, "model": model, "body": payload}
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
    if len(wire) > _MAX_START:
        raise GoWorkerFailure()
    return wire


@contextmanager
def open_worker(path, model, payload, timeout, *, credential=None):
    """One private socket per admission. No replay after possible dispatch."""
    try:
        conn = _connect(path)
    except (OSError, ValueError) as exc:
        raise GoWorkerFailure() from exc
    with conn:
        if credential is not None:
            # The initial message contains no prompt, member Key, or provider
            # credential. An old demo/misconfigured listener cannot expose it.
            conn.settimeout(3)
            _socket_send(conn, HELLO, _PROD_HELLO)
            _, ack = _receive(conn, {HELLO_ACK: 128})
            if ack != _PROD_HELLO:
                raise GoWorkerFailure()
        # The worker owns upstream deadlines. IPC timeout/EOF is distinctly
        # not provider timeout and not proof of downstream cancellation.
        conn.settimeout(timeout + 10)
        _socket_send(conn, START, _start_wire(model, payload, credential))
        msg, head = _receive(conn, {HEADERS: _MAX_META, FAILURE: 64,
                                    HTTP_FAILURE: _MAX_META + 1 + _MAX_REPLY})
        if msg == HTTP_FAILURE:
            raw, sep, body = head.partition(b"\n")
            if not sep or len(raw) > _MAX_META or len(body) > _MAX_REPLY:
                raise GoWorkerFailure()
            status, _ = _metadata(raw)
            if not 300 <= status <= 599:
                raise GoWorkerFailure()
            raise HTTPError("go-worker", status, "upstream HTTP error", {}, io.BytesIO(body))
        status, request_id = _metadata(head)
        if not 200 <= status < 300:
            raise GoWorkerFailure()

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
