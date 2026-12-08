"""Isolated Chat Completions transport worker protocol (version 1).

This module cannot select an official upstream, obtain/send a provider Key, or
write the Python ledger. Its only intended caller is the injected demo path.
"""
from contextlib import contextmanager
import io
import json
import os
import re
import socket
import stat
import struct
from urllib.error import HTTPError


START, NEXT, HEADERS, DATA, END, FAILURE, HTTP_FAILURE = range(1, 8)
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


@contextmanager
def open_worker(path, model, payload, timeout):
    """One socket per request. Never falls back after possible dispatch."""
    wire = json.dumps({"version": 1, "model": model, "body": payload},
                      allow_nan=False, separators=(",", ":")).encode()
    if len(wire) > _MAX_START:
        raise GoWorkerFailure()
    try:
        conn = _connect(path)
    except (OSError, ValueError) as exc:
        raise GoWorkerFailure() from exc
    with conn:
        # Worker classifies real upstream deadlines. This independent guard
        # covers a missing/broken IPC peer and must not masquerade as one.
        conn.settimeout(timeout + 10)
        _socket_send(conn, START, wire)
        msg, head = _receive(conn, {HEADERS: _MAX_META, FAILURE: 64,
                                    HTTP_FAILURE: _MAX_META + 1 + _MAX_REPLY})
        if msg == HTTP_FAILURE:
            raw, sep, body = head.partition(b"\n")
            if not sep or len(raw) > _MAX_META or len(body) > _MAX_REPLY:
                raise GoWorkerFailure()
            status, _ = _metadata(raw)
            if not 300 <= status <= 599:
                raise GoWorkerFailure()
            raise HTTPError("go-worker-demo", status, "upstream HTTP error", {}, io.BytesIO(body))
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
