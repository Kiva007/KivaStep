"""Synchronous WebSocket primitives for the Realtime gateway route.

Stdlib only (socket + ssl + select). The gateway is a threaded
sync HTTP server, so the realtime relay uses blocking sockets with
deadlines — no asyncio, no new dependency. One class, WSConnection,
serves both sides:

  gateway -> upstream : client role (masks its sends, expects
                        unmasked server frames).
  client -> gateway   : server role (sends unmasked, expects the
                        client's frames to be masked, per RFC 6455).

The upstream URL is pinned by the caller (realtime_route.py):
a single subscription constant, never a bare /v1 URL, and a 3xx
handshake response is an error, never followed.

Frame rules enforced here: payload-length forms (7/16/64-bit),
fragmentation via continuation frames, interleaved ping/pong
(ping is answered with a pong carrying the same payload), close
frames raise WSClosed. A server that receives an unmasked client
frame closes the connection (RFC 6455 s5.1); a client that
receives a masked server frame treats it as a protocol error.
"""

import base64
import hashlib
import os
import select
import socket
import ssl
import time
from urllib.parse import urlsplit

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA

MAX_FRAME_PAYLOAD = 16 * 1024 * 1024  # 16 MiB, same as the chat body cap
MAX_CONTROL_PAYLOAD = 125


class WSError(Exception):
    """Protocol or transport failure on a WebSocket connection."""


class WSClosed(WSError):
    """The peer closed the connection (close frame or EOF)."""

    def __init__(self, code=None, reason=None):
        super().__init__("websocket closed")
        self.code = code
        self.reason = reason


class WSTimeout(WSError):
    """No frame arrived before the deadline."""


def ws_accept_key(key):
    """Sec-WebSocket-Accept for a client's Sec-WebSocket-Key."""
    return base64.b64encode(
        hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
    ).decode("ascii")


def _mask_payload(mask_key, payload):
    return bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))


def encode_frame(opcode, payload, mask, fin=True):
    """Encode one WebSocket frame. mask=True for client sends."""
    if len(payload) > MAX_FRAME_PAYLOAD:
        raise WSError("frame too large")
    head = bytearray()
    head.append((0x80 if fin else 0x00) | opcode)
    ln = len(payload)
    if ln < 126:
        head.append((0x80 if mask else 0x00) | ln)
    elif ln < 65536:
        head.append((0x80 if mask else 0x00) | 126)
        head.extend(ln.to_bytes(2, "big"))
    else:
        head.append((0x80 if mask else 0x00) | 127)
        head.extend(ln.to_bytes(8, "big"))
    if mask:
        key = os.urandom(4)
        head.extend(key)
        return bytes(head) + _mask_payload(key, payload)
    return bytes(head) + payload


class WSConnection:
    """One WebSocket connection over a connected socket.

    mask_outgoing=True  -> client role (mask sends, expect unmasked).
    mask_outgoing=False -> server role (no mask on sends, expect
    masked receives; an unmasked client frame is a protocol error).
    """

    def __init__(self, sock, mask_outgoing, recv_timeout=120.0):
        self.sock = sock
        self.mask_outgoing = mask_outgoing
        self.recv_timeout = recv_timeout
        self._buf = b""
        self.closed = False

    # --- raw reads -------------------------------------------------

    def _peek_exact(self, n, deadline):
        """Wait until _buf holds n bytes, WITHOUT consuming them.

        Same wait as _read_exact, but the bytes stay buffered: a
        caller that is still deciding (e.g. _recv_frame parsing a
        header) can time out without losing the bytes it already
        looked at. Returns the first n bytes of _buf."""
        while len(self._buf) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WSTimeout("read timed out")
            r, _, _ = select.select([self.sock], [], [], remaining)
            if not r:
                raise WSTimeout("read timed out")
            try:
                chunk = self.sock.recv(65536)
            except (OSError, ssl.SSLError) as exc:
                raise WSClosed() from exc
            if not chunk:
                raise WSClosed()
            self._buf += chunk
        return self._buf[:n]

    def _read_exact(self, n, deadline):
        """Read exactly n bytes before the deadline, or raise."""
        out = self._peek_exact(n, deadline)
        self._buf = self._buf[n:]
        return out

    def _read_line(self, deadline, limit=65536):
        """Read one CRLF-terminated line (handshake responses only)."""
        while b"\r\n" not in self._buf and len(self._buf) < limit:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WSTimeout("read timed out")
            r, _, _ = select.select([self.sock], [], [], remaining)
            if not r:
                raise WSTimeout("read timed out")
            try:
                chunk = self.sock.recv(4096)
            except (OSError, ssl.SSLError) as exc:
                raise WSClosed() from exc
            if not chunk:
                raise WSClosed()
            self._buf += chunk
        line, sep, rest = self._buf.partition(b"\r\n")
        if not sep:
            raise WSError("line too long")
        self._buf = rest
        return line

    # --- frame IO --------------------------------------------------

    def _send_raw(self, data):
        try:
            self.sock.sendall(data)
        except (OSError, ssl.SSLError) as exc:
            raise WSClosed() from exc

    def send_frame(self, opcode, payload, fin=True):
        self._send_raw(encode_frame(opcode, payload, self.mask_outgoing, fin))

    def send_text(self, text):
        self.send_frame(OP_TEXT, text.encode("utf-8"))

    def send_binary(self, data):
        self.send_frame(OP_BINARY, bytes(data))

    def send_ping(self, payload=b""):
        if len(payload) > MAX_CONTROL_PAYLOAD:
            raise WSError("ping too large")
        self.send_frame(OP_PING, payload)

    def send_pong(self, payload=b""):
        if len(payload) > MAX_CONTROL_PAYLOAD:
            raise WSError("pong too large")
        self.send_frame(OP_PONG, payload)

    def send_close(self, code=1000, reason=""):
        payload = b""
        if code is not None:
            payload = code.to_bytes(2, "big") + reason.encode("utf-8")[:123]
        try:
            self.send_frame(OP_CLOSE, payload)
        except WSError:
            pass

    def has_buffered(self):
        """True when _read_exact left bytes in the internal buffer
        (a previous recv() returned more than the frame needed).
        Any buffered bytes — complete or half a frame — count here;
        the relay loop uses has_complete_frame() for its polling
        decision, because a half frame must wait in select like
        any other not-yet-arrived data."""
        return len(self._buf) > 0

    def has_complete_frame(self):
        """True when _buf holds at least one COMPLETE raw frame.

        Only the first frame is inspected: parse its header (2
        bytes, plus 2 for a 16-bit length, 8 for a 64-bit length,
        plus 4 for the mask key when the frame is masked) and
        compare against the bytes buffered. A half frame — header
        or payload still arriving — returns False, so the relay
        loop blocks in select with its normal timeout instead of
        polling with a 0 timeout: polling on a half frame would
        spin. (Diving into recv_message while a half frame is
        buffered is still allowed when the socket is readable —
        that is how the rest of the frame is pulled in — and a
        timeout there now leaves _buf untouched, because
        _recv_frame is atomic: the loop waits for the rest, it
        does not corrupt the stream.) Never raises: any short or
        undecodable header is simply incomplete. Whether the frame
        is valid (opcode, masking, size cap) is recv_message's
        job — this only counts bytes.
        """
        buf = self._buf
        if len(buf) < 2:
            return False
        b1 = buf[1]
        ln = b1 & 0x7F
        off = 2
        if ln == 126:
            if len(buf) < 4:
                return False
            ln = int.from_bytes(buf[2:4], "big")
            off = 4
        elif ln == 127:
            if len(buf) < 10:
                return False
            ln = int.from_bytes(buf[2:10], "big")
            off = 10
        if b1 & 0x80:
            off += 4
        return len(buf) >= off + ln

    def recv_message(self, deadline=None):
        """Read one complete data message. Returns (opcode, payload).

        Reassembles fragmented messages, answers pings with pongs,
        ignores pongs. A close frame raises WSClosed. deadline is an
        absolute monotonic time; None uses recv_timeout from now.
        """
        if deadline is None:
            deadline = time.monotonic() + self.recv_timeout
        fragments = []
        opcode = None
        while True:
            op, payload, fin = self._recv_frame(deadline)
            if op == OP_PING:
                self.send_pong(payload)
                continue
            if op == OP_PONG:
                continue
            if op == OP_CLOSE:
                code = None
                reason = None
                if len(payload) >= 2:
                    code = int.from_bytes(payload[:2], "big")
                    reason = payload[2:].decode("utf-8", "replace")
                raise WSClosed(code, reason)
            if op == OP_CONT:
                if opcode is None:
                    raise WSError("continuation without a message")
            else:
                if opcode is not None:
                    raise WSError("new message before the last finished")
                if op not in (OP_TEXT, OP_BINARY):
                    raise WSError("unknown opcode %d" % op)
                opcode = op
            fragments.append(payload)
            if fin:
                return opcode, b"".join(fragments)

    def _recv_frame(self, deadline):
        """Read one raw frame. Returns (opcode, payload, fin).

        ATOMIC: the header is peeked, never consumed, until the
        whole frame is buffered — only then is it sliced out of
        _buf in one go. A read timeout mid-frame therefore leaves
        _buf untouched, and the next read retries the SAME frame
        from its start. (Before this, _read_exact consumed the
        header and then timed out on the payload, so the next read
        parsed payload bytes as a header — "unknown opcode" — and
        the session died with the wrong settlement reason instead
        of waiting for the rest of the frame.) Validation still
        happens on the peeked bytes, in the same order as before;
        a frame rejected as invalid raises before anything is
        consumed, and the session ends on the error either way.
        """
        head = self._peek_exact(2, deadline)
        b0, b1 = head[0], head[1]
        fin = bool(b0 & 0x80)
        opcode = b0 & 0x0F
        masked = bool(b1 & 0x80)
        ln = b1 & 0x7F
        if opcode in (OP_CLOSE, OP_PING, OP_PONG):
            if not fin:
                raise WSError("fragmented control frame")
            if ln > MAX_CONTROL_PAYLOAD:
                raise WSError("control frame too large")
        if self.mask_outgoing:
            # We are the client: server frames must NOT be masked.
            if masked:
                raise WSError("masked frame from server")
        else:
            # We are the server: client frames MUST be masked.
            if not masked:
                raise WSError("unmasked frame from client")
        header_len = 2
        if ln == 126:
            ln = int.from_bytes(self._peek_exact(4, deadline)[2:4], "big")
            header_len = 4
        elif ln == 127:
            ln = int.from_bytes(self._peek_exact(10, deadline)[2:10], "big")
            header_len = 10
        if ln > MAX_FRAME_PAYLOAD:
            raise WSError("frame too large")
        if masked:
            header_len += 4
        # Wait for the whole frame, then consume it in one slice.
        # Nothing is consumed before this point, so a timeout
        # above leaves the frame to be retried from its start.
        self._peek_exact(header_len + ln, deadline)
        raw = self._buf[:header_len + ln]
        self._buf = self._buf[header_len + ln:]
        payload = raw[header_len:]
        if masked:
            payload = _mask_payload(raw[header_len - 4:header_len], payload)
        return opcode, payload, fin

    def close(self):
        if not self.closed:
            self.closed = True
            try:
                self.send_close()
            except WSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass


def client_handshake(sock, host, path, headers, timeout=15.0):
    """Client-side WebSocket handshake over an open socket.

    Returns a WSConnection (client role). Raises WSError on any
    non-101 status — including 3xx: redirects are NEVER followed.
    headers is a dict of extra request headers (Authorization etc.).
    """
    ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
    expect = ws_accept_key(ws_key)
    lines = [
        "GET %s HTTP/1.1" % path,
        "Host: %s" % host,
        "Upgrade: websocket",
        "Connection: Upgrade",
        "Sec-WebSocket-Key: %s" % ws_key,
        "Sec-WebSocket-Version: 13",
    ]
    for k, v in headers.items():
        lines.append("%s: %s" % (k, v))
    lines.extend(["", ""])
    conn = WSConnection(sock, mask_outgoing=True, recv_timeout=timeout)
    conn._send_raw("\r\n".join(lines).encode("ascii"))
    deadline = time.monotonic() + timeout
    status_line = conn._read_line(deadline).decode("latin-1")
    parts = status_line.split(" ", 2)
    if len(parts) < 2 or not parts[1].isdigit():
        raise WSError("bad handshake status: %r" % status_line)
    status = int(parts[1])
    resp_headers = {}
    while True:
        line = conn._read_line(deadline).decode("latin-1")
        if line == "":
            break
        if ":" in line:
            k, v = line.split(":", 1)
            resp_headers[k.strip().lower()] = v.strip()
    if status != 101:
        raise WSError("handshake rejected: HTTP %d (no redirect followed)" % status)
    if resp_headers.get("sec-websocket-accept") != expect:
        raise WSError("handshake accept mismatch")
    return conn


def connect_upstream(url, key, timeout=15.0):
    """Open a WebSocket to the pinned upstream realtime URL.

    url is the full subscription URL (wss://.../step_plan/v1/realtime
    ?model=...). No redirect following, no fallback: any non-101 is
    an error. Returns a WSConnection (client role).
    """
    parts = urlsplit(url)
    if parts.scheme not in ("ws", "wss") or not parts.hostname:
        raise WSError("bad upstream realtime url")
    port = parts.port or (443 if parts.scheme == "wss" else 80)
    path = parts.path or "/"
    if parts.query:
        path += "?" + parts.query
    raw = socket.create_connection((parts.hostname, port), timeout=timeout)
    if parts.scheme == "wss":
        ctx = ssl.create_default_context()
        raw = ctx.wrap_socket(raw, server_hostname=parts.hostname)
    raw.settimeout(timeout)
    return client_handshake(
        raw, parts.hostname, path,
        {"Authorization": "Bearer " + key,
         "User-Agent": "kivastep-rt-gateway/1.0"},
        timeout=timeout)
