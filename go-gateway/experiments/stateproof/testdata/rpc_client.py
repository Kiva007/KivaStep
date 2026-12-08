"""Test-only Python peer for the synthetic v1 state RPC, loopback fixture."""
import json
import socket
import struct
import sys

MAGIC = b"kivastep/stateproof/offline-only/v1\n"
MAX = 256 * 1024
host, port = sys.argv[1].split(":")
assert host == "127.0.0.1"


def exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("offline state peer closed")
        buf.extend(chunk)
    return bytes(buf)


def call(op, body):
    with socket.create_connection((host, int(port)), timeout=3) as sock:
        sock.sendall(MAGIC)
        assert exact(sock, len(MAGIC)) == MAGIC  # no Key before peer version ack
        msg = json.dumps({"version": 1, "op": op, "body": body}, separators=(",", ":")).encode()
        assert 0 < len(msg) <= MAX
        sock.sendall(struct.pack("!I", len(msg)) + msg)
        n, = struct.unpack("!I", exact(sock, 4))
        assert 0 < n <= MAX
        reply = json.loads(exact(sock, n))
        assert reply.get("version") == 1
        return reply


req = {"id": "6" * 32, "member": "member-x", "token": "ksm_fixture_x", "model": "step-5", "hold": 100}
r = call("auth", {"token": req["token"]})
assert r["outcome"] == "authenticated" and r["member"] == req["member"]
r = call("reserve", req)
assert r["outcome"] == "fresh_dispatch"
lease = {"id": req["id"], "lease": r["lease"]}
assert call("reserve", req)["code"] == "lookup_required"
assert call("lookup", req)["outcome"] == "committed_no_dispatch"
assert call("finish", {**lease, "status": "unknown", "reason": "fixture_timeout"})["outcome"] == "applied"
assert call("timing", {**lease, "inbound_ms": 0})["outcome"] == "applied"
assert call("probe", {**lease, "delta": 0, "status": "ok"})["outcome"] == "applied"
assert call("frames", {**lease, "frames": [], "summary": {"frames": 0, "done": False}})["outcome"] == "applied"
s = call("inspect", lease)
assert s["outcome"] == "committed_no_dispatch"
assert s["state"]["status"] == "unknown" and s["state"]["consumed"] is None
assert s["state"]["inbound_ms"] == 0 and s["state"]["has_frame_summary"]
