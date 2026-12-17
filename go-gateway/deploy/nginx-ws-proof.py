"""Tiny bounded WebSocket peers for a disposable loopback-rehearsal, not a general client."""
import base64, contextlib, hashlib, http.client, json, os, socket, sqlite3, struct, threading, time
from pathlib import Path
MODEL="stepaudio-2.5-realtime"
PATH="/step_plan/v1/realtime?model="+MODEL
SESSION={"type":"session.update","session":{"turn_detection":None}}
CREATED={"type":"session.created"}
APPEND={"type":"input_audio_buffer.append","audio":base64.b64encode(bytes(336384)).decode()}
COMMIT={"type":"input_audio_buffer.commit"}
CREATE={"type":"response.create","response":{"max_output_tokens":5}}
AUDIO_DONE={"type":"response.audio.done"}
DONE={"type":"response.done","response":{"id":"resp_fixture_realtime","status":"completed","usage":{"input_tokens":119,"output_tokens":12,"total_tokens":131,"input_token_details":{"cached_tokens":112}}}}
class Session:
    def __init__(self,db):
        self.db=db
        self.release=threading.Event()
        self.exit=threading.Event()
        self.upgrades=self.creates=0
        self.error=None
    def witness(self):
        with contextlib.closing(sqlite3.connect(self.db.as_uri()+"?mode=ro",uri=True)) as c:
            return c.execute("SELECT r.status,r.consumed,d.phase FROM requests r JOIN go_dispatch d ON r.id=d.request_id WHERE r.model=?",(MODEL,)).fetchall()
def exact(f,n):
    b=f.read(n)
    if len(b)!=n:raise EOFError("short synthetic frame")
    return b
def send(w,obj,masked):
    j=json.dumps(obj,separators=(",",":")).encode()
    n=len(j); k=os.urandom(4) if masked else b""
    sz=bytes([n]) if n<126 else (bytes([126])+struct.pack(">H",n) if n<65536 else bytes([127])+struct.pack(">Q",n))
    wire=bytes(z^k[i%4] for i,z in enumerate(j)) if masked else j
    w.write(b"\x81"+bytes([sz[0]|(128 if masked else 0)])+sz[1:]+k+wire);w.flush()
def recv(f,masked):
    op,sz=exact(f,2)
    assert op==129 and bool(sz&128)==masked
    n=sz&127
    if n==126:n=struct.unpack(">H",exact(f,2))[0]
    elif n==127:n=struct.unpack(">Q",exact(f,8))[0]
    assert n<=600000
    k=exact(f,4) if masked else b"";j=exact(f,n)
    return json.loads(bytes(z^k[i%4] for i,z in enumerate(j)) if masked else j)
def accept(k):return base64.b64encode(hashlib.sha1((k+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
def origin(h,s):
    try:
        # The real-release lane has already atomically rotated its
        # disposable credential between startup and inference.
        expected = "synthetic-provider-after-rotation-not-real" if s.db.parent == Path("/var/lib/kivastep-prod") else "synthetic-provider-fixture-not-a-secret"
        assert h.headers["Authorization"] == "Bearer " + expected
        assert h.path==PATH and h.headers["Upgrade"].lower()=="websocket"
        s.upgrades+=1;assert s.upgrades==1
        h.wfile.write(("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: "+accept(h.headers["Sec-WebSocket-Key"])+"\r\n\r\n").encode())
        send(h.wfile,CREATED,False)
        for expected in [SESSION,APPEND,COMMIT,CREATE]:
            assert recv(h.rfile,True)==expected
            if expected is APPEND:assert s.witness()==[("inflight",None,"send_intent")]
        s.creates+=1;send(h.wfile,AUDIO_DONE,False)
        assert s.release.wait(9)
        send(h.wfile,DONE,False)
    except BaseException as e:s.error=repr(e);raise
    finally:s.exit.set()
def roundtrip(s,port,edge_mode,daemon,locked,token,host):
    edge_mode(port,False)
    key=base64.b64encode(os.urandom(16)).decode()
    hdr={"Host":host,"Authorization":"Bearer "+token,"Upgrade":"websocket","Connection":"Upgrade","Sec-WebSocket-Version":"13","Sec-WebSocket-Key":key}
    with socket.create_connection(("127.0.0.1",19091),timeout=12) as client,client.makefile("rb") as f,client.makefile("wb") as w:
        w.write(("GET "+PATH+" HTTP/1.1\r\n"+"".join(k+": "+v+"\r\n" for k,v in hdr.items())+"\r\n").encode());w.flush()
        status=f.readline(1024); assert b" 101 " in status,status
        assert http.client.parse_headers(f).get("Sec-WebSocket-Accept")==accept(key)
        send(w,SESSION,True);assert recv(f,False)==CREATED
        for o in [APPEND,COMMIT,CREATE]:send(w,o,True)
        assert recv(f,False)==AUDIO_DONE and s.witness()==[("inflight",None,"send_intent")]
        edge_mode(port,True)
        daemon.terminate()
        try:
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1",19091,timeout=3)) as c:
                c.request("GET",PATH,headers=hdr)
                assert c.getresponse().status==503
            time.sleep(.12)
            assert daemon.poll() is None and locked() and s.upgrades==s.creates==1
        finally:s.release.set()
        assert recv(f,False)==DONE
        assert s.witness()==[("settled",1507,"finalized")]
        assert '"credits":1507' in json.dumps(recv(f,False),separators=(",",":"))
    assert daemon.wait(timeout=9)==0
    assert s.exit.wait(3) and not s.error and s.upgrades==s.creates==1
