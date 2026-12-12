package realtime

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"
	"unicode/utf8"
)

const wireFixtureCap = 5 << 20

var errFixtureFrame = errors.New("invalid realtime fixture frame")

type wireEvent struct {
	op byte
	payload []byte
	err error
}

// FixturePeer is a bounded, text-only WS connection for synthetic acceptance.
// The upstream role masks output and requires unmasked input. Calls to Read
// are serialized, as are calls to Write. No extension is negotiated.
type FixturePeer struct {
	net.Conn
	in io.Reader
	upstream bool
	pending []byte
	fragmented bool
}

func NewFixturePeer(conn net.Conn, in io.Reader, upstream bool) *FixturePeer {
	return &FixturePeer{Conn: conn, in: in, upstream: upstream}
}

func (p *FixturePeer) read() wireEvent {
	bad := wireEvent{err:errFixtureFrame}
	for {
		var head [2]byte
		if _, err := io.ReadFull(p.in, head[:]); err != nil { return wireEvent{err:err} }
		fin, op := head[0]&0x80 != 0, head[0]&0xf
		masked := head[1]&0x80 != 0
		n := uint64(head[1]&0x7f)
		if head[0]&0x70 != 0 || masked == p.upstream { return bad }
		control := op >= 8
		if control && (!fin || n > 125) { return bad }
		switch n {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(p.in, ext[:]); err != nil { return wireEvent{err:err} }
			n = uint64(binary.BigEndian.Uint16(ext[:]))
			if n < 126 { return bad }
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(p.in, ext[:]); err != nil { return wireEvent{err:err} }
			n = binary.BigEndian.Uint64(ext[:])
			if n < 65536 { return bad }
		}
		if n > wireFixtureCap || (!control && n > uint64(wireFixtureCap-len(p.pending))) { return bad }
		switch op {
		case 0: if !p.fragmented { return bad }
		case 1: if p.fragmented { return bad }
		case 8: if n == 1 { return bad }
		case 9,10:
		default: return bad
		}
		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(p.in, mask[:]); err != nil { return wireEvent{err:err} }
		}
		var payload []byte
		if !control && (p.fragmented || !fin) {
			at := len(p.pending)
			p.pending = append(p.pending, make([]byte, int(n))...)
			payload = p.pending[at:]
		} else {
			payload = make([]byte, int(n))
		}
		if _, err := io.ReadFull(p.in, payload); err != nil { return wireEvent{err:err} }
		if masked {
			for i := range payload { payload[i] ^= mask[i%4] }
		}
		switch {
		case control:
			return wireEvent{op:op,payload:payload}
		case !fin:
			p.fragmented = true
		default:
			if p.fragmented { payload, p.pending = p.pending, nil; p.fragmented = false }
			if !utf8.Valid(payload) { return bad }
			return wireEvent{op:1,payload:payload}
		}
	}
}

func (p *FixturePeer) write(op byte, payload []byte) error {
	if len(payload) > wireFixtureCap || (op >= 8 && len(payload) >125) { return errFixtureFrame }
	buf := []byte{0x80|op}
	flag := byte(0)
	if p.upstream { flag = 0x80 }
	switch n := len(payload); {
	case n <126: buf = append(buf,flag|byte(n))
	case n <65536: buf=binary.BigEndian.AppendUint16(append(buf,flag|126),uint16(n))
	default: buf=binary.BigEndian.AppendUint64(append(buf,flag|127),uint64(n))
	}
	if p.upstream {
		var mask [4]byte
		if _, err := rand.Read(mask[:]); err != nil { return err }
		buf = append(buf,mask[:]...)
		at := len(buf)
		buf = append(buf,payload...)
		for i := range payload { buf[at+i] ^= mask[i%4] }
	} else {
		buf = append(buf,payload...)
	}
	_ = p.SetWriteDeadline(time.Now().Add(5*time.Second))
	_, err := io.Copy(p.Conn,bytes.NewReader(buf))
	return err
}

// WriteFixtureText and ReadFixtureText are helpers for exercising the peer
// from synthetic clients and origins, not a general-purpose WS API.
func (p *FixturePeer) WriteFixtureText(payload []byte) error {
	if !utf8.Valid(payload) { return errFixtureFrame }
	return p.write(1,payload)
}

func (p *FixturePeer) ReadFixtureText() ([]byte,error) {
	for {
		ev := p.read()
		if ev.err != nil { return nil,ev.err }
		switch ev.op {
		case 1: return ev.payload,nil
		case 8: return nil,io.EOF
		case 9:
			if err := p.write(10,ev.payload); err != nil { return nil,err }
		}
	}
}
