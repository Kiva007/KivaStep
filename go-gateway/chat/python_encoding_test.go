package chat

import (
	"bytes"
	"encoding/binary"
	"testing"
	"unicode/utf16"
)

func encodeWideChatFixture(t *testing.T, width int, order binary.ByteOrder, bom []byte, content ...rune) []byte {
	t.Helper()
	const marker = "fixture only"
	prefix, suffix, found := bytes.Cut([]byte(holdFixture), []byte(marker))
	if !found {
		t.Fatal("fixture text marker missing")
	}
	var input []rune
	input = append(input, []rune(string(prefix))...)
	input = append(input, content...)
	input = append(input, []rune(string(suffix))...)
	out := append([]byte(nil), bom...)
	var scratch [4]byte
	for _, cp := range input {
		if width == 4 {
			order.PutUint32(scratch[:], uint32(cp))
			out = append(out, scratch[:]...)
		} else if cp > 0xffff {
			hi, lo := utf16.EncodeRune(cp)
			order.PutUint16(scratch[:], uint16(hi))
			order.PutUint16(scratch[2:], uint16(lo))
			out = append(out, scratch[:]...)
		} else {
			// A literal unpaired surrogate exercises CPython surrogatepass
			// rather than an ASCII JSON escape spelling.
			order.PutUint16(scratch[:], uint16(cp))
			out = append(out, scratch[:2]...)
		}
	}
	return out
}

func TestPythonChatHoldWideEncoding(t *testing.T) {
	for _, enc := range []struct {
		name  string
		width int
		order binary.ByteOrder
		bom   []byte
	}{
		{"utf16le", 2, binary.LittleEndian, []byte{0xff, 0xfe}},
		{"utf16be", 2, binary.BigEndian, []byte{0xfe, 0xff}},
		{"utf32le", 4, binary.LittleEndian, []byte{0xff, 0xfe, 0, 0}},
		{"utf32be", 4, binary.BigEndian, []byte{0, 0, 0xfe, 0xff}},
	} {
		t.Run(enc.name, func(t *testing.T) {
			for _, mode := range []struct {
				name string
				bom  []byte
			}{{"no_bom", nil}, {"bom", enc.bom}} {
				t.Run(mode.name, func(t *testing.T) {
					for _, v := range []struct {
						text []rune
						wire string
						hold int64
					}{
						{[]rune{'中', '😀'}, `"content":"\u4e2d\ud83d\ude00"`, 1409},
						{[]rune{0xd800}, `"content":"\ud800"`, 1325},
					} {
						raw := encodeWideChatFixture(t, enc.width, enc.order, mode.bom, v.text...)
						got, reject := validate(raw, nil)
						if reject.Status != 0 || got.hold != v.hold || !bytes.Contains(got.body, []byte(v.wire)) {
							t.Fatalf("got hold=%d reject=%+v body=%s", got.hold, reject, got.body)
						}
					}
				})
			}
		})
	}
}

func TestPythonChatHoldSurrogatePassAndMalformedEncoding(t *testing.T) {
	for _, bom := range [][]byte{nil, {0xef, 0xbb, 0xbf}} {
		for _, v := range []struct {
			text []byte
			wire string
			hold int64
		}{
			{[]byte("中😀"), `"content":"\u4e2d\ud83d\ude00"`, 1409},
			{[]byte{0xed, 0xa0, 0x80}, `"content":"\ud800"`, 1325},
		} {
			in := append(append([]byte(nil), bom...), bytes.Replace([]byte(holdFixture), []byte("fixture only"), v.text, 1)...)
			got, reject := validate(in, nil)
			if reject.Status != 0 || got.hold != v.hold || !bytes.Contains(got.body, []byte(v.wire)) {
				t.Fatalf("got hold=%d reject=%+v body=%s", got.hold, reject, got.body)
			}
		}
	}
	for _, in := range [][]byte{
		{0xff, 0xfe, 0x7b},
		{0, 0, 0xfe, 0xff, 0, 0x11, 0, 0},
		bytes.Replace([]byte(holdFixture), []byte("fixture only"), []byte{0xed, 0x80}, 1),
		bytes.Replace([]byte(holdFixture), []byte("fixture only"), []byte{0xc0, 0x80}, 1),
	} {
		if _, reject := validate(in, nil); reject != (Reject{400, "invalid_json"}) {
			t.Fatalf("malformed encoding: unexpected result %+v", reject)
		}
	}
}
