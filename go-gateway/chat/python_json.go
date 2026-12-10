package chat

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"unicode/utf8"
)

var errChatJSON = errors.New("invalid Chat JSON")

// pythonChatObject keeps normalized JSON property names (without their outer
// quotes) and values. Field names used by Chat validation are plain ASCII.
// Keeping the escaped spelling for other keys prevents Go's string decoder
// from conflating escaped lone surrogates with U+FFFD.
func pythonChatObject(raw []byte) (map[string]json.RawMessage, error) {
	raw, err := pythonChatUTF8(raw)
	if err != nil || !json.Valid(raw) {
		return nil, errChatJSON
	}
	p := compactChatJSON{raw: raw}
	p.whitespace()
	if p.raw[p.i] != '{' {
		return nil, nil
	}
	entries, err := p.fields(0)
	if err != nil {
		return nil, err
	}
	obj := make(map[string]json.RawMessage, len(entries))
	for key, f := range entries {
		obj[key] = p.out[f.value:f.end]
	}
	return obj, nil
}

// pythonChatUTF8 mirrors CPython json.detect_encoding for bytes. It converts
// wide encodings to UTF-8, retaining encoded surrogate code points for the
// string canonicalizer, as json.loads(bytes) uses the surrogatepass handler.
func pythonChatUTF8(raw []byte) ([]byte, error) {
	var width int
	var order binary.ByteOrder
	is := func(prefix ...byte) bool { return bytes.HasPrefix(raw, prefix) }

	switch {
	case is(0, 0, 0xfe, 0xff):
		width, order, raw = 4, binary.BigEndian, raw[4:]
	case is(0xff, 0xfe, 0, 0):
		width, order, raw = 4, binary.LittleEndian, raw[4:]
	case is(0xfe, 0xff):
		width, order, raw = 2, binary.BigEndian, raw[2:]
	case is(0xff, 0xfe):
		width, order, raw = 2, binary.LittleEndian, raw[2:]
	case is(0xef, 0xbb, 0xbf):
		raw = raw[3:]
	case len(raw) >= 4:
		if raw[0] == 0 {
			width, order = 4, binary.BigEndian
			if raw[1] != 0 {
				width = 2
			}
		} else if raw[1] == 0 {
			width, order = 4, binary.LittleEndian
			if raw[2] != 0 || raw[3] != 0 {
				width = 2
			}
		}
	case len(raw) == 2:
		if raw[0] == 0 {
			width, order = 2, binary.BigEndian
		} else if raw[1] == 0 {
			width, order = 2, binary.LittleEndian
		}
	}
	if width == 0 {
		if !utf8.Valid(raw) {
			for i := 0; i < len(raw); {
				r, n := decodeChatRune(raw[i:])
				if r == utf8.RuneError && n == 1 {
					return nil, errChatJSON
				}
				i += n
			}
		}
		return raw, nil
	}
	if len(raw)%width != 0 {
		return nil, errChatJSON
	}
	out := make([]byte, 0, len(raw)/width)
	for len(raw) != 0 {
		var code uint32
		if width == 4 {
			code = order.Uint32(raw)
			raw = raw[4:]
			if code > utf8.MaxRune {
				return nil, errChatJSON
			}
		} else {
			code = uint32(order.Uint16(raw))
			raw = raw[2:]
			if code >= 0xd800 && code <= 0xdbff && len(raw) != 0 {
				lo := uint32(order.Uint16(raw))
				if lo >= 0xdc00 && lo <= 0xdfff {
					code = 0x10000 + ((code - 0xd800) << 10) + (lo - 0xdc00)
					raw = raw[2:]
				}
			}
		}
		if code >= 0xd800 && code <= 0xdfff {
			out = append(out, byte(0xe0|(code>>12)), byte(0x80|((code>>6)&63)), byte(0x80|(code&63)))
		} else {
			out = utf8.AppendRune(out, rune(code))
		}
	}
	return out, nil
}

func decodeChatRune(raw []byte) (rune, int) {
	// unicode/utf8 deliberately rejects surrogate code points. Accept
	// exactly their three-byte spelling, not other invalid sequences.
	if len(raw) >= 3 && raw[0] == 0xed && raw[1] >= 0xa0 && raw[1] <= 0xbf &&
		raw[2] >= 0x80 && raw[2] <= 0xbf {
		return (rune(raw[0]&15) << 12) | (rune(raw[1]&63) << 6) | rune(raw[2]&63), 3
	}
	return utf8.DecodeRune(raw)
}

// rawChatObject serializes normalized keys/values without encoding/json's
// HTML escaping. An object key's order does not affect the hold.
func rawChatObject(obj map[string]json.RawMessage) []byte {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]byte, 1, rawChatObjectSize(obj))
	out[0] = '{'
	for j, k := range keys {
		if j > 0 {
			out = append(out, ',')
		}
		out = append(out, '"')
		out = append(out, k...)
		out = append(out, '"', ':')
		out = append(out, obj[k]...)
	}
	return append(out, '}')
}

func rawChatObjectSize(obj map[string]json.RawMessage) int {
	size := 2
	for k, v := range obj {
		size += 3 + len(k) + len(v)
	}
	if len(obj) > 0 {
		size += len(obj) - 1
	}
	return size
}

type chatJSONField struct {
	start, value, end int
}

type compactChatJSON struct {
	raw, out []byte
	i        int
}

func (p *compactChatJSON) whitespace() {
	for p.i < len(p.raw) {
		switch p.raw[p.i] {
		case ' ', '\t', '\r', '\n':
			p.i++
		default:
			return
		}
	}
}

func (p *compactChatJSON) fields(depth int) (map[string]chatJSONField, error) {
	// The input has been structurally checked by json.Valid. This separate
	// ceiling keeps recursion bounded near the pinned Python JSON parser.
	if depth >= 1000 {
		return nil, errChatJSON
	}
	entries := make(map[string]chatJSONField)
	p.i++ // {
	p.whitespace()
	if p.raw[p.i] == '}' {
		p.i++
		return entries, nil
	}
	for {
		p.out = append(p.out, ',')
		start := len(p.out)
		p.string()
		key := string(p.out[start+1 : len(p.out)-1])
		p.whitespace()
		p.i++ // :
		p.out = append(p.out, ':')
		value := len(p.out)
		if err := p.value(depth + 1); err != nil {
			return nil, err
		}
		entries[key] = chatJSONField{start, value, len(p.out)}
		p.whitespace()
		if p.raw[p.i] == '}' {
			p.i++
			return entries, nil
		}
		p.i++ // ,
		p.whitespace()
	}
}

func (p *compactChatJSON) value(depth int) error {
	if depth >= 1000 {
		return errChatJSON
	}
	p.whitespace()
	switch p.raw[p.i] {
	case '{':
		p.out = append(p.out, '{')
		start := len(p.out)
		fields, err := p.fields(depth)
		if err != nil {
			return err
		}
		// Pack the retained members in source order without moving unread
		// spans. Python accepts duplicate names, with the last value winning.
		ordered := make([]chatJSONField, 0, len(fields))
		for _, f := range fields {
			ordered = append(ordered, f)
		}
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].start < ordered[j].start })
		// Every parsed member has a leading comma slot. Compact in
		// place; writes never overtake source spans in this order.
		dst := start
		for j, f := range ordered {
			if j > 0 {
				p.out[dst] = ','
				dst++
			}
			dst += copy(p.out[dst:], p.out[f.start:f.end])
		}
		p.out = p.out[:dst]
		p.out = append(p.out, '}')
	case '[':
		p.out = append(p.out, '[')
		p.i++
		p.whitespace()
		for p.raw[p.i] != ']' {
			if err := p.value(depth + 1); err != nil {
				return err
			}
			p.whitespace()
			if p.raw[p.i] == ',' {
				p.out = append(p.out, ',')
				p.i++
				p.whitespace()
			}
		}
		p.out = append(p.out, ']')
		p.i++
	case '"':
		p.string()
	case 't', 'f', 'n':
		n := 4
		if p.raw[p.i] == 'f' {
			n = 5
		}
		p.out = append(p.out, p.raw[p.i:p.i+n]...)
		p.i += n
	default:
		start := p.i
		for p.i < len(p.raw) && bytes.IndexByte([]byte("0123456789.eE+-"), p.raw[p.i]) >= 0 {
			p.i++
		}
		number := p.raw[start:p.i]
		if bytes.IndexAny(number, ".eE") < 0 {
			// Python's default (3.11+) integer conversion safety ceiling.
			if len(bytes.TrimPrefix(number, []byte{'-'})) > 4300 {
				return errChatJSON
			}
			if bytes.Equal(number, []byte("-0")) {
				number = number[1:]
			}
			p.out = append(p.out, number...)
			return nil
		}
		f, err := strconv.ParseFloat(string(number), 64)
		if err != nil {
			return errChatJSON
		}
		// Python repr uses fixed notation for exponents from -4 through
		// 15, even for integral floats (which retain ".0").
		scientific := strconv.FormatFloat(f, 'e', -1, 64)
		expAt := bytes.IndexByte([]byte(scientific), 'e')
		exp, _ := strconv.Atoi(scientific[expAt+1:])
		if exp >= -4 && exp < 16 {
			fixed := strconv.FormatFloat(f, 'f', -1, 64)
			p.out = append(p.out, fixed...)
			if bytes.IndexByte([]byte(fixed), '.') < 0 {
				p.out = append(p.out, '.', '0')
			}
		} else {
			p.out = append(p.out, scientific...)
		}
	}
	return nil
}

func (p *compactChatJSON) string() {
	p.out = append(p.out, '"')
	p.i++
	for p.raw[p.i] != '"' {
		var r rune
		if p.raw[p.i] == '\\' {
			p.i++
			c := p.raw[p.i]
			p.i++
			switch c {
			case 'u':
				hex, _ := strconv.ParseUint(string(p.raw[p.i:p.i+4]), 16, 16)
				r = rune(hex)
				p.i += 4
			case 'b':
				r = '\b'
			case 'f':
				r = '\f'
			case 'n':
				r = '\n'
			case 'r':
				r = '\r'
			case 't':
				r = '\t'
			default:
				r = rune(c)
			}
		} else {
			var n int
			r, n = decodeChatRune(p.raw[p.i:])
			p.i += n
		}
		p.out = appendChatASCIIRune(p.out, r)
	}
	p.i++
	p.out = append(p.out, '"')
}

func appendChatASCIIRune(dst []byte, r rune) []byte {
	switch r {
	case '"', '\\':
		return append(dst, '\\', byte(r))
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	}
	if r >= 0x20 && r < 0x7f {
		return append(dst, byte(r))
	}
	if r > 0xffff {
		r -= 0x10000
		dst = appendChatASCIIRune(dst, 0xd800+(r>>10))
		r = 0xdc00 + (r & 0x3ff)
	}
	const hex = "0123456789abcdef"
	return append(dst, '\\', 'u', hex[(r>>12)&15], hex[(r>>8)&15], hex[(r>>4)&15], hex[r&15])
}
