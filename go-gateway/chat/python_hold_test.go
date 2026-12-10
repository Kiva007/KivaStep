package chat

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

const holdFixture = `{"model":"step-5","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"fixture only"}]}`

func TestPythonChatHoldGoldens(t *testing.T) {
	for _, tc := range []struct {
		name, input, wire string
		hold int64
		clientUsage bool
	}{
		{"absent", holdFixture, "", 1367, false},
		{"empty", holdFixture[:len(holdFixture)-1]+`,"stream_options":{}}`, "", 1507, false},
		{"false", holdFixture[:len(holdFixture)-1]+`,"stream_options":{"include_usage":false}}`, "", 1654, false},
		{"true", holdFixture[:len(holdFixture)-1]+`,"stream_options":{"include_usage":true}}`, "", 1647, true},
		{"unicode", strings.Replace(holdFixture, "fixture only", "中😀", 1), `"content":"\u4e2d\ud83d\ude00"`, 1409, false},
		{"html_literals", strings.Replace(holdFixture, "fixture only", "<&>", 1), `"content":"<&>"`, 1304, false},
		{"DEL", strings.Replace(holdFixture, "fixture only", "fixture only\x7f", 1), `"content":"fixture only\u007f"`, 1409, false},
		{"unpad_exp", holdFixture[:len(holdFixture)-1]+`,"fixture_num":1e-7}`, `"fixture_num":1e-07,`, 1507, false},
		{"pad_exp", holdFixture[:len(holdFixture)-1]+`,"fixture_num":1e-07}`, `"fixture_num":1e-07,`, 1507, false},
		{"exp_integral", holdFixture[:len(holdFixture)-1]+`,"fixture_num":1e0}`, `"fixture_num":1.0,`, 1493, false},
		{"decimal_integral", holdFixture[:len(holdFixture)-1]+`,"fixture_num":1.00}`, `"fixture_num":1.0,`, 1493, false},
		{"exact_integer", holdFixture[:len(holdFixture)-1]+`,"fixture_num":9007199254740993}`, `"fixture_num":9007199254740993,`, 1584, false},
		{"nested_duplicate", strings.Replace(holdFixture, `"content":"fixture only"`, `"content":"discard", "cont\u0065nt":"fixture only"`, 1), `"content":"fixture only"`, 1367, false},
		{"alias", strings.Replace(holdFixture, `"max_tokens"`, `"max_completion_tokens"`, 1), `"max_tokens":5,`, 1367, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, reject := validate([]byte(tc.input), nil)
			if reject.Status != 0 || got.hold != tc.hold || got.usage != tc.clientUsage {
				t.Fatalf("got hold=%d usage=%t reject=%+v, want %d %t", got.hold, got.usage, reject, tc.hold, tc.clientUsage)
			}
			if !json.Valid(got.body) || !bytes.Contains(got.body, []byte(`"stream_options":{"include_usage":true}`)) {
				t.Fatalf("invalid wire or missing forced usage: %s", got.body)
			}
			if !bytes.Contains(got.body, []byte(tc.wire)) {
				t.Fatalf("wire missing %s: %s", tc.wire, got.body)
			}
		})
	}
}

func TestPythonChatHoldOutputLimitsAndMalformedJSON(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		wantLimit string
		hold int64
	}{
		{"default", strings.Replace(holdFixture, `"max_tokens":5,`, "", 1), `"max_tokens":7,`, 1407},
		{"explicit_null", strings.Replace(holdFixture, `"max_tokens":5`, `"max_tokens":null`, 1), "", 200000},
		{"alias_null", strings.Replace(holdFixture, `"max_tokens":5`, `"max_completion_tokens":null`, 1), "", 200000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, reject := validate([]byte(tc.input), map[string]int64{"step-5":7})
			if reject.Status != 0 || got.hold != tc.hold {
				t.Fatalf("got hold=%d reject=%+v want %d", got.hold, reject, tc.hold)
			}
			if (tc.wantLimit == "" && bytes.Contains(got.body, []byte(`"max_tokens":`))) ||
				(tc.wantLimit != "" && !bytes.Contains(got.body, []byte(tc.wantLimit))) ||
				bytes.Contains(got.body, []byte(`"max_completion_tokens":`)) {
				t.Fatalf("invalid forwarded limit: %s", got.body)
			}
		})
	}
	for _, input := range []string{
		strings.Replace(holdFixture, "fixture only", "\xff", 1),
		holdFixture[:len(holdFixture)-1]+`,"overflow":1e999}`,
	} {
		if _, reject := validate([]byte(input), nil); reject != (Reject{400, "invalid_json"}) {
			t.Fatal("expected explicit malformed JSON rejection")
		}
	}
	got, reject := validate([]byte(strings.Replace(holdFixture, "fixture only", `\ud800`, 1)), nil)
	if reject.Status != 0 || !bytes.Contains(got.body, []byte(`"content":"\ud800"`)) {
		t.Fatal("escaped lone surrogate was not retained on wire")
	}
}
