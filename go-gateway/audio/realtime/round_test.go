package realtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"testing"
)

const validUsage = `{"input_tokens":119,"output_tokens":12,"total_tokens":131,"input_token_details":{"cached_tokens":112}}`
const update = `{"type":"session.update","session":{"turn_detection":null,"modalities":["text","audio"]}}`
const create = `{"type":"response.create","response":{"max_output_tokens":5}}` // reservation estimate only

func done(status, usage string) []byte {
	return []byte(fmt.Sprintf(`{"type":"response.done","response":{"id":"resp_1","status":%q,"usage":%s}}`, status, usage))
}

func audioFrame(data []byte) []byte {
	return []byte(fmt.Sprintf(`{"type":"input_audio_buffer.append","audio":%q}`, base64.StdEncoding.EncodeToString(data)))
}

func configured(t *testing.T) *Round {
	t.Helper()
	r := new(Round)
	out, err := r.Client(context.Background(), []byte(update), nil)
	if err != nil || len(out) != 1 || string(out[0]) != update {
		t.Fatalf("configuration outbound=%d err=%v", len(out), err)
	}
	return r
}

func started(t *testing.T) *Round {
	t.Helper()
	r := configured(t)
	out, err := r.Client(context.Background(), []byte(create), func(context.Context, int64) error { return nil })
	if err != nil || len(out) != 1 || string(out[0]) != create {
		t.Fatalf("create outbound=%d err=%v", len(out), err)
	}
	return r
}

func TestRealtimeManualHoldAndTrustedUsage(t *testing.T) {
	ctx := context.Background()
	r := configured(t)
	audio := audioFrame(make([]byte, 336384)) // 7.008s of mono PCM16 at 24kHz.
	wantAudio := bytes.Clone(audio)
	commit := []byte(`{"type":"input_audio_buffer.commit"}`)
	for _, in := range [][]byte{audio, commit} {
		if out, err := r.Client(ctx, in, nil); len(out) != 0 || err != nil {
			t.Fatalf("audio escaped before reserve: out=%d err=%v", len(out), err)
		}
	}
	audio[0] = ' ' // private reserve buffer owns a copy
	var called int
	out, err := r.Client(ctx, []byte(create), func(_ context.Context, hold int64) error {
		called++
		if hold != 5845 { // (ceil(7.008*50)+64)*13 + 5*90
			t.Fatalf("hold=%d", hold)
		}
		return nil
	})
	if err != nil || called != 1 || len(out) != 3 || !bytes.Equal(out[0], wantAudio) ||
		!bytes.Equal(out[1], commit) || string(out[2]) != create || r.buffer != nil {
		t.Fatalf("buffer release err=%v calls=%d outbound=%d", err, called, len(out))
	}
	for _, in := range []string{
		`{"type":"response.created","response":{"id":"resp_1"}}`,
		`{"type":"response.audio_transcript.done","transcript":"synthetic example"}`,
		`{"type":"response.audio.done"}`,
	} {
		if d := r.Server([]byte(in)); d != nil {
			t.Fatalf("premature settlement: %+v", d)
		}
	}
	d := r.Server(done("completed", validUsage))
	if d == nil || d.State != "settled" || d.Reason != "complete_usage" || d.ResponseID != "resp_1" ||
		d.Credits == nil || *d.Credits != 1507 || d.Counts == nil ||
		*d.Counts != (Counts{Input:119, Output:12, Cached:112}) || !d.SawAudioDone || !d.SawTranscript {
		t.Fatalf("native settlement = %+v", d)
	}
	if r.Server(done("completed", validUsage)) != nil || r.End("client") != nil {
		t.Fatal("duplicate terminal produced another decision")
	}
}

func TestRealtimeReserveFailureNoAudioOrReplay(t *testing.T) {
	ctx := context.Background()
	r := configured(t)
	if out, err := r.Client(ctx, audioFrame([]byte{0, 0}), nil); err != nil || len(out) != 0 {
		t.Fatalf("unexpected append out=%d err=%v", len(out), err)
	}
	n := 0
	deny := func(_ context.Context, hold int64) error {
		n++
		if hold != 200000 {
			t.Fatalf("uncapped default hold=%d", hold)
		}
		return errors.New("synthetic lost reserve receipt")
	}
	if out, err := r.Client(ctx, []byte(`{"type":"response.create"}`), deny); len(out) != 0 ||
		!errors.Is(err, errReserve) || r.buffer != nil || r.started {
		t.Fatalf("ambiguous reserve leaked audio: out=%d err=%v", len(out), err)
	}
	if _, err := r.Client(ctx, []byte(create), deny); !errors.Is(err, errClosed) || n != 1 ||
		r.Server(done("completed", validUsage)) != nil || r.End("client") != nil {
		t.Fatal("failed reserve was replayed or produced a finish")
	}
}

func TestRealtimeInvalidClientEventsNeverReserve(t *testing.T) {
	for _, tc := range []struct{ body string; reason string }{
		{`{"type":"session.update","session":{"turn_detection":{"type":"server_vad"}}}`, "realtime_vad_unsupported"},
		{`{"type":"session.update","session":{"modalities":["audio"]}}`, "realtime_voice_output_unsupported"},
		{`{"type":"input_audio_buffer.append","audio":"not base64"}`, "realtime_invalid_audio"},
		{`{"type":"input_audio_buffer.append","audio":"AA=="}`, "realtime_invalid_audio"},
		{`{"type":"input_audio_buffer.commit"}`, "realtime_empty_audio"},
		{`{"type":"response.create","max_output_tokens":3,"response":{"max_output_tokens":4}}`, "realtime_invalid_output_limit"},
		{`{"type":"response.create","max_output_tokens":1.0}`, "realtime_invalid_output_limit"},
		{`{"type":"response.create","max_output_tokens":true}`, "realtime_invalid_output_limit"},
		{`{"type":"response.create","max_output_tokens":1000000000001}`, "realtime_invalid_output_limit"},
		{`{"type":"response.create","modalities":["audio"]}`, "realtime_voice_output_unsupported"},
	} {
		t.Run(tc.body, func(t *testing.T) {
			r := configured(t)
			out, err := r.Client(context.Background(), []byte(tc.body), func(context.Context, int64) error {
				t.Fatal("invalid request attempted a reserve"); return nil
			})
			if err != PolicyError(tc.reason) || len(out) != 0 || r.End("client") != nil {
				t.Fatalf("out=%d err=%v", len(out), err)
			}
		})
	}
	r := new(Round)
	if _, err := r.Client(context.Background(), []byte(create), nil); err != PolicyError("realtime_session_update_required") {
		t.Fatalf("create before configuration err=%v", err)
	}
}

func TestRealtimeCancelAndMalformedTerminalNeverDebit(t *testing.T) {
	for _, tc := range []struct{ name string; terminal []byte; reason string }{
		{"no_usage", done("completed", "null"), "realtime_done_no_usage"},
		{"no_cache_count", done("completed", `{"input_tokens":1,"output_tokens":2,"total_tokens":3}`), "realtime_usage_invalid"},
		{"invalid_cached", done("completed", `{"input_tokens":1,"output_tokens":2,"total_tokens":3,"cached_tokens":2}`), "realtime_usage_invalid"},
		{"conflicting_cache", done("completed", `{"input_tokens":1,"output_tokens":2,"total_tokens":3,"cached_tokens":0,"input_token_details":{"cached_tokens":1}}`), "realtime_usage_invalid"},
		{"bad_total", done("completed", `{"input_tokens":0,"output_tokens":2,"total_tokens":3}`), "realtime_usage_invalid"},
		{"cancelled", done("cancelled", validUsage), "realtime_response_not_completed"},
		{"incomplete", done("incomplete", validUsage), "realtime_response_not_completed"},
		{"failed", done("failed", validUsage), "realtime_response_not_completed"},
		{"cancel_event", []byte(`{"type":"response.cancelled"}`), "realtime_response_cancelled"},
		{"error_event", []byte(`{"type":"error","error":{"code":"test_only"}}`), "realtime_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := started(t)
			cancel := []byte(`{"type":"response.cancel"}`)
			out, err := r.Client(context.Background(), cancel, nil)
			if err != nil || len(out) != 1 || !bytes.Equal(out[0], cancel) {
				t.Fatalf("cancel out=%d err=%v", len(out), err)
			}
			d := r.Server(tc.terminal)
			if d == nil || d.State != "unknown" || d.Reason != tc.reason || d.Credits != nil || d.Counts != nil {
				t.Fatalf("bad disposition %+v", d)
			}
			if r.Server(done("completed", validUsage)) != nil || r.End("client") != nil {
				t.Fatal("late completion changed first terminal")
			}
		})
	}
	r := started(t)
	if r.Server([]byte(`{"type":"response.audio.done"}`)) != nil {
		t.Fatal("audio done alone settled")
	}
	if r.Server([]byte(`{"type":"response.done"`)) != nil {
		t.Fatal("truncated JSON settled")
	}
	d := r.End("client")
	if d == nil || d.State != "unknown" || d.Reason != "realtime_client_disconnect" || d.Credits != nil {
		t.Fatalf("disconnect disposition = %+v", d)
	}
}

func TestRealtimeUsageExactBoundaries(t *testing.T) {
	for _, tc := range []struct{ usage string; credits int64; ok bool }{
		{validUsage, 1507, true},
		{`{"input_tokens":1,"output_tokens":0,"total_tokens":1,"cached_tokens":0}`,13,true},
		{`{"input_tokens":1,"output_tokens":0,"total_tokens":1,"cached_tokens":1,"input_token_details":{"cached_tokens":1}}`,3,true},
		{`{"input_tokens":0,"output_tokens":3,"total_tokens":3}`,270,true},
		{`{"input_tokens":0,"output_tokens":0,"total_tokens":0}`,0,true},
		{`{"input_tokens":0,"output_tokens":2147483647,"total_tokens":2147483647}`,193273528230,true},
		{`{"input_tokens":0,"output_tokens":2147483648,"total_tokens":2147483648}`,0,false},
		{`{"input_tokens":0,"output_tokens":1.0,"total_tokens":1}`,0,false},
		{`{"input_tokens":0,"output_tokens":true,"total_tokens":1}`,0,false},
		{`{"input_tokens":0,"output_tokens":"1","total_tokens":1}`,0,false},
		{`{"input_tokens":0,"output_tokens":-1,"total_tokens":-1}`,0,false},
	} {
		c, ok := parseUsage([]byte(tc.usage))
		if ok != tc.ok || (ok && c.credits() != tc.credits) {
			t.Errorf("usage %s → accepted=%t credits=%d", tc.usage, ok, c.credits())
		}
	}
}
