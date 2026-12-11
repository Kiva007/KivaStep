package realtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

const (
	defaultOutputLimit = 32_000
	maxOutputLimit = 1_000_000_000_000 // pinned ledger INT_MAX_BUDGET
	maxHoldCredits = 200_000
	maxAudioBase64 = 4_000_000
	maxAudioBytes = 60 * 24000 * 2
	maxBufferedBytes = 5 << 20 // also bound JSON overhead, not just audio
	maxBufferedFrames = 4096
)

// PolicyError contains only a constant code; it never embeds input or an
// upstream error body.
type PolicyError string

func (e PolicyError) Error() string { return string(e) }

var (
	errClosed = errors.New("realtime session closed")
	errReserve = errors.New("realtime reserve not acknowledged")
)

// Reserve durably reserves credits and returns once the hold is acknowledged.
// On any error, including a lost acknowledgment, all buffered audio is dropped
// and no create is returned. Do not call it again for that request.
type Reserve func(context.Context, int64) error

// Decision is an isolated finish instruction, not an actual debit. A relay
// must persist it once before reporting settlement downstream. Credits and
// Counts are nil for unknown outcomes.
type Decision struct {
	State, Reason, ResponseID string
	Credits *int64
	Counts *Counts
	Events int
	SawAudioDone, SawTranscript bool
}

// Round serializes one manual, VAD-off round. Drive methods from a single
// event loop (not concurrent goroutines). Never replay an outbound plan after
// an uncertain transport write. A zero value is ready for a session.update.
type Round struct {
	configured, started, stopped, finished bool
	buffer [][]byte
	audioBytes, base64Bytes, wireBytes int
	clientFailure, responseID string
	events int
	audioDone, transcript bool
}

func (s *Round) drop() {
	s.buffer = nil
	s.audioBytes, s.base64Bytes, s.wireBytes = 0, 0, 0
}

func voiceOnly(raw json.RawMessage) bool {
	var mods []string
	return json.Unmarshal(raw, &mods) == nil && len(mods) == 1 && mods[0] == "audio"
}

func sessionError(raw json.RawMessage) PolicyError {
	session, ok := decode(raw)
	if !ok {
		return "realtime_invalid_session"
	}
	td, _ := decode(session["turn_detection"])
	if str(td["type"]) == "server_vad" {
		return "realtime_vad_unsupported"
	}
	if voiceOnly(session["modalities"]) {
		return "realtime_voice_output_unsupported"
	}
	return ""
}

func outputLimit(msg object) (int64, bool) {
	nested, _ := decode(msg["response"])
	out := int64(defaultOutputLimit)
	explicit := false
	for _, v := range []json.RawMessage{msg["max_output_tokens"], nested["max_output_tokens"]} {
		if absent(v) {
			continue
		}
		n, ok := integer(v, 1, maxOutputLimit)
		if !ok || (explicit && n != out) {
			return 0, false
		}
		out, explicit = n, true
	}
	return out, true
}

// 48000 PCM bytes/s at 50 tokens/s → ceil(bytes/960), no floating drift.
// Hold cap and requested output are admission estimates, never enforced caps
// on upstream output or on the resulting valid terminal debit.
func holdCredits(audioBytes int, limit int64) int64 {
	input := int64((audioBytes+959)/960 + 64)
	return min(input*13+limit*90, maxHoldCredits)
}

func (s *Round) bufferFrame(raw []byte) bool {
	if len(s.buffer) >= maxBufferedFrames || len(raw) > maxBufferedBytes-s.wireBytes {
		return false
	}
	s.buffer = append(s.buffer, slices.Clone(raw))
	s.wireBytes += len(raw)
	return true
}

// Client returns new outbound text frames to write exactly once in order.
// nil frames means strictly no outbound write for that input. Errors terminate
// the session; call End to obtain an unknown finish if already reserved.
// Frames are copied or transferred, so input byte reuse cannot mutate them.
func (s *Round) Client(ctx context.Context, raw []byte, reserve Reserve) ([][]byte, error) {
	if s.stopped {
		return nil, errClosed
	}
	fail := func(code PolicyError) ([][]byte, error) {
		s.clientFailure = code.Error()
		s.stopped = true
		s.drop()
		return nil, code
	}
	msg, ok := decode(raw)
	if !ok {
		return fail("realtime_invalid_json")
	}
	t := str(msg["type"])
	if !s.configured && t != "session.update" {
		return fail("realtime_session_update_required")
	}
	switch t {
	case "session.update":
		if err := sessionError(msg["session"]); err != "" {
			return fail(err)
		}
		s.configured = true
	case "input_audio_buffer.append", "input_audio_buffer.commit", "input_audio_buffer.clear":
		if s.started {
			return fail("realtime_buffer_after_round")
		}
		switch t {
		case "input_audio_buffer.clear":
			s.drop()
			return nil, nil
		case "input_audio_buffer.commit":
			if s.audioBytes == 0 {
				return fail("realtime_empty_audio")
			}
		case "input_audio_buffer.append":
			audio := str(msg["audio"])
			if audio == "" || strings.ContainsAny(audio, "\r\n") {
				return fail("realtime_invalid_audio")
			}
			if len(audio) > maxAudioBase64-s.base64Bytes {
				return fail("realtime_audio_too_large")
			}
			decoded, err := base64.StdEncoding.DecodeString(audio)
			if err != nil || len(decoded) == 0 || len(decoded)%2 != 0 {
				return fail("realtime_invalid_audio")
			}
			if len(decoded) > maxAudioBytes-s.audioBytes {
				return fail("realtime_audio_too_long")
			}
			s.base64Bytes += len(audio)
			s.audioBytes += len(decoded)
		}
		if !s.bufferFrame(raw) {
			return fail("realtime_audio_too_large")
		}
		return nil, nil
	case "response.create":
		if s.started {
			return fail("realtime_multi_round_unsupported")
		}
		if voiceOnly(msg["modalities"]) {
			return fail("realtime_voice_output_unsupported")
		}
		limit, ok := outputLimit(msg)
		if !ok {
			return fail("realtime_invalid_output_limit")
		}
		if reserve == nil || reserve(ctx, holdCredits(s.audioBytes, limit)) != nil {
			// The embedding relay retains typed budget status at its own
			// reserve boundary; do not emit a backend error string.
			s.stopped = true
			s.drop()
			return nil, errReserve
		}
		s.started = true
		frames := append(s.buffer, slices.Clone(raw))
		s.drop()
		return frames, nil
	case "response.cancel":
		if !s.started {
			return nil, nil
		}
	case "conversation.item.create", "conversation.item.delete":
	default:
		return fail("realtime_unknown_event")
	}
	return [][]byte{slices.Clone(raw)}, nil
}

func (s *Round) decision(reason string) *Decision {
	if !s.started || s.finished {
		return nil
	}
	s.finished, s.stopped = true, true
	return &Decision{State: "unknown", Reason: reason, ResponseID: s.responseID,
		Events: s.events, SawAudioDone: s.audioDone, SawTranscript: s.transcript}
}

// Server observes a decoded text WebSocket message and returns one terminal
// decision when appropriate. Unknown events or malformed JSON are not proof
// of usage. A relay must stop on a non-nil decision and persist it before
// emitting its settlement event; this helper cannot write the ledger itself.
func (s *Round) Server(raw []byte) *Decision {
	if !s.started || s.stopped {
		return nil
	}
	obj, ok := decode(raw)
	if !ok {
		return nil
	}
	s.events++
	switch str(obj["type"]) {
	case "response.created":
		resp, _ := decode(obj["response"])
		id := safeID(str(resp["id"]))
		if id == "" {
			id = safeID(str(obj["id"]))
		}
		if id != "" {
			s.responseID = id
		}
	case "response.audio.done":
		s.audioDone = true
	case "response.audio_transcript.done", "conversation.item.input_audio_transcription.completed":
		s.transcript = true
	case "error":
		return s.decision("realtime_error")
	case "response.cancelled":
		return s.decision("realtime_response_cancelled")
	case "response.done":
		resp, _ := decode(obj["response"])
		if id := safeID(str(resp["id"])); id != "" {
			s.responseID = id
		}
		if str(resp["status"]) != "completed" {
			return s.decision("realtime_response_not_completed")
		}
		if absent(resp["usage"]) {
			return s.decision("realtime_done_no_usage")
		}
		counts, ok := parseUsage(resp["usage"])
		if !ok {
			return s.decision("realtime_usage_invalid")
		}
		out := s.decision("complete_usage")
		credits := counts.credits()
		out.State, out.Credits, out.Counts = "settled", &credits, &counts
		return out
	}
	return nil
}

// End resolves a lost/incomplete session without manufacturing usage. It
// cannot override a terminal decision, including an already observed cancel.
func (s *Round) End(peer string) *Decision {
	s.stopped = true
	s.drop()
	if s.clientFailure != "" {
		return s.decision(s.clientFailure)
	}
	switch peer {
	case "client":
		return s.decision("realtime_client_disconnect")
	case "timeout":
		return s.decision("realtime_session_timeout")
	default:
		return s.decision("realtime_no_done")
	}
}
