package stateproof

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// audioAdmission is the temporary SQLite adapter shared by isolated ASR
// and TTS handlers. It deliberately has no upstream, scheduler, or live
// data-directory selector; it receives the already-marked synthetic ledger.
type audioAdmission struct{ state *ledger }

var (
	_ asr.Admission = audioAdmission{}
	_ tts.Ledger    = audioAdmission{}
	errAudioNotInflight = errors.New("synthetic audio reservation no longer inflight")
)

const (
	audioASRRate = 16000
	audioASRSecondCredits = 125
	audioASRMaxSeconds = 60
	audioTTSMaxChars = 1000
)

func (a audioAdmission) Authenticate(ctx context.Context, key string) (chat.AdmissionMember, error) {
	return (messagesAdmission{state: a.state}).Authenticate(ctx, key)
}

func (a audioAdmission) ReserveASR(ctx context.Context, r chat.AdmissionRequest) (string, error) {
	if r.Model != asr.Model || r.Hold < audioASRSecondCredits ||
		r.Hold > audioASRMaxSeconds*audioASRSecondCredits || r.Hold%audioASRSecondCredits != 0 {
		return "", errInput
	}
	return a.reserve(ctx, r, nil)
}

func (a audioAdmission) ReserveTTS(ctx context.Context, r tts.Reservation) (string, error) {
	if r.Model != tts.Model || r.Hold < tts.CreditsPerChar ||
		r.Hold > audioTTSMaxChars*tts.CreditsPerChar || r.Hold%tts.CreditsPerChar != 0 {
		return "", errInput
	}
	return a.reserve(ctx, r.AdmissionRequest, &r.ClientUA)
}

func (a audioAdmission) reserve(ctx context.Context, r chat.AdmissionRequest, ua *string) (string, error) {
	if a.state == nil {
		return "", errInput
	}
	id, err := a.state.reserveMode(ctx, reservation{
		member: r.MemberID, token: r.MemberToken, model: r.Model, credits: r.Hold, client: ua,
	}, true)
	if err != nil {
		return "", messagesRejection(err)
	}
	// Hold is durable first. Never give the handler an ID unless arming
	// succeeded and we consumed the sole send permit. A lost arm ACK is not
	// permission to replay; the send_intent stays available to recovery.
	permit, err := a.state.armDispatch(ctx, id)
	if err != nil {
		return "", err
	}
	if !permit.take(id) {
		return "", errDispatchPhase
	}
	return id, nil
}

func (a audioAdmission) FinalizeASR(ctx context.Context, id string, r asr.Result) error {
	if r.Samples < 1 || r.Samples > audioASRRate*audioASRMaxSeconds ||
		r.SecondsBilled != (r.Samples+audioASRRate-1)/audioASRRate {
		return errInput
	}
	if r.Status == "settled" {
		if r.Reason != "asr_complete" || r.Credits == nil || *r.Credits != r.SecondsBilled*audioASRSecondCredits {
			return errInput
		}
	} else if r.Credits != nil {
		return errInput
	}
	timing := struct {
		Samples int64 `json:"asr_samples"`
		Seconds int64 `json:"asr_seconds_billed"`
	}{r.Samples, r.SecondsBilled}
	return a.finish(ctx, id, r.Status, r.Reason, r.SecondsBilled*audioASRSecondCredits,
		r.Consumed, &r.LatencyMS, &r.TTFTMS, timing)
}

func (a audioAdmission) FinalizeTTS(ctx context.Context, id string, r tts.Outcome) error {
	if r.Chars < 0 || r.Chars > audioTTSMaxChars ||
		r.Chars == 0 && !(r.Status == "released" && r.Reason == "upstream_key_missing") ||
		r.Status == "settled" && r.Reason != "tts_complete" {
		return errInput
	}
	var timing any
	if r.Chars != 0 {
		timing = struct {
			Chars int `json:"tts_chars"`
		}{r.Chars}
	}
	return a.finish(ctx, id, r.Status, r.Reason, int64(r.Chars)*tts.CreditsPerChar,
		r.Consumed, &r.LatencyMS, r.TTFTMS, timing)
}

func (a audioAdmission) finish(ctx context.Context, id, status, reason string, price int64,
	consumed, latency, ttft *int64, timing any) error {
	if a.state == nil || id == "" || !reasonPattern.MatchString(reason) {
		return errInput
	}
	f := final{status: status, reason: &reason, latencyMS: latency, ttftMS: ttft}
	switch status {
	case "settled":
		if consumed == nil || *consumed != price || price < 1 || price > integerMax {
			return errInput
		}
		// SQLite REAL is a presentation field, not the debit. Audio routes
		// have character/duration evidence, not language model token counts.
		credits := float64(price)
		f.consumed, f.credits = &price, &credits
	case "unknown", "released":
		if consumed != nil {
			return errInput
		}
	default:
		return errInput
	}
	if timing != nil {
		raw, err := json.Marshal(timing)
		if err != nil {
			return err
		}
		stored := string(raw)
		f.timing = &stored
	}
	ok, err := a.state.finish(ctx, id, f)
	if err != nil {
		return err
	}
	if !ok {
		return errAudioNotInflight
	}
	return nil
}
