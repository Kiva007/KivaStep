//go:build linux

package stateproof

import (
	"context"

	"github.com/Kiva007/KivaStep/go-gateway/audio/audiochat"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// The runnable audio fixture records durable intent before the model POST
// and does not retry an ambiguous reservation, arm, or settlement.
type fixtureAudioChatAdmission struct{ audioAdmission }

func (a fixtureAudioChatAdmission) ReserveAudioChat(ctx context.Context, r chat.AdmissionRequest) (string, error) {
	if a.state == nil || r.Model != audiochat.Model || r.Hold < 1 || r.Hold > audiochat.MaxHold {
		return "", errInput
	}
	id, err := a.state.reserveMode(ctx, reservation{
		member: r.MemberID, token: r.MemberToken, model: r.Model, credits: r.Hold,
	}, true)
	if err != nil {
		return "", messagesRejection(err)
	}
	permit, err := a.state.armDispatch(ctx, id)
	if err != nil {
		return "", err
	}
	if !permit.take(id) {
		return "", errDispatchPhase
	}
	return id, nil
}

func (a fixtureAudioChatAdmission) FinalizeAudioChat(ctx context.Context, id string, o audiochat.Outcome) error {
	f := final{status: o.Status, reason: &o.Reason, latencyMS: &o.LatencyMS, ttftMS: &o.LatencyMS}
	if o.UpstreamID != "" {
		f.upstreamID = &o.UpstreamID
	}
	if o.Status == "settled" {
		if o.Usage == nil || o.Credits == nil || *o.Credits < 0 || *o.Credits > integerMax {
			return errInput
		}
		price := float64(*o.Credits)
		f.consumed, f.credits = o.Credits, &price
		f.prompt, f.completion, f.cached = &o.Usage.Input, &o.Usage.Output, o.Usage.Cached
	} else if o.Usage != nil || o.Credits != nil {
		return errInput
	}
	applied, err := a.state.finish(ctx, id, f)
	if err != nil {
		return err
	}
	if !applied {
		return errAudioNotInflight
	}
	return nil
}
