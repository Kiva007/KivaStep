//go:build linux

package stateproof

import (
	"context"

	"github.com/Kiva007/KivaStep/go-gateway/audio/audiochat"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

// Audio Chat shares the runnable text routes' pre/post quota probes, durable
// dispatch intent and once-only terminal commit.
type fixtureAudioChatAdmission struct{ *probeRouteAdmission }

func (a fixtureAudioChatAdmission) ReserveAudioChat(ctx context.Context, r chat.AdmissionRequest) (string, error) {
	if a.state == nil || r.Model != audiochat.Model || r.Hold < 1 || r.Hold > audiochat.MaxHold {
		return "", errInput
	}
	return a.Reserve(ctx, r)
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
	return a.finish(ctx, id, f)
}
