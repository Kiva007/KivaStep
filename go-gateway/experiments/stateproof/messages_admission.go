package stateproof

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/messages"
)

var errMessagesNotInflight = errors.New("synthetic Messages reservation no longer inflight")

// messagesAdmission connects the Messages fixture to the same marked,
// temporary SQLite accounting authority as Chat. It does not start probes,
// retrieve provider credentials, or open an unmarked database.
type messagesAdmission struct{ state *ledger }

var _ messages.Admission = messagesAdmission{}

func messagesRejection(err error) error {
	var reject rejection
	if errors.As(err, &reject) {
		return chat.Reject{Status: reject.HTTP, Code: reject.Code}
	}
	return err
}

func (a messagesAdmission) Authenticate(ctx context.Context, token string) (chat.AdmissionMember, error) {
	if a.state == nil {
		return chat.AdmissionMember{}, errInput
	}
	id, limit, err := a.state.authenticateAdmission(ctx, token)
	return chat.AdmissionMember{ID: id, ConcurrencyLimit: limit}, messagesRejection(err)
}

func (a messagesAdmission) Reserve(ctx context.Context, req chat.AdmissionRequest) (string, error) {
	if a.state == nil {
		return "", errInput
	}
	id, err := a.state.reserve(ctx, reservation{
		member: req.MemberID, token: req.MemberToken, model: req.Model, credits: req.Hold,
	})
	return id, messagesRejection(err)
}

func (a messagesAdmission) FinalizeMessages(ctx context.Context, id string, result messages.Result) error {
	if a.state == nil || id == "" {
		return errInput
	}
	f, err := messagesFinal(result)
	if err != nil {
		return err
	}
	changed, err := a.state.finish(ctx, id, f)
	if err != nil {
		return err
	}
	if !changed {
		return errMessagesNotInflight
	}
	return nil
}

func storedMessagesCount(c messages.OptionalCount) *int64 {
	if c.Present {
		return &c.Value
	}
	return nil
}

func messagesFinal(result messages.Result) (final, error) {
	if !reasonPattern.MatchString(result.Reason) {
		return final{}, errInput
	}
	ttft := result.FirstFrameMS
	if result.Nonstream && result.Status != "released" {
		ttft = &result.LatencyMS // like the Python whole-response measurement
	}
	complete := result.SawStop && !result.Nonstream || result.WholeResponse && result.Nonstream
	f := final{status: result.Status, latencyMS: &result.LatencyMS, ttftMS: ttft,
		reason: &result.Reason, upstreamID: &result.UpstreamID}
	switch result.Status {
	case "settled":
		if !complete || result.Reason != "message_stop_usage" ||
			result.Usage == nil || result.Consumed == nil || result.CreditHundredths == nil {
			return final{}, errInput
		}
		counts, priced := result.Usage.ChatCounts()
		amount := *result.CreditHundredths
		if !priced || amount < 0 || amount > 100*integerMax || *result.Consumed != (amount+99)/100 {
			return final{}, errInput
		}
		f.prompt, f.completion, f.cached = &counts.Input, &counts.Output, &counts.CachedInput
		f.consumed = result.Consumed
		// SQLite's historical REAL is presentation, not the debit source.
		credits := float64(amount) / 100
		f.credits = &credits
	case "unknown", "released":
		if result.Consumed != nil || result.CreditHundredths != nil || result.Status == "released" && result.Usage != nil {
			return final{}, errInput
		}
		if u := result.Usage; u != nil {
			if !complete || result.Reason != "cache_creation_unpriced" {
				return final{}, errInput
			}
			input := u.UncachedInput
			if u.CacheRead.Present {
				input += u.CacheRead.Value
			}
			f.prompt, f.completion = &input, &u.Output
			f.cached = storedMessagesCount(u.CacheRead)
			f.cacheCreation = storedMessagesCount(u.CacheCreation)
			f.usageObserved = true
		}
		if d := result.Diagnostic; d != nil && d.Reason != nil && result.Status == "unknown" && result.Usage == nil {
			// Diagnostics come from the native parser's fixed codes only.
			// Merge at the final row boundary; existing Messages Route has
			// no separate timing JSON fields to splice in.
			value, err := json.Marshal(struct {
				Diagnostic *messages.Diagnostic `json:"msg_diag"`
			}{Diagnostic: d})
			if err != nil {
				return final{}, err
			}
			text := string(value)
			f.timing = &text
		}
	default:
		return final{}, errInput
	}
	return f, nil
}
