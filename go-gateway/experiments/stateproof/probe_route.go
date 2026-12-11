package stateproof

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
	"github.com/Kiva007/KivaStep/go-gateway/messages"
	"github.com/Kiva007/KivaStep/go-gateway/probe"
)

var errProbeFinishClaim = errors.New("synthetic probe finalization already claimed or unbound")

// probeRouteAdmission is an adapter for the isolated route fixtures, never
// imported by the gateway or mounted against an unmarked production database.
type probeRouteAdmission struct {
	state *ledger
	client *probe.Client
	mockKey string
	pending        sync.Map // reserved ID -> probeEntry, even when the pre-GET failed
	durableDispatch bool     // selected only by the new isolated recovery fixtures
}

type probeEntry struct {
	window *probe.Window
}

var _ chat.Admission = (*probeRouteAdmission)(nil)
var _ messages.Admission = (*probeRouteAdmission)(nil)

func (a *probeRouteAdmission) Authenticate(ctx context.Context, token string) (chat.AdmissionMember, error) {
	return (messagesAdmission{state: a.state}).Authenticate(ctx, token)
}

func (a *probeRouteAdmission) Reserve(ctx context.Context, r chat.AdmissionRequest) (string, error) {
	id, err := a.state.reserveMode(ctx, reservation{
		member: r.MemberID, token: r.MemberToken, model: r.Model, credits: r.Hold,
	}, a.durableDispatch)
	if err != nil {
		return "", messagesRejection(err)
	}
	// The durable hold is committed before network I/O. A failed pre probe
	// is advisory and cannot cause us to replay or reject an admitted POST.
	w := a.client.Start(ctx, a.mockKey)
	if a.durableDispatch {
		// Both handlers dispatch exactly once only after Reserve succeeds.
		// There is no lookup/retry path on an ambiguous Arm commit.
		permit, err := a.state.armDispatch(ctx, id)
		if err != nil {
			return "", err
		}
		if !permit.take(id) {
			return "", errDispatchPhase
		}
	}
	a.pending.Store(id, probeEntry{window: w})
	return id, nil
}

func (a *probeRouteAdmission) Finalize(ctx context.Context, id string, result chat.Result) error {
	f := final{status: result.Status, reason: &result.Reason, latencyMS: &result.LatencyMS,
		ttftMS: result.FirstEventMS, consumed: result.Consumed, upstreamID: &result.UpstreamID}
	if result.TTFTMS != nil {
		f.ttftMS = result.TTFTMS
	}
	if u := result.Usage; u != nil {
		f.prompt, f.completion, f.cached = &u.Input, &u.Output, u.Cached
	}
	if cents := result.CreditHundredths; cents != nil {
		credits := float64(*cents) / 100
		f.credits = &credits
	}
	return a.finish(ctx, id, f)
}

func (a *probeRouteAdmission) FinalizeMessages(ctx context.Context, id string, result messages.Result) error {
	f, err := messagesFinal(result)
	if err != nil {
		return err
	}
	return a.finish(ctx, id, f)
}

func (a *probeRouteAdmission) finish(ctx context.Context, id string, f final) error {
	value, exists := a.pending.LoadAndDelete(id)
	if !exists {
		return errProbeFinishClaim
	}
	// The client may already be gone and the caller's finalize allowance
	// may be shorter than the probe maximum. Bound them independently:
	// up to 5s for post network I/O, then 3s for the accounting transaction.
	base := context.WithoutCancel(ctx)
	if w := value.(probeEntry).window; w != nil {
		postCtx, cancel := context.WithTimeout(base, 5*time.Second)
		measurement := a.client.Finish(postCtx, w, a.mockKey)
		cancel()
		f.probe = toFinalProbe(measurement)
	}
	writeCtx, cancel := context.WithTimeout(base, 3*time.Second)
	defer cancel()
	changed, err := a.state.finish(writeCtx, id, f)
	if err != nil {
		return err
	}
	if !changed {
		return errProbeFinishClaim
	}
	return nil
}

type finalProbe struct {
	probeSnapshot
	start, end string
}

const probeWindowTimeLayout = "2006-01-02T15:04:05-07:00"

func toFinalProbe(m *probe.Measurement) *finalProbe {
	if m == nil {
		return nil
	}
	status, delta := string(m.Status), m.Delta
	if m.Status == probe.OK && (delta == nil || strings.Contains(m.DeltaExact, ".")) {
		// The historical schema has only an integer probe delta. Store a
		// nonbillable measurement rather than truncating known fractions
		// and, in particular, misrepresenting a positive change as zero.
		status, delta = string(probe.Unmeasurable), nil
	}
	return &finalProbe{probeSnapshot: probeSnapshot{
		preRemaining: m.PreRemaining, postRemaining: m.PostRemaining,
		preObservedAtMS: m.PreObservedAtMS, postObservedAtMS: m.PostObservedAtMS,
		delta: delta, status: &status,
	}, start: m.PreAt.UTC().Format(probeWindowTimeLayout), end: m.PostAt.UTC().Format(probeWindowTimeLayout)}
}

// The same descriptive legacy predicate is used by the evidence reader.
// This amount is recorded as context. It is not a debit or an adjustment.
const probeDescriptiveWindowSQL = "SELECT COALESCE(SUM(credits),0) FROM requests WHERE status='settled' " +
	"AND credits IS NOT NULL AND at>=? AND at<=? AND id!=? " +
	"AND rowid > COALESCE((SELECT rowid FROM requests WHERE id=?),0)"

// writeFinalProbe is called inside the same BEGIN IMMEDIATE as the status
// transition. No separately committed unknown row can be seen while a
// request is awaiting its post probe or its evidence is being applied.
func writeFinalProbe(ctx context.Context, t *tx, id string, p *finalProbe) error {
	if p == nil {
		return nil
	}
	var other *float64
	if p.status != nil && *p.status == string(probe.OK) {
		var count float64
		if err := t.QueryRowContext(ctx, probeDescriptiveWindowSQL, p.start, p.end, id, id).Scan(&count); err != nil {
			return err
		}
		other = &count
	}
	const q = "UPDATE requests SET probe_pre_remaining=?,probe_post_remaining=?," +
		"probe_pre_observed_at_ms=?,probe_post_observed_at_ms=?,probe_delta=?,probe_other_credits=?,probe_status=? WHERE id=?"
	r, err := t.ExecContext(ctx, q, p.preRemaining, p.postRemaining, p.preObservedAtMS,
		p.postObservedAtMS, p.delta, other, p.status, id)
	if err != nil {
		return err
	}
	if n, err := r.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return errProbeFinishClaim
	}
	return nil
}
