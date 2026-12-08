package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"
)

type ioTiming struct{ inbound, outbound *int64 }

func nonnegative(n *int64) *int64 {
	if n != nil && *n >= 0 {
		return n
	}
	return nil
}

func (l *ledger) patchTiming(ctx context.Context, requestID string, value ioTiming) error {
	_, err := l.writeTiming(ctx, requestID, value, false)
	return err
}

func (l *ledger) writeTiming(ctx context.Context, requestID string, value ioTiming, onlyUnset bool) (bool, error) {
	in, out := nonnegative(value.inbound), nonnegative(value.outbound)
	if in == nil && out == nil {
		return false, nil // Python avoids opening any write transaction.
	}
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer t.Rollback()
	q := `UPDATE requests SET inbound_ms=COALESCE(?,inbound_ms),outbound_ms=COALESCE(?,outbound_ms) WHERE id=?`
	args := []any{in, out, requestID}
	if onlyUnset {
		// Private RPC v1 permits no evidence replacement after an
		// ambiguous acknowledgement. All supplied fields must be unset.
		q += " AND (? IS NULL OR inbound_ms IS NULL) AND (? IS NULL OR outbound_ms IS NULL)"
		args = append(args, in, out)
	}
	result, err := t.ExecContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	written, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	err = t.Commit()
	return written == 1 && err == nil, err
}

type probeSnapshot struct {
	preRemaining, postRemaining              *int64
	preObservedAtMS, postObservedAtMS, delta *int64
	otherCredits                             *float64
	status                                   *string
}

// replaceProbe is observability only. It does not fetch quota, infer a
// missing amount, apply a charge, check timestamps, merge, or retain old
// snapshot fields. Python permits signed integer fields, including negatives.
func (l *ledger) replaceProbe(ctx context.Context, requestID string, p probeSnapshot) error {
	_, err := l.writeProbe(ctx, requestID, p, false)
	return err
}

func (l *ledger) writeProbe(ctx context.Context, requestID string, p probeSnapshot, onlyUnset bool) (bool, error) {
	p.status = keepPattern(p.status, reasonPattern)
	if p.otherCredits != nil && math.IsNaN(*p.otherCredits) {
		p.otherCredits = nil
	}
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer t.Rollback()
	query := `UPDATE requests SET probe_pre_remaining=?,probe_post_remaining=?,
probe_pre_observed_at_ms=?,probe_post_observed_at_ms=?,probe_delta=?,probe_other_credits=?,
probe_status=? WHERE id=?`
	if onlyUnset {
		query += ` AND probe_pre_remaining IS NULL AND probe_post_remaining IS NULL
AND probe_pre_observed_at_ms IS NULL AND probe_post_observed_at_ms IS NULL AND probe_delta IS NULL
AND probe_other_credits IS NULL AND probe_status IS NULL`
	}
	result, err := t.ExecContext(ctx, query, p.preRemaining, p.postRemaining, p.preObservedAtMS,
		p.postObservedAtMS, p.delta, p.otherCredits, p.status, requestID)
	if err != nil {
		return false, err
	}
	written, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	err = t.Commit()
	return written == 1 && err == nil, err
}

var errFrameKind = errors.New("invalid frame kind")
var errFrameConflict = errors.New("invalid conflict code")
var errFrameIdentifier = errors.New("invalid frame identifier")

type frameEvidence struct {
	frameNo                           int64
	kind                              string
	input, output, total, cached      *int64
	prevInput, prevOutput, prevCached *int64
	conflict, responseID, model       *string
	observedAtMS                      *int64
}

type evidenceSummary struct {
	text, usage, frames, textSkipped *int64
	done                             bool
	conflict                         *string
}

func validFrameConflict(code *string) bool {
	if code == nil {
		return true
	}
	for word := range strings.SplitSeq(*code, ",") {
		switch word {
		case "error_event", "invalid_frame", "id_change", "model_change", "invalid_usage",
			"usage_rollback", "cached_rollback", "usage_change", "zero_placeholder":
			continue
		default:
			return false
		}
	}
	return true
}

func validateObservedFrame(f frameEvidence) error {
	switch f.kind {
	case "text", "usage", "done", "error", "invalid":
	default:
		return errFrameKind
	}
	if !validFrameConflict(f.conflict) {
		return errFrameConflict
	}
	if f.responseID != nil && !providerIDPattern.MatchString(*f.responseID) ||
		f.model != nil && !providerIDPattern.MatchString(*f.model) {
		return errFrameIdentifier
	}
	return nil
}

func observedMillis(timestamp time.Time) int64 {
	// Match the baseline's int(datetime.now(UTC).timestamp() * 1000).
	// Python datetime has microsecond precision and multiplies its
	// floating-point UTC timestamp before integer truncation.
	return int64((float64(timestamp.Unix()) + float64(timestamp.Nanosecond()/1_000)/1_000_000) * 1000)
}

// appendObservedFrames inserts the provided data and exactly one summary row
// atomically. In particular it is not UPSERT/REPLACE: duplicate PKs, vanished
// request FK, or any mid-batch constraint error leaves all existing data in
// place. A previous finish is a separate transaction in the Python baseline.
func (l *ledger) appendObservedFrames(ctx context.Context, requestID string, rows []frameEvidence, summary evidenceSummary) error {
	for _, f := range rows {
		if err := validateObservedFrame(f); err != nil {
			return err
		}
	}
	if !validFrameConflict(summary.conflict) {
		return errFrameConflict
	}
	observedAt := observedMillis(l.now())
	done := int64(0)
	if summary.done {
		done = 1
	}
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer t.Rollback()
	const insert = `INSERT INTO frame_observations
(request_id,frame_no,kind,usage_input,usage_output,usage_total,usage_cached,prev_input,prev_output,
 prev_cached,conflict_code,resp_id,model,observed_at_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	batch, err := t.tx.PrepareContext(ctx, insert)
	if err != nil {
		return sqliteErr(err)
	}
	defer batch.Close()
	for _, f := range rows {
		_, err = batch.ExecContext(ctx, requestID, f.frameNo, f.kind, nonnegative(f.input),
			nonnegative(f.output), nonnegative(f.total), nonnegative(f.cached), nonnegative(f.prevInput),
			nonnegative(f.prevOutput), nonnegative(f.prevCached), f.conflict, f.responseID, f.model, nonnegative(f.observedAtMS))
		if err != nil {
			return sqliteErr(err)
		}
	}
	_, err = batch.ExecContext(ctx, requestID, 0, "summary", nonnegative(summary.text), nonnegative(summary.usage),
		nonnegative(summary.frames), done, nonnegative(summary.textSkipped), nil, nil, summary.conflict, nil, nil, observedAt)
	if err != nil {
		return sqliteErr(err)
	}
	return t.Commit()
}

// descriptiveWindow credits are REAL reporting values, not integer
// consumption or proof of exclusive attribution. Keep Python's start-time
// bounds, exact rowid cutoff and missing exclusion behavior for the probe.
func (l *ledger) descriptiveWindow(ctx context.Context, start, end, excludeRequestID string) (float64, error) {
	const q = `SELECT COALESCE(SUM(credits),0) FROM requests WHERE status='settled'
AND credits IS NOT NULL AND at>=? AND at<=? AND id!=?
AND rowid > COALESCE((SELECT rowid FROM requests WHERE id=?),0)`
	var value float64
	err := l.db.QueryRowContext(ctx, q, start, end, excludeRequestID, excludeRequestID).Scan(&value)
	return value, err
}

// manualRelease is the already-admin-authorized action for a requested
// unknown-only release. Never infer this action from evidence or bucket delta.
func (a *adminProof) manualRelease(ctx context.Context, p principal, id string) (bool, error) {
	changed := false
	err := a.action(ctx, p, true, false, func(t *tx) error {
		var member, status string
		err := t.QueryRowContext(ctx, "SELECT member_id,status FROM requests WHERE id=?", id).Scan(&member, &status)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil || status != "unknown" {
			return err
		}
		if _, err = t.ExecContext(ctx, "UPDATE requests SET status='released', consumed=NULL WHERE id=? AND status='unknown'", id); err != nil {
			return err
		}
		changed = true
		return a.audit(ctx, t, "release", member)
	})
	return err == nil && changed, err
}
