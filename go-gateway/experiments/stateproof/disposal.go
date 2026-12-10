package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"
)

// disposalOutcome is an experiment result, not an organization billing
// policy. In a preview, "settled"/"released" is only a proposed transition.
type disposalOutcome struct {
	state, reason string
	credits       int64
}

const (
	disposalUnchanged = "unchanged"
	disposalReview    = "review"
	disposalReleased  = "released"
	disposalSettled   = "settled"
)

var errDisposedRowCount = errors.New("unexpected stateproof disposal row count")

type disposalReader interface {
	QueryRowContext(context.Context, string, ...any) row
}

// previewDisposal may run before waiting for the writer lock. It cannot
// authorize any write: callers exchange a request ID, not a proposed price.
func (l *ledger) previewDisposal(ctx context.Context, id string) (disposalOutcome, error) {
	return inspectDisposal(ctx, l.db, id)
}

// applyDisposal is available only on the stateproof synthetic ledger. It
// deliberately runs one request per transaction: no upstream I/O, snapshot
// creation, periodic runner or bulk operation inside the writer lock.
// All predicates are recalculated on the same BEGIN IMMEDIATE connection
// that applies the update, including matches against competing rows.
func (l *ledger) applyDisposal(ctx context.Context, id string) (disposalOutcome, error) {
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return disposalOutcome{}, err
	}
	defer t.Rollback()
	out, err := inspectDisposal(ctx, t, id)
	if err != nil {
		return disposalOutcome{}, err
	}

	var result sql.Result
	auditAction := ""
	switch out.state {
	case disposalSettled:
		result, err = t.ExecContext(ctx, `UPDATE requests SET status='settled',
consumed=?,credits=?,prompt_tokens=NULL,completion_tokens=NULL WHERE id=? AND status='unknown'`,
			out.credits, float64(out.credits), id)
		auditAction = "auto_settle"
	case disposalReleased:
		result, err = t.ExecContext(ctx, `UPDATE requests SET status='released',consumed=NULL
WHERE id=? AND status='unknown'`, id)
		auditAction = "release"
	default:
		return out, nil
	}
	if err != nil {
		return disposalOutcome{}, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return disposalOutcome{}, err
	}
	if n != 1 {
		return disposalOutcome{}, errDisposedRowCount
	}

	// Legacy audits releases. "auto_settle" is additional in this experiment.
	// No event can escape a failed transaction, and retry has no second audit.
	if _, err := t.ExecContext(ctx, `INSERT INTO audit(at,action,member_id)
SELECT ?,?,member_id FROM requests WHERE id=?`,
		l.now().UTC().Format("2006-01-02T15:04:05-07:00"), auditAction, id); err != nil {
		return disposalOutcome{}, err
	}
	if err := t.Commit(); err != nil {
		return disposalOutcome{}, err
	}
	return out, nil
}

func inspectDisposal(ctx context.Context, q disposalReader, id string) (disposalOutcome, error) {
	if id == "" {
		return disposalOutcome{}, errInput
	}
	const read = `SELECT r.status,r.model,r.settle_reason,r.at,r.probe_delta,r.probe_status,
r.upstream_request_id,r.probe_pre_remaining,r.probe_post_remaining,r.latency_ms,r.probe_other_credits,
EXISTS(SELECT 1 FROM frame_observations f WHERE f.request_id=r.id AND f.kind='usage'),
EXISTS(SELECT 1 FROM frame_observations f WHERE f.request_id=r.id AND f.conflict_code IS NOT NULL),
EXISTS(SELECT 1 FROM request_cache c WHERE c.request_id=r.id),
(SELECT f.usage_input FROM frame_observations f WHERE f.request_id=r.id AND f.kind='usage' ORDER BY f.frame_no DESC LIMIT 1),
(SELECT f.usage_output FROM frame_observations f WHERE f.request_id=r.id AND f.kind='usage' ORDER BY f.frame_no DESC LIMIT 1),
(SELECT f.usage_cached FROM frame_observations f WHERE f.request_id=r.id AND f.kind='usage' ORDER BY f.frame_no DESC LIMIT 1)
FROM requests r WHERE r.id=?`
	var status, model, at string
	var why, probe, upstream sql.NullString
	var delta, pre, post, latency, in, out, cached sql.NullInt64
	var other sql.NullFloat64
	var usage, conflict, hasCache bool
	err := q.QueryRowContext(ctx, read, id).Scan(&status, &model, &why, &at, &delta, &probe,
		&upstream, &pre, &post, &latency, &other, &usage, &conflict, &hasCache, &in, &out, &cached)
	if err == sql.ErrNoRows || (err == nil && status != "unknown") {
		return disposalOutcome{state: disposalUnchanged, reason: "not_unknown"}, nil
	}
	if err != nil {
		return disposalOutcome{}, err
	}
	review := func(reason string) (disposalOutcome, error) {
		return disposalOutcome{state: disposalReview, reason: reason}, nil
	}
	if conflict || hasCache {
		return review("conflicting_evidence")
	}

	// Legacy counts usage rows, not all frames. An otherwise clear
	// summary-only result can qualify for a no-usage release.
	probeOK := probe.Valid && probe.String == "ok"
	if !usage {
		if !upstream.Valid && (!delta.Valid || (probeOK && delta.Int64 == 0)) {
			if pre.Valid && post.Valid && (pre.Int64 < 0 || post.Int64 != pre.Int64) {
				return review("contradictory_no_usage_snapshots")
			}
			reason := "missing_probe_no_usage_no_upstream"
			if delta.Valid {
				reason = "zero_probe_no_usage_no_upstream"
			}
			return disposalOutcome{state: disposalReleased, reason: reason}, nil
		}
		// The d4e1ba16 no-usage/positive branch uses distinct rules.
		// This slice intentionally does not infer a debit for it.
		return review("no_usage_inconclusive")
	}

	if model != "step-5" || why.String != "upstream_timeout" || !probeOK ||
		!delta.Valid || delta.Int64 <= 0 || delta.Int64 > integerMax ||
		!in.Valid || in.Int64 < 0 || !out.Valid || out.Int64 < 0 ||
		!cached.Valid || cached.Int64 != 0 {
		return review("timeout_evidence_ineligible")
	}

	// Stricter than d4e1ba16: missing snapshots/latency or an inconsistent
	// positive delta cannot prove safe attribution. A missing other_credits
	// field is not an observed zero. We do not infer closing times for
	// older requests: this is still residual evidence, not proof of billing.
	if !pre.Valid || !post.Valid || post.Int64 < 0 || pre.Int64 < post.Int64 ||
		pre.Int64-post.Int64 != delta.Int64 || !other.Valid || other.Float64 != 0 ||
		!latency.Valid || latency.Int64 < 0 || latency.Int64 > math.MaxInt64/int64(time.Millisecond) {
		return review("timeout_window_incomplete")
	}
	start, err := time.Parse(time.RFC3339Nano, at)
	if err != nil || start.Nanosecond()%int(time.Millisecond) != 0 {
		return review("invalid_window_start")
	}
	end := start.Add(time.Duration(latency.Int64) * time.Millisecond)
	if end.UTC().Year() > 9999 || start.UTC().Year() < 0 {
		return review("invalid_window_end")
	}
	const exclusivity = `SELECT
EXISTS(SELECT 1 FROM requests WHERE id<>? AND probe_pre_remaining=? AND probe_post_remaining=?),
EXISTS(SELECT 1 FROM requests WHERE id<>?
AND (unixepoch(at,'subsec') IS NULL OR
CAST(ROUND(unixepoch(at,'subsec')*1000.0) AS INTEGER) BETWEEN ? AND ?))`
	var shared, overlap bool
	err = q.QueryRowContext(ctx, exclusivity, id, pre.Int64, post.Int64, id,
		start.UnixMilli(), end.UnixMilli()).Scan(&shared, &overlap)
	if err != nil {
		return disposalOutcome{}, err
	}
	if shared {
		return review("shared_probe_snapshots")
	}
	if overlap {
		return review("competing_or_unparseable_start")
	}
	return disposalOutcome{state: disposalSettled, reason: "exclusive_timeout_probe", credits: delta.Int64}, nil
}
