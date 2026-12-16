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
	state, reason         string
	credits               int64
	input, output, cached *int64 // only a verified disconnect frame carries token evidence
	finalizeReserved      bool   // never true for a legacy or possibly dispatched request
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
	return l.applyEvidenceDisposal(ctx, id, false)
}

func (l *ledger) applyManualDisposal(ctx context.Context, id string) (disposalOutcome, error) {
	return l.applyEvidenceDisposal(ctx, id, true)
}

func (l *ledger) applyEvidenceDisposal(ctx context.Context, id string, manual bool) (disposalOutcome, error) {
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return disposalOutcome{}, err
	}
	defer t.Rollback()
	out, err := l.applyEvidenceDisposalInTx(ctx,t,id,manual)
	if err != nil { return disposalOutcome{},err }
	if err := t.Commit(); err != nil { return disposalOutcome{},err }
	return out,nil
}

func (l *ledger) applyEvidenceDisposalInTx(ctx context.Context,t *tx,id string,manual bool)(disposalOutcome,error){
	out, err := inspectDisposal(ctx,t,id)
	if err != nil {
		return disposalOutcome{}, err
	}

	var result sql.Result
	auditAction := ""
	switch out.state {
	case disposalSettled:
		result, err = t.ExecContext(ctx, `UPDATE requests SET status='settled',
consumed=?,credits=?,prompt_tokens=?,completion_tokens=? WHERE id=? AND status='unknown'`,
			out.credits, float64(out.credits), out.input, out.output, id)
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
	if manual {
		if out.state == disposalSettled {
			auditAction = "manual_settle"
		} else {
			auditAction = "manual_release"
		}
	}
	n, err := result.RowsAffected()
	if err != nil {
		return disposalOutcome{}, err
	}
	if n != 1 {
		return disposalOutcome{}, errDisposedRowCount
	}

	if out.finalizeReserved {
		if err := finalizeDispatch(ctx, t, id, dispatchReserved); err != nil {
			return disposalOutcome{}, err
		}
	}
	if out.cached != nil {
		if _, err := t.ExecContext(ctx, "INSERT INTO request_cache VALUES (?,?)", id, *out.cached); err != nil {
			return disposalOutcome{}, err
		}
	}

	// Legacy audits releases. "auto_settle" is additional in this experiment.
	// No event can escape a failed transaction, and retry has no second audit.
	if _, err := t.ExecContext(ctx, `INSERT INTO audit(at,action,member_id)
SELECT ?,?,member_id FROM requests WHERE id=?`,
		l.now().UTC().Format("2006-01-02T15:04:05-07:00"), auditAction, id); err != nil {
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
	phase, err := readDispatchPhase(ctx, q, id)
	if err != nil {
		return disposalOutcome{}, err
	}
	if phase == dispatchSendIntent {
		// An acknowledged intent is not proof the provider saw the request.
		// After a crash we cannot know which side of the POST it occurred on.
		return review("dispatch_outcome_unknown")
	}
	if conflict || hasCache {
		return review("conflicting_evidence")
	}
	if phase == dispatchReserved {
		if usage || upstream.Valid || delta.Valid || probe.Valid || pre.Valid || post.Valid {
			return review("reserved_with_provider_evidence")
		}
		return disposalOutcome{state: disposalReleased, reason: "dispatch_not_started", finalizeReserved: true}, nil
	}

	// Legacy counts usage rows, not all frames. An otherwise clear
	// summary-only result can qualify for a no-usage release.
	probeOK := probe.Valid && probe.String == "ok"
	if !usage {
		if phase == dispatchFinalized && !delta.Valid {
			return review("dispatched_without_charge_evidence")
		}
		if !delta.Valid && (probe.Valid || pre.Valid || post.Valid || !why.Valid || why.String == "") {
			// A typed failed/fractional measurement is not an absent probe, and
			// startup recovery can create an all-empty unknown with no reason.
			// Neither proves the upstream did not charge.
			return review("no_usage_attribution_unknown")
		}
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
		if probeOK && delta.Valid && delta.Int64 > 0 && delta.Int64 <= integerMax {
			// Like the deployed branch, we do not subtract or veto on
			// other_credits and do not require an upstream identifier.
			// Deliberately require a complete matching snapshot pair to make
			// the duplicate-window check meaningful in this synthetic proof.
			if !pre.Valid || !post.Valid || post.Int64 < 0 || pre.Int64 < post.Int64 ||
				pre.Int64-post.Int64 != delta.Int64 {
				return review("no_usage_window_incomplete")
			}
			var shared bool
			if err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM requests WHERE id<>? AND probe_pre_remaining=? AND probe_post_remaining=?)",
				id, pre.Int64, post.Int64).Scan(&shared); err != nil {
				return disposalOutcome{}, err
			}
			if shared {
				return review("shared_probe_snapshots")
			}
			return disposalOutcome{state: disposalSettled, reason: "no_usage_probe", credits: delta.Int64}, nil
		}
		return review("no_usage_inconclusive")
	}

	if model == "step-5" && why.String == "client_disconnect" {
		if !probeOK || !delta.Valid || delta.Int64 < 0 || delta.Int64 > integerMax ||
			!in.Valid || !out.Valid || !cached.Valid {
			return review("disconnect_evidence_incomplete")
		}
		price, ok := disconnectFramePrice(in.Int64, out.Int64, cached.Int64)
		if !ok {
			return review("disconnect_frame_unpriced")
		}
		difference := delta.Int64 - price
		if difference < 0 {
			difference = -difference
		}
		if difference > max(1000, price/500) {
			return review("disconnect_probe_disagrees")
		}
		return disposalOutcome{state: disposalSettled, reason: "disconnect_frame_probe_agree", credits: price,
			input: &in.Int64, output: &out.Int64, cached: &cached.Int64}, nil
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

func disconnectFramePrice(input, output, cached int64) (int64, bool) {
	if input < 0 || input > integerMax || output < 0 || output > integerMax ||
		cached < 0 || cached > input {
		return 0, false
	}
	// Flat Step-5 price in tenths, then ceil exactly once. Bounded input
	// prevents overflow; zero-price cannot corroborate a real charge.
	tenths := (input-cached)*70 + cached*7 + output*200
	price := (tenths + 9) / 10
	return price, price > 0 && price <= integerMax
}

const maxDisposalBatch = 200

type disposalBatch struct {
	lastRowID                                     int64
	scanned, settled, released, review, unchanged int
}

// runDisposalBatch is a synthetic run-once page, not a scheduler or a
// production backup protocol. Close the selection connection before taking
// write locks; the page is advisory and apply rechecks every row under lock.
// Pass lastRowID between pages so older review rows do not starve later rows.
// A failed row does not advance the cursor; earlier commits are not replayed.
func (l *ledger) runDisposalBatch(ctx context.Context, afterRowID int64, limit int) (disposalBatch, error) {
	out := disposalBatch{lastRowID: afterRowID}
	if afterRowID < 0 || limit < 1 || limit > maxDisposalBatch {
		return out, errInput
	}
	ids, err := l.disposalPage(ctx, afterRowID, limit)
	if err != nil {
		return out, err
	}
	for _, c := range ids {
		result, err := l.applyDisposal(ctx, c.id)
		if err != nil {
			return out, err
		}
		out.lastRowID = c.rowID
		out.scanned++
		switch result.state {
		case disposalSettled:
			out.settled++
		case disposalReleased:
			out.released++
		case disposalReview:
			out.review++
		default:
			out.unchanged++
		}
	}
	return out, nil
}

type disposalCandidate struct {
	rowID int64
	id    string
}

func (l *ledger) disposalPage(ctx context.Context, afterRowID int64, limit int) ([]disposalCandidate, error) {
	conn, err := l.db.connect(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.close()
	rows, err := conn.conn.QueryContext(ctx, "SELECT rowid,id FROM requests WHERE status='unknown' AND rowid>? ORDER BY rowid LIMIT ?", afterRowID, limit)
	if err != nil {
		return nil, sqliteErr(err)
	}
	defer rows.Close()
	ids := make([]disposalCandidate, 0, limit)
	for rows.Next() {
		var c disposalCandidate
		if err := rows.Scan(&c.rowID, &c.id); err != nil {
			return nil, sqliteErr(err)
		}
		ids = append(ids, c)
	}
	return ids, sqliteErr(rows.Err())
}
