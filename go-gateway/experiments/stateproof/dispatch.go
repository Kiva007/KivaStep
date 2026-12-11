package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
)

const (
	dispatchReserved   = "reserved"
	dispatchSendIntent = "send_intent"
	dispatchFinalized  = "finalized"
)

// This table exists only after a tracked reserve in a marked synthetic DB.
// Legacy rows are intentionally never backfilled. The Python disposer does
// not consult this table; it must not be re-enabled after a handoff without
// an independent, tested compatibility guard.
const createDispatchTable = `CREATE TABLE IF NOT EXISTS go_dispatch(
	request_id TEXT NOT NULL PRIMARY KEY REFERENCES requests(id),
	phase TEXT NOT NULL CHECK(phase IN ('reserved','send_intent','finalized'))
)`

var errDispatchPhase = errors.New("synthetic dispatch lifecycle precondition failed")

// readDispatchPhase also works on an unchanged Python fixture without a
// migration. Writers call it only inside their existing BEGIN IMMEDIATE.
func readDispatchPhase(ctx context.Context, q disposalReader, id string) (string, error) {
	var table bool
	if err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='go_dispatch')").Scan(&table); err != nil || !table {
		return "", err
	}
	var phase string
	switch err := q.QueryRowContext(ctx, "SELECT phase FROM go_dispatch WHERE request_id=?", id).Scan(&phase); err {
	case sql.ErrNoRows:
		return "", nil
	case nil:
		switch phase {
		case dispatchReserved, dispatchSendIntent, dispatchFinalized:
			return phase, nil
		default:
			return "", errDispatchPhase
		}
	default:
		return "", err
	}
}

// armDispatch commits an intent, not proof of an upstream request. A caller
// that loses its ACK must not call again and interpret an existing intent as
// permission, and there is intentionally no API to mint a permit on reopen.
func (l *ledger) armDispatch(ctx context.Context, id string) (*dispatchPermit, error) {
	if id == "" {
		return nil, errInput
	}
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer t.Rollback()
	if phase, err := readDispatchPhase(ctx, t, id); err != nil || phase != dispatchReserved {
		if err == nil {
			err = errDispatchPhase
		}
		return nil, err
	}
	const arm = `UPDATE go_dispatch SET phase=?
	WHERE request_id=? AND phase=?
	AND EXISTS(SELECT 1 FROM requests WHERE id=? AND status='inflight')`
	r, err := t.ExecContext(ctx, arm, dispatchSendIntent, id, dispatchReserved, id)
	if err := verifyDispatchUpdate(r, err); err != nil {
		return nil, err
	}
	if err := t.Commit(); err != nil {
		return nil, err
	}
	return &dispatchPermit{id: id, used: new(atomic.Bool)}, nil
}

type dispatchPermit struct {
	id   string
	used *atomic.Bool
}

func (p *dispatchPermit) take(id string) bool {
	return p != nil && p.id == id && p.used != nil && p.used.CompareAndSwap(false, true)
}

func finalizeDispatch(ctx context.Context, t *tx, id, from string) error {
	result, err := t.ExecContext(ctx,
		"UPDATE go_dispatch SET phase=? WHERE request_id=? AND phase=?", dispatchFinalized, id, from)
	return verifyDispatchUpdate(result, err)
}

func verifyDispatchUpdate(r sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := r.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return errDispatchPhase
	}
	return nil
}
