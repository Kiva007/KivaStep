//go:build linux

package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

var errDispatchActivation = errors.New("existing SQLite state cannot activate dispatch tracking")

// activateDispatchSchema is an additive compatibility gate, called by the
// gateway only after both stable writer leases are held and before readiness.
// It does not repair the legacy schema, replay sends, backfill historical
// requests, or accept an unmarked production path.
func (l *ledger) activateDispatchSchema(ctx context.Context) error {
	t, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer t.Rollback()
	// LIMIT 0 prepares the query without reading a member, key, or request.
	for _, q := range []string{
		"SELECT id,name,enabled,deleted,budget,concurrency_limit FROM main.members LIMIT 0",
		"SELECT id,member_id,key_hash,enabled,key_budget,key_used_carry,key_used_carry_period FROM main.member_keys LIMIT 0",
		"SELECT id,member_id,key_id,period,model,status,reserved,consumed,settle_reason,at FROM main.requests LIMIT 0",
		"SELECT request_id FROM main.request_cache LIMIT 0",
		"SELECT request_id FROM main.frame_observations LIMIT 0",
		"SELECT 1 FROM main.audit LIMIT 0",
	} {
		var unused int
		if err := t.QueryRowContext(ctx, q).Scan(&unused); err != sql.ErrNoRows {
			return errDispatchActivation
		}
	}
	var kind, name, definition string
	lookup := func() error {
		return t.QueryRowContext(ctx, "SELECT type,name,COALESCE(sql,'') FROM main.sqlite_schema WHERE name='go_dispatch' COLLATE NOCASE").
			Scan(&kind, &name, &definition)
	}
	if err := lookup(); err == sql.ErrNoRows {
		var active bool
		if err := t.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main.requests WHERE status='inflight')").Scan(&active); err != nil || active {
			return errDispatchActivation
		}
		if _, err := t.ExecContext(ctx, createDispatchTable); err != nil {
			return err
		}
		if err := lookup(); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	// SQLite strips IF NOT EXISTS from the stored CREATE TABLE. Refuse a
	// similarly named object, missing CHECK/FK, or altered table; never fix it
	// in place. Whitespace is the only variation allowed.
	if !validDispatchDefinition(kind, name, definition) {
		return errDispatchActivation
	}
	var trigger bool
	if err := t.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='trigger' AND tbl_name='go_dispatch' COLLATE NOCASE)").Scan(&trigger); err != nil || trigger {
		return errDispatchActivation
	}
	return t.Commit()
}

func validDispatchDefinition(kind, name, definition string) bool {
	normalize := func(s string) string { return strings.Join(strings.Fields(s), " ") }
	expected := strings.Replace(createDispatchTable, " IF NOT EXISTS", "", 1)
	return kind == "table" && name == "go_dispatch" && normalize(definition) == normalize(expected)
}
