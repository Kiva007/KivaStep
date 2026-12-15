//go:build linux

package stateproof

import (
	"context"
	"testing"
)

func testDispatchActivationGuards(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name, setup string
		wantError bool
	}{
		{"first_activation_refuses_legacy_inflight", "UPDATE requests SET status='inflight' WHERE id='prior'", true},
		{"existing_definition_must_be_exact", "CREATE TABLE go_dispatch (request_id TEXT PRIMARY KEY, phase TEXT)", true},
		{"wrong_legacy_schema", "ALTER TABLE frame_observations RENAME TO not_the_expected_frame_table", true},
		{"reentry_is_idempotent", "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			l, _ := fixture(t)
			var before, after int
			readSQL := "SELECT count(*) FROM main.sqlite_schema"
			if test.setup != "" {
				tx, err := l.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err := tx.ExecContext(ctx, test.setup); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			if err := l.db.QueryRowContext(ctx, readSQL).Scan(&before); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				err := l.activateDispatchSchema(ctx)
				if test.wantError && err != errDispatchActivation || !test.wantError && err != nil {
					t.Fatalf("activation %d: unexpected result %v", i, err)
				}
			}
			if err := l.db.QueryRowContext(ctx, readSQL).Scan(&after); err != nil {
				t.Fatal(err)
			}
			tablesDelta := 2 // Dispatch table plus its primary-key autoindex.
			if test.wantError {
				tablesDelta = 0
			}
			if after != before+tablesDelta {
				t.Fatalf("activation changed unexpected schema objects: before=%d after=%d", before, after)
			}
		})
	}
}
