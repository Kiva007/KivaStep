package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strconv"

	modernc "modernc.org/sqlite"
)

const (
	pinnedVersion  = "3.53.0"
	pinnedSourceID = "2026-04-09 11:41:38 4525003a53a7fc63ca75c59b22c79608659ca12f0131f52c18637f829977f20b"
	sqliteBusy     = 5
)

type sqliteError int

func (e sqliteError) Error() string { return fmt.Sprintf("stateproof SQLite error %d", e) }

func sqliteErr(err error) error {
	var specific *modernc.Error
	if errors.As(err, &specific) {
		return sqliteError(specific.Code())
	}
	return err
}

type sqlite struct {
	file   string
	busyMS int
	verifyIdentity func() error
}

type sqliteConn struct {
	owner *sql.DB
	conn  *sql.Conn
}

// A fresh, non-creating physical connection per operation mirrors Python.
// The driver sets both pragmas on every open. Never set journal_mode/synchronous.
func (d *sqlite) connect(ctx context.Context) (*sqliteConn, error) {
	if d.verifyIdentity != nil {
		if err := d.verifyIdentity(); err != nil {
			return nil, err
		}
	}
	query := url.Values{"mode": {"rw"}, "_txlock": {"immediate"},
		"_pragma": {"busy_timeout=" + strconv.Itoa(d.busyMS), "foreign_keys=ON"}}
	dsn := url.URL{Scheme: "file", Path: d.file, RawQuery: query.Encode()}
	owner, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, sqliteErr(err)
	}
	conn, err := owner.Conn(ctx)
	if err != nil {
		_ = owner.Close()
		return nil, sqliteErr(err)
	}
	if d.verifyIdentity != nil {
		if err := d.verifyIdentity(); err != nil {
			_ = conn.Close()
			_ = owner.Close()
			return nil, err
		}
	}
	return &sqliteConn{owner: owner, conn: conn}, nil
}

func (c *sqliteConn) close() {
	_ = c.conn.Close()
	_ = c.owner.Close()
}

func (c *sqliteConn) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	result, err := c.conn.ExecContext(ctx, query, args...)
	return result, sqliteErr(err)
}

type row func(...any) error

func (r row) Scan(out ...any) error { return r(out...) }

func (c *sqliteConn) sqlQuery(ctx context.Context, q string, args ...any) row {
	return func(out ...any) error { return sqliteErr(c.conn.QueryRowContext(ctx, q, args...).Scan(out...)) }
}

func (d *sqlite) QueryRowContext(ctx context.Context, q string, args ...any) row {
	return func(out ...any) error {
		c, err := d.connect(ctx)
		if err != nil {
			return err
		}
		defer c.close()
		return c.sqlQuery(ctx, q, args...).Scan(out...)
	}
}

type tx struct {
	owner  *sqliteConn
	tx     *sql.Tx
	closed bool
}

func (d *sqlite) BeginTx(ctx context.Context, opts *sql.TxOptions) (*tx, error) {
	c, err := d.connect(ctx)
	if err != nil {
		return nil, err
	}
	// _txlock=immediate is applied before BeginTx; this reserves the write
	// lock before auth/budget reads. Tested with an independent locker.
	t, err := c.conn.BeginTx(ctx, opts)
	if err != nil {
		c.close()
		return nil, sqliteErr(err)
	}
	return &tx{owner: c, tx: t}, nil
}

func (t *tx) QueryRowContext(ctx context.Context, q string, args ...any) row {
	return func(out ...any) error { return sqliteErr(t.tx.QueryRowContext(ctx, q, args...).Scan(out...)) }
}

func (t *tx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	result, err := t.tx.ExecContext(ctx, q, args...)
	return result, sqliteErr(err)
}

func (t *tx) Commit() error {
	if t.closed {
		return sql.ErrTxDone
	}
	err := t.tx.Commit()
	t.closed = true
	t.owner.close()
	return sqliteErr(err)
}

func (t *tx) Rollback() error {
	if t.closed {
		return nil
	}
	err := t.tx.Rollback()
	t.closed = true
	t.owner.close()
	return sqliteErr(err)
}
