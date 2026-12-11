// Package stateproof is a non-production SQLite ownership experiment.
// No gateway imports it. Schema, subscriptions and operational locking
// remain owned by the Python gateway while this module is assessed.
package stateproof

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"
	"unicode/utf8"
)

const integerMax int64 = 1_000_000_000_000
const syntheticSentinel = "KivaStep stateproof database (synthetic only)\n"
const defaultBusy = 10 * time.Second

var reasonPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)
var providerIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,160}$`)

var errNotSynthetic = errors.New("stateproof requires an explicitly marked synthetic database")
var errInput = errors.New("invalid stateproof argument")

type rejection struct {
	HTTP int
	Code string
}

func (e rejection) Error() string { return e.Code }

var denied = rejection{401, "invalid_member_key"}
var memberBudget = rejection{429, "member_budget_exhausted"}
var keyBudget = rejection{429, "key_budget_exhausted"}

type ledger struct {
	db    *sqlite
	now   func() time.Time
	newID func() (string, error)
	shTZ  *time.Location
}

// openSynthetic accepts only a literal database name inside a separately
// marked directory. It does not create the schema, read keys, or start jobs.
func openSynthetic(ctx context.Context, directory string, busy time.Duration, now func() time.Time) (*ledger, error) {
	dir, err := filepath.Abs(directory)
	if err != nil {
		return nil, errNotSynthetic
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return nil, errNotSynthetic
	}
	real, err := filepath.EvalSymlinks(dir)
	if err != nil || real != dir {
		return nil, errNotSynthetic
	}
	marker := filepath.Join(dir, ".kivastep-stateproof")
	info, err = os.Lstat(marker)
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(len(syntheticSentinel)) {
		return nil, errNotSynthetic
	}
	val, err := os.ReadFile(marker)
	if err != nil || string(val) != syntheticSentinel {
		return nil, errNotSynthetic
	}
	name := filepath.Join(dir, "state.sqlite")
	info, err = os.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errNotSynthetic
	}
	if busy < time.Millisecond || busy > defaultBusy || now == nil {
		return nil, errInput
	}
	tz, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return nil, err
	}
	db := &sqlite{file: name, busyMS: int(busy.Milliseconds())}
	conn, err := db.connect(ctx)
	if err != nil {
		return nil, err
	}
	var version, source string
	err = conn.sqlQuery(ctx, "SELECT sqlite_version(),sqlite_source_id()").Scan(&version, &source)
	conn.close()
	if err != nil {
		return nil, err
	}
	if version != pinnedVersion || source != pinnedSourceID {
		return nil, errors.New("unexpected SQLite engine in stateproof")
	}
	return &ledger{db: db, now: now, newID: randomID, shTZ: tz}, nil
}

func randomID() (string, error) {
	var b [16]byte
	_, err := rand.Read(b[:])
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func hash(token string) string {
	b := sha256.Sum256([]byte(token))
	return hex.EncodeToString(b[:])
}

func (l *ledger) authenticate(ctx context.Context, token string) (string, error) {
	member, _, err := l.authenticateAdmission(ctx, token)
	return member, err
}

// Read membership and the concurrency limit from one view of the Key/member.
// The same member and original token must still pass reserveIdentified's
// transactional check after request-body handling.
func (l *ledger) authenticateAdmission(ctx context.Context, token string) (string, int, error) {
	if !strings.HasPrefix(token, "ksm_") || utf8.RuneCountInString(token) > 80 || !utf8.ValidString(token) {
		return "", 0, denied
	}
	const selectMember = `SELECT m.id,COALESCE(NULLIF(m.concurrency_limit,0),8)
FROM members m JOIN member_keys k ON k.member_id=m.id
WHERE k.key_hash=? AND k.enabled=1 AND m.enabled=1 AND m.deleted=0`
	var member string
	var limit int
	err := l.db.QueryRowContext(ctx, selectMember, hash(token)).Scan(&member, &limit)
	if err == sql.ErrNoRows {
		return "", 0, denied
	}
	return member, limit, err
}

type reservation struct {
	member    string
	token     string
	model     string
	credits   int64
	client    *string
	reasoning *string
}

// textForLedger mirrors Python str.strip and codepoint, not byte, truncation.
func textForLedger(value *string, cap int) *string {
	if value == nil {
		return nil
	}
	text := strings.TrimFunc(*value, func(r rune) bool { return unicode.IsSpace(r) || 0x1c <= r && r <= 0x1f })
	if text == "" {
		return nil
	}
	for index := range text {
		if cap == 0 {
			text = text[:index]
			break
		}
		cap--
	}
	return &text
}

func over(budget int64, amounts ...int64) bool {
	// SQLite SUM() has the same integer-overflow behavior as Python SQLite
	// while Python's addition of carry+new hold can exceed int64. Preserve it.
	sum := new(big.Int)
	for _, a := range amounts {
		sum.Add(sum, big.NewInt(a))
	}
	return sum.Cmp(big.NewInt(budget)) > 0
}

func (l *ledger) reserve(ctx context.Context, r reservation) (string, error) {
	return l.reserveMode(ctx, r, false)
}

func (l *ledger) reserveMode(ctx context.Context, r reservation, tracked bool) (string, error) {
	if r.credits < 1 || r.credits > integerMax {
		return "", errInput // gateway-prepared holds only
	}
	id, err := l.newID()
	if err != nil {
		return "", err
	}
	_, err = l.reserveIdentifiedMode(ctx, r, id, false, tracked)
	if err != nil {
		return "", err
	}
	return id, nil
}

// reserveIdentified returns the persisted Key row identity, not the token.
// The synthetic RPC selects an existing UUID deterministically. A repeated
// operation must never look like a fresh reservation after quota/Key changes.
func (l *ledger) reserveIdentified(ctx context.Context, r reservation, id string, checkExisting bool) (string, error) {
	return l.reserveIdentifiedMode(ctx, r, id, checkExisting, false)
}

func (l *ledger) reserveIdentifiedMode(ctx context.Context, r reservation, id string, checkExisting, tracked bool) (string, error) {
	if r.credits < 1 || r.credits > integerMax {
		return "", errInput
	}
	// Historical behavior: sample period before BEGIN IMMEDIATE, UTC at
	// insertion. Crossing midnight while waiting retains the old period.
	period := l.now().In(l.shTZ).Format("2006-01")
	tokenHash := hash(r.token)
	client, reasoning := textForLedger(r.client, 512), textForLedger(r.reasoning, 16)
	tx, err := l.db.BeginTx(ctx, nil) // one pinned connection, literal BEGIN IMMEDIATE
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	const state = `SELECT m.budget,k.id,k.key_budget,k.key_used_carry,k.key_used_carry_period
FROM members m JOIN member_keys k ON k.member_id=m.id WHERE m.id=? AND k.key_hash=?
AND k.enabled=1 AND m.enabled=1 AND m.deleted=0`
	var budget, carry int64
	var keyID string
	var cap sql.NullInt64
	var carryPeriod sql.NullString
	err = tx.QueryRowContext(ctx, state, r.member, tokenHash).Scan(&budget, &keyID, &cap, &carry, &carryPeriod)
	if err == sql.ErrNoRows {
		return "", denied
	}
	if err != nil {
		return "", err
	}
	if checkExisting {
		var same string
		switch err = tx.QueryRowContext(ctx, "SELECT id FROM requests WHERE id=?", id).Scan(&same); err {
		case nil:
			return "", errReservationClaimed
		case sql.ErrNoRows:
		default:
			return "", err
		}
	}
	const used = `SELECT COALESCE(SUM(CASE WHEN status='settled' THEN consumed
WHEN status IN ('inflight','unknown') THEN reserved ELSE 0 END),0) FROM requests WHERE period=? AND `
	var occupied int64
	if err = tx.QueryRowContext(ctx, used+"member_id=?", period, r.member).Scan(&occupied); err != nil {
		return "", err
	}
	if over(budget, occupied, r.credits) {
		return "", memberBudget
	}
	if cap.Valid {
		if !carryPeriod.Valid || carryPeriod.String != period {
			carry = 0
		}
		var occupiedKey int64
		if err = tx.QueryRowContext(ctx, used+"key_id=?", period, keyID).Scan(&occupiedKey); err != nil {
			return "", err
		}
		if over(cap.Int64, carry, occupiedKey, r.credits) {
			return "", keyBudget
		}
	}
	const insert = `INSERT INTO requests
(id,member_id,period,model,reserved,status,at,key_mask,key_id,client,reasoning_effort)
VALUES (?,?,?,?,?,'inflight',?,?,?,?,?)`
	if _, err = tx.ExecContext(ctx, insert, id, r.member, period, r.model, r.credits,
		l.now().UTC().Format("2006-01-02T15:04:05-07:00"), tokenHash[:8], keyID, client, reasoning); err != nil {
		return "", err
	}
	if tracked {
		if _, err := tx.ExecContext(ctx, createDispatchTable); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO go_dispatch(request_id,phase) VALUES (?,?)", id, dispatchReserved); err != nil {
			return "", err
		}
	}
	if err = tx.Commit(); err != nil {
		return "", err
	}
	return keyID, nil
}

type final struct {
	status                                                                 string
	consumed, prompt, completion, latencyMS, cached, ttftMS, cacheCreation *int64
	credits                                                                *float64 // legacy reporting column only: budget and debit are integer Credits
	usageObserved                                                          bool
	reason, upstreamID, timing                                             *string
	probe                                                                  *finalProbe
}

func keepPattern(s *string, pattern *regexp.Regexp) *string {
	if s != nil && pattern.MatchString(*s) {
		return s
	}
	return nil
}

func (l *ledger) finish(ctx context.Context, requestID string, f final) (bool, error) {
	if !slices.Contains([]string{"settled", "unknown", "released"}, f.status) {
		return false, errInput
	}
	f.reason, f.upstreamID = keepPattern(f.reason, reasonPattern), keepPattern(f.upstreamID, providerIDPattern)
	if f.timing != nil && utf8.RuneCountInString(*f.timing) > 512 {
		f.timing = nil
	}
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var status string
	if err = tx.QueryRowContext(ctx, "SELECT status FROM requests WHERE id=?", requestID).Scan(&status); err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil || status != "inflight" {
		return false, err
	}
	phase, err := readDispatchPhase(ctx, tx, requestID)
	if err != nil {
		return false, err
	}
	if phase != "" && phase != dispatchSendIntent {
		return false, errDispatchPhase
	}
	if f.status == "settled" && (f.consumed == nil || *f.consumed < 0 || *f.consumed > integerMax) {
		f.status, f.consumed = "unknown", nil
	}
	if f.status != "settled" && !f.usageObserved {
		f.prompt, f.completion, f.credits, f.cached = nil, nil, nil, nil
	}
	if f.status == "released" {
		f.consumed = nil
	}
	const update = `UPDATE requests SET status=?,consumed=?,prompt_tokens=?,completion_tokens=?,
latency_ms=?,ttft_ms=?,credits=?,cache_creation_tokens=?,settle_reason=?,upstream_request_id=?,timing_json=?
WHERE id=? AND status='inflight'`
	result, err := tx.ExecContext(ctx, update, f.status, f.consumed, f.prompt, f.completion,
		f.latencyMS, f.ttftMS, f.credits, f.cacheCreation, f.reason, f.upstreamID, f.timing, requestID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 1 {
		return false, err
	}
	if f.cached != nil && f.prompt != nil && *f.cached >= 0 && *f.cached <= *f.prompt &&
		(f.status == "settled" || (f.status == "unknown" && f.usageObserved)) {
		if _, err = tx.ExecContext(ctx, "INSERT INTO request_cache VALUES (?,?)", requestID, *f.cached); err != nil {
			return false, err
		}
	}
	if err = writeFinalProbe(ctx, tx, requestID, f.probe); err != nil {
		return false, err
	}
	if phase == dispatchSendIntent {
		if err := finalizeDispatch(ctx, tx, requestID, phase); err != nil {
			return false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// recoverSynthetic reproduces only Python startup's inflight->unknown status
// rewrite. The existing dispatch phase remains durable: a later disposal can
// release a tracked reserved row, but a send_intent remains ambiguous.
// Caller must establish exclusivity; this proof does not acquire a
// production owner lock, run schema migrations, or start auto-disposition.
func (l *ledger) recoverSynthetic(ctx context.Context) error {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "UPDATE requests SET status='unknown' WHERE status='inflight'"); err != nil {
		return err
	}
	return tx.Commit()
}
