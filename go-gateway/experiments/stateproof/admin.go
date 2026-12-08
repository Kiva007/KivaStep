package stateproof

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	adminOnly           = rejection{403, "admin_required"}
	loginRequired       = rejection{401, "member_login_required"}
	invalidLogin        = rejection{400, "invalid_login"}
	invalidPassword     = rejection{400, "invalid_password"}
	loginTaken          = rejection{400, "login_taken"}
	memberNotFound      = rejection{404, "member_not_found"}
	memberDisabled      = rejection{403, "member_disabled"}
	keyNotFound         = rejection{404, "key_not_found"}
	keyNotOwned         = rejection{403, "key_not_owned"}
	keyUnavailable      = rejection{404, "key_unavailable"} // Python HTTP copy boundary
	invalidKeyName      = rejection{400, "invalid_key_name"}
	invalidKeyBudget    = rejection{400, "invalid_key_budget"}
	panelLogin          = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	adminStorageFailure = errors.New("stateproof admin storage operation failed")
)

// No policy path builds this from an HTTP or client-provided value. In the
// proof, tests model a caller already verified by the Python admin/session
// gate. The zero/mixed value is never an admin principal.
type principal struct {
	isAdmin bool
	member  string
}

type adminProof struct {
	state                     *ledger
	cipher                    keyCipher
	generateID, generateToken func() (string, error)
}

func newAdminProof(state *ledger, key []byte) (*adminProof, error) {
	if state == nil {
		return nil, errInput
	}
	c, err := newKeyCipher(key)
	if err != nil {
		return nil, err
	}
	return &adminProof{state: state, cipher: c, generateID: newAdminID, generateToken: newMemberToken}, nil
}

func newAdminID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", adminStorageFailure
	}
	return hex.EncodeToString(raw[:]), nil
}
func newMemberToken() (string, error) {
	var raw [32]byte
	defer clear(raw[:])
	if _, err := rand.Read(raw[:]); err != nil {
		return "", adminStorageFailure
	}
	return "ksm_" + base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

func (a *adminProof) authorize(ctx context.Context, t *tx, p principal, adminRequired bool) error {
	if p.isAdmin {
		if p.member != "" {
			return loginRequired
		}
		return nil
	}
	if p.member == "" {
		return loginRequired
	}
	if adminRequired {
		return adminOnly
	}
	// Strict proof: check the issuer remains live inside the transaction,
	// rather than relying on an earlier HTTP session check alone.
	var id string
	err := t.QueryRowContext(ctx, "SELECT id FROM members WHERE id=? AND enabled=1 AND deleted=0", p.member).Scan(&id)
	if err == sql.ErrNoRows {
		return loginRequired
	}
	return err
}

func safeAdminError(err error) error {
	// Never expose database-origin text, statements, binding values, or
	// low-level crypto errors on a credential-bearing administrative call.
	var rejected rejection
	if err == nil {
		return nil
	}
	if errors.As(err, &rejected) {
		return rejected
	}
	return adminStorageFailure
}

func (a *adminProof) action(ctx context.Context, p principal, adminRequired bool, readOnly bool, work func(*tx) error) error {
	t, err := a.state.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: readOnly})
	if err != nil {
		return safeAdminError(err)
	}
	defer t.Rollback()
	if err = a.authorize(ctx, t, p, adminRequired); err == nil {
		err = work(t)
	}
	if err == nil {
		err = t.Commit()
	}
	return safeAdminError(err)
}

func (a *adminProof) audit(ctx context.Context, t *tx, action, member string) error {
	_, err := t.ExecContext(ctx, "INSERT INTO audit VALUES (?,?,?)", a.utc(), action, member)
	return err
}

func (a *adminProof) utc() string {
	return a.state.now().UTC().Format("2006-01-02T15:04:05-07:00")
}

func trimPanel(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return unicode.IsSpace(r) || 0x1c <= r && r <= 0x1f })
}

func validLabel(label string, cap int) bool {
	n := utf8.RuneCountInString(label)
	return utf8.ValidString(label) && n >= 1 && n <= cap
}

func validCredits(n int64) bool { return 0 <= n && n <= integerMax }

func validLogin(l string) bool {
	return panelLogin.MatchString(l) && !strings.EqualFold(l, "admin")
}
func validPassword(p string) bool {
	n := utf8.RuneCountInString(p)
	return utf8.ValidString(p) && 8 <= n && n <= 128
}

func (a *adminProof) panelAuthenticate(ctx context.Context, login, password string) (string, error) {
	if login == "" || password == "" || !utf8.ValidString(login) || !utf8.ValidString(password) ||
		utf8.RuneCountInString(login) > 64 || utf8.RuneCountInString(password) > 128 {
		return "", loginRequired
	}
	var id string
	var stored sql.NullString
	err := a.state.db.QueryRowContext(ctx, "SELECT id,password_hash FROM members WHERE login=? AND enabled=1 AND deleted=0", login).Scan(&id, &stored)
	if err == sql.ErrNoRows || (err == nil && (!stored.Valid || !passwordMatches(password, stored.String))) {
		return "", loginRequired
	}
	if err != nil {
		return "", safeAdminError(err)
	}
	return id, nil
}

type newMember struct {
	name, login, password string
	budget, concurrency   int64
}

type issuedKey struct{ id, token string }

// Values are captured locally and released only after a successful commit.
func (a *adminProof) issue(ctx context.Context, t *tx, member, label, token string, budget *int64, carry int64, period *string) (issuedKey, error) {
	if budget != nil && !validCredits(*budget) {
		return issuedKey{}, invalidKeyBudget
	}
	if carry < 0 {
		return issuedKey{}, rejection{400, "invalid_key_used_carry"}
	}
	var err error
	if token == "" {
		token, err = a.generateToken()
		if err != nil {
			return issuedKey{}, err
		}
	}
	body, err := a.cipher.seal(token)
	if err != nil {
		return issuedKey{}, err
	}
	id, err := a.generateID()
	if err != nil {
		return issuedKey{}, err
	}
	_, err = t.ExecContext(ctx, `INSERT INTO member_keys
(id,member_id,key_hash,label,enabled,created_at,key_cipher,key_budget,key_used_carry,key_used_carry_period)
VALUES (?,?,?,?,1,?,?,?,?,?)`, id, member, hash(token), label, a.utc(), body, budget, carry, period)
	if err != nil {
		return issuedKey{}, err
	}
	return issuedKey{id, token}, nil
}

func (a *adminProof) memberCreate(ctx context.Context, p principal, m newMember) (string, issuedKey, error) {
	m.name, m.login = trimPanel(m.name), trimPanel(m.login)
	if !validLabel(m.name, 80) || strings.ContainsFunc(m.name, func(r rune) bool { return r < 32 }) {
		return "", issuedKey{}, rejection{400, "invalid_member_name"}
	}
	if !validCredits(m.budget) {
		return "", issuedKey{}, rejection{400, "invalid_budget"}
	}
	if !(1 <= m.concurrency && m.concurrency <= 8) {
		return "", issuedKey{}, rejection{400, "invalid_concurrency_limit"}
	}
	if m.login == "" && m.password != "" {
		return "", issuedKey{}, rejection{400, "login_and_password_required"}
	}
	if m.login != "" && !validLogin(m.login) {
		return "", issuedKey{}, invalidLogin
	}
	if m.login != "" && !validPassword(m.password) {
		return "", issuedKey{}, invalidPassword
	}
	var id string
	var result issuedKey
	err := a.action(ctx, p, true, false, func(t *tx) error {
		var err error
		id, err = a.generateID()
		if err != nil {
			return err
		}
		var login, digest *string
		if m.login != "" {
			if err = freeLogin(ctx, t, m.login, ""); err != nil {
				return err
			}
			password, err := writePassword(m.password)
			if err != nil {
				return err
			}
			login, digest = &m.login, &password
		}
		token, err := a.generateToken()
		if err != nil {
			return err
		}
		if _, err = t.ExecContext(ctx, `INSERT INTO members
(id,name,budget,enabled,key_hash,login,password_hash,concurrency_limit,deleted)
VALUES (?,?,?,1,?,?,?,?,0)`, id, m.name, m.budget, hash(token), login, digest, m.concurrency); err != nil {
			return err
		}
		result, err = a.issue(ctx, t, id, "初始 Key", token, nil, 0, nil)
		if err != nil {
			return err
		}
		return a.audit(ctx, t, "create", id)
	})
	if err != nil {
		return "", issuedKey{}, err
	}
	return id, result, nil
}

func freeLogin(ctx context.Context, t *tx, login, id string) error {
	var found string
	err := t.QueryRowContext(ctx, "SELECT id FROM members WHERE login=? AND id!=? AND deleted=0", login, id).Scan(&found)
	if err == sql.ErrNoRows {
		return nil
	}
	if err == nil {
		return loginTaken
	}
	return err
}

func memberLive(ctx context.Context, t *tx, id string) (bool, error) {
	var enabled int
	err := t.QueryRowContext(ctx, "SELECT enabled FROM members WHERE id=? AND deleted=0", id).Scan(&enabled)
	if err == sql.ErrNoRows {
		return false, memberNotFound
	}
	return enabled == 1, err
}

func (a *adminProof) memberSetLogin(ctx context.Context, p principal, id, login, password string) error {
	login = trimPanel(login)
	if !validLogin(login) {
		return invalidLogin
	}
	if !validPassword(password) {
		return invalidPassword
	}
	return a.action(ctx, p, true, false, func(t *tx) error {
		if _, err := memberLive(ctx, t, id); err != nil {
			return err
		}
		if err := freeLogin(ctx, t, login, id); err != nil {
			return err
		}
		value, err := writePassword(password)
		if err != nil {
			return err
		}
		if _, err = t.ExecContext(ctx, "UPDATE members SET login=?,password_hash=? WHERE id=?", login, value, id); err != nil {
			return err
		}
		return a.audit(ctx, t, "set_login", id)
	})
}

func (a *adminProof) memberUpdate(ctx context.Context, p principal, id string, budget *int64, enabled *bool, concurrency *int64) error {
	if budget != nil && !validCredits(*budget) {
		return rejection{400, "invalid_budget"}
	}
	if concurrency != nil && (*concurrency < 1 || *concurrency > 8) {
		return rejection{400, "invalid_concurrency_limit"}
	}
	return a.action(ctx, p, true, false, func(t *tx) error {
		if _, err := memberLive(ctx, t, id); err != nil {
			return err
		}
		if _, err := t.ExecContext(ctx, `UPDATE members SET budget=COALESCE(?,budget),enabled=COALESCE(?,enabled),
concurrency_limit=COALESCE(?,concurrency_limit) WHERE id=?`, budget, enabled, concurrency, id); err != nil {
			return err
		}
		return a.audit(ctx, t, "update", id)
	})
}

func (a *adminProof) memberDelete(ctx context.Context, p principal, id string) error {
	return a.action(ctx, p, true, false, func(t *tx) error {
		if _, err := memberLive(ctx, t, id); err != nil {
			return err
		}
		if _, err := t.ExecContext(ctx, "UPDATE member_keys SET enabled=0 WHERE member_id=?", id); err != nil {
			return err
		}
		if _, err := t.ExecContext(ctx, "UPDATE members SET deleted=1,enabled=0 WHERE id=?", id); err != nil {
			return err
		}
		return a.audit(ctx, t, "delete_member", id)
	})
}

func (a *adminProof) keyCreate(ctx context.Context, p principal, member, label string, budget *int64) (issuedKey, error) {
	label = trimPanel(label)
	if !validLabel(label, 64) {
		return issuedKey{}, invalidKeyName
	}
	if budget != nil && !validCredits(*budget) {
		return issuedKey{}, invalidKeyBudget
	}
	var made issuedKey
	err := a.action(ctx, p, false, false, func(t *tx) error {
		if !p.isAdmin && p.member != member {
			return keyNotOwned
		}
		enabled, err := memberLive(ctx, t, member)
		if err != nil {
			return err
		}
		if !enabled {
			return memberDisabled
		}
		made, err = a.issue(ctx, t, member, label, "", budget, 0, nil)
		if err != nil {
			return err
		}
		return a.audit(ctx, t, "create_key", member)
	})
	if err != nil {
		return issuedKey{}, err
	}
	return made, nil
}

// Never select key_plain. When this action doesn't need ciphertext, select
// no ciphertext either, to keep Key-by-Key copy the only decryption path.
func scopedKey(ctx context.Context, t *tx, p principal, id string) (string, int, string, error) {
	var owner, h string
	var enabled int
	err := t.QueryRowContext(ctx, "SELECT member_id,enabled,key_hash FROM member_keys WHERE id=?", id).Scan(&owner, &enabled, &h)
	if err == sql.ErrNoRows {
		return "", 0, "", keyNotFound
	}
	if err != nil {
		return "", 0, "", err
	}
	if !p.isAdmin && p.member != owner {
		return "", 0, "", keyNotOwned
	}
	return owner, enabled, h, nil
}

func (a *adminProof) keyEdit(ctx context.Context, p principal, id, label string, cap *int64) error {
	label = trimPanel(label)
	if !validLabel(label, 64) {
		return invalidKeyName
	}
	if cap != nil && !validCredits(*cap) {
		return invalidKeyBudget
	}
	return a.action(ctx, p, false, false, func(t *tx) error {
		owner, _, _, err := scopedKey(ctx, t, p, id)
		if err != nil {
			return err
		}
		if _, err = t.ExecContext(ctx, "UPDATE member_keys SET label=?,key_budget=? WHERE id=?", label, cap, id); err != nil {
			return err
		}
		return a.audit(ctx, t, "edit_key", owner)
	})
}

func (a *adminProof) keyCopy(ctx context.Context, p principal, id string) (string, error) {
	var out string
	err := a.action(ctx, p, false, true, func(t *tx) error {
		if _, _, _, err := scopedKey(ctx, t, p, id); err != nil {
			return err
		}
		var body sql.NullString
		if err := t.QueryRowContext(ctx, "SELECT key_cipher FROM member_keys WHERE id=?", id).Scan(&body); err != nil {
			return err
		}
		if !body.Valid {
			return keyUnavailable
		}
		var err error
		out, err = a.cipher.open(body.String)
		return err
	})
	if err != nil {
		return "", err
	}
	return out, nil
}

func (a *adminProof) setKeyEnabled(ctx context.Context, t *tx, id, owner string, enabled bool) error {
	action := "revoke_key"
	if enabled {
		action = "enable_key"
	}
	if _, err := t.ExecContext(ctx, "UPDATE member_keys SET enabled=? WHERE id=?", enabled, id); err != nil {
		return err
	}
	return a.audit(ctx, t, action, owner)
}

func (a *adminProof) keyRevoke(ctx context.Context, p principal, id string) error {
	return a.action(ctx, p, false, false, func(t *tx) error {
		owner, enabled, _, err := scopedKey(ctx, t, p, id)
		if err != nil || enabled == 0 {
			return err
		}
		return a.setKeyEnabled(ctx, t, id, owner, false)
	})
}

func (a *adminProof) keyDeleteIn(ctx context.Context, t *tx, id, owner, h string) error {
	if _, err := t.ExecContext(ctx, "DELETE FROM member_keys WHERE id=?", id); err != nil {
		return err
	}
	if _, err := t.ExecContext(ctx, "UPDATE members SET initial_key_deleted=1 WHERE id=? AND key_hash=?", owner, h); err != nil {
		return err
	}
	return a.audit(ctx, t, "delete_key", owner)
}

func (a *adminProof) keyDelete(ctx context.Context, p principal, id string) error {
	return a.action(ctx, p, false, false, func(t *tx) error {
		owner, _, h, err := scopedKey(ctx, t, p, id)
		if err != nil {
			return err
		}
		return a.keyDeleteIn(ctx, t, id, owner, h)
	})
}

type bulkResult struct{ processed, skipped int }

// nil enabled selects bulk delete, true/false selects enable/disable.
func (a *adminProof) keyBatch(ctx context.Context, p principal, ids []string, enabled *bool) (bulkResult, error) {
	var result bulkResult
	err := a.action(ctx, p, false, false, func(t *tx) error {
		seen := make(map[string]bool)
		for _, id := range ids {
			if seen[id] {
				continue
			}
			seen[id] = true
			owner, on, h, err := scopedKey(ctx, t, p, id)
			if err == keyNotFound || err == keyNotOwned {
				result.skipped++
				continue
			}
			if err != nil {
				return err
			}
			if enabled == nil {
				err = a.keyDeleteIn(ctx, t, id, owner, h)
			} else if (on == 1) == *enabled {
				result.skipped++
				continue
			} else {
				err = a.setKeyEnabled(ctx, t, id, owner, *enabled)
			}
			if err != nil {
				return err
			}
			result.processed++
		}
		return nil
	})
	if err != nil {
		return bulkResult{}, err
	}
	return result, nil
}

func (a *adminProof) memberRotate(ctx context.Context, p principal, id string) (issuedKey, error) {
	var made issuedKey
	err := a.action(ctx, p, true, false, func(t *tx) error {
		if _, err := memberLive(ctx, t, id); err != nil {
			return err
		}
		period := a.state.now().In(a.state.shTZ).Format("2006-01")
		var finite sql.NullInt64
		var count, carry int64
		// This is the baseline rotation formula, not a new policy: finite
		// caps sum, and only current-period request occupancy of live Keys
		// feeds the persisted carry. Old request rows keep their old key_id.
		const q = `SELECT count(*),SUM(k.key_budget),COALESCE(SUM((SELECT COALESCE(SUM(CASE
WHEN r.status='settled' THEN r.consumed WHEN r.status IN ('inflight','unknown') THEN r.reserved
ELSE 0 END),0) FROM requests r WHERE r.key_id=k.id AND r.period=?)),0)
FROM member_keys k WHERE k.member_id=? AND k.enabled=1`
		if err := t.QueryRowContext(ctx, q, period, id).Scan(&count, &finite, &carry); err != nil {
			return err
		}
		var cap *int64
		var carryPeriod *string
		if finite.Valid {
			cap = &finite.Int64
		}
		if count != 0 {
			carryPeriod = &period
		}
		if _, err := t.ExecContext(ctx, "UPDATE member_keys SET enabled=0 WHERE member_id=? AND enabled=1", id); err != nil {
			return err
		}
		var err error
		made, err = a.issue(ctx, t, id, "轮换 Key", "", cap, carry, carryPeriod)
		if err != nil {
			return err
		}
		if _, err = t.ExecContext(ctx, "UPDATE members SET key_hash=? WHERE id=?", hash(made.token), id); err != nil {
			return err
		}
		return a.audit(ctx, t, "rotate", id)
	})
	if err != nil {
		return issuedKey{}, err
	}
	return made, nil
}
