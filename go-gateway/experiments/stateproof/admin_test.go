package stateproof

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const pwdOne = "密码-fixture 🧪-one"
const pwdTwo = "密码-fixture 🧪-two"

func panelOracle(t *testing.T, mode, dir string) []byte {
	t.Helper()
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "testdata/admin_oracle.py", mode, dir)
	cmd.Env = append(os.Environ(), "PYTHONPATH="+root, "PYTHONDONTWRITEBYTECODE=1")
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("synthetic Python panel %s: %v", mode, err)
	}
	return data
}

func adminFixture(t *testing.T) (*adminProof, string) {
	t.Helper()
	l, dir := fixture(t)
	proof, err := newAdminProof(l, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	return proof, dir
}

func fixedIDs(a *adminProof, values ...string) {
	a.generateID = func() (string, error) {
		v := values[0]
		values = values[1:]
		return v, nil
	}
}
func fixedToken(a *adminProof, synthetic string) {
	a.generateToken = func() (string, error) { return synthetic, nil }
}
func pointer[T any](v T) *T { return &v }

func mustError(t *testing.T, actual, expected error) {
	t.Helper()
	if !errors.Is(actual, expected) {
		t.Fatalf("unexpected error: got %v want %v", actual, expected)
	}
}

func TestCredentialsInteroperateAgainstPythonVectors(t *testing.T) {
	type vectors struct {
		Cipher   string `json:"ciphertext"`
		Password string `json:"password_hash"`
	}
	var py vectors
	if err := json.Unmarshal(panelOracle(t, "vectors", t.TempDir()), &py); err != nil {
		t.Fatal(err)
	}
	a, dir := adminFixture(t)
	n := make([]byte, 12)
	for i := range n {
		n[i] = byte(i)
	}
	if got := a.cipher.sealFixture("ksm_测试-fixture 🧪", n); got != py.Cipher {
		t.Fatal("Python/Go AEAD byte vector mismatch")
	}
	if got, err := a.cipher.open(py.Cipher); err != nil || got != "ksm_测试-fixture 🧪" {
		t.Fatal("could not decrypt Python AEAD vector")
	}
	salt := make([]byte, 16)
	for i := range salt {
		salt[i] = byte(i)
	}
	v, err := passwordHashWithSalt(pwdOne, salt)
	if err != nil || v != py.Password || !passwordMatches(pwdOne, py.Password) || passwordMatches(pwdTwo, py.Password) {
		t.Fatal("Python/Go PBKDF2 vector mismatch")
	}
	for _, stored := range []string{"", "pbkdf2_sha256$0$00$00", "pbkdf2_sha256$9999999999$00$00", "fake$x$y$z"} {
		if passwordMatches(pwdOne, stored) {
			t.Fatal("invalid stored password accepted")
		}
	}
	fixedIDs(a, "go-credential-member", "go-credential-key")
	fixedToken(a, "ksm_go_test_synthetic_value")
	id, k, err := a.memberCreate(context.Background(), principal{isAdmin: true}, newMember{
		name: "fixture", login: "go-fixture", password: pwdOne, budget: 30, concurrency: 1})
	if err != nil || id != "go-credential-member" || k.id != "go-credential-key" {
		t.Fatal("could not create Go credentials")
	}
	var checks map[string]bool
	if err := json.Unmarshal(panelOracle(t, "verify-admitted-go-format", dir), &checks); err != nil || !checks["key"] || !checks["password"] {
		t.Fatal("Python rejected Go emitted credentials")
	}
}

func TestCredentialFailuresNoFallbackOrPlaintext(t *testing.T) {
	a, dir := adminFixture(t)
	ctx := context.Background()
	admin := principal{isAdmin: true}
	t.Run("strict AEAD", func(t *testing.T) {
		secret, err := a.cipher.seal("fixture-synthetic")
		if err != nil {
			t.Fatal(err)
		}
		other, err := a.cipher.seal("fixture-synthetic")
		if err != nil || secret == other {
			t.Fatal("nonce not fresh")
		}
		raw, err := base64.StdEncoding.DecodeString(secret)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 1
		for _, bad := range []string{base64.StdEncoding.EncodeToString(raw), secret[:len(secret)-4], secret + "\n", "x"} {
			plain, err := a.cipher.open(bad)
			mustError(t, err, undecryptable)
			if plain != "" {
				t.Fatal("tamper returned data")
			}
		}
		wrong, err := newKeyCipher(bytes.Repeat([]byte{2}, 32))
		if err != nil {
			t.Fatal(err)
		}
		p, err := wrong.open(secret)
		mustError(t, err, undecryptable)
		if p != "" {
			t.Fatal("wrong key produced data")
		}
	})
	t.Run("hash-only and old plaintext column ignored", func(t *testing.T) {
		q, err := a.state.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = q.ExecContext(ctx, "UPDATE member_keys SET key_plain='synthetic-prefill-never-read' WHERE id='key-b'"); err != nil {
			t.Fatal(err)
		}
		if err = q.Commit(); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(dir, "state.sqlite")
		before, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"key-a", "key-b"} {
			p, err := a.keyCopy(ctx, admin, id)
			mustError(t, err, keyUnavailable)
			if p != "" {
				t.Fatal("old key fetched")
			}
		}
		if id, err := a.state.authenticate(ctx, "ksm_fixture_b"); err != nil || id != "member-a" {
			t.Fatal("hash-only auth changed")
		}
		after, err := os.ReadFile(file)
		if err != nil || sha256.Sum256(before) != sha256.Sum256(after) {
			t.Fatal("legacy read paths wrote the database")
		}
	})
	t.Run("key missing and tampered", func(t *testing.T) {
		if _, err := newAdminProof(a.state, []byte{1}); !errors.Is(err, encryptionUnavailable) {
			t.Fatal("wrong key length accepted")
		}
		noKey, err := newAdminProof(a.state, nil)
		if err != nil {
			t.Fatal(err)
		}
		if issued, err := noKey.keyCreate(ctx, admin, "member-a", "credential required", nil); issued != (issuedKey{}) || !errors.Is(err, encryptionUnavailable) {
			t.Fatal("missing key created an issued credential")
		}
		k, err := a.keyCreate(ctx, admin, "member-a", "valid", nil)
		if err != nil {
			t.Fatal(err)
		}
		if p, err := noKey.keyCopy(ctx, admin, k.id); p != "" || !errors.Is(err, encryptionUnavailable) {
			t.Fatal("missing AEAD key presented a credential")
		}
		txn, err := a.state.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = txn.ExecContext(ctx, "UPDATE member_keys SET key_cipher='invalid' WHERE id=?", k.id); err != nil {
			t.Fatal(err)
		}
		if err = txn.Commit(); err != nil {
			t.Fatal(err)
		}
		if p, err := a.keyCopy(ctx, admin, k.id); p != "" || !errors.Is(err, undecryptable) {
			t.Fatal("tampered DB exposed a credential")
		}
		if _, err = a.state.authenticate(ctx, k.token); err != nil {
			t.Fatal("hash auth should not depend on AEAD state")
		}
	})
}

func TestAdminScopesTerminalStateAndRetention(t *testing.T) {
	ctx := context.Background()
	admin := principal{isAdmin: true}
	owner := principal{member: "member-a"}
	other := principal{member: "member-x"}
	a, dir := adminFixture(t)
	fixedIDs(a, "member-new", "key-new")
	fixedToken(a, "ksm_fixture_new_initial")
	mid, initial, err := a.memberCreate(ctx, admin, newMember{"测试成员", "admin-fixture-login", pwdOne, 500, 2})
	if err != nil || mid != "member-new" || initial.id != "key-new" {
		t.Fatalf("member create failed: %v", err)
	}
	newOwner := principal{member: mid}
	if plain, err := a.keyCopy(ctx, newOwner, initial.id); err != nil || plain != initial.token {
		t.Fatal("key copy/issue mismatch")
	}
	if mid, err := a.panelAuthenticate(ctx, "admin-fixture-login", pwdOne); err != nil || mid != "member-new" {
		t.Fatal("panel auth mismatch")
	}
	if mid, err := a.panelAuthenticate(ctx, "admin-fixture-login", initial.token); mid != "" || !errors.Is(err, loginRequired) {
		t.Fatal("API Key reached the panel auth method")
	}
	fixedIDs(a, "key-self")
	fixedToken(a, "ksm_fixture_self")
	self, err := a.keyCreate(ctx, owner, "member-a", "  自助 🧪  ", pointer(int64(0)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.keyCreate(ctx, owner, "member-x", "unowned", nil)
	mustError(t, err, keyNotOwned)
	_, err = a.keyCopy(ctx, other, self.id)
	mustError(t, err, keyNotOwned)
	mustError(t, a.keyEdit(ctx, other, self.id, "bad", pointer(int64(2))), keyNotOwned)
	mustError(t, a.keyRevoke(ctx, other, self.id), keyNotOwned)
	mustError(t, a.keyDelete(ctx, other, self.id), keyNotOwned)
	mustError(t, a.memberDelete(ctx, owner, "member-x"), adminOnly)
	mustError(t, a.keyEdit(ctx, owner, self.id, "更名", nil), nil)
	mustError(t, a.keyRevoke(ctx, owner, self.id), nil)
	mustError(t, a.keyRevoke(ctx, owner, self.id), nil)
	_, err = a.state.authenticate(ctx, self.token)
	mustError(t, err, denied)
	if p, err := a.keyCopy(ctx, owner, self.id); err != nil || p != self.token {
		t.Fatal("revoked Key lost authorized copy parity")
	}
	if result, err := a.keyBatch(ctx, owner, []string{self.id, self.id, "key-d", "absent"}, pointer(true)); err != nil || result != (bulkResult{1, 2}) {
		t.Fatalf("bulk key enabling mismatch: %v %v", result, err)
	}
	_, err = a.state.authenticate(ctx, self.token)
	mustError(t, err, nil)
	a.state.newID = func() (string, error) { return "fixture-rotate-use", nil }
	rid, err := a.state.reserve(ctx, rsv("member-a", "ksm_fixture_a", 60))
	mustError(t, err, nil)
	_, err = a.state.finish(ctx, rid, final{status: "settled", consumed: pointer(int64(55))})
	mustError(t, err, nil)
	fixedIDs(a, "key-rotated")
	fixedToken(a, "ksm_fixture_golden_rotation")
	rotated, err := a.memberRotate(ctx, admin, "member-a")
	mustError(t, err, nil)
	var cap, carry int64
	var period string
	err = a.state.db.QueryRowContext(ctx, "SELECT key_budget,key_used_carry,key_used_carry_period FROM member_keys WHERE id=?", rotated.id).Scan(&cap, &carry, &period)
	if err != nil || cap != 150 || carry != 55 || period != "2027-01" {
		t.Fatalf("rotation state mismatch: %d/%d/%s %v", cap, carry, period, err)
	}
	_, err = a.state.authenticate(ctx, "ksm_fixture_a")
	mustError(t, err, denied)
	_, err = a.state.reserve(ctx, rsv("member-a", rotated.token, 96))
	mustError(t, err, keyBudget)
	if p, err := a.keyCopy(ctx, owner, self.id); err != nil || p != self.token {
		t.Fatal("retired Key copy changed")
	}
	mustError(t, a.keyDelete(ctx, owner, rotated.id), nil)
	_, err = a.state.authenticate(ctx, rotated.token)
	mustError(t, err, denied)
	a.state.newID = func() (string, error) { return "fixture-member-history", nil }
	rid, err = a.state.reserve(ctx, rsv(mid, initial.token, 5))
	mustError(t, err, nil)
	_, err = a.state.finish(ctx, rid, final{status: "settled", consumed: pointer(int64(2))})
	mustError(t, err, nil)
	mustError(t, a.memberUpdate(ctx, admin, mid, pointer(int64(525)), pointer(false), pointer(int64(3))), nil)
	_, err = a.panelAuthenticate(ctx, "admin-fixture-login", pwdOne)
	mustError(t, err, loginRequired)
	_, err = a.keyCopy(ctx, newOwner, initial.id)
	mustError(t, err, loginRequired)
	mustError(t, a.memberUpdate(ctx, admin, mid, nil, pointer(true), nil), nil)
	mustError(t, a.memberSetLogin(ctx, admin, mid, "admin-fixture-login", pwdTwo), nil)
	_, err = a.panelAuthenticate(ctx, "admin-fixture-login", pwdTwo)
	mustError(t, err, nil)
	var authResult map[string]bool
	if err := json.Unmarshal(panelOracle(t, "auth-go-fixture", dir), &authResult); err != nil || !authResult["login"] {
		t.Fatal("Python login rejected Go password reset")
	}
	mustError(t, a.memberDelete(ctx, admin, mid), nil)
	_, err = a.state.authenticate(ctx, initial.token)
	mustError(t, err, denied)
	_, err = a.keyCopy(ctx, newOwner, initial.id)
	mustError(t, err, loginRequired)
	if p, err := a.keyCopy(ctx, admin, initial.id); err != nil || p != initial.token {
		t.Fatal("existing admin copy policy changed")
	}
	oracle(t, "recover", dir)
	_, err = a.keyCopy(ctx, admin, rotated.id)
	mustError(t, err, keyNotFound)

	// Compare all touched rows with an independently seeded live Python
	// sequence. Do not compare or print randomized hashes or ciphertext.
	p := t.TempDir()
	oracle(t, "seed", p)
	want := panelOracle(t, "gold", p)
	actual := panelOracle(t, "snapshot", dir)
	if !bytes.Equal(want, actual) {
		t.Fatal("administrative rows/audit/history differ from Python oracle (credential data intentionally not printed)")
	}
	data, err := os.ReadFile(filepath.Join(dir, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	for _, candidate := range []string{initial.token, self.token, rotated.token, pwdOne, pwdTwo} {
		if bytes.Contains(data, []byte(candidate)) || bytes.Contains(want, []byte(candidate)) || bytes.Contains(actual, []byte(candidate)) {
			t.Fatal("credential present in DB bytes")
		}
	}
	t.Log("member/Key/admin operation states, audit and history match Python; no synthetic raw credential in DB")
}

func TestAtomicRollbackAndSilentErrors(t *testing.T) {
	a, _ := adminFixture(t)
	ctx := context.Background()
	admin := principal{isAdmin: true}
	keyOwner := principal{member: "member-a"}
	q, err := a.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	ddl := []string{
		`CREATE TRIGGER create_fail BEFORE INSERT ON member_keys WHEN NEW.member_id='reject-member' BEGIN SELECT RAISE(ABORT,'sensitive-fixture-data'); END`,
		`CREATE TRIGGER audit_fail BEFORE INSERT ON audit WHEN NEW.action IN ('rotate','delete_key') BEGIN SELECT RAISE(ABORT,'sensitive-fixture-data'); END`,
	}
	for _, s := range ddl {
		if _, err := q.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	mustError(t, q.Commit(), nil)
	fixedIDs(a, "reject-member", "reject-key")
	fixedToken(a, "ksm_fixture_rollback_create")
	id, key, err := a.memberCreate(ctx, admin, newMember{name: "rollback fixture", budget: 100, concurrency: 1})
	mustError(t, err, adminStorageFailure)
	if id != "" || key != (issuedKey{}) {
		t.Fatal("failed create returned a credential")
	}
	var n int
	if err = a.state.db.QueryRowContext(ctx, "SELECT count(*) FROM members WHERE id='reject-member'").Scan(&n); err != nil || n != 0 {
		t.Fatal("partial member survived rolled back key create")
	}
	fixedIDs(a, "reject-rotation")
	fixedToken(a, "ksm_fixture_rollback_rotate")
	key, err = a.memberRotate(ctx, admin, "member-a")
	mustError(t, err, adminStorageFailure)
	if key != (issuedKey{}) {
		t.Fatal("failed rotation returned credential")
	}
	mustError(t, a.keyDelete(ctx, keyOwner, "key-a"), adminStorageFailure)
	if _, err = a.state.authenticate(ctx, "ksm_fixture_a"); err != nil {
		t.Fatal("atomic rollback lost old API credential")
	}
	var flag sql.NullInt64
	qr := a.state.db.QueryRowContext(ctx, "SELECT initial_key_deleted FROM members WHERE id='member-a'")
	if err := qr.Scan(&flag); err != nil || !flag.Valid || flag.Int64 != 0 {
		t.Fatal("rollback left tombstone")
	}
	if err = a.state.db.QueryRowContext(ctx, "SELECT count(*) FROM member_keys WHERE id='reject-rotation'").Scan(&n); err != nil || n != 0 {
		t.Fatal("partial rotation survived")
	}
}

func TestAdminValidationAndTxMemberReauth(t *testing.T) {
	a, _ := adminFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	owner := principal{member: "member-a"}
	_, err := a.keyCreate(ctx, owner, "member-a", "  ", nil)
	mustError(t, err, invalidKeyName)
	_, err = a.keyCreate(ctx, owner, "member-a", "valid", pointer(int64(-1)))
	mustError(t, err, invalidKeyBudget)
	_, err = a.keyCreate(ctx, principal{}, "member-a", "valid", nil)
	mustError(t, err, loginRequired)
	_, err = a.keyCreate(ctx, principal{isAdmin: true, member: "member-a"}, "member-x", "valid", nil)
	mustError(t, err, loginRequired)
	tx, err := a.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	pre := make(chan struct{})
	done := make(chan error, 1)
	go func() { close(pre); done <- a.keyEdit(ctx, owner, "key-a", "should not persist", pointer(int64(9))) }()
	<-pre
	select {
	case e := <-done:
		t.Fatalf("write completed before serialized check: %v", e)
	case <-time.After(25 * time.Millisecond):
	}
	if _, err := tx.ExecContext(ctx, "UPDATE members SET enabled=0 WHERE id='member-a'"); err != nil {
		t.Fatal(err)
	}
	mustError(t, tx.Commit(), nil)
	select {
	case err := <-done:
		mustError(t, err, loginRequired)
	case <-ctx.Done():
		t.Fatal("edit did not return after update committed")
	}
	var label string
	var cap int64
	if err = a.state.db.QueryRowContext(ctx, "SELECT label,key_budget FROM member_keys WHERE id='key-a'").Scan(&label, &cap); err != nil || label != "" || cap != 150 {
		t.Fatal("rejected actor changed key metadata")
	}
}

func TestBulkKeyChangesAreScopedAndAllOrNothing(t *testing.T) {
	a, _ := adminFixture(t)
	ctx := context.Background()
	owner := principal{member: "member-a"}
	first, second := "key-a", "key-b"
	ids := []string{first, first, second, "key-x", "absent"}
	out, err := a.keyBatch(ctx, owner, ids, pointer(false))
	if err != nil || out != (bulkResult{2, 2}) {
		t.Fatalf("disable: %v %v", out, err)
	}
	for _, token := range []string{"ksm_fixture_a", "ksm_fixture_b"} {
		_, err = a.state.authenticate(ctx, token)
		mustError(t, err, denied)
	}
	out, err = a.keyBatch(ctx, owner, ids, pointer(true))
	if err != nil || out != (bulkResult{2, 2}) {
		t.Fatalf("enable: %v %v", out, err)
	}
	tx, err := a.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	trigger := `CREATE TRIGGER batch_fail BEFORE INSERT ON audit
WHEN NEW.action='delete_key' AND (SELECT count(*) FROM audit WHERE action='delete_key')=1
BEGIN SELECT RAISE(ABORT, 'synthetic breakpoint'); END`
	if _, err := tx.ExecContext(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	mustError(t, tx.Commit(), nil)
	out, err = a.keyBatch(ctx, owner, ids, nil)
	mustError(t, err, adminStorageFailure)
	if out != (bulkResult{}) {
		t.Fatal("rolled back batch reported processed Keys")
	}
	for _, token := range []string{"ksm_fixture_a", "ksm_fixture_b", "ksm_fixture_x"} {
		_, err = a.state.authenticate(ctx, token)
		mustError(t, err, nil)
	}
	var count, flag int
	if err = a.state.db.QueryRowContext(ctx, "SELECT count(*) FROM audit WHERE action='delete_key'").Scan(&count); err != nil || count != 0 {
		t.Fatal("rolled back batch left an audit")
	}
	if err = a.state.db.QueryRowContext(ctx, "SELECT initial_key_deleted FROM members WHERE id='member-a'").Scan(&flag); err != nil || flag != 0 {
		t.Fatal("rolled back batch left a tombstone")
	}
	tx, err = a.state.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "DROP TRIGGER batch_fail"); err != nil {
		t.Fatal(err)
	}
	mustError(t, tx.Commit(), nil)
	out, err = a.keyBatch(ctx, owner, ids, nil)
	if err != nil || out != (bulkResult{2, 2}) {
		t.Fatalf("delete: %v %v", out, err)
	}
	_, err = a.state.authenticate(ctx, "ksm_fixture_x")
	mustError(t, err, nil)
}
