package stateproof

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

const legacyKeyStartup = `
import hashlib, sys
from pathlib import Path
fixture, directory, mode, key_id, deleted_token, survivor_id = sys.argv[1:]
fixture, directory = Path(fixture), Path(directory)
source = fixture.read_bytes()
assert hashlib.sha256(source).hexdigest() == "5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492"
db = directory / "state.sqlite"
key = directory / "synthetic-aead-key"
assert directory.stat().st_mode & 0o077 == 0
assert (directory / ".kivastep-stateproof").read_text() == "KivaStep stateproof database (synthetic only)\n"
assert db.is_file() and not db.is_symlink()
assert key.read_bytes() == b"\x01" * 32
from types import ModuleType
legacy = ModuleType("legacy_fixture")
legacy.__file__ = str(fixture)
sys.modules[legacy.__name__] = legacy
exec(compile(source, legacy.__file__, "exec"), legacy.__dict__)
l = legacy.Ledger(db, key)  # run the real bootstrap on the same database
if mode == "copy" or survivor_id:
    assert l.authenticate("ksm_go_fixture_survivor") == "member-a"
    assert l.get_key(survivor_id, "member-a") == "ksm_go_fixture_survivor"
    try:
        l.get_key(survivor_id, "member-x")
    except legacy.Rejected as e:
        assert e.code == 403
    else:
        raise AssertionError("foreign member copied a fixture key")
if mode == "deleted":
    try:
        l.authenticate(deleted_token)
    except legacy.Rejected as e:
        assert e.code == 401
    else:
        raise AssertionError("legacy startup resurrected a deleted key")
    assert l.authenticate("ksm_legacy_control") == "legacy-control"
    with l.connection() as c:
        assert c.execute("SELECT COUNT(*) FROM member_keys WHERE key_hash=?", (legacy.digest(deleted_token),)).fetchone()[0] == 0
        assert c.execute("SELECT COUNT(*) FROM member_keys WHERE id='legacy-legacy-control'").fetchone()[0] == 1
        assert c.execute("SELECT status,consumed,period FROM requests WHERE id='history'").fetchone()[:] == ("settled", 17, "2027-01")
        assert c.execute("SELECT COUNT(*) FROM audit WHERE action='delete_key' AND member_id='member-a'").fetchone()[0] == 1
elif mode == "copy":
    from unittest.mock import patch
    with patch.object(legacy.secrets, "token_urlsafe", return_value="python_fixture_interop"), patch.object(legacy.secrets, "token_hex", return_value=key_id):
        token = l.create_key("member-a", "Python issue fixture")
    assert token == "ksm_python_fixture_interop"
with l.connection() as c:
    assert c.execute("SELECT COUNT(*) FROM member_keys WHERE key_plain IS NOT NULL").fetchone()[0] == 0
`

func runLegacyKeyStartup(t *testing.T, dir, mode, keyID, deleted, survivor string) {
	t.Helper()
	fixture := os.Getenv("KIVASTEP_LEGACY_LEDGER_FIXTURE")
	if fixture == "" { fixture = "../../../ledger.py" }
	fixture, err := filepath.Abs(fixture)
	if err != nil { t.Fatal(err) }
	b, err := exec.Command("python3", "-I", "-B", "-c", legacyKeyStartup, fixture, dir, mode, keyID, deleted, survivor).CombinedOutput()
	if err != nil { t.Fatalf("synthetic legacy key startup: %v\n%s", err, b) }
}

func TestGoKeyDeletionSurvivesTwoLegacyStarts(t *testing.T) {
	for _, tc := range []struct { name string; rotate, bulk bool }{
		{"original_single", false, false}, {"original_bulk", false, true},
		{"rotated_single", true, false}, {"rotated_bulk", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, dir := adminFixture(t)
			ctx := context.Background()
			admin := principal{isAdmin: true}
			x, err := a.state.db.BeginTx(ctx, nil)
			if err != nil { t.Fatal(err) }
			defer x.Rollback()
			if _, err := x.ExecContext(ctx, "INSERT INTO members(id,name,budget,enabled,key_hash) VALUES('legacy-control','legacy fixture',200,1,?)", hash("ksm_legacy_control")); err != nil { t.Fatal(err) }
			if err := x.Commit(); err != nil { t.Fatal(err) }
			a.state.newID = func() (string, error) { return "history", nil }
			if _, err := a.state.reserve(ctx, rsv("member-a","ksm_fixture_a",20)); err != nil { t.Fatal(err) }
			if changed, err := a.state.finish(ctx,"history",final{status:"settled", consumed:pointer(int64(17))}); err != nil || !changed { t.Fatalf("history: %v", err) }
			deleted, keyID := "ksm_fixture_a", "key-a"
			if tc.rotate {
				fixedIDs(a,"go-rotated-key")
				fixedToken(a,"ksm_rotated_fixture")
				k, err := a.memberRotate(ctx,admin,"member-a")
				if err != nil { t.Fatal(err) }
				deleted, keyID = k.token, k.id
				var carry int64
				if err := a.state.db.QueryRowContext(ctx,"SELECT key_used_carry FROM member_keys WHERE id=?",keyID).Scan(&carry); err != nil || carry != 17 { t.Fatalf("rotate carry=%d err=%v",carry,err) }
			}
			fixedIDs(a,"go-survivor")
			fixedToken(a,"ksm_go_fixture_survivor")
			k, err := a.keyCreate(ctx,admin,"member-a","survivor",nil)
			if err != nil { t.Fatal(err) }
			if tc.bulk {
				got, err := a.keyBatch(ctx,admin,[]string{keyID,keyID},nil)
				if err != nil || got.processed != 1 { t.Fatalf("bulk: %+v, %v",got,err) }
			} else if err := a.keyDelete(ctx,admin,keyID); err != nil { t.Fatal(err) }
			var flag int
			if err := a.state.db.QueryRowContext(ctx,"SELECT initial_key_deleted FROM members WHERE id='member-a'").Scan(&flag); err != nil || flag != 1 {
				t.Fatalf("expected committed deletion marker; got %d, %v",flag,err)
			}
			_, err = a.state.authenticate(ctx,deleted)
			mustError(t,err,denied)
			for i:=0;i<2;i++ { runLegacyKeyStartup(t,dir,"deleted","unused",deleted,k.id) }
		})
	}
}

func TestAuthorizedKeyCopyAndHashAuthAcrossImplementations(t *testing.T) {
	a, dir := adminFixture(t)
	ctx := context.Background()
	fixedIDs(a,"go-survivor")
	fixedToken(a,"ksm_go_fixture_survivor")
	k,err:=a.keyCreate(ctx,principal{isAdmin:true},"member-a","Go issue fixture",nil)
	if err != nil { t.Fatal(err) }
	runLegacyKeyStartup(t,dir,"copy","python-issued","unused",k.id)
	got,err:=a.keyCopy(ctx,principal{member:"member-a"},"python-issued")
	if err!=nil || got!="ksm_python_fixture_interop" { t.Fatal("Go failed to copy Python-issued key") }
	deniedCopy, err := a.keyCopy(ctx,principal{member:"member-x"},"python-issued")
	mustError(t,err,keyNotOwned)
	if deniedCopy != "" { t.Fatal("foreign member received a fixture key") }
	if member,err:=a.state.authenticate(ctx,"ksm_python_fixture_interop"); err!=nil || member!="member-a" { t.Fatal("Go failed to authenticate Python-issued key") }
}

// TestLegacyRotationCarryAfterGoHandoff characterizes the current Python
// defect. It is not the required outcome after the rollback target is fixed.
func TestLegacyRotationCarryAfterGoHandoff(t *testing.T) {
	legacy := os.Getenv("KIVASTEP_LEGACY_LEDGER_FIXTURE")
	if legacy == "" {
		legacy = "../../../ledger.py"
	}
	run := func(t *testing.T, args ...string) {
		t.Helper()
		cmd := exec.Command("python3", append([]string{"-I", "-B", "testdata/legacy_rotation_carry.py", legacy}, args...)...)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("pinned ledger rotation oracle: %v\n%s", err, output)
		}
	}
	t.Run("legacy_twice_and_beijing_rollover", func(t *testing.T) {
		run(t)
	})
	t.Run("go_first_rotation_python_second", func(t *testing.T) {
		a, dir := adminFixture(t)
		ctx := context.Background()
		admin := principal{isAdmin: true}
		txn, err := a.state.db.BeginTx(ctx, nil)
		mustError(t, err, nil)
		defer txn.Rollback()
		_, err = txn.ExecContext(ctx, "UPDATE member_keys SET enabled=0 WHERE member_id='member-a' AND id<>'key-a'")
		mustError(t, err, nil)
		_, err = txn.ExecContext(ctx, "UPDATE member_keys SET key_budget=50 WHERE id='key-a'")
		mustError(t, err, nil)
		mustError(t, txn.Commit(), nil)
		a.state.newID = func() (string, error) { return "rotation-history", nil }
		id, err := a.state.reserve(ctx, rsv("member-a", "ksm_fixture_a", 40))
		mustError(t, err, nil)
		changed, err := a.state.finish(ctx, id, final{status: "settled", consumed: pointer(int64(40))})
		mustError(t, err, nil)
		if !changed {
			t.Fatal("fixture charge missing")
		}
		fixedIDs(a, "go-first-rotation")
		fixedToken(a, "ksm_go_fixture_first_rotation")
		first, err := a.memberRotate(ctx, admin, "member-a")
		mustError(t, err, nil)
		_, err = a.state.reserve(ctx, rsv("member-a", first.token, 15))
		mustError(t, err, keyBudget)
		// Python opens this same synthetic DB and attempts another rotation.
		run(t, dir)
	})
}
