"""Phase 4B canonical Python admin and crypto oracle, synthetic only."""
import json
from pathlib import Path
import sys
from unittest.mock import patch

import ledger

here = Path(sys.argv[2]).resolve()
mode = sys.argv[1]
at = "2027-01-31T15:59:59+00:00"
pwd1 = "密码-fixture 🧪-one"
pwd2 = "密码-fixture 🧪-two"
aead = b"\x01" * 32
fake = object.__new__(ledger.Ledger)
fake._key_aead = ledger.AESGCM(aead)

if mode == "vectors":
    with patch.object(ledger.secrets, "token_bytes", side_effect=lambda n: bytes(range(n))):
        out = {"ciphertext": fake.encrypt_key("ksm_测试-fixture 🧪"),
               "password_hash": ledger.hash_password(pwd1)}
elif mode == "verify-admitted-go-format":
    assert (here / ".kivastep-stateproof").read_text() == "KivaStep stateproof database (synthetic only)\n"
    fake.path = here / "state.sqlite"
    with fake.connection() as db:
        pwh, = db.execute("SELECT password_hash FROM members WHERE id='go-credential-member'").fetchone()
        cred, = db.execute("SELECT key_cipher FROM member_keys WHERE id='go-credential-key'").fetchone()
    out = {"password": ledger.verify_password(pwd1, pwh),
           "key": fake.decrypt_key(cred) == "ksm_go_test_synthetic_value"}
elif mode in ("auth-go-fixture", "gold", "snapshot"):
    assert (here / ".kivastep-stateproof").read_text() == "KivaStep stateproof database (synthetic only)\n"
    fake.path = here / "state.sqlite"

    def id_source(*ids):
        return patch.object(ledger.secrets, "token_hex", side_effect=ids)
    def token_source(suffix):
        return patch.object(ledger.secrets, "token_urlsafe", return_value=suffix)

    if mode == "auth-go-fixture":
        out = {"login": fake.authenticate_member("admin-fixture-login", pwd2) == "member-new",
               "has_cookie": False}
    elif mode == "gold":
        with patch.multiple(ledger, now=lambda: at, month=lambda: "2027-01"):
            with id_source("member-new", "key-new"), token_source("fixture_new_initial"):
                mid, key = fake.create("测试成员", 500, login="admin-fixture-login", password=pwd1, concurrency_limit=2)
            assert mid == "member-new" and key == "ksm_fixture_new_initial"
            assert fake.get_key("key-new", member_id="member-new") == key
            assert fake.authenticate_member("admin-fixture-login", pwd1) == mid
            with id_source("key-self"), token_source("fixture_self"):
                assert fake.create_key("member-a", "  自助 🧪  ", key_budget=0) == "ksm_fixture_self"
            fake.edit_key("key-self", "更名", None, member_id="member-a")
            def blocked(f, expected):
                try:
                    f()
                except ledger.Rejected as exc:
                    assert exc.error == expected
                else:
                    raise AssertionError(expected)
            blocked(lambda: fake.get_key("key-self", member_id="member-x"), "key_not_owned")
            blocked(lambda: fake.edit_key("key-self", "bad", 2, member_id="member-x"), "key_not_owned")
            blocked(lambda: fake.revoke_key("key-self", member_id="member-x"), "key_not_owned")
            blocked(lambda: fake.delete_key("key-self", member_id="member-x"), "key_not_owned")
            fake.revoke_key("key-self", member_id="member-a")
            fake.revoke_key("key-self", member_id="member-a")
            blocked(lambda: fake.authenticate("ksm_fixture_self"), "invalid_member_key")
            assert fake.get_key("key-self", member_id="member-a") == "ksm_fixture_self"
            assert fake.bulk_set_keys_enabled(["key-self", "key-self", "key-d", "absent"], 1, "member-a") == {"processed": 1, "skipped": 2}
            assert fake.authenticate("ksm_fixture_self") == "member-a"
            with id_source("fixture-rotate-use"):
                rid = fake.reserve("member-a", "ksm_fixture_a", "step-5", 60)
            fake.finish(rid, "settled", 55)
            with id_source("key-rotated"), token_source("fixture_golden_rotation"):
                rotated = fake.update("member-a", rotate=True)
            assert rotated == "ksm_fixture_golden_rotation"
            blocked(lambda: fake.authenticate("ksm_fixture_a"), "invalid_member_key")
            assert fake.get_key("key-self", member_id="member-a") == "ksm_fixture_self"
            fake.delete_key("key-rotated", member_id="member-a")
            blocked(lambda: fake.authenticate(rotated), "invalid_member_key")
            with id_source("fixture-member-history"):
                rid = fake.reserve(mid, key, "step-5", 5)
            fake.finish(rid, "settled", 2)
            fake.update(mid, budget=525, enabled=0, concurrency_limit=3)
            blocked(lambda: fake.authenticate_member("admin-fixture-login", pwd1), "member_login_required")
            fake.update(mid, enabled=1)
            fake.set_login(mid, "admin-fixture-login", pwd2)
            assert fake.authenticate_member("admin-fixture-login", pwd2) == mid
            fake.delete_member(mid)
            blocked(lambda: fake.authenticate(key), "invalid_member_key")
            assert fake.get_key("key-new") == key
            # Startup migration must not resurrect the deleted rotating Key.
            fake = ledger.Ledger(fake.path, here / "synthetic-aead-key")
            blocked(lambda: fake.get_key("key-rotated"), "key_not_found")
    if mode in ("gold", "snapshot"):
        with fake.connection() as db:
            out = {key: [dict(row) for row in db.execute(query)] for key, query in {
                "members": """SELECT id,name,budget,enabled,key_hash,deleted,login,
               password_hash IS NOT NULL AS has_pwh,concurrency_limit,initial_key_deleted FROM members ORDER BY id""",
                "member_keys": """SELECT id,member_id,key_hash,label,enabled,created_at,key_plain IS NOT NULL AS has_plain,
                key_cipher IS NOT NULL AS has_cipher,key_budget,key_used_carry,key_used_carry_period
                FROM member_keys ORDER BY id""",
                "requests": "SELECT * FROM requests ORDER BY id",
                "audit": "SELECT * FROM audit ORDER BY rowid"}.items()}
else:
    raise AssertionError(mode)
print(json.dumps(out, sort_keys=True, ensure_ascii=False))
