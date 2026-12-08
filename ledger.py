"""B1 local ledger. A debit is never inferred from missing or partial usage.

Account model (2026-12-04): a member logs into the panel with a registered
login + password (pbkdf2-hashed, salted). API Keys are separate: one member
may hold many Keys, each stored as its SHA-256 hash for auth. Since
2026-12-06 02:43 (owner decision per Dot 02:23) a new Key's full text is
stored ONLY as authenticated ciphertext in member_keys.key_cipher
(AES-256-GCM, key in a file outside the database), decrypted on demand
for the panel copy button. key_plain is retained but no longer written
or read (no destructive migration); old rows keep NULL in both columns
(their plaintext is unrecoverable by design). Budget and
concurrency limit are shared across all Keys of one member. On top
of that, each Key may carry its own Credits cap (member_keys
.key_budget, NULL = unlimited): admission checks the member budget
first, then the Key cap, and either failure answers 429 without
touching the upstream. Key usage is booked per request via
requests.key_id — the exact Key row id, never the 8-hex key_mask
prefix (which is display-only and cannot join back to a row).
"""
import base64
import hashlib
import hmac
import re
import secrets
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

# Monthly budget periods and daily chart days are Beijing time
# (Asia/Shanghai, UTC+8): the budget resets at Beijing midnight.
# requests.at stays UTC in storage; only the period/day derivation converts.
BEIJING = ZoneInfo("Asia/Shanghai")

INT_MAX_BUDGET = 10**12
MAX_CONCURRENCY = 8
DEFAULT_CONCURRENCY = 8
PBKDF2_ITERATIONS = 200_000

# Key encryption (2026-12-06 02:43, owner decision per Dot 02:23):
# a new Key's full text is stored only as AES-256-GCM ciphertext in
# member_keys.key_cipher. The 32-byte key lives in a file OUTSIDE the
# database (default /etc/kivastep-prod/key-encryption.key, 0600, owned
# by the service user) — never in the DB, never in a backup of the DB,
# never in the repo. Format of key_cipher: base64(nonce || ciphertext
# || tag), nonce 12 random bytes, tag 16 bytes (appended by AESGCM).
# Decryption happens only inside a fetch request; nothing is cached,
# logged, or embedded in a page. If the key file is lost, every stored
# ciphertext becomes undecryptable — recovery is creating a new Key or
# rotating (the hash still authenticates the old Key until then).
KEY_ENCRYPTION_FILE = Path("/etc/kivastep-prod/key-encryption.key")
KEY_CIPHER_NONCE_LEN = 12
KEY_CIPHER_TAG_LEN = 16
KEY_CIPHER_KEY_LEN = 32


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def month():
    return datetime.now(BEIJING).strftime("%Y-%m")


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def hash_password(password):
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt.hex()}${dk.hex()}"


def verify_password(password, stored):
    try:
        algo, iters, salt_hex, hash_hex = stored.split("$")
        if algo != "pbkdf2_sha256":
            return False
        dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                                 bytes.fromhex(salt_hex), int(iters))
        return hmac.compare_digest(dk.hex(), hash_hex)
    except (ValueError, TypeError, AttributeError):
        return False


def validate_key_budget(value):
    """Per-Key Credits cap: None = unlimited (member budget only);
    otherwise a non-negative int up to INT_MAX_BUDGET. Anything else
    is a 400. Zero is allowed: the Key can never pass admission."""
    if value is None:
        return None
    if type(value) is not int or not 0 <= value <= INT_MAX_BUDGET:
        raise Rejected(400, "invalid_key_budget")
    return value


def load_key_encryption_key(path):
    """Read the 32-byte AEAD key from a file outside the database.
    Raises a clear error when the file is missing or the wrong size —
    the service must fail to start rather than silently fall back to
    storing Keys in plaintext."""
    p = Path(path)
    try:
        raw = p.read_bytes()
    except FileNotFoundError:
        raise RuntimeError(
            f"key encryption file missing: {p} "
            "(create it with 32 random bytes, mode 0600, owned by the service user)")
    except OSError as e:
        raise RuntimeError(f"key encryption file unreadable: {p}: {e}")
    if len(raw) != KEY_CIPHER_KEY_LEN:
        raise RuntimeError(
            f"key encryption file {p}: expected {KEY_CIPHER_KEY_LEN} bytes, got {len(raw)}")
    return raw


class Rejected(Exception):
    def __init__(self, code, error):
        self.code, self.error = code, error


class Ledger:
    def __init__(self, path, key_encryption_file=None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # The AEAD key is loaded once at startup; a missing or invalid
        # key file raises here (fail loudly, never fall back to
        # plaintext storage). Callers that pass None get no encryption
        # and any Key creation fails with key_encryption_unavailable.
        self._key_aead = (AESGCM(load_key_encryption_key(key_encryption_file))
                          if key_encryption_file is not None else None)
        with self.connection(write=True) as db:
            # Resolving startup holds is deliberately conservative. Use only one
            # gateway process per database (an OS lock is acquired before init).
            # NB: do NOT use executescript() here. Under isolation_level=None
            # it implicitly commits, which ends the BEGIN IMMEDIATE transaction
            # opened by connection(write=True); everything after it would run
            # in autocommit and the one-time migration trio below (cleanup /
            # backfill / marker) would not be atomic. Execute the schema
            # statements one by one so the whole __init__ stays in a single
            # transaction (verified by test_atomicity_breakpoint.py BP1–BP3).
            for _stmt in """
            CREATE TABLE IF NOT EXISTS members (
              id TEXT PRIMARY KEY, name TEXT NOT NULL, budget INT NOT NULL CHECK(budget >= 0),
              enabled INT NOT NULL CHECK(enabled IN (0,1)), key_hash TEXT NOT NULL UNIQUE,
              deleted INT NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS member_keys (
              id TEXT PRIMARY KEY, member_id TEXT NOT NULL REFERENCES members(id),
              key_hash TEXT NOT NULL UNIQUE, label TEXT NOT NULL DEFAULT '',
              enabled INT NOT NULL CHECK(enabled IN (0,1)), created_at TEXT NOT NULL,
              key_plain TEXT, key_cipher TEXT);
            CREATE TABLE IF NOT EXISTS requests (
              id TEXT PRIMARY KEY, member_id TEXT NOT NULL REFERENCES members(id),
              period TEXT NOT NULL, model TEXT NOT NULL, reserved INT NOT NULL,
              consumed INT, status TEXT NOT NULL CHECK(status IN ('inflight','settled','unknown','released')),
              at TEXT NOT NULL,
              prompt_tokens INT, completion_tokens INT, latency_ms INT, credits REAL);
            -- Optional metadata kept separately so older gateway versions
            -- can still write to requests when rolling back the application.
            CREATE TABLE IF NOT EXISTS request_cache (
              request_id TEXT PRIMARY KEY REFERENCES requests(id) ON DELETE CASCADE,
              cached_input_tokens INTEGER NOT NULL CHECK(cached_input_tokens >= 0));
            CREATE INDEX IF NOT EXISTS requests_member_period ON requests(member_id, period);
            CREATE TABLE IF NOT EXISTS audit (at TEXT NOT NULL, action TEXT NOT NULL, member_id TEXT NOT NULL);
            -- Desensitized SSE frame observation (Dot 2026-12-05): one row
            -- per frame of an observed stream (me + step-5 chat only), plus
            -- a summary row (frame_no 0, kind 'summary') carrying the
            -- totals: usage_total = logical frames, usage_input = text
            -- frames, usage_output = usage frames, usage_cached = 1 when
            -- [DONE] arrived, prev_input = text frames dropped by the
            -- cap, conflict_code = distinct codes seen. Frame numbers,
            -- event kinds, usage numbers and conflict codes only — never
            -- prompt/output text or Keys.
            CREATE TABLE IF NOT EXISTS frame_observations (
              request_id TEXT NOT NULL REFERENCES requests(id),
              frame_no INTEGER NOT NULL,
              kind TEXT NOT NULL,
              usage_input INTEGER, usage_output INTEGER, usage_total INTEGER,
              usage_cached INTEGER, prev_input INTEGER, prev_output INTEGER,
              prev_cached INTEGER, conflict_code TEXT, resp_id TEXT, model TEXT,
              observed_at_ms INTEGER NOT NULL,
              PRIMARY KEY (request_id, frame_no));
            CREATE INDEX IF NOT EXISTS frame_obs_request ON frame_observations(request_id);
            """.split(";"):
                _stmt = _stmt.strip()
                if _stmt:
                    db.execute(_stmt)
            # Migration for databases created before the per-request breakdown
            # columns existed: add them without touching existing rows.
            have = {r[1] for r in db.execute("PRAGMA table_info(requests)")}
            for col, ddl in (("prompt_tokens", "INT"), ("completion_tokens", "INT"),
                             ("latency_ms", "INT"), ("credits", "REAL"),
                             ("key_mask", "TEXT"), ("key_id", "TEXT"), ("ttft_ms", "INT"),
                             # Inbound/outbound timing (2026-12-06): ms
                             # the gateway spent before sending upstream
                             # (inbound) and writing the response
                             # downstream (outbound). NULL where the
                             # milestone never happened.
                             ("inbound_ms", "INT"), ("outbound_ms", "INT"),
                             ("cache_creation_tokens", "INT"),
                             ("settle_reason", "TEXT"),
                             ("upstream_request_id", "TEXT"),
                             # Cut-stream billing probe (2026-12-05, temporary):
                             # per-request bucket snapshots around one upstream
                             # call. Observability only; never feeds admission
                             # or settlement.
                             ("probe_pre_remaining", "INT"),
                             ("probe_post_remaining", "INT"),
                             ("probe_pre_observed_at_ms", "INT"),
                             ("probe_post_observed_at_ms", "INT"),
                             ("probe_delta", "INT"),
                             ("probe_other_credits", "REAL"),
                             ("probe_status", "TEXT"),
                             # First-event timing (Dot 2026-12-05): JSON
                             # {"probe_ms","headers_ms","first_event_ms",
                             # "budget_ms"} from the gateway; ms from the
                             # request start, None where the milestone
                             # never happened. Observability only.
                             ("timing_json", "TEXT"),
                             # Request client (2026-12-07): the inbound
                             # User-Agent, for the log display only.
                             # NULL when the request carried none or the
                             # row predates the field. Display only.
                             ("client", "TEXT"),
                             # Thinking intensity (2026-12-08): the
                             # client's reasoning_effort for the log
                             # display only. "medium" when the client
                             # sent none on step-5/step-5-preview (the
                             # documented upstream default), NULL
                             # otherwise or for rows predating it.
                             ("reasoning_effort", "TEXT")):
                if col not in have:
                    db.execute(f"ALTER TABLE requests ADD COLUMN {col} {ddl}")
            # Account-model migration (2026-12-04): login + salted password
            # hash + per-member concurrency limit on members; one row per
            # member in member_keys for the pre-existing single Key, so old
            # Keys keep working with unchanged ownership.
            mhave = {r[1] for r in db.execute("PRAGMA table_info(members)")}
            if "login" not in mhave:
                # SQLite cannot ADD COLUMN with UNIQUE; use a plain column
                # plus a unique index (NULL logins stay allowed, and a
                # UNIQUE index permits multiple NULLs).
                db.execute("ALTER TABLE members ADD COLUMN login TEXT")
                db.execute("CREATE UNIQUE INDEX IF NOT EXISTS members_login_unique ON members(login)")
            if "password_hash" not in mhave:
                db.execute("ALTER TABLE members ADD COLUMN password_hash TEXT")
            if "concurrency_limit" not in mhave:
                db.execute("ALTER TABLE members ADD COLUMN concurrency_limit INT NOT NULL DEFAULT 8 "
                           "CHECK(concurrency_limit >= 1 AND concurrency_limit <= 8)")
            # Tombstone migration (2026-12-05): deleting a member keeps
            # the row (deleted=1) so past call records keep their
            # original name; only the tag '已删除成员' marks them.
            if "deleted" not in mhave:
                db.execute("ALTER TABLE members ADD COLUMN deleted INT NOT NULL DEFAULT 0")
            # Initial-Key deletion marker (2026-12-05): a member that
            # deleted its initial Key must never get it back. members
            # .key_hash is NOT NULL, so it cannot be cleared on delete;
            # instead delete_key() sets this flag, and the backfill below
            # skips flagged members. A member that never had its initial
            # Key backfilled and one that deleted it look identical
            # (key_hash present, no row for it) — the flag is what tells
            # them apart.
            if "initial_key_deleted" not in mhave:
                db.execute("ALTER TABLE members ADD COLUMN initial_key_deleted INT NOT NULL DEFAULT 0")
            # One-time migration (2026-12-05, Dot): clean up rows the old
            # backfill already resurrected, and flag members whose initial
            # Key is already gone. Runs exactly once, guarded by a marker
            # row; a second start is a no-op. Deleted members are left
            # alone: their legacy rows are disabled, cannot authenticate,
            # and deleting them would drop the key-name source of their
            # old call records.
            db.execute("""CREATE TABLE IF NOT EXISTS applied_migrations (
                          name TEXT PRIMARY KEY, applied_at TEXT NOT NULL)""")
            if not db.execute("SELECT 1 FROM applied_migrations WHERE name=?",
                              ("initial_key_resurrection_cleanup_20261205",)).fetchone():
                # (i) Resurrected legacy rows of live members: a legacy-id
                # row can only be created by the backfill, so one created
                # after a delete_key audit for the same member is a row
                # that came back after being deleted. The legacy-id filter
                # keeps rotated live Keys (random ids) out of this.
                resurrected = db.execute("""SELECT k.member_id FROM member_keys k
                    JOIN members m ON m.id = k.member_id
                    WHERE m.deleted=0 AND k.id='legacy-' || k.member_id
                    AND k.key_hash=m.key_hash
                    AND EXISTS (SELECT 1 FROM audit a WHERE a.member_id=k.member_id
                                AND a.action='delete_key' AND a.at < k.created_at)""").fetchall()
                for (mid,) in resurrected:
                    db.execute("DELETE FROM member_keys WHERE id='legacy-' || ?", (mid,))
                    db.execute("UPDATE members SET initial_key_deleted=1 WHERE id=?", (mid,))
                # (ii) Live members with no row for their key_hash and a
                # delete_key audit: the initial Key is already gone, so
                # the backfill below must not bring it back.
                gone = db.execute("""SELECT m.id FROM members m WHERE m.deleted=0
                    AND NOT EXISTS (SELECT 1 FROM member_keys k WHERE k.member_id=m.id
                                    AND k.key_hash=m.key_hash)
                    AND EXISTS (SELECT 1 FROM audit a WHERE a.member_id=m.id
                                AND a.action='delete_key')""").fetchall()
                for (mid,) in gone:
                    db.execute("UPDATE members SET initial_key_deleted=1 WHERE id=?", (mid,))
                db.execute("INSERT INTO applied_migrations VALUES (?,?)",
                           ("initial_key_resurrection_cleanup_20261205", now()))
            # Plaintext Key storage (2026-12-06, owner decision): add
            # member_keys.key_plain. 2026-12-06 02:21 owner decision
            # (overriding Dot 01:56/02:07): new Keys write key_plain
            # again, so the per-permission single-fetch copy button
            # returns a usable Key; list pages still never select it.
            # The column is kept and existing rows are NOT deleted or
            # revoked. One-time, guarded by a marker row like the
            # cleanup above; the backfill below leaves it NULL too.
            # Auth still compares key_hash only.
            # NOTE 2026-12-06 02:43 (owner decision per Dot 02:23):
            # key_plain is NO LONGER written or read — new Keys store
            # only authenticated ciphertext in key_cipher (see the
            # migration below). The column stays (no destructive
            # migration per Dot 02:07); rows written during the
            # 02:21–02:43 plaintext window keep their values but are
            # treated as unretrievable (get_key ignores key_plain).
            if not db.execute("SELECT 1 FROM applied_migrations WHERE name=?",
                              ("key_plaintext_20261206",)).fetchone():
                khave = {r[1] for r in db.execute("PRAGMA table_info(member_keys)")}
                if "key_plain" not in khave:
                    db.execute("ALTER TABLE member_keys ADD COLUMN key_plain TEXT")
                db.execute("INSERT INTO applied_migrations VALUES (?,?)",
                           ("key_plaintext_20261206", now()))
            # Authenticated-encryption storage (2026-12-06 02:43, owner
            # decision per Dot 02:23): add member_keys.key_cipher.
            # New Keys store only ciphertext here; key_plain is no
            # longer written or read. One-time, guarded by a marker
            # row; the backfill below leaves it NULL too.
            if not db.execute("SELECT 1 FROM applied_migrations WHERE name=?",
                              ("key_encrypted_20261206",)).fetchone():
                khave = {r[1] for r in db.execute("PRAGMA table_info(member_keys)")}
                if "key_cipher" not in khave:
                    db.execute("ALTER TABLE member_keys ADD COLUMN key_cipher TEXT")
                db.execute("INSERT INTO applied_migrations VALUES (?,?)",
                           ("key_encrypted_20261206", now()))
            # Key-level budget limit (2026-12-06, owner decision):
            # member_keys.key_budget, NULL = unlimited (member budget
            # only). Old rows keep NULL, so pre-change Keys behave
            # exactly as before. The CHECK mirrors INT_MAX_BUDGET
            # (10**12); Python-side validate_key_budget() enforces the
            # same range on every write path.
            if not db.execute("SELECT 1 FROM applied_migrations WHERE name=?",
                              ("key_budget_20261206",)).fetchone():
                khave = {r[1] for r in db.execute("PRAGMA table_info(member_keys)")}
                if "key_budget" not in khave:
                    db.execute("ALTER TABLE member_keys ADD COLUMN key_budget INT "
                               "CHECK(key_budget IS NULL OR (key_budget >= 0 "
                               "AND key_budget <= 1000000000000))")
                db.execute("INSERT INTO applied_migrations VALUES (?,?)",
                           ("key_budget_20261206", now()))
            # Rotation carry (2026-12-07, owner decision per Dot
            # 2026-12-06 05:13): member_keys.key_used_carry +
            # key_used_carry_period. Rotating a Key must NOT zero the
            # original cap or this month's used amount: the replacement
            # Key inherits the revoked Keys' caps (summed; NULL if any
            # was unlimited) and their used-this-period (summed), so
            # admission keeps counting the same spend against the same
            # limit. The carry counts only while its period is the
            # current Beijing month; at month rollover it drops out
            # automatically, exactly like requests rows do. Old rows
            # keep 0/NULL, so pre-change Keys behave as before.
            if not db.execute("SELECT 1 FROM applied_migrations WHERE name=?",
                              ("key_used_carry_20261207",)).fetchone():
                khave = {r[1] for r in db.execute("PRAGMA table_info(member_keys)")}
                if "key_used_carry" not in khave:
                    db.execute("ALTER TABLE member_keys ADD COLUMN key_used_carry INT "
                               "NOT NULL DEFAULT 0 CHECK(key_used_carry >= 0)")
                if "key_used_carry_period" not in khave:
                    db.execute("ALTER TABLE member_keys ADD COLUMN key_used_carry_period TEXT")
                db.execute("INSERT INTO applied_migrations VALUES (?,?)",
                           ("key_used_carry_20261207", now()))
            # Legacy-Key backfill (account model, 2026-12-04): one row per
            # member for the pre-existing single Key, so old Keys keep
            # working. Soft-deleted members (deleted=1) are excluded, so a
            # deleted initial Key is not resurrected on restart (2026-12-05
            # legacy fix); members flagged initial_key_deleted=1 are
            # excluded too, so a live member that deleted its initial Key
            # never gets it back (2026-12-05 live-member fix).
            db.execute("""INSERT OR IGNORE INTO member_keys (id, member_id, key_hash, label, enabled, created_at)
                          SELECT 'legacy-' || id, id, key_hash, '初始 Key', enabled, ? FROM members WHERE deleted=0 AND initial_key_deleted=0""",
                       (now(),))
            db.execute("UPDATE requests SET status='unknown' WHERE status='inflight'")

    @contextmanager
    def connection(self, write=False):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if db.in_transaction:
                db.commit()
        except BaseException:
            if db.in_transaction:
                db.rollback()
            raise
        finally:
            db.close()

    def encrypt_key(self, token):
        """Authenticated-encrypt one Key's full text for storage
        (AES-256-GCM, fresh random nonce per Key). Fails loudly when
        no encryption key is configured — never silently falls back
        to plaintext storage."""
        if self._key_aead is None:
            raise Rejected(500, "key_encryption_unavailable")
        nonce = secrets.token_bytes(KEY_CIPHER_NONCE_LEN)
        blob = self._key_aead.encrypt(nonce, token.encode("utf-8"), None)
        return base64.b64encode(nonce + blob).decode("ascii")

    def decrypt_key(self, cipher_b64):
        """Decrypt one stored ciphertext. Raises 500 key_decrypt_failed
        on any authentication failure — a tampered ciphertext never
        yields plaintext, right or wrong. Nothing is cached or logged."""
        if self._key_aead is None:
            raise Rejected(500, "key_encryption_unavailable")
        try:
            raw = base64.b64decode(cipher_b64, validate=True)
            nonce, blob = raw[:KEY_CIPHER_NONCE_LEN], raw[KEY_CIPHER_NONCE_LEN:]
            if len(nonce) != KEY_CIPHER_NONCE_LEN or len(blob) <= KEY_CIPHER_TAG_LEN:
                raise ValueError("short ciphertext")
            return self._key_aead.decrypt(nonce, blob, None).decode("utf-8")
        except (ValueError, InvalidTag):
            raise Rejected(500, "key_decrypt_failed")

    def authenticate(self, token):
        """API-Key auth: token must be a live Key of an enabled member.
        Only the hash is ever compared; key_cipher is decrypted only
        for the panel copy fetch, never for auth."""
        if not token.startswith("ksm_") or len(token) > 80:
            raise Rejected(401, "invalid_member_key")
        with self.connection() as db:
            member = db.execute("""SELECT m.id FROM members m JOIN member_keys k
                ON k.member_id = m.id WHERE k.key_hash=? AND k.enabled=1 AND m.enabled=1
                AND m.deleted=0""",
                (digest(token),)).fetchone()
        if not member:
            raise Rejected(401, "invalid_member_key")
        return member["id"]

    def authenticate_member(self, login, password):
        """Panel login: registered login + member password. A Key can never
        log into the panel. Returns the member id, else raises 401."""
        if not login or not password or len(login) > 64 or len(password) > 128:
            raise Rejected(401, "member_login_required")
        with self.connection() as db:
            row = db.execute("SELECT id, enabled, deleted, password_hash FROM members WHERE login=?",
                             (login,)).fetchone()
        if not row or row["enabled"] != 1 or row["deleted"] or not row["password_hash"]:
            raise Rejected(401, "member_login_required")
        if not verify_password(password, row["password_hash"]):
            raise Rejected(401, "member_login_required")
        return row["id"]

    def get_member(self, member_id):
        with self.connection() as db:
            row = db.execute("SELECT * FROM members WHERE id=?", (member_id,)).fetchone()
        return dict(row) if row else None

    def _new_key(self, db, member_id, label, key_budget=None, key_used_carry=0, key_used_carry_period=None):
        # 2026-12-06 02:43 owner decision (per Dot 02:23): new Keys
        # store ONLY authenticated ciphertext in key_cipher (key_plain
        # stays NULL, never written or read). Auth still compares the
        # hash only; list pages never select key_cipher.
        # Rotation carry (2026-12-07, owner decision per Dot 2026-12-06
        # 05:13): a rotated Key inherits the revoked Keys' cap and used
        # amount via key_used_carry/key_used_carry_period (see update(),
        # rotate=True). A brand-new Key (create_key) starts at 0/NULL:
        # it replaces nothing, so nothing carries over.
        budget = validate_key_budget(key_budget)
        if type(key_used_carry) is not int or key_used_carry < 0:
            raise Rejected(400, "invalid_key_used_carry")
        token = "ksm_" + secrets.token_urlsafe(32)
        cipher = self.encrypt_key(token)
        db.execute("INSERT INTO member_keys (id, member_id, key_hash, label, enabled, created_at, "
                   "key_plain, key_cipher, key_budget, key_used_carry, key_used_carry_period) "
                   "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                   (secrets.token_hex(8), member_id, digest(token), label, 1, now(), None, cipher, budget,
                    key_used_carry, key_used_carry_period))
        return token

    def create(self, name, budget, login=None, password=None, concurrency_limit=DEFAULT_CONCURRENCY):
        if concurrency_limit is None:
            concurrency_limit = DEFAULT_CONCURRENCY
        if type(concurrency_limit) is not int or not 1 <= concurrency_limit <= MAX_CONCURRENCY:
            raise Rejected(400, "invalid_concurrency_limit")
        if login is not None and (login.lower() == "admin" or not login):
            raise Rejected(400, "invalid_login")
        if (login is None) != (password is None):
            raise Rejected(400, "login_and_password_required")
        if password is not None and not 8 <= len(password) <= 128:
            raise Rejected(400, "invalid_password")
        member_id = secrets.token_hex(8)
        with self.connection(write=True) as db:
            if login is not None:
                clash = db.execute("SELECT id FROM members WHERE login=? AND deleted=0",
                       (login,)).fetchone()
                if clash:
                    raise Rejected(400, "login_taken")
            token = "ksm_" + secrets.token_urlsafe(32)
            db.execute("""INSERT INTO members
                (id,name,budget,enabled,key_hash,login,password_hash,concurrency_limit,deleted)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                       (member_id, name, budget, 1, digest(token), login,
                        hash_password(password) if password else None, concurrency_limit, 0))
            # 2026-12-06 02:43 owner decision (per Dot 02:23): initial
            # Key plaintext is stored only as authenticated ciphertext
            # in key_cipher (shown once at creation, decryptable later
            # via the single-fetch copy button); key_plain stays NULL.
            db.execute("INSERT INTO member_keys (id, member_id, key_hash, label, enabled, created_at, "
                       "key_plain, key_cipher, key_budget) VALUES (?,?,?,?,?,?,?,?,?)",
                       (secrets.token_hex(8), member_id, digest(token), "初始 Key", 1, now(), None,
                        self.encrypt_key(token), None))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "create", member_id))
        return member_id, token

    def set_login(self, member_id, login, password):
        """Admin fills in (or resets) a member's panel login + password.
        Used for pre-existing members created before the account model."""
        if not login or login.lower() == "admin" or len(login) > 64:
            raise Rejected(400, "invalid_login")
        if not password or not 8 <= len(password) <= 128:
            raise Rejected(400, "invalid_password")
        with self.connection(write=True) as db:
            row = db.execute("SELECT id, deleted FROM members WHERE id=?", (member_id,)).fetchone()
            if not row or row["deleted"]:
                raise Rejected(404, "member_not_found")
            clash = db.execute("SELECT id FROM members WHERE login=? AND id!=? AND deleted=0",
                               (login, member_id)).fetchone()
            if clash:
                raise Rejected(400, "login_taken")
            db.execute("UPDATE members SET login=?, password_hash=? WHERE id=?",
                       (login, hash_password(password), member_id))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "set_login", member_id))

    def create_key(self, member_id, label="", key_budget=None):
        """Member (self-service) or admin creates one more Key for a member.
        A name is required (1-64 chars after trimming). Plaintext is
        returned exactly once, only here; the hash is stored for auth
        and the full text is stored only as authenticated ciphertext
        in key_cipher (owner decision 2026-12-06 02:43 per Dot 02:23),
        so the single-fetch copy button can decrypt and return it
        later. key_budget is the per-Key Credits cap (None = unlimited,
        member budget only); an invalid value is a 400."""
        label = (label or "").strip()
        if not 1 <= len(label) <= 64:
            raise Rejected(400, "invalid_key_name")
        budget = validate_key_budget(key_budget)
        with self.connection(write=True) as db:
            row = db.execute("SELECT id, enabled, deleted FROM members WHERE id=?", (member_id,)).fetchone()
            if not row:
                raise Rejected(404, "member_not_found")
            if row["deleted"]:
                raise Rejected(404, "member_not_found")
            if row["enabled"] != 1:
                raise Rejected(403, "member_disabled")
            token = self._new_key(db, member_id, label, budget)
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "create_key", member_id))
        return token

    def edit_key(self, key_id, label, key_budget, member_id=None):
        """Rename a Key and/or set (or clear, with None) its Credits cap,
        in one transaction. A name is required (1-64 chars after
        trimming, same as create_key); the cap is a non-negative int up
        to INT_MAX_BUDGET (None = unlimited). A member may only change
        their own Keys (member_id given); admin passes None. Raises 404
        for an unknown Key, 403 for someone else's Key, 400 for an
        invalid name or cap. Audited as edit_key; the cap itself is
        never a reason to touch already-settled rows."""
        label = (label or "").strip()
        if not 1 <= len(label) <= 64:
            raise Rejected(400, "invalid_key_name")
        budget = validate_key_budget(key_budget)
        with self.connection(write=True) as db:
            row = db.execute("SELECT member_id FROM member_keys WHERE id=?", (key_id,)).fetchone()
            if not row:
                raise Rejected(404, "key_not_found")
            if member_id is not None and row["member_id"] != member_id:
                raise Rejected(403, "key_not_owned")
            db.execute("UPDATE member_keys SET label=?, key_budget=? WHERE id=?",
                       (label, budget, key_id))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "edit_key", row["member_id"]))
        return True

    @staticmethod
    def _key_used_locked(db, key_id, period):
        """Used Credits for one Key in one period, from its own
        requests rows only: settled consumed + inflight/unknown
        reserved. Same formula as key_usage()/reserve() and the
        list_keys() subquery; kept in one place so the three can
        never drift. Callers add key_used_carry separately."""
        row = db.execute("""SELECT COALESCE(SUM(CASE
            WHEN status='settled' THEN consumed WHEN status IN ('inflight','unknown') THEN reserved
            ELSE 0 END),0) FROM requests WHERE key_id=? AND period=?""",
            (key_id, period)).fetchone()
        return row[0]

    def key_usage(self, key_id, period=None):
        """Credits one Key has occupied this period: settled rows count
        their consumed, inflight/unknown rows their reservation — the
        same formula as the member budget check — PLUS any carry from
        rotation (key_used_carry, counted only while its period is the
        requested period, so a carry from a past month never leaks
        into the new month). Rows written before requests.key_id
        existed (NULL) never count toward any Key; the member budget
        still counts them as before."""
        period = period or month()
        with self.connection() as db:
            row = db.execute("SELECT key_used_carry, key_used_carry_period FROM member_keys WHERE id=?",
                             (key_id,)).fetchone()
            carry = row["key_used_carry"] if row and row["key_used_carry_period"] == period else 0
            used = self._key_used_locked(db, key_id, period)
        return carry + used

    def list_keys(self, member_id=None, sort="created", direction="asc"):
        """Keys, sortable. sort in {member, created, status}; direction
        in {asc, desc}. Defaults keep the historical order (created ASC).
        Neither key_plain nor key_cipher is ever selected here: list
        pages cannot carry full Keys; a single Key is decrypted on
        demand via get_key(). summary()/API views never see them
        either, so /v1/usage cannot dump full Keys. Each row also
        carries key_budget (None = unlimited) and key_used (this
        period's occupied Credits for that Key, same formula as
        key_usage() — its own requests rows plus any rotation carry
        from the current period)."""
        d = "DESC" if direction == "desc" else "ASC"
        order = {
            "member": f"m.name {d}, k.created_at, k.id",
            "created": f"k.created_at {d}, k.id",
            "status": f"k.enabled {d}, k.created_at, k.id",
        }.get(sort, "k.created_at ASC, k.id")
        with self.connection() as db:
            rows = db.execute(f"""SELECT k.id, k.member_id, m.name AS member_name,
                k.label, k.enabled, k.created_at, substr(k.key_hash, 1, 8) AS key_prefix,
                k.key_budget, COALESCE(u.used, 0) + CASE WHEN k.key_used_carry_period = ?
                    THEN k.key_used_carry ELSE 0 END AS key_used
                FROM member_keys k JOIN members m ON m.id = k.member_id
                LEFT JOIN (SELECT key_id, COALESCE(SUM(CASE
                    WHEN status='settled' THEN consumed
                    WHEN status IN ('inflight','unknown') THEN reserved
                    ELSE 0 END),0) AS used FROM requests WHERE period=? GROUP BY key_id) u
                ON u.key_id = k.id
                WHERE (? IS NULL OR k.member_id=?) ORDER BY {order}""",
                (month(), month(), member_id, member_id)).fetchall()
        return [dict(r) for r in rows]

    def get_key(self, key_id, member_id=None):
        """Full text of one Key, decrypted on demand for the
        per-permission single-fetch copy endpoint. Returns None when
        no ciphertext is stored for this Key (key_cipher NULL — legacy
        rows and Keys from the 2026-12-06 plaintext window, whose
        key_plain is no longer read); the panel then prompts to create
        a new Key or rotate. Raises 404 for an unknown Key, 403 when
        member_id is given and the Key is not theirs, 500 when the
        ciphertext fails authentication."""
        with self.connection() as db:
            row = db.execute("SELECT member_id, key_cipher FROM member_keys WHERE id=?",
                             (key_id,)).fetchone()
        if not row:
            raise Rejected(404, "key_not_found")
        if member_id is not None and row["member_id"] != member_id:
            raise Rejected(403, "key_not_owned")
        if row["key_cipher"] is None:
            return None
        return self.decrypt_key(row["key_cipher"])

    def revoke_key(self, key_id, member_id=None):
        """Disable one Key (admin: any member's; member: only their own).
        The Key stops working for API calls immediately."""
        with self.connection(write=True) as db:
            row = db.execute("SELECT member_id, enabled FROM member_keys WHERE id=?",
                             (key_id,)).fetchone()
            if not row:
                raise Rejected(404, "key_not_found")
            if member_id is not None and row["member_id"] != member_id:
                raise Rejected(403, "key_not_owned")
            if row["enabled"] == 1:
                db.execute("UPDATE member_keys SET enabled=0 WHERE id=?", (key_id,))
                db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "revoke_key", row["member_id"]))
        return True

    def delete_key(self, key_id, member_id=None):
        """Hard-delete one Key row (admin: any member's; member: only
        their own). The Key stops working for API calls immediately and
        disappears from the Key tables. Call history is untouched: it is
        booked per member, not per Key, and requests carry no reference
        to member_keys. Revoked Keys can be deleted, live ones too
        (delete implies revoke). Deleting the initial Key also sets
        members.initial_key_deleted, so the startup backfill never
        resurrects it."""
        with self.connection(write=True) as db:
            row = db.execute("SELECT member_id, key_hash FROM member_keys WHERE id=?",
                             (key_id,)).fetchone()
            if not row:
                raise Rejected(404, "key_not_found")
            if member_id is not None and row["member_id"] != member_id:
                raise Rejected(403, "key_not_owned")
            db.execute("DELETE FROM member_keys WHERE id=?", (key_id,))
            # Deleting the member's initial Key (the row carrying
            # members.key_hash) must survive restarts: the startup
            # backfill keys off key_hash and would otherwise insert the
            # row back. Mark the member so the backfill skips it.
            mrow = db.execute("SELECT key_hash FROM members WHERE id=?",
                              (row["member_id"],)).fetchone()
            if mrow and mrow["key_hash"] == row["key_hash"]:
                db.execute("UPDATE members SET initial_key_deleted=1 WHERE id=?",
                           (row["member_id"],))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "delete_key", row["member_id"]))
        return True

    def bulk_delete_keys(self, key_ids, member_id=None):
        """Bulk delete (panel checkbox action). Same per-Key semantics
        as delete_key: hard-delete, initial-Key flag, one delete_key
        audit row per Key. Unknown ids and (for a member scope) Keys
        owned by someone else are skipped, never acted on; the rest
        still go through. Returns {"processed": n, "skipped": m}."""
        processed = skipped = 0
        with self.connection(write=True) as db:
            for key_id in dict.fromkeys(key_ids or []):
                row = db.execute("SELECT member_id, key_hash FROM member_keys WHERE id=?",
                                 (key_id,)).fetchone()
                if not row or (member_id is not None and row["member_id"] != member_id):
                    skipped += 1
                    continue
                db.execute("DELETE FROM member_keys WHERE id=?", (key_id,))
                mrow = db.execute("SELECT key_hash FROM members WHERE id=?",
                                  (row["member_id"],)).fetchone()
                if mrow and mrow["key_hash"] == row["key_hash"]:
                    db.execute("UPDATE members SET initial_key_deleted=1 WHERE id=?",
                               (row["member_id"],))
                db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "delete_key", row["member_id"]))
                processed += 1
        return {"processed": processed, "skipped": skipped}

    def bulk_set_keys_enabled(self, key_ids, enabled, member_id=None):
        """Bulk disable (enabled=0) / enable (enabled=1). Disabling
        writes one revoke_key audit row per Key that was live, exactly
        like revoke_key; enabling writes one enable_key row per Key
        that was revoked. Unknown ids and Keys owned by someone else
        (member scope) are skipped. Returns counts."""
        processed = skipped = 0
        with self.connection(write=True) as db:
            for key_id in dict.fromkeys(key_ids or []):
                row = db.execute("SELECT member_id, enabled FROM member_keys WHERE id=?",
                                 (key_id,)).fetchone()
                if not row or (member_id is not None and row["member_id"] != member_id):
                    skipped += 1
                    continue
                if row["enabled"] == enabled:
                    skipped += 1
                    continue
                db.execute("UPDATE member_keys SET enabled=? WHERE id=?", (enabled, key_id))
                db.execute("INSERT INTO audit VALUES (?,?,?)",
                           (now(), "revoke_key" if enabled == 0 else "enable_key",
                            row["member_id"]))
                processed += 1
        return {"processed": processed, "skipped": skipped}

    def bulk_delete_members(self, member_ids):
        """Bulk delete (admin panel checkbox action). Same per-member
        semantics as delete_member: tombstone, all Keys disabled at
        once, one delete_member audit row per member. Unknown ids and
        already-deleted members are skipped. Returns counts."""
        processed = skipped = 0
        with self.connection(write=True) as db:
            for mid in dict.fromkeys(member_ids or []):
                row = db.execute("SELECT id, deleted FROM members WHERE id=?", (mid,)).fetchone()
                if not row or row["deleted"]:
                    skipped += 1
                    continue
                db.execute("UPDATE member_keys SET enabled=0 WHERE member_id=?", (mid,))
                db.execute("UPDATE members SET deleted=1, enabled=0 WHERE id=?", (mid,))
                db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "delete_member", mid))
                processed += 1
        return {"processed": processed, "skipped": skipped}

    def bulk_set_members_enabled(self, member_ids, enabled):
        """Bulk disable / enable members. Same audit as update (one
        update row per member actually changed). Deleted members are
        tombstones and are skipped, never re-enabled. Returns counts."""
        processed = skipped = 0
        with self.connection(write=True) as db:
            for mid in dict.fromkeys(member_ids or []):
                row = db.execute("SELECT id, enabled, deleted FROM members WHERE id=?",
                                 (mid,)).fetchone()
                if not row or row["deleted"]:
                    skipped += 1
                    continue
                if row["enabled"] == enabled:
                    skipped += 1
                    continue
                db.execute("UPDATE members SET enabled=? WHERE id=?", (enabled, mid))
                db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "update", mid))
                processed += 1
        return {"processed": processed, "skipped": skipped}

    def update(self, member_id, *, budget=None, enabled=None, rotate=False, concurrency_limit=None):
        token = None
        with self.connection(write=True) as db:
            row = db.execute("SELECT * FROM members WHERE id=?", (member_id,)).fetchone()
            if not row or row["deleted"]:
                raise Rejected(404, "member_not_found")
            if concurrency_limit is not None and (
                    type(concurrency_limit) is not int
                    or not 1 <= concurrency_limit <= MAX_CONCURRENCY):
                raise Rejected(400, "invalid_concurrency_limit")
            if rotate:
                # Rotation revokes every live Key of the member and issues
                # one fresh Key; old Keys stop working immediately.
                # The replacement inherits the revoked Keys' cap and used
                # amount (owner decision 2026-12-07 per Dot 2026-12-06
                # 05:13 — rotation must NOT zero them): cap = sum of the
                # finite caps (NULL only when no revoked Key had a finite
                # cap — the initial Key is unlimited by construction, so
                # it must not veto an explicit cap set on another Key);
                # used = sum of their used-this-period, stored as
                # key_used_carry, so admission keeps counting the same
                # spend against the same limit and the old spend is
                # counted exactly once (the old rows keep their old
                # key_id and never count toward the new Key's own rows).
                # With no live Key to inherit from, the replacement
                # starts unlimited/0. Edge case: if an unlimited Key was
                # heavily used alongside a capped one, the summed used
                # can already exhaust the summed cap — the admin can
                # raise the cap with edit_key; the member budget still
                # bounds total spend either way.
                live = db.execute("SELECT id, key_budget FROM member_keys "
                                  "WHERE member_id=? AND enabled=1", (member_id,)).fetchall()
                period = month()
                new_budget = None
                new_carry = 0
                if live:
                    finite = [r["key_budget"] for r in live if r["key_budget"] is not None]
                    if finite:
                        new_budget = sum(finite)
                    for r in live:
                        new_carry += self._key_used_locked(db, r["id"], period)
                db.execute("UPDATE member_keys SET enabled=0 WHERE member_id=? AND enabled=1",
                           (member_id,))
                token = self._new_key(db, member_id, "轮换 Key", new_budget, new_carry,
                                      period if live else None)
            db.execute("UPDATE members SET budget=?,enabled=?,key_hash=?,concurrency_limit=? WHERE id=?", (
                row["budget"] if budget is None else budget, row["enabled"] if enabled is None else enabled,
                row["key_hash"] if token is None else digest(token),
                row["concurrency_limit"] if concurrency_limit is None else concurrency_limit,
                member_id))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "rotate" if rotate else "update", member_id))
        return token

    def delete_member(self, member_id):
        """Soft-delete (tombstone) a member. The member row STAYS so past
        call records keep their original name; summary() marks those
        rows with a '已删除成员' tag instead of replacing the name.
        All of the member's Keys are disabled at once, and the member
        itself is disabled, so API calls 401 and panel login is refused.
        The member no longer appears in the management list (summary
        filters deleted rows). Deleting an already-deleted member is a
        404. The row stays, so no foreign-key juggling is needed and
        the audit row keeps the deleted member's id."""
        with self.connection(write=True) as db:
            row = db.execute("SELECT id, deleted FROM members WHERE id=?", (member_id,)).fetchone()
            if not row or row["deleted"]:
                raise Rejected(404, "member_not_found")
            db.execute("UPDATE member_keys SET enabled=0 WHERE member_id=?", (member_id,))
            db.execute("UPDATE members SET deleted=1, enabled=0 WHERE id=?", (member_id,))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "delete_member", member_id))

    def reserve(self, member_id, token, model, amount, client=None, reasoning_effort=None):
        """Admission: member budget first, then the Key's own cap.
        Both checks use the same reservation amount and the same
        occupied formula (settled consumed + inflight/unknown
        reserved, this period, plus the Key's rotation carry for the
        current period — see update(), rotate=True). Either failure
        is a 429 raised before any row is written and before any
        upstream call:
        member_budget_exhausted (existing) or key_budget_exhausted
        (new, distinct code so the panel and clients can tell them
        apart). A NULL key_budget means unlimited — only the member
        budget binds. The request row records key_id (the exact Key
        row id) alongside the display-only key_mask. client is the
        inbound User-Agent, stored for the log display only; it never
        feeds admission or settlement (missing/blank stores NULL,
        capped at 512 chars). reasoning_effort is the thinking
        intensity recorded for the log display only (a short string
        or NULL); it never feeds admission or settlement."""
        request_id, period = secrets.token_hex(16), month()
        if client is not None:
            if not isinstance(client, str) or not client.strip():
                client = None
            else:
                client = client.strip()[:512]
        if reasoning_effort is not None:
            if not isinstance(reasoning_effort, str) or not reasoning_effort.strip():
                reasoning_effort = None
            else:
                reasoning_effort = reasoning_effort.strip()[:16]
        with self.connection(write=True) as db:
            member = db.execute("""SELECT m.*, k.id AS key_id, k.key_budget,
                k.key_used_carry, k.key_used_carry_period FROM members m JOIN member_keys k
                ON k.member_id = m.id WHERE m.id=? AND k.key_hash=? AND k.enabled=1 AND m.enabled=1
                AND m.deleted=0""",
                (member_id, digest(token))).fetchone()
            if not member:
                raise Rejected(401, "invalid_member_key")
            occupied = db.execute("""SELECT COALESCE(SUM(CASE
                WHEN status='settled' THEN consumed WHEN status IN ('inflight','unknown') THEN reserved
                ELSE 0 END),0) FROM requests WHERE member_id=? AND period=?""", (member_id, period)).fetchone()[0]
            if occupied + amount > member["budget"]:
                raise Rejected(429, "member_budget_exhausted")
            key_budget = member["key_budget"]
            if key_budget is not None:
                key_occupied = ((member["key_used_carry"]
                                 if member["key_used_carry_period"] == period else 0)
                                + self._key_used_locked(db, member["key_id"], period))
                if key_occupied + amount > key_budget:
                    raise Rejected(429, "key_budget_exhausted")
            db.execute("""INSERT INTO requests
                (id,member_id,period,model,reserved,consumed,status,at,
                 prompt_tokens,completion_tokens,latency_ms,credits,key_mask,key_id,client,reasoning_effort)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                       (request_id, member_id, period, model, amount, None, "inflight", now(),
                        None, None, None, None, digest(token)[:8], member["key_id"], client, reasoning_effort))
        return request_id

    def finish(self, request_id, status, consumed=None, *, prompt_tokens=None,
               completion_tokens=None, latency_ms=None, credits=None,
               cached_input_tokens=None, ttft_ms=None, cache_creation_tokens=None,
               usage_observed=False, settle_reason=None, upstream_request_id=None,
               timing_json=None):
        if status not in {"settled", "unknown", "released"}:
            raise ValueError("invalid status")
        # Desensitized settlement reason: a short fixed code only, never a
        # prompt, body or Key. Upstream request id is the provider's own
        # identifier (chatcmpl-... / msg_... / x-request-id), not our Key.
        if not (isinstance(settle_reason, str)
                and re.fullmatch(r"[a-z0-9_]{1,64}", settle_reason)):
            settle_reason = None
        if not (isinstance(upstream_request_id, str)
                and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", upstream_request_id)):
            upstream_request_id = None
        # First-event timing JSON (Dot 2026-12-05): a short JSON object of
        # ms-from-request-start numbers, or None. Length-capped; anything
        # else is dropped rather than stored.
        if not (isinstance(timing_json, str) and len(timing_json) <= 512):
            timing_json = None
        with self.connection(write=True) as db:
            row = db.execute("SELECT member_id,reserved,status FROM requests WHERE id=?", (request_id,)).fetchone()
            if not row or row["status"] != "inflight":
                return
            if status == "settled" and (type(consumed) is not int or not 0 <= consumed <= INT_MAX_BUDGET):
                status, consumed = "unknown", None
            if status != "settled":
                # No usage breakdown without a complete upstream usage report,
                # but the elapsed time is still worth keeping. The one
                # exception is a fully observed usage that cannot be priced
                # yet (Messages cache creation): record the numbers, stay
                # unknown, charge nothing (usage_observed=True).
                if not usage_observed:
                    prompt_tokens = completion_tokens = credits = None
                    cached_input_tokens = None
                if status == "released":
                    consumed = None
            db.execute("""UPDATE requests SET status=?, consumed=?, prompt_tokens=?,
                completion_tokens=?, latency_ms=?, ttft_ms=?, credits=?,
                cache_creation_tokens=?, settle_reason=?, upstream_request_id=?,
                timing_json=?
                WHERE id=? AND status='inflight'""",
                (status, consumed, prompt_tokens, completion_tokens, latency_ms, ttft_ms,
                 credits, cache_creation_tokens, settle_reason, upstream_request_id,
                 timing_json, request_id))
            if (type(cached_input_tokens) is int
                    and type(prompt_tokens) is int and 0 <= cached_input_tokens <= prompt_tokens
                    and (status == "settled" or (status == "unknown" and usage_observed))):
                db.execute("INSERT INTO request_cache VALUES (?,?)",
                           (request_id, cached_input_tokens))
            # The provider has already run the request. Keep the full measured
            # debit even if it exceeds the hold so future admission sees it.

    def record_io_timing(self, request_id, *, inbound_ms=None, outbound_ms=None):
        """Inbound/outbound timing (2026-12-06): ms the gateway spent
        before sending upstream (inbound) and writing the response
        downstream (outbound). Observability only; never feeds admission
        or settlement. NULL where the milestone never happened. A value
        already stored is never clobbered by a later None."""
        def _int(v):
            return v if type(v) is int and v >= 0 else None
        inbound_ms, outbound_ms = _int(inbound_ms), _int(outbound_ms)
        if inbound_ms is None and outbound_ms is None:
            return
        with self.connection(write=True) as db:
            db.execute("""UPDATE requests
                SET inbound_ms=COALESCE(?, inbound_ms),
                    outbound_ms=COALESCE(?, outbound_ms)
                WHERE id=?""",
                (inbound_ms, outbound_ms, request_id))

    def record_probe(self, request_id, *, pre_remaining=None, post_remaining=None,
                     pre_observed_at_ms=None, post_observed_at_ms=None,
                     delta=None, other_credits=None, status=None):
        """Cut-stream billing probe: bucket snapshots bracketed around one
        upstream call. Observability only; never feeds admission or
        settlement. Only fixed codes and numbers are stored, never a
        prompt, body or Key."""
        def _int(v):
            return v if type(v) is int else None
        if not (isinstance(other_credits, (int, float)) and other_credits == other_credits):
            other_credits = None
        if not (isinstance(status, str) and re.fullmatch(r"[a-z0-9_]{1,64}", status)):
            status = None
        with self.connection(write=True) as db:
            db.execute("""UPDATE requests SET probe_pre_remaining=?, probe_post_remaining=?,
                probe_pre_observed_at_ms=?, probe_post_observed_at_ms=?, probe_delta=?,
                probe_other_credits=?, probe_status=? WHERE id=?""",
                (_int(pre_remaining), _int(post_remaining), _int(pre_observed_at_ms),
                 _int(post_observed_at_ms), _int(delta), other_credits, status, request_id))

    def record_frame_observations(self, request_id, frames, summary):
        """Desensitized SSE frame observation for one streaming request
        (Dot 2026-12-05). Stores frame numbers, event kinds, usage
        numbers and conflict codes only — never prompt/output text or
        Keys. Appends one summary row (frame_no 0). Raises on bad
        input; the gateway swallows failures so observation never
        breaks settlement."""
        kinds = {"text", "usage", "done", "error", "invalid"}
        codes = {"error_event", "invalid_frame", "id_change", "model_change",
                 "invalid_usage", "usage_rollback", "cached_rollback", "usage_change",
                 "zero_placeholder"}
        def _int(v):
            return v if type(v) is int and v >= 0 else None
        def _code(v):
            if v is None:
                return None
            if not isinstance(v, str):
                raise ValueError("invalid conflict code")
            parts = v.split(",")
            if not parts or any(p not in codes for p in parts):
                raise ValueError("invalid conflict code")
            return v
        def _ident(v):
            if v is None:
                return None
            if not (isinstance(v, str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", v)):
                raise ValueError("invalid frame identifier")
            return v
        rows = []
        for f in frames:
            if f.get("kind") not in kinds:
                raise ValueError("invalid frame kind")
            rows.append((request_id, f["frame_no"], f["kind"],
                         _int(f.get("usage_input")), _int(f.get("usage_output")),
                         _int(f.get("usage_total")), _int(f.get("usage_cached")),
                         _int(f.get("prev_input")), _int(f.get("prev_output")),
                         _int(f.get("prev_cached")), _code(f.get("conflict_code")),
                         _ident(f.get("resp_id")), _ident(f.get("model")),
                         _int(f.get("observed_at_ms"))))
        rows.append((request_id, 0, "summary",
                     _int(summary.get("text")), _int(summary.get("usage")),
                     _int(summary.get("frames")), 1 if summary.get("done") else 0,
                     _int(summary.get("text_skipped")), None, None,
                     _code(summary.get("conflict")), None, None,
                     int(datetime.now(timezone.utc).timestamp() * 1000)))
        with self.connection(write=True) as db:
            db.executemany("""INSERT INTO frame_observations
                (request_id, frame_no, kind, usage_input, usage_output, usage_total,
                 usage_cached, prev_input, prev_output, prev_cached, conflict_code,
                 resp_id, model, observed_at_ms) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                rows)

    def settled_credits_in_window(self, start_iso, end_iso, exclude_id):
        """Sum of settled credits of other requests charged inside the probe
        window. A request counts only if it started after this request was
        reserved (rowid bound) and inside [start_iso, end_iso]: the stored
        `at` has only second precision, so the time window alone would also
        catch requests that settled before the pre snapshot was taken.
        Traffic outside the gateway cannot be corrected this way."""
        with self.connection() as db:
            row = db.execute("""SELECT COALESCE(SUM(credits),0) FROM requests
                WHERE status='settled' AND credits IS NOT NULL
                AND at>=? AND at<=? AND id!=?
                AND rowid > COALESCE((SELECT rowid FROM requests WHERE id=?), 0)""",
                (start_iso, end_iso, exclude_id, exclude_id)).fetchone()
        return float(row[0]) if row else 0.0

    def release(self, request_id):
        """Release a held 'unknown' request: its reservation stops occupying budget.

        Only unknown requests can be released; settled/released ones are untouched.
        Returns True when a request was released, False otherwise."""
        with self.connection(write=True) as db:
            row = db.execute("SELECT member_id,status FROM requests WHERE id=?", (request_id,)).fetchone()
            if not row or row["status"] != "unknown":
                return False
            db.execute("UPDATE requests SET status='released', consumed=NULL WHERE id=? AND status='unknown'",
                       (request_id,))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "release", row["member_id"]))
        return True

    def model_usage(self, member_id=None):
        """Daily usage for the panel, including today and the previous six
        Beijing days. Grouping is by the Beijing date of requests.at
        (stored UTC, shifted +8h in SQL); naive at values are UTC."""
        today = datetime.now(BEIJING).date()
        days = [(today - timedelta(days=offset)).isoformat() for offset in range(6, -1, -1)]
        end = (today + timedelta(days=1)).isoformat()
        member_filter = ""
        params = (days[0], end)
        if member_id is not None:
            member_filter = " AND member_id=?"
            params += (member_id,)
        with self.connection() as db:
            rows = db.execute(f"""SELECT substr(datetime(at, '+8 hours'),1,10) AS day, model, COUNT(*) AS calls,
                COALESCE(SUM(CASE WHEN status='settled' THEN consumed END), 0) AS credits
                FROM requests WHERE datetime(at, '+8 hours')>=? AND datetime(at, '+8 hours')<?{member_filter}
                GROUP BY substr(datetime(at, '+8 hours'),1,10), model ORDER BY day, model""", params).fetchall()
        return {"days": days, "rows": [dict(row) for row in rows]}

    def _request_rows(self, db, where, params, limit, offset=0, order="r.rowid DESC"):
        return [dict(row) for row in db.execute(f"""SELECT r.id,r.member_id,
            COALESCE(m.name,'已删除成员') AS name,
            CASE WHEN m.id IS NULL THEN 1 ELSE m.deleted END AS deleted,
            r.model,r.client,r.reasoning_effort,r.period,r.reserved,r.consumed,r.status,r.at,r.prompt_tokens,
            r.probe_delta,r.probe_status,r.timing_json,
            r.completion_tokens,r.latency_ms,r.ttft_ms,r.inbound_ms,r.outbound_ms,
            r.credits,r.key_mask,kb.key_budget AS key_budget,c.cached_input_tokens,
            (SELECT k.label FROM member_keys k WHERE substr(k.key_hash,1,8)=r.key_mask LIMIT 1) AS key_name,
            r.cache_creation_tokens,r.settle_reason,r.upstream_request_id,
            CASE WHEN r.status='settled' AND r.consumed > r.reserved THEN 1 ELSE 0 END AS overrun
            FROM requests r LEFT JOIN members m ON m.id=r.member_id
            LEFT JOIN request_cache c ON c.request_id=r.id
            LEFT JOIN member_keys kb ON kb.id=r.key_id
            {where} ORDER BY {order} LIMIT ? OFFSET ?""", (*params, limit, offset))]

    def request_history(self, member_id=None, *, model="", page=1, page_size=30,
                        key_id=None, client=None, status=None, sort="time", direction="desc"):
        """Call history with filters and sorting. key_id filters by the
        exact Key row id (requests.key_id, never the 8-hex key_mask);
        client filters by a case-insensitive substring of the request's
        User-Agent (requests.client); status filters by the exact ledger
        status in {settled, released, unknown, inflight}; sort in {time,
        latency, credits, ttft, tps, inbound, outbound}. TPS is derived,
        not stored: streaming divides output tokens by the post-first-frame
        seconds, non-streaming (or rows without a first-frame time) by
        the total seconds.
        Rows written before key_id existed have NULL and never match
        a non-empty key filter; rows without a client never match a
        non-empty client filter."""
        if status not in {"settled", "released", "unknown", "inflight"}:
            status = None
        d = "DESC" if direction == "desc" else "ASC"
        tps_expr = ("(CASE WHEN r.completion_tokens IS NULL OR r.completion_tokens <= 0 "
                    "OR r.latency_ms IS NULL OR r.latency_ms <= 0 THEN NULL "
                    "WHEN r.ttft_ms IS NOT NULL AND r.ttft_ms < r.latency_ms "
                    "THEN r.completion_tokens * 1000.0 / (r.latency_ms - r.ttft_ms) "
                    "ELSE r.completion_tokens * 1000.0 / r.latency_ms END)")
        order = {
            "time": f"r.at {d}, r.rowid {d}",
            "latency": f"r.latency_ms {d} NULLS LAST, r.rowid DESC",
            "credits": f"r.credits {d} NULLS LAST, r.rowid DESC",
            "ttft": f"r.ttft_ms {d} NULLS LAST, r.rowid DESC",
            "tps": f"{tps_expr} {d} NULLS LAST, r.rowid DESC",
            "inbound": f"r.inbound_ms {d} NULLS LAST, r.rowid DESC",
            "outbound": f"r.outbound_ms {d} NULLS LAST, r.rowid DESC",
        }.get(sort, "r.at DESC, r.rowid DESC")
        conditions, params = [], []
        if member_id is not None:
            conditions.append("r.member_id=?")
            params.append(member_id)
        if model:
            conditions.append("r.model=?")
            params.append(model)
        if key_id:
            conditions.append("r.key_id=?")
            params.append(key_id)
        if client:
            conditions.append("instr(lower(r.client), lower(?)) > 0")
            params.append(client)
        if status:
            conditions.append("r.status=?")
            params.append(status)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        with self.connection() as db:
            db.execute("BEGIN")
            total = db.execute(f"SELECT COUNT(*) FROM requests r {where}", params).fetchone()[0]
            pages = max(1, (total + page_size - 1) // page_size)
            page = max(1, min(page, pages))
            offset = (page - 1) * page_size
            rows = self._request_rows(db, where, params, page_size, offset, order)
        return {"rows": rows, "total": total, "page": page, "pages": pages,
                "offset": offset, "model": model, "key": key_id or "",
                "client": client or "", "status": status or "",
                "sort": sort if sort in {"time", "latency", "credits", "ttft", "tps",
                                         "inbound", "outbound"} else "time",
                "dir": "desc" if direction == "desc" else "asc"}

    def key_filter_options(self, member_id=None):
        """Keys for the logs Key filter, so past calls of a revoked or
        deleted member's Key can still be found. When member_id is
        None (all members) live members' Keys come first
        (alphabetical by member name), then deleted members' Keys;
        within a member, by creation order (rowid breaks the
        second-precision created_at ties). Capped at 200 rows."""
        with self.connection() as db:
            rows = db.execute("""SELECT k.id, k.member_id, m.name AS member_name,
                m.deleted AS member_deleted, k.label, k.enabled,
                k.created_at, substr(k.key_hash, 1, 8) AS key_prefix
                FROM member_keys k JOIN members m ON m.id = k.member_id
                WHERE (? IS NULL OR k.member_id=?)
                ORDER BY m.deleted, m.name, k.created_at, k.rowid LIMIT 200""",
                (member_id, member_id)).fetchall()
        return [dict(r) for r in rows]

    def member_filter_options(self):
        """All members (including tombstones) for the logs member filter,
        so past calls of a deleted member can still be found. Live
        members first (alphabetical), then deleted ones (alphabetical,
        still marked 已删除) — owner 2026-12-07."""
        with self.connection() as db:
            rows = db.execute("SELECT id, name, deleted FROM members ORDER BY deleted, name, id").fetchall()
        return [dict(r) for r in rows]

    def members_sorted(self, sort="name", direction="asc"):
        """Non-deleted members for the admin table, sortable. sort in
        {name, budget, consumed, remaining, created}; created is the
        insertion order (members have no created_at column). Defaults
        keep the historical order (name ASC)."""
        d = "DESC" if direction == "desc" else "ASC"
        period = month()
        order = {
            "name": f"m.name {d}, m.id",
            "budget": f"m.budget {d}, m.name, m.id",
            "consumed": f"consumed {d}, m.name, m.id",
            "remaining": f"remaining {d}, m.name, m.id",
            "created": f"m.rowid {d}, m.name, m.id",
        }.get(sort, "m.name ASC, m.id")
        with self.connection() as db:
            rows = db.execute(f"""SELECT m.id,m.name,m.enabled,m.budget,m.login,
                CASE WHEN m.password_hash IS NULL THEN 0 ELSE 1 END AS has_login,
                m.concurrency_limit,
                COALESCE(SUM(CASE WHEN r.status='settled' THEN r.consumed ELSE 0 END),0) consumed,
                COALESCE(SUM(CASE WHEN r.status='unknown' THEN r.reserved ELSE 0 END),0) held_unknown,
                COALESCE(SUM(CASE WHEN r.status='inflight' THEN r.reserved ELSE 0 END),0) inflight,
                COALESCE(SUM(CASE WHEN r.status='settled' THEN r.credits ELSE 0 END),0) credits_consumed,
                SUM(CASE WHEN r.status='settled' THEN 1 ELSE 0 END) settled_count,
                SUM(CASE WHEN r.status='unknown' THEN 1 ELSE 0 END) unknown_count,
                MAX(0, m.budget - COALESCE(SUM(CASE WHEN r.status='settled' THEN r.consumed ELSE 0 END),0)
                    - COALESCE(SUM(CASE WHEN r.status='unknown' THEN r.reserved ELSE 0 END),0)
                    - COALESCE(SUM(CASE WHEN r.status='inflight' THEN r.reserved ELSE 0 END),0)) AS remaining
              FROM members m LEFT JOIN requests r ON m.id=r.member_id AND r.period=?
                WHERE m.deleted=0 GROUP BY m.id ORDER BY {order}""", (period,)).fetchall()
        return [dict(r) for r in rows]

    def summary(self, member_id=None, *, include_recent=True):
        period = month()
        with self.connection() as db:
            members = [dict(r) for r in db.execute("""SELECT m.id,m.name,m.enabled,m.budget,m.login,
                CASE WHEN m.password_hash IS NULL THEN 0 ELSE 1 END AS has_login,
                m.concurrency_limit,
                COALESCE(SUM(CASE WHEN r.status='settled' THEN r.consumed ELSE 0 END),0) consumed,
                COALESCE(SUM(CASE WHEN r.status='unknown' THEN r.reserved ELSE 0 END),0) held_unknown,
                COALESCE(SUM(CASE WHEN r.status='inflight' THEN r.reserved ELSE 0 END),0) inflight,
                COALESCE(SUM(CASE WHEN r.status='settled' THEN r.credits ELSE 0 END),0) credits_consumed,
                SUM(CASE WHEN r.status='settled' THEN 1 ELSE 0 END) settled_count,
                SUM(CASE WHEN r.status='unknown' THEN 1 ELSE 0 END) unknown_count
              FROM members m LEFT JOIN requests r ON m.id=r.member_id AND r.period=?
                WHERE m.deleted=0 AND (? IS NULL OR m.id=?) GROUP BY m.id ORDER BY m.name, m.id""",
                (period, member_id, member_id))]
            requests = self._request_rows(db, "WHERE (? IS NULL OR r.member_id=?)",
                                          (member_id, member_id), 30) if include_recent else []
            keys = self.list_keys(member_id)
        return {"period": period, "unit": "credits", "members": members,
                "recent": requests, "keys": keys}
