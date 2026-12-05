"""B1 local ledger. A debit is never inferred from missing or partial usage.

Account model (2026-12-04): a member logs into the panel with a registered
login + password (pbkdf2-hashed, salted). API Keys are separate: one member
may hold many Keys, each stored only as its SHA-256 hash, shown in plaintext
exactly once at creation. Budget and concurrency limit are shared across
all Keys of one member.
"""
import hashlib
import hmac
import secrets
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

INT_MAX_BUDGET = 10**12
MAX_CONCURRENCY = 8
DEFAULT_CONCURRENCY = 8
PBKDF2_ITERATIONS = 200_000


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def month():
    return datetime.now(timezone.utc).strftime("%Y-%m")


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


class Rejected(Exception):
    def __init__(self, code, error):
        self.code, self.error = code, error


class Ledger:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with self.connection(write=True) as db:
            # Resolving startup holds is deliberately conservative. Use only one
            # gateway process per database (an OS lock is acquired before init).
            db.executescript("""
            CREATE TABLE IF NOT EXISTS members (
              id TEXT PRIMARY KEY, name TEXT NOT NULL, budget INT NOT NULL CHECK(budget >= 0),
              enabled INT NOT NULL CHECK(enabled IN (0,1)), key_hash TEXT NOT NULL UNIQUE,
              deleted INT NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS member_keys (
              id TEXT PRIMARY KEY, member_id TEXT NOT NULL REFERENCES members(id),
              key_hash TEXT NOT NULL UNIQUE, label TEXT NOT NULL DEFAULT '',
              enabled INT NOT NULL CHECK(enabled IN (0,1)), created_at TEXT NOT NULL);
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
            """)
            # Migration for databases created before the per-request breakdown
            # columns existed: add them without touching existing rows.
            have = {r[1] for r in db.execute("PRAGMA table_info(requests)")}
            for col, ddl in (("prompt_tokens", "INT"), ("completion_tokens", "INT"),
                             ("latency_ms", "INT"), ("credits", "REAL")):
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
            db.execute("""INSERT OR IGNORE INTO member_keys (id, member_id, key_hash, label, enabled, created_at)
                          SELECT 'legacy-' || id, id, key_hash, '初始 Key', enabled, ? FROM members""",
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

    def authenticate(self, token):
        """API-Key auth: token must be a live Key of an enabled member.
        Only the hash is ever compared; plaintext is never stored."""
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

    def _new_key(self, db, member_id, label):
        token = "ksm_" + secrets.token_urlsafe(32)
        db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
                   (secrets.token_hex(8), member_id, digest(token), label, 1, now()))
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
                clash = db.execute("SELECT id FROM members WHERE login=?", (login,)).fetchone()
                if clash:
                    raise Rejected(400, "login_taken")
            token = "ksm_" + secrets.token_urlsafe(32)
            db.execute("""INSERT INTO members
                (id,name,budget,enabled,key_hash,login,password_hash,concurrency_limit,deleted)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                       (member_id, name, budget, 1, digest(token), login,
                        hash_password(password) if password else None, concurrency_limit, 0))
            db.execute("INSERT INTO member_keys VALUES (?,?,?,?,?,?)",
                       (secrets.token_hex(8), member_id, digest(token), "初始 Key", 1, now()))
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
            clash = db.execute("SELECT id FROM members WHERE login=? AND id!=?",
                               (login, member_id)).fetchone()
            if clash:
                raise Rejected(400, "login_taken")
            db.execute("UPDATE members SET login=?, password_hash=? WHERE id=?",
                       (login, hash_password(password), member_id))
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "set_login", member_id))

    def create_key(self, member_id, label=""):
        """Member (self-service) or admin creates one more Key for a member.
        Plaintext is returned exactly once, only here; only the hash is stored."""
        if len(label) > 80:
            raise Rejected(400, "invalid_key_label")
        with self.connection(write=True) as db:
            row = db.execute("SELECT id, enabled, deleted FROM members WHERE id=?", (member_id,)).fetchone()
            if not row:
                raise Rejected(404, "member_not_found")
            if row["deleted"]:
                raise Rejected(404, "member_not_found")
            if row["enabled"] != 1:
                raise Rejected(403, "member_disabled")
            token = self._new_key(db, member_id, label.strip())
            db.execute("INSERT INTO audit VALUES (?,?,?)", (now(), "create_key", member_id))
        return token

    def list_keys(self, member_id=None):
        with self.connection() as db:
            rows = db.execute("""SELECT k.id, k.member_id, m.name AS member_name,
                k.label, k.enabled, k.created_at, substr(k.key_hash, 1, 8) AS key_prefix
                FROM member_keys k JOIN members m ON m.id = k.member_id
                WHERE (? IS NULL OR k.member_id=?) ORDER BY k.created_at, k.id""",
                (member_id, member_id)).fetchall()
        return [dict(r) for r in rows]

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
                db.execute("UPDATE member_keys SET enabled=0 WHERE member_id=? AND enabled=1",
                           (member_id,))
                token = self._new_key(db, member_id, "轮换 Key")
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

    def reserve(self, member_id, token, model, amount):
        request_id, period = secrets.token_hex(16), month()
        with self.connection(write=True) as db:
            member = db.execute("""SELECT m.* FROM members m JOIN member_keys k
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
            db.execute("INSERT INTO requests VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                       (request_id, member_id, period, model, amount, None, "inflight", now(),
                        None, None, None, None))
        return request_id

    def finish(self, request_id, status, consumed=None, *, prompt_tokens=None,
               completion_tokens=None, latency_ms=None, credits=None,
               cached_input_tokens=None):
        if status not in {"settled", "unknown", "released"}:
            raise ValueError("invalid status")
        with self.connection(write=True) as db:
            row = db.execute("SELECT member_id,reserved,status FROM requests WHERE id=?", (request_id,)).fetchone()
            if not row or row["status"] != "inflight":
                return
            if status == "settled" and (type(consumed) is not int or not 0 <= consumed <= INT_MAX_BUDGET):
                status, consumed = "unknown", None
            if status != "settled":
                # No usage breakdown without a complete upstream usage report,
                # but the elapsed time is still worth keeping.
                prompt_tokens = completion_tokens = credits = None
                if status == "released":
                    consumed = None
            db.execute("""UPDATE requests SET status=?, consumed=?, prompt_tokens=?,
                completion_tokens=?, latency_ms=?, credits=? WHERE id=? AND status='inflight'""",
                (status, consumed, prompt_tokens, completion_tokens, latency_ms, credits, request_id))
            if (status == "settled" and type(cached_input_tokens) is int
                    and type(prompt_tokens) is int and 0 <= cached_input_tokens <= prompt_tokens):
                db.execute("INSERT INTO request_cache VALUES (?,?)",
                           (request_id, cached_input_tokens))
            # The provider has already run the request. Keep the full measured
            # debit even if it exceeds the hold so future admission sees it.
            if status == "settled" and consumed > row["reserved"]:
                db.execute("INSERT INTO audit VALUES (?,?,?)",
                           (now(), "reservation_overrun", row["member_id"]))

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
        """Daily usage for the panel, including today and the previous six UTC days."""
        today = datetime.now(timezone.utc).date()
        days = [(today - timedelta(days=offset)).isoformat() for offset in range(6, -1, -1)]
        end = (today + timedelta(days=1)).isoformat()
        member_filter = ""
        params = (days[0], end)
        if member_id is not None:
            member_filter = " AND member_id=?"
            params += (member_id,)
        with self.connection() as db:
            rows = db.execute(f"""SELECT substr(at,1,10) AS day, model, COUNT(*) AS calls,
                COALESCE(SUM(CASE WHEN status='settled' THEN consumed END), 0) AS credits
                FROM requests WHERE at>=? AND at<?{member_filter}
                GROUP BY substr(at,1,10), model ORDER BY day, model""", params).fetchall()
        return {"days": days, "rows": [dict(row) for row in rows]}

    def _request_rows(self, db, where, params, limit, offset=0):
        return [dict(row) for row in db.execute(f"""SELECT r.id,r.member_id,
            COALESCE(m.name,'已删除成员') AS name,
            CASE WHEN m.id IS NULL THEN 1 ELSE m.deleted END AS deleted,
            r.model,r.period,r.reserved,r.consumed,r.status,r.at,r.prompt_tokens,
            r.completion_tokens,r.latency_ms,r.credits,c.cached_input_tokens
            FROM requests r LEFT JOIN members m ON m.id=r.member_id
            LEFT JOIN request_cache c ON c.request_id=r.id
            {where} ORDER BY r.rowid DESC LIMIT ? OFFSET ?""", (*params, limit, offset))]

    def request_history(self, member_id=None, *, model="", page=1, page_size=30):
        conditions, params = [], []
        if member_id is not None:
            conditions.append("r.member_id=?")
            params.append(member_id)
        if model:
            conditions.append("r.model=?")
            params.append(model)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        with self.connection() as db:
            db.execute("BEGIN")
            total = db.execute(f"SELECT COUNT(*) FROM requests r {where}", params).fetchone()[0]
            pages = max(1, (total + page_size - 1) // page_size)
            page = max(1, min(page, pages))
            offset = (page - 1) * page_size
            rows = self._request_rows(db, where, params, page_size, offset)
        return {"rows": rows, "total": total, "page": page, "pages": pages,
                "offset": offset, "model": model}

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
        return {"period_utc": period, "unit": "credits", "members": members,
                "recent": requests, "keys": keys}
