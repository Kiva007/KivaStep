#!/usr/bin/env python3
"""Key-level budget limit: isolated verification (mock upstream, zero paid calls).

Runs on xiaomo-main against the isolation gateway on 127.0.0.1:18779
(mock upstream 127.0.0.1:18780). Reads the isolation DB directly.
Prints PASS/FAIL per check; never prints a full Key (only labels and
the 8-hex key prefix shown in the panel). Exit code 0 iff all pass.

Usage: python3 test_key_limit.py
"""
import base64, json, re, sqlite3, sys, urllib.error, urllib.parse, urllib.request

PORT = 18779
MOCK_PORT = 18780
BASE = f"http://127.0.0.1:{PORT}"
MOCK = f"http://127.0.0.1:{MOCK_PORT}"
DB = "/tmp/kivastep-key-limit-iso/state.sqlite"
ADMIN_PASS_FILE = "/tmp/kivastep-key-limit-iso/admin.pass"
RESULTS = []
TOKENS = {}   # label -> full key text (in-memory only, never printed)
KEYIDS = {}   # label -> member_keys.id
MEMBERS = {}  # name -> member id

def note(name, ok, detail):
    RESULTS.append((name, bool(ok), str(detail)))
    print(("PASS " if ok else "FAIL ") + name + " :: " + str(detail), flush=True)

def admin_pass():
    with open(ADMIN_PASS_FILE, encoding="utf-8") as fh:
        return fh.read().strip()

def _basic(user, pw):
    return "Basic " + base64.b64encode((user + ":" + pw).encode()).decode()

def http(method, url, body=None, headers=None, timeout=60):
    h = dict(headers or {})
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)

def gw(method, path, body=None, token=None, basic=None, timeout=60):
    h = {}
    if token:
        h["Authorization"] = "Bearer " + token
    if basic:
        h["Authorization"] = _basic(*basic)
    return http(method, BASE + path, body=body, headers=h, timeout=timeout)

def err_code(raw):
    try:
        return json.loads(raw).get("error", {}).get("code")
    except Exception:
        return None

def dbq(query, args=()):
    con = sqlite3.connect(DB); con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(query, args)]
    finally:
        con.close()

def dbexec(query, args=()):
    con = sqlite3.connect(DB)
    try:
        con.execute(query, args); con.commit()
    finally:
        con.close()

def get_csrf(basic, view="members"):
    status, raw, _ = gw("GET", f"/admin?view={view}", basic=basic)
    assert status == 200, f"panel page {status}"
    m = re.search(rb'name="csrf" value="([^"]+)"', raw)
    assert m, "no csrf on page"
    return m.group(1).decode()

def panel_post(path, fields, basic):
    csrf = get_csrf(basic, "members" if path == "/admin/members" else "keys")
    body = dict(fields); body["csrf"] = csrf
    data = urllib.parse.urlencode(body).encode()
    h = {"Content-Type": "application/x-www-form-urlencoded", "Origin": BASE,
         "Authorization": _basic(*basic)}
    return http("POST", BASE + path, body=data, headers=h)

def extract_key(raw):
    m = re.search(rb"<code>(ksm_[^<]+)</code>", raw)
    return m.group(1).decode() if m else None

def mock_counts():
    s, raw, _ = http("GET", MOCK + "/_count")
    assert s == 200, f"mock _count {s}"
    return json.loads(raw)

def key_row(label):
    rows = dbq("SELECT id, member_id, key_budget, enabled FROM member_keys WHERE label=?", (label,))
    return rows[0] if rows else None

def key_usage(label):
    row = key_row(label)
    rows = dbq("SELECT COALESCE(SUM(CASE WHEN status='settled' THEN consumed "
               "WHEN status IN ('inflight','unknown') THEN reserved ELSE 0 END),0) u "
               "FROM requests WHERE key_id=?", (row["id"],))
    return rows[0]["u"]

def member_consumed(mid):
    rows = dbq("SELECT COALESCE(SUM(CASE WHEN status='settled' THEN consumed ELSE 0 END),0) c "
               "FROM requests WHERE member_id=?", (mid,))
    return rows[0]["c"]

def member_occupied(mid):
    rows = dbq("SELECT COALESCE(SUM(CASE WHEN status='settled' THEN consumed "
               "WHEN status IN ('inflight','unknown') THEN reserved ELSE 0 END),0) o "
               "FROM requests WHERE member_id=?", (mid,))
    return rows[0]["o"]

def chat(token, model="step-3.7-flash", max_tokens=16, stream=False):
    body = {"model": model, "messages": [{"role": "user", "content": "hi"}]}
    if max_tokens is not None:
        body["max_tokens"] = max_tokens
    if stream:
        body["stream"] = True
    return gw("POST", "/v1/chat/completions", body=body, token=token)

def messages(token, model="step-3.7-flash", max_tokens=16, stream=False):
    body = {"model": model, "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": "hi"}]}
    if stream:
        body["stream"] = True
    return gw("POST", "/v1/messages", body=body, token=token)

def create_member(name, budget, login, password):
    s, raw, _ = panel_post("/admin/members",
        {"action": "create", "name": name, "budget": str(budget), "budget_unit": "",
         "login": login, "password": password, "concurrency_limit": "8"},
        ("admin", admin_pass()))
    tok = extract_key(raw)
    rows = dbq("SELECT id FROM members WHERE name=?", (name,))
    mid = rows[0]["id"] if rows else None
    note(f"create-member-{name}", s == 200 and bool(tok) and bool(mid), f"{s} key={'yes' if tok else 'NO'}")
    if tok:
        TOKENS["初始-" + name] = tok
        MEMBERS[name] = mid
    return mid

def create_key_admin(mid, label, limit):
    s, raw, _ = panel_post("/admin/members",
        {"action": "create_key", "member_id": mid, "name": label,
         "key_budget": "" if limit is None else str(limit)},
        ("admin", admin_pass()))
    tok = extract_key(raw)
    row = key_row(label)
    ok = s == 200 and bool(tok) and bool(row) and row["key_budget"] == limit
    note(f"create-key-{label}-limit-{limit}", ok,
         f"{s} key={'yes' if tok else 'NO'} db_limit={row['key_budget'] if row else None}")
    if tok:
        TOKENS[label] = tok
        KEYIDS[label] = row["id"]
    return tok

def main():
    s, raw, _ = http("GET", BASE + "/healthz")
    mode = json.loads(raw).get("mode") if s == 200 else None
    note("healthz", s == 200 and mode == "prod-real", f"{s} mode={mode}")
    cols = [r["name"] for r in dbq("PRAGMA table_info(member_keys)")]
    note("schema-key_budget", "key_budget" in cols, f"member_keys cols={cols}")
    rcols = [r["name"] for r in dbq("PRAGMA table_info(requests)")]
    note("schema-key_id", "key_id" in rcols, f"requests has key_id={'key_id' in rcols}")

    # --- setup: member A (big budget) + 3 keys with different limits ---
    mid_a = create_member("验-限额-A", 100_000_000, "lim-a", "lim-a-pass-01")
    create_key_admin(mid_a, "小限额", 1000)
    create_key_admin(mid_a, "大限额", 100000)
    create_key_admin(mid_a, "不限额", None)
    # initial key of A has NULL limit by construction
    init_a = [r for r in dbq("SELECT id, key_budget FROM member_keys WHERE member_id=? AND label='初始 Key'", (mid_a,))]
    note("initial-key-null-limit", bool(init_a) and init_a[0]["key_budget"] is None,
         f"initial key_budget={init_a[0]['key_budget'] if init_a else 'MISSING'}")

    # --- T2: small-limit key exhausts progressively, then 429, zero upstream ---
    c0 = mock_counts()["chat_completions"]
    settled = 0; last_reserved = None; last_consumed = None
    while True:
        s, raw, _ = chat(TOKENS["小限额"])
        if s == 200:
            settled += 1
            row = dbq("SELECT reserved, consumed, status, key_id FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 1", (mid_a,))[0]
            last_reserved, last_consumed = row["reserved"], row["consumed"]
            if settled > 20:
                break
            continue
        break
    c1 = mock_counts()["chat_completions"]
    note("small-key-settles-then-429", s == 429 and err_code(raw) == "key_budget_exhausted" and settled >= 1,
         f"settled={settled} http={s} code={err_code(raw)} reserved={last_reserved} consumed={last_consumed} mock={c0}->{c1}")
    note("small-key-429-zero-upstream", c1 == c0 + settled,
         f"mock chat count rose only by settled calls ({c0}->{c1}, settled={settled})")
    ku = key_usage("小限额")
    note("small-key-used-matches-db", ku == settled * last_consumed,
         f"key_used={ku} settled*consumed={settled * last_consumed}")
    # the 429 left no row for that key
    nrows = dbq("SELECT COUNT(*) c FROM requests WHERE key_id=?", (KEYIDS["小限额"],))[0]["c"]
    note("small-key-429-no-row", nrows == settled, f"rows for small key={nrows} settled={settled}")
    # key_id on every new row is the exact key id
    bad = dbq("SELECT COUNT(*) c FROM requests r WHERE r.key_id IS NULL")
    note("all-rows-carry-key_id", bad[0]["c"] == 0, f"rows with NULL key_id={bad[0]['c']}")
    wrong = dbq("SELECT COUNT(*) c FROM requests r JOIN member_keys k ON k.id=r.key_id "
                "WHERE substr(k.key_hash,1,8) != r.key_mask")
    note("key_id-agrees-with-key_mask", wrong[0]["c"] == 0, f"mismatched rows={wrong[0]['c']}")

    # --- T3: small key vs step-5 with max_tokens omitted (peak reserve,
    # capped at the 200,000 hold cap) -> immediate key 429 ---
    c0 = mock_counts()["chat_completions"]
    s, raw, _ = chat(TOKENS["小限额"], model="step-5", max_tokens=None)
    c1 = mock_counts()["chat_completions"]
    note("small-key-step5-immediate-429", s == 429 and err_code(raw) == "key_budget_exhausted" and c1 == c0,
         f"http={s} code={err_code(raw)} mock={c0}->{c1}")

    # --- T4/T5: unlimited + big-limit keys unaffected ---
    ok_unlim = True; ok_big = True
    for i in range(3):
        s, _, _ = chat(TOKENS["不限额"])
        ok_unlim = ok_unlim and s == 200
        s, _, _ = chat(TOKENS["大限额"])
        ok_big = ok_big and s == 200
    note("unlimited-key-unaffected", ok_unlim, "3 flash calls 200")
    note("big-limit-key-normal", ok_big, "3 flash calls 200")
    note("big-key-used", key_usage("大限额") == 3 * last_consumed,
         f"key_used={key_usage('大限额')} expected={3 * last_consumed}")

    # --- T6: change limit takes effect immediately (member view), no restart ---
    s, raw, _ = panel_post("/user/keys",
        {"action": "set_key_budget", "key_id": KEYIDS["大限额"], "key_budget": "100"},
        ("lim-a", "lim-a-pass-01"))
    row = key_row("大限额")
    c0 = mock_counts()["chat_completions"]
    s2, raw2, _ = chat(TOKENS["大限额"])
    c1 = mock_counts()["chat_completions"]
    note("set-limit-lower-immediate-429", s == 200 and row["key_budget"] == 100
         and s2 == 429 and err_code(raw2) == "key_budget_exhausted" and c1 == c0,
         f"panel={s} db_limit={row['key_budget']} call={s2} code={err_code(raw2)} mock={c0}->{c1}")
    s, raw, _ = panel_post("/admin/members",
        {"action": "set_key_budget", "key_id": KEYIDS["大限额"], "key_budget": "100000", "view": "keys"},
        ("admin", admin_pass()))
    s2, raw2, _ = chat(TOKENS["大限额"])
    note("set-limit-raise-resumes", s == 200 and s2 == 200, f"panel={s} call={s2}")
    # clear limit back to unlimited via empty input
    s, raw, _ = panel_post("/admin/members",
        {"action": "set_key_budget", "key_id": KEYIDS["大限额"], "key_budget": "", "view": "keys"},
        ("admin", admin_pass()))
    row = key_row("大限额")
    note("set-limit-clear-to-null", s == 200 and row["key_budget"] is None, f"panel={s} db_limit={row['key_budget']}")
    # restore big limit for later tests
    panel_post("/admin/members",
        {"action": "set_key_budget", "key_id": KEYIDS["大限额"], "key_budget": "100000", "view": "keys"},
        ("admin", admin_pass()))

    # --- T7/T8 dual constraint: member B, small member budget, big key limit ---
    mid_b = create_member("验-限额-B", 1000, "lim-b", "lim-b-pass-01")
    create_key_admin(mid_b, "B-大限额", 100000)
    c0 = mock_counts()["chat_completions"]
    settled_b = 0
    while True:
        s, raw, _ = chat(TOKENS["B-大限额"])
        if s == 200:
            settled_b += 1
            if settled_b > 20:
                break
            continue
        break
    c1 = mock_counts()["chat_completions"]
    note("member-budget-first-429", s == 429 and err_code(raw) == "member_budget_exhausted" and settled_b >= 1,
         f"settled={settled_b} http={s} code={err_code(raw)} mock={c0}->{c1}")
    note("member-budget-429-zero-upstream", c1 == c0 + settled_b, f"mock={c0}->{c1}")
    note("dual-constraint-key-still-has-room",
         key_usage("B-大限额") + last_reserved <= 100000
         and member_occupied(mid_b) + last_reserved > 1000,
         f"key_used+reserve={key_usage('B-大限额') + last_reserved} (limit 100000); "
         f"member_occupied+reserve={member_occupied(mid_b) + last_reserved} (budget 1000)")
    note("dual-constraint-key-first-had-room",
         key_usage("小限额") + last_reserved > 1000
         and member_occupied(mid_a) + 100000 < 100_000_000,
         f"small key_used+reserve={key_usage('小限额') + last_reserved} (limit 1000); "
         f"memberA occupied={member_occupied(mid_a)} (budget 100M)")

    # --- T9: Messages route honours the same limits ---
    m0 = mock_counts()["messages"]
    s, raw, _ = messages(TOKENS["小限额"])
    m1 = mock_counts()["messages"]
    note("messages-small-key-429", s == 429 and err_code(raw) == "key_budget_exhausted" and m1 == m0,
         f"http={s} code={err_code(raw)} mock_messages={m0}->{m1}")
    s, raw, _ = messages(TOKENS["B-大限额"])
    note("messages-member-budget-429", s == 429 and err_code(raw) == "member_budget_exhausted",
         f"http={s} code={err_code(raw)}")
    s, raw, _ = messages(TOKENS["大限额"])
    row = dbq("SELECT status, settle_reason FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 1", (mid_a,))[0]
    note("messages-big-key-nonstream", s == 200 and row["status"] == "settled",
         f"http={s} row={row['status']}/{row['settle_reason']}")
    s, raw, _ = messages(TOKENS["大限额"], stream=True)
    row = dbq("SELECT status, settle_reason FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 1", (mid_a,))[0]
    note("messages-big-key-stream", s == 200 and row["status"] == "settled",
         f"http={s} row={row['status']}/{row['settle_reason']}")
    # chat streaming still fine on the big key
    s, raw, _ = chat(TOKENS["大限额"], stream=True)
    row = dbq("SELECT status FROM requests WHERE member_id=? ORDER BY rowid DESC LIMIT 1", (mid_a,))[0]
    note("chat-big-key-stream", s == 200 and row["status"] == "settled", f"http={s} row={row['status']}")

    # --- T10: NULL-limit initial key behaves as before (member budget only) ---
    ok_init = True
    for i in range(2):
        s, _, _ = chat(TOKENS["初始-验-限额-A"])
        ok_init = ok_init and s == 200
    note("null-limit-initial-key-normal", ok_init, "2 flash calls 200 (no key cap)")

    # --- T11: invalid limits -> 400; cross-member set -> 403 ---
    for bad_val, name in [("-5", "negative"), ("abc", "non-numeric"), ("1.5", "decimal"),
                          ("1000000000001", "over-max")]:
        s, raw, _ = panel_post("/admin/members",
            {"action": "create_key", "member_id": mid_a, "name": "坏限额-" + name, "key_budget": bad_val},
            ("admin", admin_pass()))
        note(f"invalid-limit-create-{name}", s == 400 and err_code(raw) == "invalid_key_budget",
             f"http={s} code={err_code(raw)}")
    s, raw, _ = panel_post("/admin/members",
        {"action": "set_key_budget", "key_id": KEYIDS["大限额"], "key_budget": "-1", "view": "keys"},
        ("admin", admin_pass()))
    note("invalid-limit-set-negative", s == 400 and err_code(raw) == "invalid_key_budget",
         f"http={s} code={err_code(raw)}")
    s, raw, _ = panel_post("/user/keys",
        {"action": "set_key_budget", "key_id": KEYIDS["B-大限额"], "key_budget": "5000"},
        ("lim-a", "lim-a-pass-01"))
    note("cross-member-set-403", s == 403 and err_code(raw) == "key_not_owned",
         f"http={s} code={err_code(raw)}")
    row = key_row("B-大限额")
    note("cross-member-set-no-change", row["key_budget"] == 100000, f"db_limit={row['key_budget']}")

    # --- T12: legacy rows (key_id NULL) do not count toward any Key ---
    before = {lbl: key_usage(lbl) for lbl in ("小限额", "大限额", "不限额")}
    dbexec("INSERT INTO requests (id, member_id, period, model, reserved, consumed, status, at, "
           "key_mask, key_id) VALUES ('legacy-sim-row', ?, strftime('%Y-%m', 'now'), 'step-3.7-flash', "
           "500, 500, 'settled', datetime('now'), NULL, NULL)", (mid_a,))
    after = {lbl: key_usage(lbl) for lbl in ("小限额", "大限额", "不限额")}
    note("legacy-null-key_id-not-counted", before == after,
         f"before={before} after={after}")
    note("legacy-row-counts-for-member", member_consumed(mid_a) >= 500,
         f"member consumed grew by the legacy row (member_consumed={member_consumed(mid_a)})")
    dbexec("DELETE FROM requests WHERE id='legacy-sim-row'")

    # --- T13: panel shows limit / used; member view is scoped ---
    s, raw, _ = gw("GET", "/admin?view=keys", basic=("admin", admin_pass()))
    text = raw.decode("utf-8", "replace")
    note("panel-admin-shows-limit-used", s == 200 and "1,000 / 已用" in text and "不限额" in text,
         f"http={s} has '1,000 / 已用'={'1,000 / 已用' in text} has '不限额'={'不限额' in text}")
    s, raw, _ = gw("GET", "/admin?view=keys", basic=("lim-b", "lim-b-pass-01"))
    text_b = raw.decode("utf-8", "replace")
    small_prefix = dbq("SELECT substr(key_hash,1,8) p FROM member_keys WHERE label='小限额'")[0]["p"]
    note("panel-member-scoped", s == 200 and small_prefix not in text_b and "B-大限额" in text_b,
         f"http={s} A-small-prefix-visible={small_prefix in text_b} own-key-visible={'B-大限额' in text_b}")

    # --- summary ---
    fails = [r for r in RESULTS if not r[1]]
    print(f"\n==== {len(RESULTS) - len(fails)}/{len(RESULTS)} passed, {len(fails)} failed ====")
    for name, ok, detail in fails:
        print("FAILED: " + name + " :: " + detail)
    return 1 if fails else 0

if __name__ == "__main__":
    sys.exit(main())
