//go:build linux

package stateproof

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// The result is a catalog, not an enablement check. In particular, listing
// Realtime must not mount its handler or make the fixture roster less strict.
var fixtureMemberModels = [...]string{
	"step-5", "step-5-preview", "step-3.7-flash", "step-3.5-flash",
	"step-3.5-flash-2603", "stepaudio-2.5-chat", "stepaudio-2.5-realtime",
}

func fixtureMemberInfoPath(path string) bool {
	switch path {
	case "/v1/models", "/step_plan/v1/models", "/v1/usage", "/step_plan/v1/usage":
		return true
	default:
		return false
	}
}

func fixtureMemberInfoJSON(w http.ResponseWriter, status int, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		status = 500
		raw = []byte("{\"error\":{\"message\":\"member_storage_unavailable\",\"code\":\"member_storage_unavailable\"}}")
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "same-origin")
	h.Set("Content-Security-Policy", "default-src 'none'; img-src 'self'; script-src 'none'; style-src 'none'; connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
	h.Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func fixtureMemberInfoError(w http.ResponseWriter, status int, code string) {
	fixtureMemberInfoJSON(w, status, map[string]any{"error": map[string]string{"message": code, "code": code}})
}

func (l *ledger) fixtureMemberInfo(w http.ResponseWriter, r *http.Request) {
	l.memberInfoUnderPolicy(w, r, allowedFixtureKey)
}

func (l *ledger) memberInfoUnderPolicy(w http.ResponseWriter, r *http.Request, keyAllowed func(string) bool) {
	if r.Method != "GET" {
		fixtureMemberInfoError(w, 404, "not_found")
		return
	}
	token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	// The pinned Python GET endpoints ignore x-api-key; they do not use
	// the separate Messages auth rules or prompt for panel credentials.
	if !bearer || keyAllowed == nil || !keyAllowed(token) {
		fixtureMemberInfoError(w, 401, "invalid_member_key")
		return
	}
	ctx := r.Context()
	conn, err := l.db.connect(ctx)
	if err != nil {
		fixtureMemberInfoError(w, 500, "member_storage_unavailable")
		return
	}
	defer conn.close()
	if _, err = conn.exec(ctx, "PRAGMA query_only=ON"); err != nil {
		fixtureMemberInfoError(w, 500, "member_storage_unavailable")
		return
	}
	if _, err = conn.exec(ctx, "BEGIN"); err != nil {
		fixtureMemberInfoError(w, 500, "member_storage_unavailable")
		return
	}
	defer func() { _, _ = conn.exec(context.Background(), "ROLLBACK") }()

	var member string
	err = conn.sqlQuery(ctx, `SELECT m.id FROM members m JOIN member_keys k ON k.member_id=m.id
WHERE k.key_hash=? AND k.enabled=1 AND m.enabled=1 AND m.deleted=0`, hash(token)).Scan(&member)
	if err == sql.ErrNoRows {
		fixtureMemberInfoError(w, 401, "invalid_member_key")
		return
	}
	if err != nil {
		fixtureMemberInfoError(w, 500, "member_storage_unavailable")
		return
	}
	if strings.HasSuffix(r.URL.EscapedPath(), "/models") {
		items := make([]map[string]string, 0, len(fixtureMemberModels))
		for _, id := range fixtureMemberModels {
			items = append(items, map[string]string{"id": id, "object": "model", "owned_by": "stepfun"})
		}
		fixtureMemberInfoJSON(w, 200, map[string]any{"object": "list", "data": items})
		return
	}
	payload, err := fixtureMemberUsage(ctx, conn, member, l.now().In(l.shTZ).Format("2006-01"))
	if err != nil {
		fixtureMemberInfoError(w, 500, "member_storage_unavailable")
		return
	}
	fixtureMemberInfoJSON(w, 200, payload)
}

func fixtureMemberUsage(ctx context.Context, c *sqliteConn, member, period string) (map[string]any, error) {
	members, err := fixtureMemberRows(ctx, c, `SELECT m.id,m.name,m.enabled,m.budget,m.login,
CASE WHEN m.password_hash IS NULL THEN 0 ELSE 1 END AS has_login,m.concurrency_limit,
COALESCE(SUM(CASE WHEN r.status='settled' THEN r.consumed ELSE 0 END),0) AS consumed,
COALESCE(SUM(CASE WHEN r.status='unknown' THEN r.reserved ELSE 0 END),0) AS held_unknown,
COALESCE(SUM(CASE WHEN r.status='inflight' THEN r.reserved ELSE 0 END),0) AS inflight,
COALESCE(SUM(CASE WHEN r.status='settled' THEN r.credits ELSE 0 END),0) AS credits_consumed,
SUM(CASE WHEN r.status='settled' THEN 1 ELSE 0 END) AS settled_count,
SUM(CASE WHEN r.status='unknown' THEN 1 ELSE 0 END) AS unknown_count
FROM members m LEFT JOIN requests r ON r.member_id=m.id AND r.period=?
WHERE m.deleted=0 AND m.id=? GROUP BY m.id ORDER BY m.name,m.id`, period, member)
	if err != nil {
		return nil, err
	}
	recent, err := fixtureMemberRows(ctx, c, `SELECT r.id,r.member_id,COALESCE(m.name,'已删除成员') AS name,
CASE WHEN m.id IS NULL THEN 1 ELSE m.deleted END AS deleted,
r.model,r.client,r.reasoning_effort,r.period,r.reserved,r.consumed,r.status,r.at,r.prompt_tokens,
r.probe_delta,r.probe_status,r.timing_json,r.completion_tokens,r.latency_ms,r.ttft_ms,r.inbound_ms,r.outbound_ms,
r.credits,
CASE WHEN EXISTS(SELECT 1 FROM member_keys f WHERE f.id=r.key_id AND f.member_id<>r.member_id)
       OR (kb.id IS NOT NULL AND r.key_mask<>substr(kb.key_hash,1,8))
       OR (r.key_id IS NULL AND EXISTS(SELECT 1 FROM member_keys f
              WHERE f.member_id<>r.member_id AND substr(f.key_hash,1,8)=r.key_mask)
            AND NOT EXISTS(SELECT 1 FROM member_keys k
              WHERE k.member_id=r.member_id AND substr(k.key_hash,1,8)=r.key_mask))
      THEN NULL ELSE r.key_mask END AS key_mask,
kb.key_budget AS key_budget,c.cached_input_tokens,
CASE WHEN r.key_id IS NOT NULL THEN
    CASE WHEN substr(kb.key_hash,1,8)=r.key_mask THEN kb.label END
    ELSE (SELECT CASE WHEN count(*)=1 THEN min(k.label) END FROM member_keys k
          WHERE k.member_id=r.member_id AND substr(k.key_hash,1,8)=r.key_mask)
END AS key_name,
r.cache_creation_tokens,r.settle_reason,r.upstream_request_id,
CASE WHEN r.status='settled' AND r.consumed>r.reserved THEN 1 ELSE 0 END AS overrun
FROM requests r LEFT JOIN members m ON m.id=r.member_id
LEFT JOIN request_cache c ON c.request_id=r.id
LEFT JOIN member_keys kb ON kb.id=r.key_id AND kb.member_id=r.member_id
WHERE r.member_id=? ORDER BY r.rowid DESC LIMIT 30`, member)
	if err != nil {
		return nil, err
	}
	keys, err := fixtureMemberRows(ctx, c, `SELECT k.id,k.member_id,m.name AS member_name,k.label,k.enabled,k.created_at,
substr(k.key_hash,1,8) AS key_prefix,k.key_budget,
COALESCE(u.used,0)+CASE WHEN k.key_used_carry_period=? THEN k.key_used_carry ELSE 0 END AS key_used
FROM member_keys k JOIN members m ON m.id=k.member_id
LEFT JOIN (SELECT key_id,member_id,SUM(CASE WHEN status='settled' THEN consumed
    WHEN status IN ('inflight','unknown') THEN reserved ELSE 0 END) AS used
    FROM requests WHERE period=? AND member_id=? GROUP BY key_id,member_id) u
ON u.key_id=k.id AND u.member_id=k.member_id
WHERE k.member_id=? ORDER BY k.created_at ASC,k.id`, period, period, member, member)
	if err != nil {
		return nil, err
	}
	return map[string]any{"period": period, "unit": "credits", "members": members, "recent": recent, "keys": keys}, nil
}

func fixtureMemberRows(ctx context.Context, c *sqliteConn, q string, args ...any) ([]map[string]any, error) {
	rows, err := c.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	values, destinations := make([]any, len(names)), make([]any, len(names))
	for i := range values {
		destinations[i] = &values[i]
	}
	result := []map[string]any{}
	for rows.Next() {
		if err = rows.Scan(destinations...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(names))
		for i, name := range names {
			row[name] = values[i]
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
