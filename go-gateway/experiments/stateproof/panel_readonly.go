package stateproof

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"html/template"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"
)

// syntheticPanel serves the read-only slice of the unified Python panel. It
// only accepts the marked fixture ledger; no production route is registered.
type syntheticPanel struct {
	state       *ledger
	adminDigest [sha256.Size]byte
	access panelRequestPolicy
}

func newSyntheticPanel(state *ledger, adminDigest [sha256.Size]byte) (*syntheticPanel, error) {
	return newPanelWithRequestPolicy(state, adminDigest, panelRequestPolicy{})
}

func newPanelWithRequestPolicy(state *ledger, adminDigest [sha256.Size]byte, access panelRequestPolicy) (*syntheticPanel, error) {
	if state == nil || state.db == nil || adminDigest == [sha256.Size]byte{} {
		return nil, errInput
	}
	return &syntheticPanel{state: state, adminDigest: adminDigest, access: access}, nil
}

var panelFixtureHost = regexp.MustCompile(`^(127\.0\.0\.1|localhost)(:[0-9]{1,5})?$`)
var panelFixturePrefix = regexp.MustCompile(`^[a-f0-9]{8}$`)

const panelFixtureMaxRows = 200

func panelReadHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Security-Policy", "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "same-origin")
}

func panelReadError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	if status == 401 {
		w.Header().Set("WWW-Authenticate", `Basic realm="KivaStep prod panel", charset="UTF-8"`)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]map[string]string{"error": {"message": code, "code": code}})
}

func (p *syntheticPanel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	panelReadHeaders(w)
	if !p.access.accepts(r) {
		panelReadError(w, 403, "local_host_required")
		return
	}
	path := r.URL.EscapedPath()
	switch path {
	case "/admin", "/admin/", "/dashboard", "/dashboard/", "/user", "/user/", "/admin/user":
	default:
		panelReadError(w, 404, "not_found")
		return
	}
	if r.Method != "GET" {
		w.Header().Set("Allow", "GET")
		panelReadError(w, 405, "method_not_allowed")
		return
	}
	if path == "/user" || path == "/user/" || path == "/admin/user" {
		w.Header().Set("Location", "/admin")
		w.WriteHeader(302)
		return
	}

	values := r.Header.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Basic ") || len(values[0]) >= 512 {
		panelReadError(w, 401, "panel_login_required")
		return
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(values[0][6:])
	defer clear(raw)
	if err != nil || !utf8.Valid(raw) {
		panelReadError(w, 401, "panel_login_required")
		return
	}
	login, pass, ok := strings.Cut(string(raw), ":")
	if !ok {
		panelReadError(w, 401, "panel_login_required")
		return
	}
	base := "/admin"
	if path == "/dashboard" || path == "/dashboard/" {
		base = "/dashboard"
	}
	view, status, code := p.snapshot(r.Context(), raw, login, pass, r.URL.RawQuery, base)
	if status != 200 {
		panelReadError(w, status, code)
		return
	}
	var result bytes.Buffer
	if err := panelFixtureHTML.Execute(&result, view); err != nil {
		panelReadError(w, 500, "panel_render_unavailable")
		return
	}
	if view.LogsView {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = result.WriteTo(w)
}

// A single deferred SQLite read snapshot binds enabled-state authentication
// to visibility checks. query_only is connection-local. A panel GET neither
// takes the fixture's usual BEGIN IMMEDIATE writer lock nor touches tables.
func (p *syntheticPanel) snapshot(ctx context.Context, raw []byte, login, pass, rawQuery, base string) (panelReadView, int, string) {
	unavailable := func() (panelReadView, int, string) {
		return panelReadView{}, 500, "panel_storage_unavailable"
	}
	failLogin := func() (panelReadView, int, string) {
		return panelReadView{}, 401, "panel_login_required"
	}
	d := sha256.Sum256(raw)
	v := panelReadView{Base: base, Admin: login == "admin" && subtle.ConstantTimeCompare(d[:], p.adminDigest[:]) == 1, Period: p.state.now().In(p.state.shTZ).Format("2006-01")}
	conn, err := p.state.db.connect(ctx)
	if err != nil {
		return unavailable()
	}
	defer conn.close()
	if _, err = conn.exec(ctx, "PRAGMA query_only=ON"); err != nil {
		return unavailable()
	}
	if _, err = conn.exec(ctx, "BEGIN"); err != nil {
		return unavailable()
	}
	defer func() { _, _ = conn.exec(context.Background(), "ROLLBACK") }()
	var owner any
	if !v.Admin {
		if strings.EqualFold(login, "admin") || login == "" || pass == "" || utf8.RuneCountInString(login) > 64 || utf8.RuneCountInString(pass) > 128 {
			return failLogin()
		}
		var id string
		var stored sql.NullString
		err = conn.sqlQuery(ctx, `SELECT id,password_hash FROM members
WHERE login=? AND enabled=1 AND deleted=0`, login).Scan(&id, &stored)
		if err == sql.ErrNoRows || (err == nil && (!stored.Valid || !passwordMatches(pass, stored.String))) {
			return failLogin()
		}
		if err != nil {
			return unavailable()
		}
		owner = id
	}
	qs, err := url.ParseQuery(rawQuery)
	if err != nil || strings.Count(rawQuery, "&") >= 16 || !utf8.ValidString(rawQuery) {
		return panelReadView{}, 400, "invalid_panel_query"
	}
	switch qs.Get("view") {
	case "logs":
		v.LogsView = true
		v.Logs, err = panelReadLogs(ctx, conn, owner, base, qs, p.state.shTZ)
	case "connection":
		v.ConnectionView = true
	case "keys":
		v.KeysView = true
		v.Keys, v.More, err = panelReadKeys(ctx, conn, owner, v.Period, qs.Get("ksort"), qs.Get("kdir"))
	default:
		v.Members, v.More, err = panelReadMembers(ctx, conn, owner, v.Period)
	}
	if err != nil {
		return unavailable()
	}
	return v, 200, ""
}

type panelReadMember struct {
	Name                                           string
	Enabled                                        bool
	Budget, Concurrency, Settled, Unknown, Running int64
}

type panelReadKey struct {
	Name, Owner, Prefix string
	Enabled, Limited    bool
	Budget, Used        int64
}

type panelReadView struct {
	Admin, KeysView, LogsView, ConnectionView, More bool
	Period, Base                                    string
	Logs                                            panelLogView
	Members                                         []panelReadMember
	Keys                                            []panelReadKey
}

func panelReadMembers(ctx context.Context, conn *sqliteConn, owner any, period string) ([]panelReadMember, bool, error) {
	const q = `SELECT m.name,m.enabled,m.budget,m.concurrency_limit,
COALESCE(SUM(CASE WHEN r.status='settled' THEN r.consumed ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.status='unknown' THEN r.reserved ELSE 0 END),0),
COALESCE(SUM(CASE WHEN r.status='inflight' THEN r.reserved ELSE 0 END),0)
FROM members m LEFT JOIN requests r ON r.member_id=m.id AND r.period=?
WHERE m.deleted=0 AND (? IS NULL OR m.id=?) GROUP BY m.id ORDER BY m.name,m.id LIMIT ?`
	rows, err := conn.conn.QueryContext(ctx, q, period, owner, owner, panelFixtureMaxRows+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var items []panelReadMember
	for rows.Next() {
		if len(items) == panelFixtureMaxRows {
			return items, true, nil
		}
		var m panelReadMember
		if err = rows.Scan(&m.Name, &m.Enabled, &m.Budget, &m.Concurrency, &m.Settled, &m.Unknown, &m.Running); err != nil {
			return nil, false, err
		}
		items = append(items, m)
	}
	return items, false, rows.Err()
}

func panelReadKeys(ctx context.Context, conn *sqliteConn, owner any, period, sort, direction string) ([]panelReadKey, bool, error) {
	dir := "ASC"
	if direction == "desc" {
		dir = "DESC"
	}
	order := "k.created_at " + dir + ",k.id"
	switch sort {
	case "member":
		order = "m.name " + dir + ",k.created_at,k.id"
	case "status":
		order = "k.enabled " + dir + ",k.created_at,k.id"
	case "", "created":
	default:
		order = "k.created_at ASC,k.id"
	}
	// The projection cannot carry plaintext, ciphertext, or a full hash.
	q := `SELECT k.label,m.name,k.enabled,substr(k.key_hash,1,8),k.key_budget,
COALESCE(u.used,0)+CASE WHEN k.key_used_carry_period=? THEN k.key_used_carry ELSE 0 END
FROM member_keys k JOIN members m ON m.id=k.member_id
LEFT JOIN (SELECT key_id,COALESCE(SUM(CASE WHEN status='settled' THEN consumed
WHEN status IN ('inflight','unknown') THEN reserved ELSE 0 END),0) AS used
FROM requests WHERE period=? AND (? IS NULL OR member_id=?) GROUP BY key_id) u ON u.key_id=k.id
WHERE (? IS NULL OR k.member_id=?) ORDER BY ` + order + " LIMIT ?"
	rows, err := conn.conn.QueryContext(ctx, q, period, period, owner, owner, owner, owner, panelFixtureMaxRows+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var items []panelReadKey
	for rows.Next() {
		if len(items) == panelFixtureMaxRows {
			return items, true, nil
		}
		var k panelReadKey
		var cap sql.NullInt64
		if err = rows.Scan(&k.Name, &k.Owner, &k.Enabled, &k.Prefix, &cap, &k.Used); err != nil {
			return nil, false, err
		}
		if !panelFixturePrefix.MatchString(k.Prefix) {
			k.Prefix = "—"
		}
		k.Limited, k.Budget = cap.Valid, cap.Int64
		items = append(items, k)
	}
	return items, false, rows.Err()
}

var panelFixtureHTML = template.Must(template.New("panel").Funcs(template.FuncMap{
	"logStatuses": panelLogStatuses,
	"logSorts":    panelLogSorts,
}).Parse(`<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>KivaStep</title></head>
<body><h1>KivaStep {{if .Admin}}管理台{{else}}成员面板{{end}}</h1><p>隔离只读预览 · {{.Period}}</p>
<nav aria-label="面板导航"><a href="{{.Base}}?view=overview">数据看板</a> <a href="{{.Base}}?view=keys">API Key</a>
<a href="{{.Base}}?view=connection">接入地址</a> <a href="{{.Base}}?view=logs">使用日志</a></nav>
<main>{{if .LogsView}}{{template "logs" .}}
{{else if .ConnectionView}}
<h2>Step Plan 接入信息</h2>
<dl><dt>OpenAI SDK Base URL</dt><dd><code>https://api.kivaspace.com/step_plan/v1</code></dd>
<dt>Claude Code / Anthropic SDK Base URL</dt><dd><code>https://api.kivaspace.com/step_plan</code></dd>
<dt>Chat Completions</dt><dd><code>https://api.kivaspace.com/step_plan/v1/chat/completions</code></dd>
<dt>Messages</dt><dd><code>https://api.kivaspace.com/step_plan/v1/messages</code></dd></dl>
{{else if .KeysView}}
<h2>API Key</h2><table><thead><tr><th>名称</th>{{if .Admin}}<th>成员</th>{{end}}<th>指纹前缀</th><th>状态</th><th>Key 预算</th><th>已占用</th></tr></thead>
<tbody>{{range .Keys}}<tr><td>{{.Name}}</td>{{if $.Admin}}<td>{{.Owner}}</td>{{end}}<td>{{.Prefix}}</td>
<td>{{if .Enabled}}启用{{else}}停用{{end}}</td><td>{{if .Limited}}{{.Budget}}{{else}}不限{{end}}</td><td>{{.Used}}</td></tr>
{{else}}<tr><td>没有记录</td></tr>{{end}}</tbody></table>
{{else}}
<h2>本月预算与占用</h2><table><thead><tr><th>成员</th><th>状态</th><th>预算</th><th>并发上限</th><th>已结算</th><th>待核对</th><th>进行中</th></tr></thead>
<tbody>{{range .Members}}<tr><td>{{.Name}}</td><td>{{if .Enabled}}启用{{else}}停用{{end}}</td>
<td>{{.Budget}}</td><td>{{.Concurrency}}</td><td>{{.Settled}}</td><td>{{.Unknown}}</td><td>{{.Running}}</td></tr>
{{else}}<tr><td>没有记录</td></tr>{{end}}</tbody></table>
{{end}}{{if .More}}<p>隔离预览仅显示前 200 条。</p>{{end}}</main></body></html>
` + panelLogHTML))
