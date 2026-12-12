package stateproof

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"html/template"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// syntheticPanelActions is opt-in for the marked stateproof fixture. It does
// not register a production endpoint or broaden the original read-only panel.
type syntheticPanelActions struct {
	panel *syntheticPanel
	admin *adminProof
	csrfSecret [sha256.Size]byte
}

func newSyntheticPanelActions(panel *syntheticPanel, admin *adminProof) (*syntheticPanelActions, error) {
	if panel == nil || panel.state == nil || admin == nil || admin.state != panel.state {
		return nil, errInput
	}
	h := &syntheticPanelActions{panel: panel, admin: admin}
	if _, err := rand.Read(h.csrfSecret[:]); err != nil {
		return nil, adminStorageFailure
	}
	return h, nil
}

var (
	panelActionMemberID = regexp.MustCompile("^[a-f0-9]{16}$")
	panelActionKeyID = regexp.MustCompile("^(legacy-)?[a-f0-9]{16}$")
	panelActionCredits = regexp.MustCompile("^[0-9]{1,13}$")
	panelActionUnitBudget = regexp.MustCompile("^([0-9]{1,13}(\\.[0-9]{1,6})?|\\.[0-9]{1,6})$")
)

func (h *syntheticPanelActions) token(who string) string {
	mac := hmac.New(sha256.New, h.csrfSecret[:])
	_, _ = io.WriteString(mac, "csrf:"+who)
	return who+"."+base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (h *syntheticPanelActions) authenticate(r *http.Request, admin bool) (principal, string, error) {
	need := loginRequired
	if admin {
		need = rejection{401, "admin_login_required"}
	}
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 || !strings.HasPrefix(headers[0], "Basic ") || len(headers[0]) >= 512 {
		return principal{}, "", need
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(headers[0][6:])
	defer clear(raw)
	if err != nil || !utf8.Valid(raw) {
		return principal{}, "", need
	}
	login, password, ok := strings.Cut(string(raw), ":")
	if !ok {
		return principal{}, "", need
	}
	if admin {
		d := sha256.Sum256(raw)
		if login != "admin" || subtle.ConstantTimeCompare(d[:], h.panel.adminDigest[:]) != 1 {
			return principal{}, "", need
		}
		return principal{isAdmin: true}, "admin", nil
	}
	if strings.EqualFold(login, "admin") {
		return principal{}, "", need
	}
	id, err := h.admin.panelAuthenticate(r.Context(), login, password)
	if err != nil {
		return principal{}, "", err
	}
	return principal{member: id}, "member:"+id, nil
}

func panelActionError(w http.ResponseWriter, err error) {
	var rejected rejection
	if errors.As(err, &rejected) {
		panelReadError(w, rejected.HTTP, rejected.Code)
		return
	}
	panelReadError(w, 500, "panel_storage_unavailable")
}

func (h *syntheticPanelActions) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.serveKeyLogout(w, r) { return }
	path := r.URL.EscapedPath()
	if path == "/admin/members" || path == "/user/keys" {
		panelReadHeaders(w)
		if !panelFixtureHost.MatchString(r.Host) || r.URL.IsAbs() || len(r.Header.Values("X-Forwarded-Host")) != 0 {
			panelReadError(w, 403, "local_host_required")
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			panelReadError(w, 405, "method_not_allowed")
			return
		}
		h.post(w, r, path == "/admin/members")
		return
	}
	if r.Method == http.MethodGet && (path == "/admin" || path == "/admin/") {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err == nil && (q.Get("view") == "members" || (q.Get("view") == "keys" && q.Get("manage") == "1")) {
			panelReadHeaders(w)
			if !panelFixtureHost.MatchString(r.Host) || r.URL.IsAbs() || len(r.Header.Values("X-Forwarded-Host")) != 0 {
				panelReadError(w, 403, "local_host_required")
				return
			}
			h.form(w, r, q.Get("view") == "members")
			return
		}
	}
	h.panel.ServeHTTP(w, r)
}

func (h *syntheticPanelActions) post(w http.ResponseWriter, r *http.Request, admin bool) {
	p, who, err := h.authenticate(r, admin)
	if err != nil {
		panelActionError(w, err)
		return
	}
	ct := r.Header.Values("Content-Type")
	if len(ct) != 1 {
		panelReadError(w, 415, "expected_form")
		return
	}
	typ, _, err := mime.ParseMediaType(ct[0])
	if err != nil || typ != "application/x-www-form-urlencoded" {
		panelReadError(w, 415, "expected_form")
		return
	}
	origin := r.Header.Values("Origin")
	scheme := "http"
	if r.TLS != nil { scheme = "https" }
	// The fixture has no trusted reverse proxy. Unlike Python direct
	// loopback, require the actual transport's scheme as well as the host.
	if len(origin) != 1 || origin[0] != scheme+"://"+r.Host {
		panelReadError(w, 403, "invalid_origin")
		return
	}
	form, err := panelActionForm(r)
	if err != nil { panelActionError(w, err); return }
	for field, values := range form {
		if len(values) > 1 && (admin || field != "key_ids") {
			panelReadError(w, 400, "repeated_form_value")
			return
		}
	}
	if !hmac.Equal([]byte(h.token(who)), []byte(form.Get("csrf"))) {
		panelReadError(w, 403, "invalid_csrf")
		return
	}
	if admin {
		if form.Get("action") != "update" || (form.Get("enabled") != "0" && form.Get("enabled") != "1") {
			panelReadError(w, 400, "invalid_admin_action")
			return
		}
		id := form.Get("member_id")
		if !panelActionMemberID.MatchString(id) {
			panelReadError(w, 400, "invalid_member_id")
			return
		}
		budget, err := panelActionBudget(form.Get("budget"), form.Get("budget_unit"))
		if err != nil { panelActionError(w, err); return }
		rawConc := form.Get("concurrency_limit")
		if len(rawConc) != 1 || rawConc[0] < '1' || rawConc[0] > '8' {
			panelReadError(w, 400, "invalid_concurrency_limit")
			return
		}
		enabled, concurrency := form.Get("enabled") == "1", int64(rawConc[0]-'0')
		if err = h.admin.memberUpdate(r.Context(), p, id, &budget, &enabled, &concurrency); err != nil {
			panelActionError(w, err)
			return
		}
		w.Header().Set("Location", "/admin?view=members")
		w.WriteHeader(http.StatusSeeOther)
		return
	}
	switch form.Get("action") {
	case "revoke_key":
		id := form.Get("key_id")
		if !panelActionKeyID.MatchString(id) {
			panelReadError(w, 400, "invalid_key_id")
			return
		}
		err = h.admin.keyRevoke(r.Context(), p, id)
	case "bulk_disable_keys", "bulk_enable_keys":
		var ids []string
		seen := make(map[string]bool)
		for _, id := range form["key_ids"] {
			if !panelActionKeyID.MatchString(id) {
				panelReadError(w, 400, "invalid_bulk_id")
				return
			}
			if !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
		if len(ids) > 200 {
			panelReadError(w, 400, "too_many_bulk_ids")
			return
		}
		if len(ids) > 0 {
			enabled := form.Get("action") == "bulk_enable_keys"
			_, err = h.admin.keyBatch(r.Context(), p, ids, &enabled)
		}
	default:
		panelReadError(w, 400, "invalid_member_action")
		return
	}
	if err != nil {
		panelActionError(w, err)
		return
	}
	w.Header().Set("Location", "/admin?view=keys")
	w.WriteHeader(http.StatusSeeOther)
}

func panelActionForm(r *http.Request) (url.Values, error) {
	const limit = 65536
	if len(r.TransferEncoding) != 0 {
		return nil, rejection{400, "transfer_encoding_unsupported"}
	}
	if r.ContentLength > limit { return nil, rejection{413, "body_too_large"} }
	if r.ContentLength <= 0 { return nil, rejection{400, "body_required"} }
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	defer clear(body)
	if err != nil || int64(len(body)) != r.ContentLength {
		return nil, rejection{400, "incomplete_body"}
	}
	if !utf8.Valid(body) || bytes.Count(body, []byte("&")) >= 512 {
		return nil, rejection{400, "invalid_form"}
	}
	for _, field := range bytes.Split(body, []byte("&")) {
		if !bytes.ContainsRune(field, '=') {
			return nil, rejection{400, "invalid_form"}
		}
	}
	form, err := url.ParseQuery(string(body))
	if err != nil { return nil, rejection{400, "invalid_form"} }
	for k, values := range form {
		if !utf8.ValidString(k) { return nil, rejection{400, "invalid_form"} }
		for _, value := range values {
			if !utf8.ValidString(value) { return nil, rejection{400, "invalid_form"} }
		}
	}
	return form, nil
}

func panelActionBudget(raw, unit string) (int64, error) {
	invalid := rejection{400, "invalid_budget"}
	if unit == "" {
		if !panelActionCredits.MatchString(raw) { return 0, invalid }
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || !validCredits(n) { return 0, invalid }
		return n, nil
	}
	factor := int64(0)
	switch unit {
	case "K": factor = 1000
	case "M": factor = 1000000
	}
	if factor == 0 || !panelActionUnitBudget.MatchString(raw) { return 0, invalid }
	whole, frac, _ := strings.Cut(raw, ".")
	n, err := strconv.ParseInt("0"+whole, 10, 64)
	if err != nil || n > integerMax/factor { return 0, invalid }
	var tail int64
	if frac != "" {
		v, err := strconv.ParseInt(frac+"000000"[:6-len(frac)], 10, 64)
		if err != nil || (v*factor)%1000000 != 0 { return 0, invalid }
		tail = v*factor/1000000
	}
	n = n*factor+tail
	if !validCredits(n) { return 0, invalid }
	return n, nil
}

type panelActionItem struct {
	ID, Name string
	Budget, Concurrency int64
	Enabled bool
}

func (h *syntheticPanelActions) form(w http.ResponseWriter, r *http.Request, admin bool) {
	p, who, err := h.authenticate(r, admin)
	if err != nil { panelActionError(w, err); return }
	conn, err := h.panel.state.db.connect(r.Context())
	if err != nil { panelActionError(w, err); return }
	defer conn.close()
	if _, err = conn.exec(r.Context(), "PRAGMA query_only=ON"); err != nil { panelActionError(w, err); return }
	q := "SELECT id,label,0,0,enabled FROM member_keys WHERE member_id=? ORDER BY created_at,id LIMIT ?"
	args := []any{p.member, panelFixtureMaxRows}
	if admin {
		q = "SELECT id,name,budget,concurrency_limit,enabled FROM members WHERE deleted=0 ORDER BY name,id LIMIT ?"
		args = []any{panelFixtureMaxRows}
	}
	rows, err := conn.conn.QueryContext(r.Context(), q, args...)
	if err != nil { panelActionError(w, err); return }
	defer rows.Close()
	v := struct {
		Admin bool
		CSRF string
		Items []panelActionItem
	}{Admin: admin, CSRF: h.token(who)}
	for rows.Next() {
		var item panelActionItem
		if err = rows.Scan(&item.ID, &item.Name, &item.Budget, &item.Concurrency, &item.Enabled); err != nil {
			panelActionError(w, err); return
		}
		if (admin && panelActionMemberID.MatchString(item.ID)) || (!admin && panelActionKeyID.MatchString(item.ID)) {
			v.Items = append(v.Items, item)
		}
	}
	if err = rows.Err(); err != nil { panelActionError(w, err); return }
	var result bytes.Buffer
	if err = panelActionHTML.Execute(&result, v); err != nil { panelActionError(w, err); return }
	w.Header().Set("Content-Security-Policy", "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = result.WriteTo(w)
}

var panelActionHTML = template.Must(template.New("fixture-actions").Parse(`<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<title>KivaStep 隔离操作</title><h1>KivaStep 隔离操作</h1>
<a href="/admin">概览</a> <a href="/admin?view=keys">Key 列表</a>
{{if .Admin}}<h2>成员与预算</h2>{{range .Items}}
<form method="post" action="/admin/members">
<input type="hidden" name="csrf" value="{{$.CSRF}}"><input type="hidden" name="member_id" value="{{.ID}}">
<strong>{{.Name}}</strong>
<label>预算（Credits）<input name="budget" value="{{.Budget}}" required></label>
<label>并发上限 <input name="concurrency_limit" type="number" min="1" max="8" value="{{.Concurrency}}" required></label>
<label>状态 <select name="enabled"><option value="1" {{if .Enabled}}selected{{end}}>启用</option><option value="0" {{if not .Enabled}}selected{{end}}>停用</option></select></label>
<button name="action" value="update">保存</button></form>
{{end}}{{else}}<h2>管理我的 Key</h2><form method="post" action="/user/keys">
<input type="hidden" name="csrf" value="{{.CSRF}}">
{{range .Items}}<label><input type="checkbox" name="key_ids" value="{{.ID}}">{{.Name}} ({{if .Enabled}}启用{{else}}停用{{end}})</label>{{end}}
<button name="action" value="bulk_disable_keys">停用所选</button>
<button name="action" value="bulk_enable_keys">启用所选</button></form>{{end}}</html>
`))
