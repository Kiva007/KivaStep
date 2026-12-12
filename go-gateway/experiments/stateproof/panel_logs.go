package stateproof

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const panelLogPageSize = 30

var panelLogModel = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
var panelLogPageNumber = regexp.MustCompile(`^[1-9][0-9]{0,8}$`)

const panelLogTPS = `(CASE WHEN r.completion_tokens IS NULL OR r.completion_tokens <= 0
OR r.latency_ms IS NULL OR r.latency_ms <= 0 THEN NULL
WHEN r.ttft_ms IS NOT NULL AND r.ttft_ms < r.latency_ms
THEN r.completion_tokens * 1000.0 / (r.latency_ms-r.ttft_ms)
ELSE r.completion_tokens * 1000.0 / r.latency_ms END)`

type panelLogOption struct {
	ID, Name string
	Deleted  bool
}

type panelLogRow struct {
	At, Member, Model, Key, Client, Status                                string
	Credits, Input, Output, Cached, Latency, TTFT, Inbound, Outbound, TPS string
}

type panelLogView struct {
	Member, Key, Model, Client, Status, Sort, Direction string
	Total, Page, Pages, Start, End                      int64
	Previous, Next                                      string
	MemberOptions, KeyOptions                           []panelLogOption
	Rows                                                []panelLogRow
}

func panelLogStatuses() []string { return []string{"settled", "released", "unknown", "inflight"} }
func panelLogSorts() []string {
	return []string{"time", "latency", "credits", "ttft", "tps", "inbound", "outbound"}
}

func panelLogPageLink(base string, v panelLogView, dst int64) string {
	q := url.Values{"view": {"logs"}, "page": {strconv.FormatInt(dst, 10)}}
	for key, value := range map[string]string{
		"member": v.Member, "key": v.Key, "model": v.Model, "client": v.Client,
		"status": v.Status, "sort": v.Sort, "dir": v.Direction,
	} {
		if value != "" {
			q.Set(key, value)
		}
	}
	return base + "?" + q.Encode()
}

func panelReadLogs(ctx context.Context, conn *sqliteConn, owner any, base string, qs url.Values, tz *time.Location) (panelLogView, error) {
	v := panelLogView{Model: qs.Get("model"), Status: qs.Get("status"), Sort: qs.Get("sort"), Direction: qs.Get("dir"), Page: 1}
	if !panelLogModel.MatchString(v.Model) {
		v.Model = ""
	}
	client := []rune(strings.TrimSpace(qs.Get("client")))
	if len(client) > 128 {
		client = client[:128]
	}
	v.Client = string(client)
	switch v.Status {
	case "settled", "released", "unknown", "inflight":
	default:
		v.Status = ""
	}
	if n := qs.Get("page"); panelLogPageNumber.MatchString(n) {
		v.Page, _ = strconv.ParseInt(n, 10, 64)
	}
	if v.Direction != "asc" {
		v.Direction = "desc"
	}
	dir := "DESC"
	if v.Direction == "asc" {
		dir = "ASC"
	}
	sortColumn := ""
	switch v.Sort {
	case "latency":
		sortColumn = "r.latency_ms"
	case "credits":
		sortColumn = "r.credits"
	case "ttft":
		sortColumn = "r.ttft_ms"
	case "tps":
		sortColumn = panelLogTPS
	case "inbound":
		sortColumn = "r.inbound_ms"
	case "outbound":
		sortColumn = "r.outbound_ms"
	default:
		v.Sort = "time"
	}
	order := "r.at " + dir + ",r.rowid " + dir
	if sortColumn != "" {
		order = sortColumn + " " + dir + " NULLS LAST,r.rowid DESC"
	}
	if owner == nil {
		if id := qs.Get("member"); panelActionMemberID.MatchString(id) {
			owner, v.Member = id, id
		}
		options, err := panelLogOptions(ctx, conn, `SELECT id,name,deleted FROM members
ORDER BY deleted,name,id LIMIT ?`, panelFixtureMaxRows)
		if err != nil {
			return v, err
		}
		v.MemberOptions = options
	}
	options, err := panelLogOptions(ctx, conn, `SELECT k.id,k.label,m.deleted
FROM member_keys k JOIN members m ON m.id=k.member_id WHERE (? IS NULL OR k.member_id=?)
ORDER BY m.deleted,m.name,k.created_at,k.rowid LIMIT ?`, owner, owner, panelFixtureMaxRows)
	if err != nil {
		return v, err
	}
	v.KeyOptions = options
	if id := strings.TrimSpace(qs.Get("key")); id != "" {
		for _, option := range options {
			if option.ID == id {
				v.Key = id
				break
			}
		}
	}

	// Scope both the row and joined Key label to that row's owner. A
	// mismatched legacy key_id must never disclose a different owner's Key.
	where := []string{"(? IS NULL OR r.member_id=?)"}
	args := []any{owner, owner}
	if v.Model != "" {
		where, args = append(where, "r.model=?"), append(args, v.Model)
	}
	if v.Status != "" {
		where, args = append(where, "r.status=?"), append(args, v.Status)
	}
	if v.Key != "" {
		where, args = append(where, `r.key_id=? AND EXISTS(SELECT 1 FROM member_keys scoped
WHERE scoped.id=r.key_id AND scoped.member_id=r.member_id)`), append(args, v.Key)
	}
	if v.Client != "" {
		where, args = append(where, "instr(lower(r.client),lower(?))>0"), append(args, v.Client)
	}
	suffix := " WHERE " + strings.Join(where, " AND ")
	if err = conn.sqlQuery(ctx, "SELECT count(*) FROM requests r"+suffix, args...).Scan(&v.Total); err != nil {
		return v, err
	}
	v.Pages = max(1, 1+(v.Total-1)/panelLogPageSize)
	v.Page = min(v.Page, v.Pages)
	offset := (v.Page - 1) * panelLogPageSize
	if v.Page > 1 {
		v.Previous = panelLogPageLink(base, v, v.Page-1)
	}
	if v.Page < v.Pages {
		v.Next = panelLogPageLink(base, v, v.Page+1)
	}
	// Explicit display projection: never scan raw diagnostics, upstream
	// identifiers, key masks/hashes, prompt text, or key material.
	rows, err := conn.conn.QueryContext(ctx, `SELECT r.at,COALESCE(m.name,'已删除成员'),r.model,
COALESCE(k.label,''),COALESCE(r.client,''),r.status,r.credits,
r.prompt_tokens,r.completion_tokens,c.cached_input_tokens,
r.latency_ms,r.ttft_ms,r.inbound_ms,r.outbound_ms,`+panelLogTPS+`
FROM requests r LEFT JOIN members m ON m.id=r.member_id
LEFT JOIN member_keys k ON k.id=r.key_id AND k.member_id=r.member_id
LEFT JOIN request_cache c ON c.request_id=r.id`+suffix+" ORDER BY "+order+" LIMIT ? OFFSET ?", append(args, panelLogPageSize, offset)...)
	if err != nil {
		return v, err
	}
	defer rows.Close()
	for rows.Next() {
		var row panelLogRow
		var credit, tps sql.NullFloat64
		var input, output, cached, latency, ttft, inbound, outbound sql.NullInt64
		if err = rows.Scan(&row.At, &row.Member, &row.Model, &row.Key, &row.Client, &row.Status, &credit,
			&input, &output, &cached, &latency, &ttft, &inbound, &outbound, &tps); err != nil {
			return v, err
		}
		if at, e := time.Parse(time.RFC3339Nano, row.At); e == nil {
			row.At = at.In(tz).Format("2006-01-02 15:04:05")
		}
		row.Credits, row.TPS = panelLogFloat(credit), panelLogFloat(tps)
		row.Input, row.Output, row.Cached = panelLogInt(input), panelLogInt(output), panelLogInt(cached)
		row.Latency, row.TTFT = panelLogInt(latency), panelLogInt(ttft)
		row.Inbound, row.Outbound = panelLogInt(inbound), panelLogInt(outbound)
		v.Rows = append(v.Rows, row)
	}
	if len(v.Rows) > 0 {
		v.Start, v.End = offset+1, offset+int64(len(v.Rows))
	}
	return v, rows.Err()
}

func panelLogOptions(ctx context.Context, conn *sqliteConn, q string, args ...any) ([]panelLogOption, error) {
	rows, err := conn.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var options []panelLogOption
	for rows.Next() {
		var v panelLogOption
		if err = rows.Scan(&v.ID, &v.Name, &v.Deleted); err != nil {
			return nil, err
		}
		options = append(options, v)
	}
	return options, rows.Err()
}

func panelLogInt(n sql.NullInt64) string {
	if !n.Valid {
		return "—"
	}
	return strconv.FormatInt(n.Int64, 10)
}

func panelLogFloat(n sql.NullFloat64) string {
	if !n.Valid {
		return "—"
	}
	return fmt.Sprintf("%.2f", n.Float64)
}

const panelLogHTML = `{{define "logs"}}
<h2>使用日志</h2>
<form method="get" action="{{.Base}}">
<input type="hidden" name="view" value="logs">
{{if .Admin}}<label>成员 <select name="member"><option value="">全部</option>
{{range .Logs.MemberOptions}}<option value="{{.ID}}" {{if eq .ID $.Logs.Member}}selected{{end}}>{{.Name}}{{if .Deleted}}（已删除）{{end}}</option>{{end}}</select></label>{{end}}
<label>Key <select name="key"><option value="">全部</option>
{{range .Logs.KeyOptions}}<option value="{{.ID}}" {{if eq .ID $.Logs.Key}}selected{{end}}>{{if .Name}}{{.Name}}{{else}}未命名{{end}}</option>{{end}}</select></label>
<label>模型 <input name="model" maxlength="64" value="{{.Logs.Model}}"></label>
<label>客户端 <input name="client" maxlength="128" value="{{.Logs.Client}}"></label>
<label>状态 <select name="status"><option value="">全部</option>{{range logStatuses}}
<option value="{{.}}" {{if eq . $.Logs.Status}}selected{{end}}>{{.}}</option>{{end}}</select></label>
<label>排序 <select name="sort">{{range logSorts}}<option value="{{.}}" {{if eq . $.Logs.Sort}}selected{{end}}>{{.}}</option>{{end}}</select></label>
<label>方向 <select name="dir"><option value="desc" {{if eq .Logs.Direction "desc"}}selected{{end}}>降序</option><option value="asc" {{if eq .Logs.Direction "asc"}}selected{{end}}>升序</option></select></label>
<button>筛选</button></form>
<table><thead><tr><th>时间（北京时间）</th>{{if .Admin}}<th>成员</th>{{end}}<th>模型</th><th>Key</th><th>客户端</th><th>状态</th>
<th>Credits</th><th>输入</th><th>输出</th><th>缓存</th><th>耗时 ms</th><th>TTFT ms</th><th>入站 ms</th><th>出站 ms</th><th>TPS</th></tr></thead>
<tbody>{{range .Logs.Rows}}<tr><td>{{.At}}</td>{{if $.Admin}}<td>{{.Member}}</td>{{end}}<td>{{.Model}}</td><td>{{.Key}}</td><td>{{.Client}}</td><td>{{.Status}}</td>
<td>{{.Credits}}</td><td>{{.Input}}</td><td>{{.Output}}</td><td>{{.Cached}}</td><td>{{.Latency}}</td><td>{{.TTFT}}</td><td>{{.Inbound}}</td><td>{{.Outbound}}</td><td>{{.TPS}}</td></tr>
{{else}}<tr><td>没有记录</td></tr>{{end}}</tbody></table>
<footer>{{if .Logs.Total}}第 {{.Logs.Start}}–{{.Logs.End}} 条，{{end}}共 {{.Logs.Total}} 条
<nav aria-label="使用日志分页">{{if .Logs.Previous}}<a href="{{.Logs.Previous}}">上一页</a>{{end}}
<span>{{.Logs.Page}} / {{.Logs.Pages}}</span>{{if .Logs.Next}}<a href="{{.Logs.Next}}">下一页</a>{{end}}</nav></footer>
{{end}}`
