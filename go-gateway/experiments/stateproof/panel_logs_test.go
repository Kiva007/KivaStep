package stateproof

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestSyntheticPanelHTTPEntryAndConnection(t *testing.T) {
	_, srv := syntheticPanelFixture(t)
	for _, tc := range []struct {
		path, user, pass string
		want             int
	}{
		{"/dashboard", "", "", 401},
		{"/dashboard?view=connection", "login-member-a", panelMemberTestPassword, 200},
		{"/dashboard/?view=connection", "admin", panelAdminTestPassword, 200},
	} {
		code, h, body := panelReadTestHTTP(t, srv, "GET", tc.path, tc.user, tc.pass, nil)
		if code != tc.want || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("entry %s: got %d, want %d", tc.path, code, tc.want)
		}
		if code == 200 && (!strings.Contains(body, "/dashboard?view=logs") ||
			!strings.Contains(body, "https://api.kivaspace.com/step_plan/v1/messages") ||
			!strings.Contains(body, "https://api.kivaspace.com/step_plan</code>") ||
			strings.Contains(body, "member-x")) {
			t.Fatal("connection addresses or dashboard navigation incorrect")
		}
	}
	for _, path := range []string{"/user", "/user/", "/admin/user"} {
		code, h, _ := panelReadTestHTTP(t, srv, "GET", path+"?next=//external.invalid", "", "", nil)
		if code != 302 || h.Get("Location") != "/admin" {
			t.Fatal("legacy redirect must be fixed and local")
		}
	}
	code, _, _ := panelReadTestHTTP(t, srv, "GET", "/dashboard?view=logs", "admin", panelAdminTestPassword, func(r *http.Request) { r.Header.Set("X-Forwarded-Host", "api.kivaspace.com") })
	if code != 403 {
		t.Fatalf("standalone entry trusted forwarded host: %d", code)
	}
}

func TestSyntheticPanelHTTPLogScopeAndPagination(t *testing.T) {
	l, srv := syntheticPanelFixture(t)
	ctx := context.Background()
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	testExec := func(q string, args ...any) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	testExec(`UPDATE requests SET client='OtherTenantMarker', model='step-5-preview' WHERE id='panel-6'`)
	testExec(`UPDATE requests SET client='CrossLinked row <script>',key_id='key-x' WHERE id='panel-1'`)
	testExec(`UPDATE requests SET client='Alpha <script>',prompt_tokens=11,completion_tokens=40,latency_ms=3000,ttft_ms=1000,
inbound_ms=9,outbound_ms=8,credits=12.50,upstream_request_id='fixture-hidden-upstream',timing_json='{"hidden":"fixture-hidden-detail"}'
WHERE id='panel-2'`)
	for i := 0; i < 32; i++ {
		testExec(`INSERT INTO requests (id,member_id,key_id,period,model,reserved,status,at,client)
VALUES (?,'member-a','key-a','2027-01','step-5',5,'unknown',?,?)`, fmt.Sprintf("panel-extra-%02d", i), firstMonth, fmt.Sprintf("Alpha extra %02d", i))
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	get := func(path, user, pass string) string {
		t.Helper()
		code, h, body := panelReadTestHTTP(t, srv, "GET", path, user, pass, nil)
		if code != 200 || h.Get("Cache-Control") != "no-store" || !strings.Contains(h.Get("Content-Security-Policy"), "form-action 'self'") {
			t.Fatalf("logs %s returned %d or wrong headers", path, code)
		}
		for _, private := range []string{"fixture-hidden-upstream", "fixture-hidden-detail"} {
			if strings.Contains(body, private) {
				t.Fatal("logs expose internal evidence")
			}
		}
		return body
	}

	member := get("/dashboard?view=logs&member=member-x&key=key-x&model=step-5&client=aLpHa&status=unknown&sort=tps&dir=desc",
		"login-member-a", panelMemberTestPassword)
	for _, want := range []string{"共 33 条", "<td>12.50</td>", "<td>20.00</td>", "Alpha &lt;script&gt;", "<td>9</td><td>8</td>", "/dashboard?client=aLpHa",
		"sort=tps", "第 1–30 条", "1 / 2", "下一页"} {
		if !strings.Contains(member, want) {
			t.Fatalf("missing %q", want)
		}
	}
	for _, forbidden := range []string{"member-x", "key-x", "member=", "name=\"member\"", "OtherTenantMarker", "乙独有 Key", "CrossLinked row"} {
		if strings.Contains(member, forbidden) {
			t.Fatalf("foreign state in own logs: %q", forbidden)
		}
	}
	second := get("/dashboard?view=logs&client=alpha&status=unknown&sort=tps&dir=desc&page=999999999",
		"login-member-a", panelMemberTestPassword)
	if !strings.Contains(second, "第 31–33 条") || !strings.Contains(second, "2 / 2") || !strings.Contains(second, "上一页") ||
		strings.Contains(second, "下一页") || strings.Contains(second, "Alpha &lt;script&gt;") {
		t.Fatal("page clamp or pagination/sort mismatch")
	}
	// The row is authorized even when its key_id points to someone else's key;
	// the foreign key cannot label the row and cannot be selected as a filter.
	cross := get("/admin?view=logs&client=crosslinked", "login-member-a", panelMemberTestPassword)
	if !strings.Contains(cross, "CrossLinked row &lt;script&gt;") || strings.Contains(cross, "乙独有 Key") || strings.Contains(cross, "key-x") {
		t.Fatal("member ownership on request/Key join is inconsistent")
	}
	ownKey := get("/admin?view=logs&key=key-a&client=crosslinked", "login-member-a", panelMemberTestPassword)
	if !strings.Contains(ownKey, "共 0 条") || strings.Contains(ownKey, "CrossLinked row &lt;script&gt;") {
		t.Fatal("foreign association must not match own Key")
	}
	other := get("/admin?view=logs&client=alpha", "login-member-x", panelMemberTestPassword)
	if !strings.Contains(other, "共 0 条") || strings.Contains(other, "Alpha &lt;script&gt;") || strings.Contains(other, "key-a") {
		t.Fatal("second member sees first member's history")
	}
	admin := get("/admin?view=logs&key=key-x", "admin", panelAdminTestPassword)
	if !strings.Contains(admin, "OtherTenantMarker") || !strings.Contains(admin, "name=\"member\"") ||
		!strings.Contains(admin, "共 1 条") || strings.Contains(admin, "CrossLinked row &lt;script&gt;") {
		t.Fatal("admin exact Key filtering selected a mismatched owner row")
	}

	var audits int
	if err := l.db.QueryRowContext(ctx, "SELECT count(*) FROM audit").Scan(&audits); err != nil || audits != 0 {
		t.Fatalf("logs unexpectedly wrote to audit: %d, %v", audits, err)
	}
}
