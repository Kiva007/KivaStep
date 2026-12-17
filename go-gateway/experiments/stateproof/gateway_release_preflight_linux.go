//go:build linux

package stateproof

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const (
	releaseStateDir = "/var/lib/kivastep-prod"
	releaseCredentialDir = "/etc/kivastep-prod"
	releaseListen = "127.0.0.1:8775"
	releasePublicHost = "api.kivaspace.com"
	releaseUpstream = "https://api.stepfun.com/step_plan/v1"
	releaseRealtime = "wss://api.stepfun.com/step_plan/v1/realtime"
)

type releaseProfile struct {
	EnableProduction bool   `json:"enable_production"`
	StateDir         string `json:"state_directory"`
	CredentialsDir   string `json:"credentials_directory"`
	PublicHost       string `json:"public_host"`
	AdminFile        string `json:"admin_password_file"`
	OperatorUID uint32 `json:"operator_uid,omitempty"`
	OperatorGID uint32 `json:"operator_gid,omitempty"`
	AudioMembers []string `json:"audio_member_ids,omitempty"`
}

func (p *releaseProfile) valid() bool {
	return p != nil && p.EnableProduction &&
		p.StateDir == releaseStateDir && p.CredentialsDir == releaseCredentialDir &&
		p.PublicHost == releasePublicHost && filepath.Clean(p.AdminFile) == p.AdminFile &&
		filepath.Dir(p.AdminFile) == releaseCredentialDir && validReleaseBasename(filepath.Base(p.AdminFile)) && validInstalledRehearsalRoster(p.AudioMembers)
}

func validReleaseBasename(s string) bool {
	if len(s) == 0 || len(s) > 64 || s == "stepfun.key" || s == "key-encryption.key" {
		return false
	}
	for i, ch := range s {
		alnum := ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9'
		if !alnum && (i == 0 || ch != '.' && ch != '_' && ch != '-') {
			return false
		}
	}
	return true
}

var errReleaseSnapshot = errors.New("release preflight requires a compatible completed offline SQLite snapshot in a private temporary directory")

// Enumerate columns used by admission, billing/repair, and member/admin/Key
// management on the pinned Python schema. SELECT ... LIMIT 0 prepares the
// statement without exposing any member, credential, or request values.
var releaseLegacyTables = []struct{ name, columns string }{
	{"members", "id,name,budget,enabled,key_hash,deleted,login,password_hash,concurrency_limit,initial_key_deleted"},
	{"member_keys", "id,member_id,key_hash,label,enabled,created_at,key_plain,key_cipher,key_budget,key_used_carry,key_used_carry_period"},
	{"requests", "id,member_id,period,model,reserved,consumed,status,at,prompt_tokens,completion_tokens,latency_ms,credits,key_mask,key_id,ttft_ms,inbound_ms,outbound_ms,cache_creation_tokens,settle_reason,upstream_request_id,probe_pre_remaining,probe_post_remaining,probe_pre_observed_at_ms,probe_post_observed_at_ms,probe_delta,probe_other_credits,probe_status,timing_json,client,reasoning_effort"},
	{"request_cache", "request_id,cached_input_tokens"},
	{"audit", "at,action,member_id"},
	{"frame_observations", "request_id,frame_no,kind,usage_input,usage_output,usage_total,usage_cached,prev_input,prev_output,prev_cached,conflict_code,resp_id,model,observed_at_ms"},
	{"applied_migrations", "name,applied_at"},
}

const releaseRequiredMigrations = `SELECT COUNT(*) FROM main.applied_migrations WHERE name IN (
		'initial_key_resurrection_cleanup_20261205','key_plaintext_20261206',
		'key_encrypted_20261206','key_budget_20261206','key_used_carry_20261207')`

type ReleasePreflightReport struct {
	Serving          bool   `json:"serving"`
	LegacySchema     bool   `json:"legacy_schema_compatible"`
	Inflight         bool   `json:"inflight_exists"`
	UnresolvedSend   bool   `json:"unresolved_send_intent_exists"`
	StepPlanHTTPS    string `json:"fixed_step_plan_https"`
	StepPlanRealtime string `json:"fixed_step_plan_realtime"`
	Unmet []string `json:"unmet_activation_conditions"`
}

func releaseSnapshotPath(path string) bool {
	dir := filepath.Dir(path)
	return path == filepath.Clean(path) && filepath.IsAbs(path) &&
		filepath.Base(path) == "state.snapshot.sqlite" &&
		filepath.Dir(dir) == "/tmp" &&
		strings.HasPrefix(filepath.Base(dir), "kivastep-release-preflight-")
}

// CheckReleaseProfile only inspects a completed offline copy. It never opens
// configured live paths or keys, binds a socket, or calls the provider. Its
// successful report is still explicitly non-serving.
func CheckReleaseProfile(ctx context.Context, cfg DeploymentConfig, snapshot string) (ReleasePreflightReport, error) {
	if os.Geteuid() == 0 || cfg.Mode != "release" || !cfg.valid() || !releaseSnapshotPath(snapshot) {
		return ReleasePreflightReport{}, errReleaseSnapshot
	}
	if err := verifyDeploymentSnapshot(ctx, snapshot); err != nil {
		return ReleasePreflightReport{}, errReleaseSnapshot
	}
	uri := url.URL{Scheme: "file", Path: snapshot, RawQuery: "mode=ro&immutable=1"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return ReleasePreflightReport{}, errReleaseSnapshot
	}
	defer db.Close()
	for _, table := range releaseLegacyTables {
		var typ string
		if err := db.QueryRowContext(ctx, "SELECT type FROM main.sqlite_schema WHERE name=?", table.name).Scan(&typ); err != nil || typ != "table" {
			return ReleasePreflightReport{}, errReleaseSnapshot
		}
		rows, err := db.QueryContext(ctx, "SELECT "+table.columns+" FROM main."+table.name+" LIMIT 0")
		if err != nil {
			return ReleasePreflightReport{}, errReleaseSnapshot
		}
		rows.Close()
	}
	var migrationsPresent int
	if err := db.QueryRowContext(ctx, releaseRequiredMigrations).Scan(&migrationsPresent); err != nil || migrationsPresent != 5 {
		return ReleasePreflightReport{}, errReleaseSnapshot
	}
	report := ReleasePreflightReport{
		LegacySchema: true, StepPlanHTTPS: releaseUpstream, StepPlanRealtime: releaseRealtime,
		Unmet: []string{"live_writer_ownership", "legacy_disposer_fencing"},
	}
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main.requests WHERE status='inflight')").Scan(&report.Inflight); err != nil {
		return ReleasePreflightReport{}, errReleaseSnapshot
	}
	var exists bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='go_dispatch' COLLATE NOCASE)").Scan(&exists); err != nil {
		return ReleasePreflightReport{}, errReleaseSnapshot
	}
	if exists {
		var kind, name, definition string
		if err := db.QueryRowContext(ctx, "SELECT type,name,COALESCE(sql,'') FROM main.sqlite_schema WHERE name='go_dispatch' COLLATE NOCASE").
			Scan(&kind, &name, &definition); err != nil || !validDispatchDefinition(kind, name, definition) {
			return ReleasePreflightReport{}, errReleaseSnapshot
		}
		if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM main.go_dispatch WHERE phase='send_intent')").Scan(&report.UnresolvedSend); err != nil {
			return ReleasePreflightReport{}, errReleaseSnapshot
		}
	}
	return report, nil
}
