#!/usr/bin/env bash
# Disposable VM only. Builds the deployment binary once; tests use that artifact.
set -Eeuo pipefail
umask 077
[[ "$#" = 2 && "$1" =~ ^[0-9a-f]{40}$ ]] || {
  echo "usage: $0 <exact candidate SHA> <pinned Python checkout>" >&2; exit 2; }
root=$(git -C "$(dirname -- "$(realpath -- "$0")")" rev-parse --show-toplevel)
test "$(git -C "$root" rev-parse HEAD)" = "$1"
legacy=$(realpath -e -- "$2")
preflight="$root/go-gateway/deploy/production-parity/disposer-actual-gateway.sh"
# Before compiling or opening listeners, enforce the existing SSH host/oracle checks.
bash "$preflight" --preflight-only --ssh "$legacy"
test "$(sha256sum "$legacy/ledger.py" | cut -d' ' -f1)" = 5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS=-mod=readonly
export KIVASTEP_INTEGRATED_BINARY="$scratch/kivastep-gateway"
go_bin=$(realpath -e "$(command -v go)")
export GOMODCACHE="$(go env GOMODCACHE)" GOCACHE="$(go env GOCACHE)" GOPATH="$(go env GOPATH)"
module="$root/go-gateway/experiments/stateproof"
(cd "$module" && "$go_bin" build -trimpath -o "$KIVASTEP_INTEGRATED_BINARY" ./cmd/kivastep-gateway)
digest=$(sha256sum "$KIVASTEP_INTEGRATED_BINARY" | cut -d' ' -f1)
printf 'candidate=%s\nlegacy=%s\ncompiled_gateway_sha256=%s\n' "$1" "$(git -C "$legacy" rev-parse HEAD)" "$digest"
bash "$preflight" --ssh "$legacy" | tee "$scratch/disposition.out"
run_isolated_tests() {
  local workdir=$1 regex=$2
sudo -n /usr/bin/unshare --net -- /bin/bash -euo pipefail -c '
  test "$(readlink /proc/self/ns/net)" != "$1"
  shift
  /usr/sbin/ip link set lo up
  test "$(/usr/sbin/ip -o link show | wc -l)" -eq 1
  test -z "$(/usr/sbin/ip route show default)"
  test -z "$(/usr/sbin/ip -6 route show default)"
  cd "$1"
  uid=$2 gid=$3 tool=$4 home=$5 path=$6 modules=$7 cache=$8 artifact=$9
  shift 9
  exec /usr/bin/setpriv --reuid "$uid" --regid "$gid" --clear-groups --no-new-privs \
    --bounding-set=-all --inh-caps=-all --ambient-caps=-all /usr/bin/env -i \
    PATH="$(dirname -- "$tool"):/usr/sbin:/usr/bin:/bin" HOME="$home" LANG=C.UTF-8 TZ=UTC \
    GOPATH="$path" GOMODCACHE="$modules" GOCACHE="$cache" GOWORK=off GOENV=off GOFLAGS=-mod=readonly \
    GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local KIVASTEP_INTEGRATED_BINARY="$artifact" \
    KIVASTEP_LEGACY_LEDGER_FIXTURE="$1" "$tool" test -race -count=1 -timeout=4m -json -run "$2" ./...
' isolated "$(readlink /proc/self/ns/net)" "$workdir" "$(id -u)" "$(id -g)" "$go_bin" "$HOME" "$GOPATH" "$GOMODCACHE" "$GOCACHE" "$KIVASTEP_INTEGRATED_BINARY" "$legacy/ledger.py" "$regex"
}
run_isolated_tests "$root/go-gateway" '^TestFixedStepPlan(TTSTransport|RealtimeUpgrade)$' | tee "$scratch/transport.out"
run_isolated_tests "$module" '^Test(DeploymentIsolatedExecutable|SyntheticAudioSQLite.*)$' | tee "$scratch/routes.out"
bash "$root/go-gateway/deploy/nginx-config-entry-handoff.sh" "$legacy" "$KIVASTEP_INTEGRATED_BINARY" "$digest" | tee "$scratch/nginx.out"
test "$(sha256sum "$KIVASTEP_INTEGRATED_BINARY" | cut -d' ' -f1)" = "$digest"
python3 -I -B - "$scratch/routes.out" "$scratch/disposition.out" "$scratch/nginx.out" "$scratch/transport.out" "$digest" <<'PY'
import json, sys
routes, disposition, nginx, transport, digest = sys.argv[1:]
with open(transport, encoding="utf-8") as f:
    wire = {e.get("Test") for e in map(json.loads, f) if e.get("Action") == "pass"}
for name in ("TestFixedStepPlanTTSTransport/trickle", "TestFixedStepPlanTTSTransport/idle",
             "TestFixedStepPlanTTSTransport/redirect", "TestFixedStepPlanTTSTransport/untrusted",
             "TestFixedStepPlanRealtimeUpgrade/upgrade", "TestFixedStepPlanRealtimeUpgrade/redirect",
             "TestFixedStepPlanRealtimeUpgrade/invalid-proof", "TestFixedStepPlanRealtimeUpgrade/untrusted"):
    assert name in wire, (name, wire)
with open(routes, encoding="utf-8") as f:
    events = [json.loads(line) for line in f]
root = "TestDeploymentIsolatedExecutable"
names = [root, root+"/core_HTTP_and_billing", root+"/provisioned_credentials_and_billing", root+"/go_manual_disposition", root+"/dispatch_activation_rejects_inflight_or_incompatible", root+"/audio_chat_and_realtime", root+"/pinned_Python_same_inode_writer_fencing", "TestSyntheticAudioSQLiteChargesBeforeSuccess", "TestSyntheticAudioSQLiteRejectsAndKeepsUntrustedUnknown", "TestSyntheticAudioSQLiteArmFailureDoesNotSend"]
passed = {e.get("Test") for e in events if e.get("Action") == "pass"}
assert all(n in passed for n in names), (names, sorted(str(n) for n in passed))
assert any(f"isolated deployment executable SHA-256={digest}" in e.get("Output","") for e in events)
with open(disposition, encoding="utf-8") as lines:
    reports = [json.loads(line) for line in lines if line.startswith('{"actual_go_gateway_healthz"')]
assert len(reports) == 1, reports
d = reports[0]
assert d.get("gateway_sha256") == digest and d.get("actual_go_gateway_healthz") == 200
for field in ("deployment_config_entry", "real_ssh_in_this_test", "same_database_inode",
              "original_ssh_client_killed_before_writer_exit", "go_blocked_before_ready",
              "legacy_blocked_no_mutation_while_go_active", "ambiguous_dispatched_hold_unchanged"):
    assert d.get(field) is True, field
assert d.get("legacy_redacted_settled_once") == 127
with open(nginx, encoding="utf-8") as f:
    hops = [json.loads(line) for line in f if line.startswith('{"sequence"')]
assert len(hops) == 1, hops
hop = hops[0]
assert hop.get("sequence") == ["python","go-config-entry","python"]
assert hop.get("gateway_sha256") == digest and hop.get("db_inode_unchanged") is True
assert hop.get("additive_dispatch_migration_under_both_locks") is True
assert hop.get("audio_dispatch_intent_and_finalized") is True
assert hop.get("model_post_counts") == [1,1,1] and hop.get("settled_credits") == [394,394,394]
assert hop.get("ws_charge") == 1507 and hop.get("new_upgrade_during_drain") == 503
assert hop.get("extra_http_credits") == dict(messages=186, asr=1000, tts=580, audio_chat=2083)
assert hop.get("row_ids_distinct") == 8 and hop.get("go_quota_gets") == 6
assert hop.get("edge_pid_unchanged") is True and hop.get("bidirectional_conflicting_start") == "refused before work"
large_asr = hop["large_unauthorized_asr"]
assert set(large_asr) == {"python", "go"}
assert large_asr["python"]["bytes"] == large_asr["go"]["bytes"] and large_asr["go"]["bytes"] > 250000
assert all(v["http_status"] >= 400 and v["upstream_delta"] == v["ledger_delta"] == 0 for v in large_asr.values())
print(json.dumps({"large_unauthorized_asr":large_asr,"nginx_http_and_realtime_same_sqlite_roundtrip":"pass","additive_dispatch_migration_under_both_locks":"pass","fixed_upstream_audio_transport_tls":"pass","durable_asr_tts_dispatch":"pass","scope":"isolated only, no production/cutover", "gateway_sha256":digest,
    "core_routes_and_billing":"pass", "provisioned_credentials_and_billing":"pass", "go_manual_disposition":"pass", "audio_chat_and_realtime":"pass",
    "pinned_python_writer_fencing":"pass", "restricted_ssh_disposition":"pass"},sort_keys=True))
PY
 | tee "$scratch/transport.out"
run_isolated_tests "$module" '^Test(DeploymentIsolatedExecutable|SyntheticAudioSQLite.*)
bash "$root/go-gateway/deploy/nginx-config-entry-handoff.sh" "$legacy" "$KIVASTEP_INTEGRATED_BINARY" "$digest" | tee "$scratch/nginx.out"
test "$(sha256sum "$KIVASTEP_INTEGRATED_BINARY" | cut -d' ' -f1)" = "$digest"
python3 -I -B - "$scratch/routes.out" "$scratch/disposition.out" "$scratch/nginx.out" "$digest" <<'PY'
import json, sys
routes, disposition, nginx, digest = sys.argv[1:]
with open(routes, encoding="utf-8") as f:
    events = [json.loads(line) for line in f]
root = "TestDeploymentIsolatedExecutable"
names = [root, root+"/core_HTTP_and_billing", root+"/provisioned_credentials_and_billing", root+"/go_manual_disposition", root+"/dispatch_activation_rejects_inflight_or_incompatible", root+"/audio_chat_and_realtime", root+"/pinned_Python_same_inode_writer_fencing"]
passed = {e.get("Test") for e in events if e.get("Action") == "pass"}
assert all(n in passed for n in names), (names, sorted(str(n) for n in passed))
assert any(f"isolated deployment executable SHA-256={digest}" in e.get("Output","") for e in events)
with open(disposition, encoding="utf-8") as lines:
    reports = [json.loads(line) for line in lines if line.startswith('{"actual_go_gateway_healthz"')]
assert len(reports) == 1, reports
d = reports[0]
assert d.get("gateway_sha256") == digest and d.get("actual_go_gateway_healthz") == 200
for field in ("deployment_config_entry", "real_ssh_in_this_test", "same_database_inode",
              "original_ssh_client_killed_before_writer_exit", "go_blocked_before_ready",
              "legacy_blocked_no_mutation_while_go_active", "ambiguous_dispatched_hold_unchanged"):
    assert d.get(field) is True, field
assert d.get("legacy_redacted_settled_once") == 127
with open(nginx, encoding="utf-8") as f:
    hops = [json.loads(line) for line in f if line.startswith('{"sequence"')]
assert len(hops) == 1, hops
hop = hops[0]
assert hop.get("sequence") == ["python","go-config-entry","python"]
assert hop.get("gateway_sha256") == digest and hop.get("db_inode_unchanged") is True
assert hop.get("additive_dispatch_migration_under_both_locks") is True
assert hop.get("model_post_counts") == [1,1,1] and hop.get("settled_credits") == [394,394,394]
assert hop.get("ws_charge") == 1507 and hop.get("new_upgrade_during_drain") == 503
assert hop.get("extra_http_credits") == dict(messages=186, asr=1000, tts=580, audio_chat=2083)
assert hop.get("row_ids_distinct") == 8 and hop.get("go_quota_gets") == 6
assert hop.get("edge_pid_unchanged") is True and hop.get("bidirectional_conflicting_start") == "refused before work"
large_asr = hop["large_unauthorized_asr"]
assert set(large_asr) == {"python", "go"}
assert large_asr["python"]["bytes"] == large_asr["go"]["bytes"] and large_asr["go"]["bytes"] > 250000
assert all(v["http_status"] >= 400 and v["upstream_delta"] == v["ledger_delta"] == 0 for v in large_asr.values())
print(json.dumps({"large_unauthorized_asr":large_asr,"nginx_http_and_realtime_same_sqlite_roundtrip":"pass","additive_dispatch_migration_under_both_locks":"pass","scope":"isolated only, no production/cutover", "gateway_sha256":digest,
    "core_routes_and_billing":"pass", "provisioned_credentials_and_billing":"pass", "go_manual_disposition":"pass", "audio_chat_and_realtime":"pass",
    "pinned_python_writer_fencing":"pass", "restricted_ssh_disposition":"pass"},sort_keys=True))
PY
 | tee "$scratch/routes.out"
bash "$root/go-gateway/deploy/nginx-config-entry-handoff.sh" "$legacy" "$KIVASTEP_INTEGRATED_BINARY" "$digest" | tee "$scratch/nginx.out"
test "$(sha256sum "$KIVASTEP_INTEGRATED_BINARY" | cut -d' ' -f1)" = "$digest"
python3 -I -B - "$scratch/routes.out" "$scratch/disposition.out" "$scratch/nginx.out" "$digest" <<'PY'
import json, sys
routes, disposition, nginx, digest = sys.argv[1:]
with open(routes, encoding="utf-8") as f:
    events = [json.loads(line) for line in f]
root = "TestDeploymentIsolatedExecutable"
names = [root, root+"/core_HTTP_and_billing", root+"/provisioned_credentials_and_billing", root+"/go_manual_disposition", root+"/dispatch_activation_rejects_inflight_or_incompatible", root+"/audio_chat_and_realtime", root+"/pinned_Python_same_inode_writer_fencing"]
passed = {e.get("Test") for e in events if e.get("Action") == "pass"}
assert all(n in passed for n in names), (names, sorted(str(n) for n in passed))
assert any(f"isolated deployment executable SHA-256={digest}" in e.get("Output","") for e in events)
with open(disposition, encoding="utf-8") as lines:
    reports = [json.loads(line) for line in lines if line.startswith('{"actual_go_gateway_healthz"')]
assert len(reports) == 1, reports
d = reports[0]
assert d.get("gateway_sha256") == digest and d.get("actual_go_gateway_healthz") == 200
for field in ("deployment_config_entry", "real_ssh_in_this_test", "same_database_inode",
              "original_ssh_client_killed_before_writer_exit", "go_blocked_before_ready",
              "legacy_blocked_no_mutation_while_go_active", "ambiguous_dispatched_hold_unchanged"):
    assert d.get(field) is True, field
assert d.get("legacy_redacted_settled_once") == 127
with open(nginx, encoding="utf-8") as f:
    hops = [json.loads(line) for line in f if line.startswith('{"sequence"')]
assert len(hops) == 1, hops
hop = hops[0]
assert hop.get("sequence") == ["python","go-config-entry","python"]
assert hop.get("gateway_sha256") == digest and hop.get("db_inode_unchanged") is True
assert hop.get("additive_dispatch_migration_under_both_locks") is True
assert hop.get("model_post_counts") == [1,1,1] and hop.get("settled_credits") == [394,394,394]
assert hop.get("ws_charge") == 1507 and hop.get("new_upgrade_during_drain") == 503
assert hop.get("extra_http_credits") == dict(messages=186, asr=1000, tts=580, audio_chat=2083)
assert hop.get("row_ids_distinct") == 8 and hop.get("go_quota_gets") == 6
assert hop.get("edge_pid_unchanged") is True and hop.get("bidirectional_conflicting_start") == "refused before work"
large_asr = hop["large_unauthorized_asr"]
assert set(large_asr) == {"python", "go"}
assert large_asr["python"]["bytes"] == large_asr["go"]["bytes"] and large_asr["go"]["bytes"] > 250000
assert all(v["http_status"] >= 400 and v["upstream_delta"] == v["ledger_delta"] == 0 for v in large_asr.values())
print(json.dumps({"large_unauthorized_asr":large_asr,"nginx_http_and_realtime_same_sqlite_roundtrip":"pass","additive_dispatch_migration_under_both_locks":"pass","scope":"isolated only, no production/cutover", "gateway_sha256":digest,
    "core_routes_and_billing":"pass", "provisioned_credentials_and_billing":"pass", "go_manual_disposition":"pass", "audio_chat_and_realtime":"pass",
    "pinned_python_writer_fencing":"pass", "restricted_ssh_disposition":"pass"},sort_keys=True))
PY
