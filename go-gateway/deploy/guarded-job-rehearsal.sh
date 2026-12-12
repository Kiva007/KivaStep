#!/usr/bin/env bash
# Disposable hosted VM only; nothing here manages a deployed gateway or cron.
set -Eeuo pipefail
umask 077
[[ $(id -u) != 0 && ${GITHUB_ACTIONS:-} = true && ${RUNNER_ENVIRONMENT:-} = github-hosted ]]
[[ $(cat /proc/1/comm) = systemd && ! -e /etc/kivastep-prod && ! -e /var/lib/kivastep-prod ]]
[[ $(git -C pinned-go rev-parse HEAD) = "$GO_FIXTURE_SHA" && $(git -C pinned-legacy rev-parse HEAD) = 085e09a14892805db2cdd11abee9fe71d68c1d9a ]]
d=$(mktemp -d /tmp/kivastep-stateproof-timer-XXXXXXXX)
t=kivastep-synthetic-job-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}
w=${t}-go; helper="$PWD/go-gateway/deploy/guarded-job-fixture.py"
go="$RUNNER_TEMP/roundtrip-artifacts/kivastep-go-fixture"
cleanup(){ sudo -n systemctl stop "$t.timer" "$t.service" "$w.service" >/dev/null 2>&1 || :; rm -rf -- "$d"; }
trap cleanup EXIT
p=( -p "User=$(id -un)" -p "Group=$(id -gn)" -p PrivateNetwork=yes -p PrivateTmp=no -p UMask=0077 -p ProtectSystem=strict -p "ReadWritePaths=$d" -p NoNewPrivileges=yes -p RuntimeMaxSec=60s )
f(){ /usr/bin/python3 -I -B "$helper" "$1" "$d" "${@:2}"; }
waitfile(){ for i in {1..200};do [[ ! -f "$1" ]] || return 0;sleep .05;done;return 1; }
f seed "$PWD/pinned-legacy"
initial=$(f witness)
sudo -n systemd-run --quiet --unit="$t" --on-active=1s --timer-property=AccuracySec=50ms "${p[@]}" /usr/bin/python3 -I -B "$helper" legacy "$d"
waitfile "$d/first-entered"
sudo -n systemctl stop "$t.timer"
systemctl is-active --quiet "$t.service"
# Stopping the timer does NOT stop the in-flight service. Real ownership
# acquisition must still fail, and the role must remain unchanged.
if f switch go 2>"$d/expected-busy";then exit 1;fi
grep -q BlockingIOError "$d/expected-busy"
[[ $(cat "$d/authority") = legacy ]]
touch "$d/allow-exit";waitfile "$d/first-finished"
for i in {1..200};do systemctl is-active --quiet "$t.service" || break;sleep .05;done
! systemctl is-active --quiet "$t.service"
f switch go
sudo -n systemd-run --quiet --unit="$w" "${p[@]}" /usr/bin/python3 -I -B "$helper" go "$d" "$go"
for i in {1..150};do sudo -n journalctl -u "$w" --no-pager -o cat | grep -Fq 'READY http://127.0.0.1:19448' && break;sleep .06;done
sudo -n journalctl -u "$w" --no-pager -o cat | grep -Fq 'READY http://127.0.0.1:19448'
# Start fresh transient instances rather than restarting a possibly garbage-
# collected timer unit. Identical old command, sandbox and guarded entry.
oldjob(){ sudo -n systemd-run --quiet --wait --pipe --collect --unit="$t-$1" "${p[@]}" /usr/bin/python3 -I -B "$helper" legacy "$d"; }
oldjob stale;test -f "$d/busy-refusal"
sudo -n systemctl stop "$w.service"
f intent
f switch legacy
oldjob rollback;test -f "$d/ambiguous-refusal"
[[ $(f witness) = "$initial" ]]
echo '{"legacy_service_active_after_timer_stop":true,"cutover_refused_until_job_exited":true,"go_cli_ready":true,"stale_invocation_while_go_owns":"refused","rollback_with_durable_send_intent":"guard_refused","row_remains_unknown":true,"reserved_unchanged":true,"debit_and_audit_unchanged":true,"same_db_inode":true,"real_legacy_disposer_executed":false,"intent_source":"synthetic committed fixture"}'
