#!/usr/bin/env bash
# Isolated hosted-runner capability proof; never invoke on the gateway VM.
set -Eeuo pipefail
umask 077
[[ "$(id -u)" != 0 && "${GITHUB_ACTIONS:-}" = true && "${RUNNER_ENVIRONMENT:-}" = github-hosted ]]
[[ "$(cat /proc/1/comm)" = systemd && "$(uname -m)" = x86_64 ]]
[[ ! -e /etc/kivastep-prod && ! -e /var/lib/kivastep-prod ]]
systemctl show -p Version --value | grep -E '^[0-9]'
base=$(mktemp -d "$RUNNER_TEMP/kivastep-hostcheck.XXXXXXXX")
trap 'rm -rf -- "$base"' EXIT
nginx=$(command -v nginx || :)
if [[ -z "$nginx" ]]; then
  # Extract the archive without configuring or starting a host service.
  (cd "$base" && apt-get download nginx && dpkg-deb -x ./nginx_*.deb pkg)
  nginx="$base/pkg/usr/sbin/nginx"
fi
test -x "$nginx"
"$nginx" -v
fixture="$GITHUB_WORKSPACE/go-gateway/deploy/host-rehearsal-fixture.py"
before=$(readlink /proc/self/ns/net)
for stage in start resume; do
  unit="kivastep-hostcheck-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-$stage"
  sudo -n systemd-run --quiet --pipe --wait --collect --unit="$unit" \
    -p "User=$(id -un)" -p "Group=$(id -gn)" -p UMask=0077 \
    -p NoNewPrivileges=yes -p ProtectSystem=strict -p "ReadWritePaths=$base" \
    -p PrivateNetwork=yes -p PrivateTmp=yes -p RuntimeMaxSec=60s \
    /usr/bin/python3 -I -B "$fixture" "$stage" "$base" "$nginx" "$before"
done
echo 'PASS isolated hosted-runner preflight only; full Go daemon, timers, drain, and target host are NOT tested.'
