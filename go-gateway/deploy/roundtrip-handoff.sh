#!/usr/bin/env bash
# Isolated stage 1 only. No production configuration, credentials, or database.
set -Eeuo pipefail
umask 077
[[ "$(id -u)" != 0 && "${GITHUB_ACTIONS:-}" = true && "${RUNNER_ENVIRONMENT:-}" = github-hosted ]]
[[ "$(cat /proc/1/comm)" = systemd && ! -e /etc/kivastep-prod && ! -e /var/lib/kivastep-prod ]]
[[ "$(git -C "$GITHUB_WORKSPACE/pinned-legacy" rev-parse HEAD)" = 085e09a14892805db2cdd11abee9fe71d68c1d9a ]]
base=$(mktemp -d "$RUNNER_TEMP/kivastep-stateproof-XXXXXXXX")
trap 'rm -rf -- "$base"' EXIT
nginx=$(command -v nginx || :)
if [[ -z "$nginx" ]]; then
  (cd "$base" && apt-get download nginx && dpkg-deb -x ./nginx_*.deb pkg)
  nginx="$base/pkg/usr/sbin/nginx"
fi
test -x "$nginx"
[[ -x "$RUNNER_TEMP/roundtrip-artifacts/kivastep-go-fixture" ]]
[[ "$(git -C "$GITHUB_WORKSPACE/pinned-go" rev-parse HEAD)" = "$GO_FIXTURE_SHA" ]]
# Fresh host, no pre-existing legacy job is being toggled or inherited here.
units=$(systemctl list-units --all --no-legend)
if grep -Ei '(kivastep|stepfun).*(dispos|unknown).*[.](service|timer)' <<< "$units" >/dev/null; then exit 1; fi
sudo -n systemd-run --quiet --pipe --wait --collect \
  --unit="kivastep-python-stage-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" \
  -p "User=$(id -un)" -p "Group=$(id -gn)" -p UMask=0077 -p NoNewPrivileges=yes \
  -p ProtectSystem=strict -p "ReadWritePaths=$base" -p PrivateNetwork=yes \
  -p PrivateTmp=yes -p RuntimeMaxSec=120s /usr/bin/python3 -I -B \
  "$GITHUB_WORKSPACE/go-gateway/deploy/legacy-daemon-stage.py" \
  "$base" "$nginx" "$GITHUB_WORKSPACE/pinned-legacy" "$(readlink /proc/self/ns/net)" "$RUNNER_TEMP/roundtrip-artifacts/kivastep-go-fixture"
