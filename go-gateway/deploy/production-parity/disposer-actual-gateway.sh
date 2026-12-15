#!/usr/bin/env bash
# Requires a disposable host. The test callback itself never runs as root.
set -Eeuo pipefail
umask 077
[[ "$(id -u)" != 0 && "$(cat /proc/1/comm)" = systemd ]] || { echo "requires a non-root operator and systemd"; exit 1; }
for x in /etc/kivastep-prod /var/lib/kivastep-prod /opt/kivastep-prod /run/kivastep-go-switch /opt/kivastep-go/bin/kivastep-stepplan-worker; do
  [[ ! -e "$x" && ! -L "$x" ]] || { echo "refused: production marker $x"; exit 1; }
done
units=$(systemctl list-units --all --no-legend --no-pager)
unitfiles=$(systemctl list-unit-files --no-legend --no-pager)
if grep -Ei '(kivastep-prod|kivastep-go-worker|(kivastep|stepfun).*(dispos|unknown)).*[.](service|timer)([[:space:]]|$)' <<< "$units"$'\n'"$unitfiles" >/dev/null; then
  echo "refused: deployed gateway or disposition unit found"
  exit 1
fi
if [[ "${GITHUB_ACTIONS:-}" != true || "${RUNNER_ENVIRONMENT:-}" != github-hosted ]]; then
  actual=$(cat /proc/sys/kernel/hostname)
  marker=/run/kivastep-disposable-rehearsal
  [[ "${KIVASTEP_DISPOSABLE_HOST:-}" = 1 && "${KIVASTEP_CONFIRM_HOSTNAME:-}" = "$actual" &&
     -f "$marker" && ! -L "$marker" && "$(stat -c '%u:%a:%h' "$marker")" = 0:444:1 &&
     "$(cat -- "$marker")" = "$actual" && "$(wc -c < "$marker")" -eq $(( ${#actual} + 1 )) ]] || {
     echo "refused: disposable host marker/hostname confirmation required"; exit 1; }
  listeners=$(ss -H -ltn)
  if awk '{print $4}' <<< "$listeners" | grep -E ':(80|443|8765|8767|8775)$' >/dev/null; then
    echo "refused: a conventional gateway port is listening"
    exit 1
  fi
fi
preflight=0
if [[ "${1:-}" = --preflight-only ]]; then
  preflight=1
  shift
fi
transport=direct
if [[ "${1:-}" = --ssh ]]; then
  transport=ssh
  shift
  [[ -x /usr/sbin/sshd && -d /run/sshd ]] || { echo "requires disposable OpenSSH server and /run/sshd"; exit 1; }
fi
[[ "$#" = 1 ]] || { echo "usage: $0 [--ssh] <pinned legacy checkout>"; exit 1; }
legacy=$(realpath -e -- "$1")
root=$(git -C "$(dirname -- "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)
[[ -z "$(git -C "$root" status --porcelain)" && -z "$(git -C "$legacy" status --porcelain)" ]]
[[ "$(git -C "$legacy" rev-parse HEAD)" = 085e09a14892805db2cdd11abee9fe71d68c1d9a && "$(go env GOVERSION)" = go1.26.10 ]]
(( preflight == 0 )) || exit 0
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
if [[ -n "${KIVASTEP_INTEGRATED_BINARY:-}" ]]; then
  binary=$(realpath -e -- "$KIVASTEP_INTEGRATED_BINARY")
  [[ -f "$binary" && -x "$binary" && "$(basename -- "$binary")" = kivastep-gateway ]]
else
  binary="$scratch/actual-gateway"
  (cd "$root/go-gateway/experiments/stateproof" &&
  GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOWORK=off GOENV=off GOFLAGS=-mod=readonly \
    go build -trimpath -o "$binary" ./cmd/kivastep-go-fixture)
fi
printf 'candidate=%s\n' "$(git -C "$root" rev-parse HEAD)"
sha256sum "$binary"
sudo -n /usr/bin/unshare --net -- /bin/bash -euo pipefail -c '
  test "$(readlink /proc/self/ns/net)" != "$1"
  /usr/sbin/ip link set lo up
  test "$(/usr/sbin/ip -o link show | wc -l)" -eq 1
  test -z "$(/usr/sbin/ip route show default)"
  test -z "$(/usr/sbin/ip -6 route show default)"
  if [[ "$7" = ssh ]]; then
    exec /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/bin LANG=C.UTF-8 TZ=UTC \
      /usr/bin/python3 -IB "$(dirname -- "$4")/disposer_gateway_ssh_broker.py" "$2" "$3" "$5" "$6"
  fi
  exec /usr/bin/setpriv --reuid "$2" --regid "$3" --clear-groups --no-new-privs \
    --bounding-set=-all --inh-caps=-all --ambient-caps=-all \
    /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/bin LANG=C.UTF-8 TZ=UTC \
    /usr/bin/python3 -IB "$4" test "$5" "$6"
' isolate "$(readlink /proc/self/ns/net)" "$(id -u)" "$(id -g)" \
  "$root/go-gateway/deploy/production-parity/disposer_actual_gateway.py" "$binary" "$legacy" "$transport"
