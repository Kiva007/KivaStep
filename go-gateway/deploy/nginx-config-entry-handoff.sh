#!/usr/bin/env bash
# Non-root disposable operator only; child services stay in a private network.
set -Eeuo pipefail
umask 077
[[ "$#" = 3 && "$3" =~ ^[0-9a-f]{64}$ ]] || { echo "usage: $0 <pinned Python checkout> <prebuilt Go executable> <sha256>" >&2; exit 2; }
root=$(git -C "$(dirname -- "$(realpath -- "$0")")" rev-parse --show-toplevel)
legacy=$(realpath -e -- "$1")
artifact=$(realpath -e -- "$2")
digest=$3
bash "$root/go-gateway/deploy/production-parity/disposer-actual-gateway.sh" --preflight-only --ssh "$legacy"
test "$(sha256sum "$legacy/gateway.py" | cut -d' ' -f1)" = a4626eb4d01b26759e7244ee30a80e47e001c43024222b3e03a03625c349921a
[[ -x "$artifact" && "$(basename -- "$artifact")" = kivastep-gateway ]]
test "$(sha256sum "$artifact" | cut -d' ' -f1)" = "$digest"
nginx=$(realpath -e -- "$(command -v nginx)")
[[ -x "$nginx" ]]
home=$(realpath -e -- "$HOME")
[[ "$home" != /tmp && "$home" != /tmp/* && "$home" != /var/tmp && "$home" != /var/tmp/* ]]
base=$(mktemp -d "$home/kivastep-stateproof-XXXXXXXX")
trap 'rm -rf -- "$base"' EXIT
install -m 0700 -- "$artifact" "$base/kivastep-gateway"
# Bind only within the local-only transient systemd service namespace.
printf '127.0.0.1 localhost api.stepfun.com\n::1 localhost ip6-localhost\n' > "$base/fixture-hosts"
test "$(sha256sum "$base/kivastep-gateway" | cut -d' ' -f1)" = "$digest"
sudo -n systemd-run --quiet --pipe --wait --collect \
  --unit="kivastep-config-entry-stage-${base##*-}" \
  -p "User=$(id -un)" -p "Group=$(id -gn)" -p UMask=0077 -p NoNewPrivileges=yes \
  -p ProtectSystem=strict -p "ReadWritePaths=$base" -p PrivateNetwork=yes \
  -p "BindReadOnlyPaths=$base/fixture-hosts:/etc/hosts" \
  -p AmbientCapabilities=CAP_NET_BIND_SERVICE -p CapabilityBoundingSet=CAP_NET_BIND_SERVICE \
  -p PrivateTmp=yes -p RuntimeMaxSec=120s /usr/bin/python3 -IB \
  "$root/go-gateway/deploy/legacy-daemon-stage.py" "$base" "$nginx" "$legacy" \
  "$(readlink /proc/self/ns/net)" "$base/kivastep-gateway" "$digest"
