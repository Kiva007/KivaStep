#!/bin/bash -p
# Independent replay of the three actual-process tests, never on production.
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
export LC_ALL=C
umask 077

target=0c5c046cb4021eb39c0a94862086a024e6f23a6c
legacy=085e09a14892805db2cdd11abee9fe71d68c1d9a
ledger_sha=5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492
go_archive_sha=ccfe7ae822d2c2f41f4fe7c956199967a4dac22d0ee0d2b2bfdb440aab3b20c5

die() { printf 'independent-retest: %s\n' "$*" >&2; exit 1; }
if [[ $# != 6 || "$1" != --isolated-host ]]; then
    printf 'Usage: %s --isolated-host NONROOT_UID CANDIDATE_CHECKOUT LEGACY_CHECKOUT GO_LINUX_AMD64_TAR MOD_CACHE\n' "$0" >&2
    exit 2
fi
[[ "$EUID" == 0 ]] || die "root is needed only for staging and namespace setup"
[[ "$(uname -s)" == Linux && "$(uname -m)" == x86_64 ]] || die "Linux amd64 required"
uid="$2"
[[ "$uid" =~ ^[1-9][0-9]{0,8}$ ]] || die "fixture UID/GID must be non-root"
for tool in git tar ss ip unshare setpriv sha256sum python3 gcc; do
    command -v "$tool" >/dev/null || die "missing tool: $tool"
done
entry="$(getent passwd "$uid")" || die "select an existing non-root user"
IFS=: read -r _ _ account_uid gid _ _ _ <<< "$entry"
[[ "$account_uid" == "$uid" && "$gid" =~ ^[1-9][0-9]{0,8}$ ]] || die "fixture UID/GID must be non-root"
listeners="$(ss -H -ltn)" || die "cannot inspect local listeners"
if awk '{print $4}' <<< "$listeners" | grep -Eq ':(80|443|8765|8775)$'; then
    die "a conventional gateway/ingress port is already listening; use a clean isolation host"
fi

candidate="$(realpath -e -- "$3")" || die "candidate checkout not found"
checked_legacy="$(realpath -e -- "$4")" || die "legacy checkout not found"
archive="$(realpath -e -- "$5")" || die "Go archive not found"
mod="$(realpath -e -- "$6/cache/download")" || die "prewarmed module download cache missing"
git_at() {
    local dir="$1"; shift
    env -i PATH="$PATH" GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0 \
        git -c "safe.directory=$dir" -C "$dir" "$@"
}
[[ "$(git_at "$candidate" rev-parse HEAD)" == "$target" ]] || die "candidate checkout HEAD is not $target"
[[ "$(git_at "$checked_legacy" rev-parse HEAD)" == "$legacy" ]] || die "legacy checkout HEAD is not $legacy"
[[ -f "$archive" ]] || die "Go archive must be a regular file"
[[ -d "$mod" ]] || die "module download cache must be a directory"
non_file="$(find -P "$mod" ! -type d ! -type f -print -quit)" || die "cannot examine module cache"
[[ -z "$non_file" ]] || die "module cache contains a symlink or special file"

outer="$(mktemp -d /tmp/kivastep-independent.XXXXXXXX)"
trap 'rm -rf -- "$outer"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cp -- "$archive" "$outer/go.tgz"
printf '%s  %s\n' "$go_archive_sha" "$outer/go.tgz" | sha256sum --check --strict
work="$outer/private"
mkdir -p "$work"/{source,legacy,sdk,home,tmp,gopath,build-cache,mod/cache}
git_at "$candidate" archive --format=tar "$target" go-gateway ledger.py |
    tar -x --no-same-owner --no-same-permissions -C "$work/source"
git_at "$checked_legacy" archive --format=tar "$legacy" \
    gateway.py ledger.py stepfun_adapter.py stepfun_worker.py asr_adapter.py audio_chat.py \
    tts_adapter.py media_validation.py messages_usage.py model_catalog_view.py panel_analytics.py \
    realtime_route.py realtime_usage.py realtime_ws.py |
    tar -x --no-same-owner --no-same-permissions -C "$work/legacy"
printf '%s  %s\n' "$ledger_sha" "$work/legacy/ledger.py" "$ledger_sha" "$work/source/ledger.py" |
    sha256sum --check --strict
cp -R -- "$mod" "$work/mod/cache/download"
chmod -R -- u+rwX,go-rwx "$work/mod"
tar -xzf "$outer/go.tgz" --no-same-owner --no-same-permissions -C "$work/sdk"
rm -- "$outer/go.tgz"
chown -hR -- "$uid:$gid" "$work"
# The root-owned outer directory cannot be changed by the selected user.
# Only that user may access its 0700 child.
chmod 0711 "$outer"
host_net="$(readlink /proc/self/ns/net)"
printf 'candidate=%s legacy=%s go_archive_sha256=%s\n' "$target" "$legacy" "$go_archive_sha"

env -i PATH="$PATH" LC_ALL=C \
    unshare --net --pid --fork --kill-child=KILL --mount-proc -- \
    /bin/bash --noprofile --norc -euo pipefail -c '
        work="$1"; host_net="$2"; uid="$3"; gid="$4"
        [[ "$(readlink /proc/self/ns/net)" != "$host_net" ]]
        ip link set lo up
        [[ "$(ip -o link show | wc -l)" == 1 ]]
        ip -o link show dev lo
        [[ -z "$(ip -4 route show default)" && -z "$(ip -6 route show default)" ]]
        exec setpriv --reuid "$uid" --regid "$gid" --clear-groups --no-new-privs \
            --bounding-set=-all --inh-caps=-all --ambient-caps=-all -- \
            /usr/bin/env -i PATH="$work/sdk/go/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
            HOME="$work/home" TMPDIR="$work/tmp" LANG=C.UTF-8 TZ=UTC \
            GOPATH="$work/gopath" GOMODCACHE="$work/mod" GOCACHE="$work/build-cache" \
            GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS="*:off" \
            GOENV=off GOFLAGS=-mod=readonly CGO_ENABLED=1 PYTHONDONTWRITEBYTECODE=1 \
            KIVASTEP_LEGACY_LEDGER_FIXTURE="$work/legacy/ledger.py" \
            /bin/bash --noprofile --norc -euo pipefail -s -- "$work" "$uid" "$gid"
    ' netns "$work" "$host_net" "$uid" "$gid" <<'UNPRIVILEGED'
umask 077
work="$1"
cd "$work"
[[ "$(id -u)" == "$2" && "$(id -g)" == "$3" && "$EUID" != 0 ]]
[[ "$(id -G)" == "$3" ]]
awk '
    /^Cap(Inh|Prm|Eff|Bnd|Amb):/ { if ($2 !~ /^0+$/) exit 1; caps++ }
    /^NoNewPrivs:/ { if ($2 != 1) exit 1; nnp++ }
    END { if (caps != 5 || nnp != 1) exit 1 }
' "/proc/$$/status"
printf 'test_uid=%s test_gid=%s netns=%s loopback_only=true\n' "$2" "$3" "$(readlink /proc/self/ns/net)"
[[ "$(go version)" == "go version go1.26.10 linux/amd64" ]]
python3 -I -B -c 'from cryptography.hazmat.primitives.ciphers.aead import AESGCM'
cd "$work/source/go-gateway/experiments/stateproof"
[[ "$(go env GOMOD)" == "$PWD/go.mod" ]]
go test -race -timeout=4m -count=1 -json \
    -run '^TestSyntheticGateway(Executable|FencesPinnedPython|AudioChatRealtimeDrain)$' . |
    tee "$work/tests.jsonl"
python3 -I -B - "$work/tests.jsonl" <<'CHECK'
import json
import sys

wanted = {
    "TestSyntheticGatewayExecutable",
    "TestSyntheticGatewayFencesPinnedPython",
    "TestSyntheticGatewayAudioChatRealtimeDrain",
}
events = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8")]
for name in sorted(wanted):
    terminals = [event["Action"] for event in events if event.get("Test") == name
                 and event["Action"] in {"pass", "fail", "skip"}]
    if terminals != ["pass"]:
        raise SystemExit(f"{name}: expected one actual PASS; observed {terminals!r}")
    print(f"independent fixture PASS: {name}")
if any(event["Action"] == "fail" for event in events):
    raise SystemExit("independent fixture contains a failed action")
print("3 actual-process tests passed; no Nginx/systemd/production claims")
CHECK
UNPRIVILEGED
