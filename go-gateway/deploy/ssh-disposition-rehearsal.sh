#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
source "$(dirname -- "${BASH_SOURCE[0]}")/rehearsal-host-guard.sh"
rehearsal_guard ssh-disposition
cd "$GITHUB_WORKSPACE"
[[ "$(go env GOVERSION)" = go1.26.10 ]]
[[ -x /usr/sbin/sshd && -d /run/sshd ]]
out=$(mktemp -d "$RUNNER_TEMP/ssh-disposition-XXXXXXXX")
trap 'rm -rf -- "$out"' EXIT
GO111MODULE=off GOPROXY=off GOTOOLCHAIN=local GOWORK=off go build -trimpath -o "$out/lease" go-gateway/deploy/ssh-disposition-lease.go
sha256sum "$out/lease"
timeout 90s sudo -n /usr/bin/python3 -I -B "$PWD/go-gateway/deploy/ssh-disposition-fixture.py" "$out/lease"
