#!/usr/bin/env bash
# Source from synthetic rehearsal entry points before any privileged action.
rehearsal_die() {
  printf 'kivastep rehearsal refused: %s\n' "$*" >&2
  exit 1
}
rehearsal_guard() {
  [[ "$(id -u)" != 0 ]] || rehearsal_die 'run as a non-root fixture account'
  [[ "$(cat /proc/1/comm)" = systemd && -d /run/systemd/system ]] || rehearsal_die 'systemd must be PID 1'
  local path units listings actual marker attrs listeners
  for path in /etc/kivastep-prod /var/lib/kivastep-prod /opt/kivastep-prod /run/kivastep-go-switch /opt/kivastep-go/bin/kivastep-stepplan-worker; do
    [[ ! -e "$path" && ! -L "$path" ]] || rehearsal_die "production marker is present: $path"
  done
  units=$(systemctl list-units --all --no-legend --no-pager) || rehearsal_die 'cannot inspect running units'
  listings=$(systemctl list-unit-files --no-legend --no-pager) || rehearsal_die 'cannot inspect installed units'
  if grep -Ei '(kivastep-prod|kivastep-go-worker|(kivastep|stepfun).*(dispos|unknown)).*[.](service|timer)([[:space:]]|$)' <<< "$units"$'\n'"$listings" >/dev/null; then
    rehearsal_die 'a deployed gateway, worker, or disposer unit is present'
  fi
  REHEARSAL_MODE=hosted
  if [[ -n "${KIVASTEP_DISPOSABLE_HOST:-}${KIVASTEP_CONFIRM_HOSTNAME:-}" ]]; then
    REHEARSAL_MODE=disposable
    [[ "${KIVASTEP_DISPOSABLE_HOST:-}" = 1 ]] || rehearsal_die 'set KIVASTEP_DISPOSABLE_HOST=1 explicitly'
    actual=$(cat /proc/sys/kernel/hostname) || rehearsal_die 'cannot read actual hostname'
    [[ "$actual" =~ ^[A-Za-z0-9][A-Za-z0-9.-]{0,252}$ && "${KIVASTEP_CONFIRM_HOSTNAME:-}" = "$actual" ]] ||
      rehearsal_die 'explicit hostname confirmation does not match this VM'
    marker=/run/kivastep-disposable-rehearsal
    [[ -f "$marker" && ! -L "$marker" ]] || rehearsal_die 'missing root-owned disposable-host marker'
    attrs=$(stat -c '%u:%a:%h' -- "$marker") || rehearsal_die 'cannot stat host marker'
    [[ "$attrs" = 0:444:1 && $(wc -c < "$marker") -eq $(( ${#actual} + 1 )) && "$(cat -- "$marker")" = "$actual" ]] ||
      rehearsal_die 'host marker must be root-owned 0444, one link, with the exact hostname and newline'
    listeners=$(ss -H -ltn) || rehearsal_die 'cannot inspect host TCP listeners'
    if awk '{print $4}' <<< "$listeners" | grep -E ':(80|443|8765|8767|8775)$' >/dev/null; then
      rehearsal_die 'a conventional ingress/gateway port is already listening'
    fi
    [[ -n "${RUNNER_TEMP:-}" && "$RUNNER_TEMP" =~ ^/[A-Za-z0-9._/-]+$ &&
      "$RUNNER_TEMP" != /tmp/* && "$RUNNER_TEMP" != /var/tmp/* && "$(realpath -e -- "$RUNNER_TEMP")" = "$RUNNER_TEMP" &&
      "$(stat -c '%u:%a' -- "$RUNNER_TEMP")" = "$(id -u):700" ]] || rehearsal_die 'RUNNER_TEMP must be a private, canonical, owned 0700 directory outside /tmp and /var/tmp (PrivateTmp)'
    command -v nginx >/dev/null || rehearsal_die 'install the Nginx binary in the isolated VM before running (no service/listener)'
  else
    [[ "${GITHUB_ACTIONS:-}" = true && "${RUNNER_ENVIRONMENT:-}" = github-hosted ]] ||
      rehearsal_die 'GitHub-hosted runner or explicitly confirmed disposable VM required'
  fi
  [[ -n "${GITHUB_WORKSPACE:-}" && "$(realpath -e -- "$GITHUB_WORKSPACE")" = "$GITHUB_WORKSPACE" && -d "$GITHUB_WORKSPACE" ]] ||
    rehearsal_die 'set GITHUB_WORKSPACE to the canonical rehearsal checkout path'
  if [[ "${1:-}" = ssh-disposition ]]; then
    sudo -n true || rehearsal_die 'passwordless sudo required on disposable VM'
    printf 'kivastep SSH rehearsal preflight passed: %s\n' "$REHEARSAL_MODE"
    return 0
  fi
  [[ "${GO_FIXTURE_SHA:-}" = a94ea4683ebdb7542c175c2ee52bf3fff7af1de0 ]] || rehearsal_die 'unexpected Go fixture pin'
  [[ "$(git -C "$GITHUB_WORKSPACE/pinned-legacy" rev-parse HEAD)" = 085e09a14892805db2cdd11abee9fe71d68c1d9a ]] ||
    rehearsal_die 'Python fixture is not at the required pin'
  [[ "$(git -C "$GITHUB_WORKSPACE/pinned-go" rev-parse HEAD)" = "$GO_FIXTURE_SHA" ]] ||
    rehearsal_die 'Go fixture is not at the required pin'
  [[ -x "$RUNNER_TEMP/roundtrip-artifacts/kivastep-go-fixture" ]] || rehearsal_die 'missing built Go fixture'
  sudo -n true || rehearsal_die 'passwordless sudo required for transient systemd units only'
  printf 'kivastep rehearsal preflight passed: %s\n' "$REHEARSAL_MODE"
}
