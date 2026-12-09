# Step-5 Chat SSE transport canary

Release candidate only. Production worker, demo worker (no credentials), and
synthetic v2 fixture (different handshake) are separate. Live v2 uses a
same-UID, mode-0600 Unix socket at /run/kivastep-go/chat.sock in a mode-0700
directory. Origin is fixed to https://api.stepfun.com/step_plan/v1/chat/completions
with system CAs and hostname verification. No proxy, redirects, configurable
origin, retry, or fallback after selecting Go.

## Preflight and isolation

1. Match the active release manifest, Nginx routing, service identity and
   actual state/credential locations. This is an allowlisted change: do not
   replace unrelated Python files, the auto-dispose job/script, DB or schema.
   The worker needs **no** database or Key file access. Because it shares the
   Python service UID, verify in the worker service's namespace that
   InaccessiblePaths and read-only mounts protect **all** Python state and
   credential files, including SQLite side files, any alternate paths or
   backups, and that core dumps are disabled. Amend the example unit to
   match the live locations before installation.
2. Pin a supported patched Go toolchain from its official source. Record the
   actual tested commit, toolchain, build flags and resulting SHA256.
   Run go test -race ./..., go vet ./..., build, and systemd-analyze verify
   with the staged binary. Use the dedicated production binary in the unit.
3. On the target machine, use a **separate** gateway process with a temporary
   ledger and fixture identity, mock worker and verified local TLS fake origin.
   Run test_go_chat_worker with the default (native Unix) transport, including
   the offline v2 fixture with a different handshake. Confirm actual Unix
   UID/mode enforcement and that Nginx's isolated HTTPS route
   /step_plan/v1/chat/completions maps to the Python /v1/chat/completions
   route without changing production edge configuration. Retest slower headers,
   request-size limits, disconnect, worker death, quota Key rotation, one
   upstream POST, one ledger settlement, and unchanged Messages/nonstreaming.
   None of these calls should reach official generation.
4. Verify owner-run acceptance gates and issue-specific regressions before live
   enable. The operational edge and natural upstream evidence are not covered
   by local fixtures.

## Install with gate OFF

- Keep the runtime marker absent. Create /run/kivastep-go-switch as a
  root:root directory, mode 0755, with no app write permission. It deliberately
  does not persist across reboot.
- Stage verified candidate Python files and the Linux worker at the reviewed
  paths. Start the worker independently with the **existing Python service
  user** and verified sandbox. Inspect process active, private socket owner
  and modes, no TCP listener, and no unexpected output. Worker readiness only
  confirms socket bind, not an official model call.
- Configure only explicitly approved stable member IDs. Keep
  `KIVASTEP_GO_CHAT_CANARY_MEMBER_ID` for a single ID, or unset it and set
  `KIVASTEP_GO_CHAT_CANARY_MEMBER_IDS` to a comma-separated list of IDs.
  Each ID is 16 lowercase hexadecimal digits. The list accepts no spaces,
  empty entries, duplicates or wildcards. Both variables nonempty or malformed
  input disables Go selection entirely and logs a generic warning, not IDs.
  Both unset/empty means off. There is no all-members default, and the protected
  runtime marker is still required. A cohort change requires a drained Python
  restart with the marker absent, not a Go worker restart.
  Initial Python reload/restart must use the existing zero-inflight,
  maintenance-gated workflow; do not race new arrivals. Recheck health,
  Python serving and panel with gate still off. No paid smoke unless approved
  separately. Do not expose the worker as a new public route.

## Enable; pause and drain

- Only after the gated approval and isolation evidence, a root operator can
  create the protected regular file with
  `install -o root -g root -m 0444 /dev/null /run/kivastep-go-switch/enabled`.
  Only listed members' Step-5/Preview Chat **streaming** admissions are selected.
  An in-flight request pins transport once, uses the same resolved Key for
  inference and both probes, and never retries through Python.
- Observe natural authorized canary traffic. Require linkage of the client
  response, upstream request, timing, one settlement and unchanged other
  endpoints. A selected request marks timing_json.chat_transport=go_stepplan_v2
  on completion/settlement. Unexpected IPC failure stays
  go_worker_ipc_failure with existing Python reconciliation authority, not
  "client disconnected" or proof of no dispatch. No ledger updates or paid
  duplicates are justified simply by a transport ambiguity.
- For instant new-request rollback, remove only the marker, as root:
  `rm -f /run/kivastep-go-switch/enabled`. This closes the whole cohort to new selections, not
  already admitted Go work. Leave both processes up while draining.
- As operator signal the **main** process of each resolved unit with
  `systemctl kill --kill-whom=main -s SIGUSR1 <unit>`. Only signal Python
  if the candidate installed and loaded canary configuration (otherwise
  SIGUSR1 is not a supported diagnostic). Inspect fresh
  `go_worker_selected_active=0` (includes pre-dispatch work) and
  `sessions_active=0` journal lines on the two services; repeat after a
  short quiet interval. Do not stop the worker if selected requests are
  still active.
- With marker absent and both drains complete, stop/replace the worker as
  needed. Revert Python code/config only in a zero-inflight maintenance
  window; do not restore a stale SQLite snapshot for a transport-only
  rollback. Existing authorizations, request rows, jobs and settlement
  policy stay unchanged.
