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
  runtime marker is still required. Static cohort changes require a drained
  Python restart with the marker absent, not a Go worker restart. For routine
  changes use the opt-in hot roster mode below.
  Initial Python reload/restart must use the existing zero-inflight,
  maintenance-gated workflow; do not race new arrivals. Recheck health,
  Python serving and panel with gate still off. No paid smoke unless approved
  separately. Do not expose the worker as a new public route.

## Hot roster (no restart after opt-in)

- To install and enter this mode, use the same authorized, drained deployment
  with the runtime marker absent. Set `KIVASTEP_GO_CHAT_CANARY_HOT_ROSTER=1`.
  Unset both static selectors (`...MEMBER_ID`, `...MEMBER_IDS`), or leave
  them strictly empty. A nonempty static selector (even whitespace) alongside
  hot mode, or any other nonempty hot-mode value, disables Go selection.
  After the restart, check only these three values on the running Python
  MainPID, without dumping process environment or member IDs. Check that this
  startup has no invalid-canary warning. Do not signal Python with SIGUSR1
  unless canary configuration successfully loaded.
- The roster is `/run/kivastep-go-switch/cohort.ids`: ASCII comma-separated
  lowercase 16-hex member IDs, optionally followed by a single LF, at most
  256 IDs. No whitespace, CRLF, empty fields, duplicates or wildcards. Make it
  a root-owned, single-link regular file with no write bits, mode 0444 recommended; keep the
  root-owned directory mode 0755. Never use a symlink, mount redirection or
  an editor that rewrites the live file in place. The gateway opens the file
  for each eligible request; a missing, malformed or untrusted roster is
  Python-only, never the previous good roster or a static fallback. A reboot
  clears the runtime roster and marker unless the operator provisions them
  again. There is no implicit all-member roster.
- On the approved operator path, write a private temporary file in that same
  directory, validate the entire proposed roster against this contract, set
  owner/mode before publication, and atomically rename over `cohort.ids`
  (same filesystem). Do not pass member IDs in a logged command line. Audit
  each publication separately in the privileged change record: operator,
  timestamp, approval reference, target, member count and publication result.
  Keep IDs only in the authorized private approval/roster, not in the journal.
  This audit is required even with no requests. Gateway journal transitions
  describe the snapshot actually observed by eligible admissions and omit
  member IDs and request content; intermediate revisions without an admission
  may not be observed there.
- The marker is independent. While it is open, a published roster affects
  only new admissions, without restarting or signaling either process.
  Already selected requests stay pinned through completion. To revoke all new
  Go admissions, remove the marker immediately. To change a list, publish
  another complete approved roster; to take the roster offline, atomically
  remove the roster file or close the marker. Do not restart the worker or
  edit request/ledger rows in either operation.
- Target-host verification must use temporary fixture paths and identities,
  mock TLS, and a stable gateway PID. With the marker open, publish A,B then
  B,C; prove A goes Python, C joins Go, B stays Go, and an outsider never
  joins. Hold a selected A request during publication; it must finish on Go
  once. Replace with malformed, duplicate and missing rosters, confirm all
  new calls go Python, then restore a clean roster without restart. Assert
  generic audit transitions without IDs and no duplicate dispatch/settlement.
  Retain the existing 75-second first-event Nginx and marker/drain checks.
  No paid request is part of this acceptance.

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
