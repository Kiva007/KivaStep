# Go transport: Linux host-isolation evidence

**No production deployment.** Use a separate Linux host/VM, non-root test user,
and clean disposable Git checkout. No production credentials, SQLite, service
or socket. Do not run on the active gateway VM. Generation requests go to
ephemeral loopback TLS servers with newly generated fixture CAs and synthetic
Keys. Do not set fixture environment variables yourself. Native AF_UNIX /
SO_PEERCRED is required; a platform that denies it fails, not passes via TCP.
Prepare trusted Go (tested pin: official Go 1.25.5), Go race C compiler,
Python 3.11+ with cryptography, Git, and OpenSSL beforehand. The optional
exact-binary drain additionally requires Linux user/net namespaces, bubblewrap,
and /usr/bin/python3. There are no Go dependency downloads or installs.

Keep the three acceptance*.py scripts together in a separate harness checkout
or read-only export. The harness identifies itself by three script hashes;
--expect-sha pins the **candidate** revision, not the harness commit.
Checkout must be clean; evidence goes into a fresh private output directory.
Presence checks for canonical socket/marker paths or conventional live TCP
ports are refusal guards, not a substitute for a verified separate VM.

## One command

Priority: first Chat SSE candidate fc2cf29 (no v3+ fixture variables):

    python3 /path/to/harness/acceptance-host.py \
      --checkout /path/to/clean-fc2cf29-worktree \
      --expect-sha fc2cf293021627f8703f9a41fd50a70174b1ef9b \
      --profile canary --evidence "$HOME/ks-fc2cf29-evidence" --worker-drain

Full later candidate: same command with --profile all, tested revision's full
SHA (published all-protocol candidate f2c3e6f240c7b65b8415c149c6d3b7071d07c19a),
and a new evidence directory. This
runs v1/v2 plus fixture-only v3 nonstream Chat, v4/v5 Messages, v6 TTS, v7 ASR,
v8 audio chat, v9 Realtime. Never use the real worker binary for generation
fixtures. The phase docs list known differences (e.g. malformed HTTP framing
and truncated declared bodies). Tests don't erase them or authorize v3–v9.
Do not run all on fc2cf29.

If bubblewrap is not supported, run without --worker-drain for the native
suites; the exact-binary gate remains **pending**. For an equivalent proof
use an independently approved disposable mount + network namespace; do not
override the path, edit the binary, install a live unit or start it on
production. The optional check sends only a credential-free Hello to the
exact hashed build in the disposable namespace; no Start, no inference.

Return report.json and logs. Go JSON and Python logs report native tests and
zero skipped selected tests. Binary is saved as evidence, not installed.
Python exercises actual app entry points, verified TLS origin, selected
transport, usage/settlement fixtures, and unchanged budget, adapter, Messages
and panel regressions. v2 includes marker, actual 0700 directory/0600 socket
and peer, quota/Key rotation, no extra dispatch/fallback, large UTF-8 body,
and worker failure. SIGUSR1 gate checks marker removal drains already-selected
work, including pre-dispatch: Python active 1 then two active-zero reports.
Exact worker drain separately proves the private socket and held incomplete
credential-free session active 1 then two zero reports and graceful SIGTERM.
Same-UID positive + mode-negative proof is not a cross-UID or systemd test.

## Separate service and ingress gates (manual, not run above)

On a provisioned **isolation host/unit only**, record tested commit and binary
SHA from the runner; report these findings separately (pass/fail/pending):

1. Copy the example worker unit to a disposable review directory. Substitute
   the tested binary and proposed user/group/InaccessiblePaths in that copy,
   then run systemd-analyze verify /review/...service. Syntax alone does not
   prove confinement. On disposable mirror unit/paths, create *dummy* DB,
   WAL/SHM, backup, Key and alternate-state sentinels; verify from the worker
   namespace that they are inaccessible, no process tracing/core dumps,
   expected user/umask, no TCP listener, private 0700 runtime dir / 0600
   socket, and no credentials logged. Do not read/copy live files. On fixture
   mirror, create root-owned 0755 switch directory and 0444 marker; confirm
   app UID cannot write, remove marker and check separate Python/Go zero
   reports twice across a quiet interval while both remain up.
2. If Nginx is available make a **separate temporary config** (do not reload
   system Nginx). Use a private prefix and unprivileged 127.0.0.1 listener,
   generated 127.0.0.1-SAN cert, no default includes/sites; HTTPS location
   /step_plan/v1/ goes to fixture Python only (proxy_pass
   http://127.0.0.1:<fixture-port>/v1/;). Match reviewed production units'
   buffering/read timeout/client size. Run nginx -t -p <tmp>/ -c
   <tmp>/nginx.conf first. Verify 401 without Key and synthetic authorized
   POST via curl --noproxy '*' --cacert <ca> --no-buffer; verify exact Python
   /v1/chat/completions path, no enabled public route, streaming frames before
   close, one request/settlement, disconnect and one-byte-over-limit rejected
   without origin traffic. Stop only the temporary Nginx and remove fixtures.
   Direct-to-Python success is **not** Nginx acceptance.
3. Production manifest, rollback procedure and quiet window, isolation from
   the auto-disposition job, and any separately authorized natural upstream
   sample are beyond this harness. Report pending, not inferred from fixtures.

## Optional real-clock Nginx slow-first-SSE check

This is distinct from faster CI and the no-Key smoke. Before enabling Step-5
canary, verify the effective target location's proxy read/send settings,
buffering, whether X-Accel-Buffering is ignored and the public edge/client
idle limits. A historical deployment reported 300 seconds for Nginx; do
not assume it still applies. Nginx's documented 60-second default is the
gap between reads, not the whole request lifetime. If the effective path
differs from the simple fixture below (including ignored headers, additional
proxies or different client deadlines), check the matching isolated entry
separately. Never overwrite or reload the real configuration for this test.

On the separate non-root Linux isolation VM, with Nginx preinstalled and
trusted Go in PATH, run the harness against the clean pinned candidate 213efb8f351b4715900d36fb0da3d14e2004abc1:

    python3 -I -B /path/to/harness/acceptance_edge_nginx.py \
      --checkout /path/to/clean-213efb8-worktree \
      --proxy-read-seconds <reviewed-seconds> --proxy-send-seconds <reviewed-seconds> \
      --proxy-buffering <on-or-off> --proxy-request-buffering <on-or-off>

The script creates its own temporary TLS listeners, Nginx config, Unix
socket, synthetic Keys and temporary SQLite ledger; it neither starts
the system Nginx nor sends a request to StepFun. An overlay only adjusts
the fake Go fixture timers to match the real 100-second first-event and
15-second idle settings. For each Python and Go path the mock sends headers
immediately, then withholds its first complete SSE for 75 seconds, sends
a second visible event and finally usage plus [DONE]. Each first and
second frame must reach the local HTTPS client before the next origin
write, with one mock POST and one settled row. If it fails, compare both
paths and actual edge settings before changing any production timeout.
This check has not yet been executed on a Linux host with Nginx.
