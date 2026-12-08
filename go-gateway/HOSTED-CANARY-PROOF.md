# Optional hosted fixture proof (not deployment approval)

GitHub Actions is enabled for this repository (previous push runs are visible
in Actions). The first hosted fixture proof passed using workflow revision
87929766be30fb853ca8da166f1c19c86db90ebc (job 48181931947).
A new manual
workflow_dispatch requires the file on the default branch; do **not** change
main just to run this proof. A maintainer may review this proposal and push
only the proposal commit to the dedicated verify/go-native-fc2cf29 branch
using a human/approved token allowed to write workflows. That push of the
workflow is the opt-in. No PR, schedule, tags, workflows on other pushes,
self-hosted runner, deploy, or secret/environment access is needed. Do not
merge this one-off workflow to main. If the trigger is denied, report it and
use the original isolation-host runbook instead; do not broaden privileges.

The workflow runs the exact published canary harness
5db56a66ae9776b0ae2669d8b709295d6df312ea (tree
a057fa1dd3393f9a2d58dc32db38da21cd2e0a2f) against the exact fc2cf293021627f8703f9a41fd50a70174b1ef9b
candidate, in separate clean checkouts. A returned report must identify the
workflow SHA, candidate and harness; checkout actions have no retained
credentials and the only explicit token permission is contents: read.
The Go archive is the current patched 1.26 line tarball verified against
the exact official published SHA256. Python 3.12, cryptography and supporting
toolchain packages come from Ubuntu's signed archive; versions and hosted
Ubuntu image metadata are captured rather than freezing a stale distro
package SHA. Provisioning can access package servers, but test binaries and
harness run without inherited secrets/proxies, non-root with no capabilities,
and a fresh network namespace with only loopback. Failure to create it is
failure, never a TCP or unfenced fallback. Native SO_PEERCRED/0700/0600,
marker and Python drain reporter, TLS fixtures, unchanged-policy tests and zero
skips are strict gates. Only named synthetic reports/logs are retained for
seven days, not binaries, keys, test CAs or fixture databases.

The follow-up adds a second step to the **same job**, using the SHA256 in that
run's harness report. It verifies the staged build and private root-owned
copy before and after execution; no rebuild and no claim of matching older
runner bytes. A disposable mount/network namespace protects the fixed /run
path and has no external routes. Only the pinned credential-free v2 Hello is
sent; the helper checks peer/mode, SIGUSR1 counts 1→0→0, and SIGTERM drain.
No Start, key, or generation bytes are sent. Namespace/setup failure fails
the step; do not retry outside isolation. A separate named drain log, never
the binary, is uploaded.

This would add exact-binary fixture evidence only. Target systemd namespace,
Nginx/public ingress/routing and real-domain TLS, deployment procedure, and
natural upstream evidence still remain separate. The follow-up was not
published or triggered while preparing this proposal.

Primary references: [running workflows](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow),
[push filters](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onpushbranchestagsbranches-ignoretags-ignore),
[Go archives and hashes](https://go.dev/dl/),
[Go release/security history](https://go.dev/doc/devel/release),
[pinned checkout release](https://github.com/actions/checkout/releases/tag/v6.0.3),
[pinned artifact release](https://github.com/actions/upload-artifact/releases/tag/v6.0.0).
