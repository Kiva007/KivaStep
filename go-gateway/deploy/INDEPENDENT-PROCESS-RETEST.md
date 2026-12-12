# Independent replay: three non-root process tests

This is a launcher, not a production installer or whole-site rehearsal. Use it only on Muse's offline **disposable Linux amd64 isolation machine**, never the production gateway. Nginx and systemd are intentionally not required. It refuses a host listening on a conventional ingress / gateway port (80, 443, 8765, 8775). A failed preflight must not be bypassed.

Inputs prepared out of band:

- A local source checkout with HEAD **0c5c046cb4021eb39c0a94862086a024e6f23a6c**.
- A local Python checkout with HEAD **085e09a14892805db2cdd11abee9fe71d68c1d9a**.
- The verified official **Go 1.26.10 Linux amd64 tarball**, SHA-256 `ccfe7ae822d2c2f41f4fe7c956199967a4dac22d0ee0d2b2bfdb440aab3b20c5`.
- The prewarmed **GOMODCACHE** from that Go checkout's `go-gateway/experiments/stateproof` module (`go mod download all`, `go mod verify` run in a trusted provisioning environment). Supply its root, not its `cache/download` child.
- An existing dedicated non-root UID with a non-root primary GID. No account is created. Host tools: Linux namespaces, `unshare`/`setpriv` (util-linux), `ss`/`ip` (iproute2), Git, GCC/libc development files, Python 3 with system-installed cryptography. No package installs occur in this launcher.

From the **launcher checkout** at its reviewed SHA (not from inside the tested source):

```sh
set -o pipefail
umask 077
env -i PATH=/usr/sbin:/usr/bin:/bin /bin/bash -p \
  /absolute/launcher/go-gateway/deploy/independent-process-retest.sh \
  --isolated-host "$(id -u FIXTURE_ACCOUNT)" \
  /absolute/candidate /absolute/legacy /absolute/go1.26.10.linux-amd64.tar.gz \
  /absolute/prewarmed-go-mod-cache | tee independent-process-retest.log
```

Run the outer command from the existing root shell; the named `FIXTURE_ACCOUNT` is not root. The script stages archives of only the pinned Git objects (not Git credentials, local files, or a live database), verifies the Go archive and pinned legacy ledger, and copies the module download cache privately. It creates a network/PID namespace with only loopback, then drops UID/GID, supplemental groups, all process capability sets, and future privilege acquisition **before** Go, Python, or the test source is run. Neither inference nor downloading is possible off loopback during execution. Temporary files are removed on exit. The raw log and three terminal checks are on stdout; the caller may retain that log.

Success requires exactly one actual terminal PASS for each test:

- `TestSyntheticGatewayExecutable`: executable boot, mock routes, settlement and restart.
- `TestSyntheticGatewayFencesPinnedPython`: bidirectional process fence and same-ledger restart.
- `TestSyntheticGatewayAudioChatRealtimeDrain`: Audio Chat and WebSocket drain, sharing slots and settlement.

A SKIP, missing test, failure, or nonzero exit is not a pass. A launcher smoke CI run is not Muse's independent local execution. This does not run the Nginx/systemd round trip, production target-host acceptance, or a live legacy disposer.
