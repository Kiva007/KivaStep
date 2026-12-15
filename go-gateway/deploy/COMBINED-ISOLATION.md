# Combined Go deployment-entry isolation

On an approved disposable Linux VM, as the non-root fixture operator, provision Go 1.26.10, OpenSSH server, Python cryptography, the warmed verified Go module cache, and the exact Python oracle commit `085e09a14892805db2cdd11abee9fe71d68c1d9a`. Prepare the existing disposable-host marker and hostname confirmation described in [restricted SSH isolation](production-parity/DISPOSER-SSH-INTEGRATED.md). Run from the clean exact candidate:

```sh
bash go-gateway/deploy/combined-isolation.sh <exact-candidate-sha> /absolute/path/to/pinned-python
```

The command checks the candidate and oracle, compiles an offline artifact, and reports the same locally built digest in both gates. It then runs the restricted SSH legacy callback and Go writer fence on the same synthetic SQLite inode, plus the deployment binary's core route/billing, audio Chat/Realtime, and pinned-Python writer-fencing gates in isolated loopback namespaces. Preserve the exact source SHA, Go version, exit code, local binary digest, and final JSON. Do not assume the locally built artifact byte-matches CI.

This is not production access, a deployable configured upstream, full site Nginx deployment or full cutover, a live timer or sudo closure test, or the actual Go manual-review workflow. It does not authorize or perform any deployment. No paid requests.

This config-entry Nginx gate requires an installed `nginx` binary and a fixture operator home outside `/tmp` and `/var/tmp`. It adds a third gate to the same command: real Nginx holds and drains Chat SSE and opt-in Realtime, then moves pinned Python → Go config entry → pinned Python without replacing the synthetic SQLite inode. The systemd unit sees a private, digest-verified copy of the single compiled gateway artifact and has loopback only. It verifies blocked new ingress while draining, bidirectional writer exclusion, three single settlements of 394 Credits and one Realtime settlement of 1,507 Credits. This Nginx portion covers Chat SSE and one Realtime session only; the other API tests run separately in the same invocation, not through Nginx. It does not establish production config, actual Go manual review or production permission closure.

The same command requires `provisioned_credentials_and_billing` to pass using that digest. Its private JSON and credentials use synthetic files and a loopback TLS provider; the Nginx phase currently uses the separate isolated fixture configuration. This is partial Nginx coverage, not full-site acceptance.
