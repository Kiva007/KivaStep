# Combined Go deployment-entry isolation

On an approved disposable Linux VM, as the non-root fixture operator, provision Go 1.26.10, OpenSSH server, Python cryptography, the warmed verified Go module cache, and the exact Python oracle commit `085e09a14892805db2cdd11abee9fe71d68c1d9a`. Prepare the existing disposable-host marker and hostname confirmation described in [restricted SSH isolation](production-parity/DISPOSER-SSH-INTEGRATED.md). Run from the clean exact candidate:

```sh
bash go-gateway/deploy/combined-isolation.sh <exact-candidate-sha> /absolute/path/to/pinned-python
```

The command checks the candidate and oracle, compiles an offline artifact, and reports the same locally built digest in both gates. It then runs the restricted SSH legacy callback and Go writer fence on the same synthetic SQLite inode, plus the deployment binary's core route/billing, audio Chat/Realtime, and pinned-Python writer-fencing gates in isolated loopback namespaces. Preserve the exact source SHA, Go version, exit code, local binary digest, and final JSON. Do not assume the locally built artifact byte-matches CI.

This is not production access, a deployable configured upstream, full site Nginx deployment or full cutover, a live timer or sudo closure test, or the actual Go manual-review workflow. It does not authorize or perform any deployment. No paid requests.
