# Deployment entry, standby only

The new Linux command shares the existing executable's loopback ingress and drain lifecycle. The synthetic gateway and its mock transport, member keys, upstream credential and writer guards remain isolated.

Build from `go-gateway/experiments/stateproof` with `go build ./cmd/kivastep-gateway`. Run only against a private offline SQLite snapshot, never a live copy. The containing directory must be canonical and mode 0700, and the completed snapshot named `state.snapshot.sqlite`, mode 0400, one link, owned by the non-root service user and with no sidecars. Example separate JSON configuration:

```json
{"mode":"standby","listen":"127.0.0.1:8775","sqlite_snapshot":"/tmp/offline-standby/state.snapshot.sqlite"}
```

Run `./kivastep-gateway -config standby.json`. `STANDBY` means the listener started and selected schema columns on the offline snapshot were readable. HTTP 503 and `traffic_ready:false` are intentional for all routes. Do not point Nginx production traffic to it.

Still required before serving: validated deployment member/operator credential sources and provider TLS clients, complete route wiring with current feature gates, schema migration and startup recovery compatibility, the shared real writer lease plus legacy disposal fencing, and the single-database integrated isolated rollout.
