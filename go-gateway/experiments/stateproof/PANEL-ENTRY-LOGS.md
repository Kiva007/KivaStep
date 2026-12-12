# Isolated Go panel entry and usage history

The standalone stateproof read-only handler now accepts local GET /dashboard (also trailing slash) and /admin. Legacy GET /user, /user/, and /admin/user still redirect to /admin. Untrusted X-Forwarded-Host is rejected. No production listener or Nginx registration was added. The connection page shows the deployed Step Plan SDK/request addresses without contacting a network service.

History uses one read-only SQLite snapshot for credential validation, scope, count, rows, and options. A member's own authenticated ID is always authoritative, even when query parameters request a different role/member/Key. Admin history may select a member. Keys are filtered by exact ID among available scoped options; an out-of-scope filter falls back to all in-scope rows. Request Key labels additionally require matching row/Key ownership, not an eight-character hash prefix. A fixed SQL display projection excludes raw evidence, keys, hashes, request payloads and upstream IDs. Client strings are escaped as text. Current sort options, null ordering, Beijing time, substring client matching and page size 30 follow pinned Python 085e09a.

Run only on marked temporary SQLite with the pinned legacy fixture in an isolated network:
```sh
go test -race -count=1 -run '^TestSyntheticPanelHTTP' -v
```

This is not full visual parity: model catalog, chart styling, controls and entry routing of the eventual production daemon, proxy integration and existing production panel behavior outside the fixture are not claimed.
