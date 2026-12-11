# Isolated read-only panel candidate

Oracle: production-equivalent Python baseline `085e09a14892805db2cdd11abee9fe71d68c1d9a`
(`gateway.py` unified Basic gate, loopback Host, panel GET routes; `ledger.py` summary
and list_keys). The panel does not use an auth cookie. The API Bearer Key is not a
panel credential.

- Exact read-only slice: GET `/admin` or `/admin/`, overview and API Key inventory.
  Legacy `/user`, `/user/`, and `/admin/user` redirect to `/admin`. Read-only pages
  return 405 on other methods; mutation/copy endpoints are unregistered.
- A marked temporary SQLite fixture under stateproof supplies member data. Unified
  Basic verifies the admin digest or the enabled and non-deleted member password.
  Auth and SQL role scope read the same deferred SQLite snapshot. Query parameters,
  cookies and proxy headers cannot grant privilege.
- The list renders only masked SHA-256 prefixes, not the full hash, Key plaintext
  or ciphertext. All stored labels/names are HTML-escaped. The monthly, uncapped
  integer occupancy numbers use Beijing time, scoped rows, held reservations and
  current-period Key carry. Explicit zero differs from unlimited.
- This is an isolated UI with a 200-row preview bound and deliberately stricter
  malformed Basic/query guards; it is not a pixel or query-parser parity claim.
  Missing: browser logout, public Nginx aliases, charts/logs/models/upstream controls,
  live concurrency counts and mutations, including the separately protected
  CSRF/Origin gates for those mutations. No listener registration, ingress, rollout,
  or live upstream access.

From `go-gateway/experiments/stateproof`:
```sh
go test -race -count=1 -run '^TestSyntheticPanelHTTP' -v
```
