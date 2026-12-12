# Synthetic member information HTTP parity

Scope: the marked local Go fixture only. It now serves GET `/v1/models` and `/v1/usage`, and mounts their `/step_plan/v1/` public-path aliases in the isolated renderer. No production configuration or Nginx registration changed.

- Both APIs require a member **Authorization: Bearer** API key before returning data. On these endpoints, matching the pinned Python handler, `x-api-key` alone cannot authenticate and its value does not override Bearer. API errors do not challenge for the browser's Basic-auth panel password.
- The model list reproduces pinned Python's ordered pricing catalog, not a routing or feature-enable capability check. Listing Realtime does not enable it.
- Usage uses the same Beijing month, JSON fields and ordering as the pinned Python handler on consistent records. Member totals are current-month; recent shows the member's last 30 rows, including prior months; enabled status and carry are as stored, never Key plaintext, hashes, ciphertext or password hashes. The requested ID/query does not affect account scope. A read-only SQLite snapshot keeps authentication and all results together.
- Intentional privacy exception: the legacy recent key-label lookup uses a truncated hash prefix without ownership, and legacy Key budget/metering joins can follow an inconsistent Key link to another member. Go binds these joins and Key totals to the authenticated request owner. A corrupt foreign Key link does not disclose the foreign label, budget, prefix or metering contribution. Historical rows lacking exact Key identity resolve labels only for an unambiguous prefix of a Key owned by that same member. Synthetic fixtures demonstrate this behavior without suggesting it has occurred in production.
- Host, mock TLS, synthetic-key roster, state marker, concurrency, and Realtime-off defaults remain unchanged. The directly bound pinned Python oracle uses the internal paths; the fixture's two aliases are compared to the same contract, not represented as a production proxy test. This is GET coverage, not full route, panel, billing, or cutover parity.

Run with the same exact legacy Python checkout, non-root loopback isolation and prewarmed Go cache used in prior runs:

```sh
cd go-gateway/experiments/stateproof
KIVASTEP_LEGACY_LEDGER_FIXTURE=/absolute/085e09a/ledger.py \
  go test -race -count=1 -run '^TestSyntheticGatewayMemberInfoPythonParity$' -v
```

The test uses the actual pinned Python and built Go executables on the same synthetic ledger, sequentially (not concurrent writers). It checks normal JSON/status/header equivalence, explicit auth negatives, two members, recent limit/cross-month data and Key carry, as well as intentionally unsafe cross-member/collision cases, zero mock upstream connections, and identical member/request/Key/cache/audit rows around the GETs.
