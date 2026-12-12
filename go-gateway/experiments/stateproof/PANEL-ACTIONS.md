# Isolated panel actions

This opt-in stateproof handler is for marked test SQLite only. No production listener or route is registered. Existing read-only panel behavior is unchanged.

- Admin: GET /admin?view=members issues the form; POST /admin/members action=update edits full budget (raw Credits or exact K/M units), concurrency 1–8 and enabled 0/1. Existing adminProof updates and audits in one transaction.
- Member: GET /admin?view=keys&manage=1 lists only owned keys by noncredential ID plus label/state; POST /user/keys actions revoke_key, bulk_disable_keys and bulk_enable_keys use existing ownership checks. Pinned Python behavior is to skip foreign IDs in a batch; a single foreign ID is denied. The companion never selects or renders key material.
- Exact Basic roles, distinct signed CSRF tokens per principal, same-origin form-only POST, fixture loopback Host, capped request and field counts, fixed 303 destinations. No forwarded host accepted, and Origin must match the actual transport scheme; this is intentionally stricter than Python direct loopback, not Nginx parity.

Not included: general admin key edits, key issue/rotate/copy/delete, member create/delete/login changes, manual release, logs/charts/overview parity, upstream status/configuration, real public origin or production routes.

Validation with the existing nested-module workflow:

    go test -race -count=1 -run '^TestSyntheticPanelHTTP(AdminUpdate|WriteGuards|BudgetUnit)' -v
