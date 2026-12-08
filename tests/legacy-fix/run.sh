#!/bin/bash
# Legacy-Key resurrection fix verification (Dot 18:22).
#
# 1. Fixed ledger (isolated/): T1/T2/T3 must all pass (exit 0).
# 2. Original ledger (isolated_orig/): T1 must FAIL — the bug, reproduced
#    (a pass here means the bug did not reproduce, which is an error).
# 3. Gateway boot smoke test (boot_test.py) against the fixed snapshot:
#    healthz prod-real, admin 401/200, no-Key chat 401.
# No network, no upstream, zero paid requests.
set -u
SUITE="$(cd "$(dirname "$0")" && pwd)"
DBDIR="$(mktemp -d /tmp/kivastep-legacy-fix-db.XXXXXX)"
trap 'rm -rf "$DBDIR"' EXIT
mkdir -p "$DBDIR/fixed" "$DBDIR/orig"

echo "--- fixed ledger (isolated/): T1/T2/T3 must pass ---"
python3 "$SUITE/test_legacy_fix.py" "$SUITE/isolated" "$DBDIR/fixed" \
  || { echo "FIXED LEDGER FAILED"; exit 1; }

echo "--- original ledger (isolated_orig/): T1 must FAIL (bug repro) ---"
if python3 "$SUITE/test_legacy_fix.py" "$SUITE/isolated_orig" "$DBDIR/orig"; then
  echo "ERROR: original ledger passed — the bug did not reproduce"
  exit 1
fi
echo "(original ledger failed as expected: bug reproduced)"

echo "--- gateway boot smoke test (fixed snapshot, port 18781) ---"
python3 "$SUITE/boot_test.py" "$SUITE/isolated" 18781 \
  || { echo "BOOT TEST FAILED"; exit 1; }

echo "legacy-fix: ALL PASS"
