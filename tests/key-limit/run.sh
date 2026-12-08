#!/bin/bash
# Key-limit isolated verification runner (CI/local).
#
# Same setup as the original setup_iso.sh, but as the current user
# (no sudo -u kivastep-b1, no chown): fresh throwaway credentials,
# mock upstream on 18780 + isolated gateway on 18779, waits for
# ready/healthz, runs the 44 checks, kills both by PID via trap.
# Nothing here touches production files, the production DB, or the
# real upstream key. Zero paid calls (mock upstream only).
set -u
SUITE="$(cd "$(dirname "$0")" && pwd)"
ISO=/tmp/kivastep-key-limit-iso
GW_PORT=18779
MOCK_PORT=18780
MOCK_PID=""
GW_PID=""

# Python with `cryptography` (the isolated gateway's ledger uses AES-GCM).
# Override with PYTHON=/path/to/python; in CI, `pip install cryptography`
# makes the default python3 work.
PYTHON="${PYTHON:-python3}"
if ! "$PYTHON" -c "import cryptography" 2>/dev/null; then
  echo "ERROR: $PYTHON has no 'cryptography' module."
  echo "Install it (pip install cryptography) or set PYTHON to a python that has it,"
  echo "e.g. PYTHON=\$HOME/workspace/kivastep-venv/bin/python bash run.sh"
  exit 1
fi

cleanup() {
  [ -n "$GW_PID" ] && kill "$GW_PID" 2>/dev/null
  [ -n "$MOCK_PID" ] && kill "$MOCK_PID" 2>/dev/null
  sleep 1
  [ -n "$GW_PID" ] && kill -9 "$GW_PID" 2>/dev/null || true
  [ -n "$MOCK_PID" ] && kill -9 "$MOCK_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Stop any previous run of THIS isolation (by port, never pkill -f).
if command -v ss >/dev/null 2>&1; then
  for port in $GW_PORT $MOCK_PORT; do
    pid=$(ss -ltnp 2>/dev/null | grep ":$port " | sed -n 's/.*pid=\([0-9]*\).*/\1/p' | head -1)
    if [ -n "$pid" ]; then
      echo "stopping pid $pid on port $port"
      kill "$pid" 2>/dev/null
      sleep 1
      kill -9 "$pid" 2>/dev/null || true
    fi
  done
fi

rm -rf "$ISO"
mkdir -p "$ISO"
cp "$SUITE"/iso/*.py "$ISO"/
cp "$SUITE"/keylimit_mock.py "$ISO"/
# Fresh test-only credentials (regenerated every setup; never the prod ones).
python3 -c "import secrets; open('$ISO/admin.pass','w').write(secrets.token_hex(24))"
python3 -c "import secrets; open('$ISO/stepfun.key','w').write(secrets.token_hex(24))"
python3 -c "import secrets; open('$ISO/key-encryption.key','wb').write(secrets.token_bytes(32))"
chmod 640 "$ISO/admin.pass" "$ISO/stepfun.key"
chmod 600 "$ISO/key-encryption.key"

$PYTHON -B "$ISO/keylimit_mock.py" $MOCK_PORT > "$ISO/mock.log" 2>&1 &
MOCK_PID=$!
KIVASTEP_OUTPUT_LIMITS='{"step-5":64000,"step-5-preview":64000}' \
  $PYTHON -B "$ISO/gateway.py" --port $GW_PORT --state "$ISO/state.sqlite" \
  --admin-password-file "$ISO/admin.pass" --upstream-key-file "$ISO/stepfun.key" \
  --key-encryption-file "$ISO/key-encryption.key" --ready-file "$ISO/ready" \
  > "$ISO/gateway.log" 2>&1 &
GW_PID=$!

# Wait for the ready file + healthz (up to 30 s).
ok=0
for _ in $(seq 1 30); do
  if [ -f "$ISO/ready" ] && curl -sf "http://127.0.0.1:$GW_PORT/healthz" >/dev/null 2>&1; then
    ok=1
    break
  fi
  sleep 1
done
if [ "$ok" != 1 ]; then
  echo "gateway did not come up; log:"
  cat "$ISO/gateway.log"
  exit 1
fi
if ! curl -sf "http://127.0.0.1:$MOCK_PORT/_count" >/dev/null 2>&1; then
  echo "mock did not come up; log:"
  cat "$ISO/mock.log"
  exit 1
fi

$PYTHON "$SUITE/test_key_limit.py"
