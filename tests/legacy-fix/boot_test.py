"""Boot the isolated gateway (fixed ledger.py) and smoke-test it.
No upstream calls: healthz + admin panel + no-Key chat 401 only.
Usage: python3 boot_test.py <gateway_dir> <port>
"""
import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

gw_dir = Path(sys.argv[1]).resolve()
port = int(sys.argv[2])
tmp = Path(tempfile.mkdtemp(prefix="legacy-boot-"))
state = tmp / "state.sqlite"
admin_pass_file = tmp / "admin.pass"
admin_pass_file.write_text("test-admin-password-0123456789", encoding="ascii")
upstream_key_file = tmp / "stepfun.key"
upstream_key_file.write_text("x" * 40, encoding="ascii")

env = {"PATH": "/usr/bin:/bin", "KIVASTEP_OUTPUT_LIMITS": '{"step-5":64000}'}
proc = subprocess.Popen(
    [sys.executable, "-B", str(gw_dir / "gateway.py"),
     "--port", str(port), "--state", str(state),
     "--admin-password-file", str(admin_pass_file),
     "--upstream-key-file", str(upstream_key_file)],
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
results = {}


def check(name, ok, detail):
    results[name] = ok
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")


def req(method, path, headers=None, body=None):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                               method=method, headers=headers or {},
                               data=body)
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


try:
    # Wait for healthz
    ok = False
    for _ in range(30):
        try:
            status, body = req("GET", "/healthz")
            if status == 200:
                ok = True
                break
        except Exception:
            pass
        time.sleep(0.5)
    check("boot_healthz", ok, f"healthz -> {body!r}" if ok else "gateway did not come up")
    if ok:
        data = json.loads(body)
        check("healthz_prod_real", data.get("mode") == "prod-real",
              f"mode={data.get('mode')}")
        status, _ = req("GET", "/admin")
        check("admin_no_auth_401", status == 401, f"GET /admin -> {status}")
        import base64
        cred = base64.b64encode(b"admin:test-admin-password-0123456789").decode()
        status, body = req("GET", "/admin", {"Authorization": f"Basic {cred}"})
        check("admin_panel_200", status == 200, f"GET /admin authed -> {status}")
        # Gateway serves chat at /v1/... directly; /step_plan/v1 is the
        # Nginx public rewrite. No-Key must 401 before any upstream call.
        status, body = req("POST", "/v1/chat/completions",
                           {"Content-Type": "application/json"},
                           json.dumps({"model": "step-5",
                                       "messages": [{"role": "user", "content": "hi"}]}).encode())
        check("chat_no_key_401", status == 401, f"POST chat no key -> {status}")
finally:
    proc.terminate()
    try:
        out, _ = proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, _ = proc.communicate()
    if not all(results.values()):
        print("--- gateway output ---")
        print(out[-3000:])

print()
print("BOOT:", "ALL PASS" if all(results.values()) else "FAILURES PRESENT")
sys.exit(0 if all(results.values()) else 1)
