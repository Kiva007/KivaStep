"""Run the pinned legacy disposer oracle against marked synthetic state."""
import hashlib
import os
from pathlib import Path
import subprocess
import sys

BASE_SHA = "42ce041a282d0d4a1686c727aad8fb277d5da5cbb896745f9765376e00a32256"
LIVE_SHA = "d4e1ba16b05566586ba962112ea7b26f0104750fc3477b79718048acf8b65fb3"
REDACTED_SHA = "b22176c58fd8f22f48cc7af0b5b71aa607a14a9c0dc9a5a4c02ab3dce21ebad4"
DIR = Path(sys.argv[1]).resolve()
db = DIR / "state.sqlite"
assert DIR.stat().st_mode & 0o077 == 0
assert (DIR / ".kivastep-stateproof").read_text() == "KivaStep stateproof database (synthetic only)\n"
assert (DIR / "synthetic-aead-key").read_bytes() == b"\x01" * 32
assert db.is_file() and not db.is_symlink()
here = Path(__file__).resolve().parent
base = (here / "../../../../auto_dispose_unknown.py").resolve()
assert hashlib.sha256(base.read_bytes()).hexdigest() == BASE_SHA
exact = os.environ.get("KIVASTEP_LEGACY_DISPOSER_ORACLE")
if exact:
    live = Path(exact).read_bytes()
    assert hashlib.sha256(live).hexdigest() == LIVE_SHA
else:
    # The repository fixture redacts a historical docstring anecdote and
    # comments. Its executable AST was checked against the exact artifact.
    live = subprocess.run(
        ["patch", "--batch", "--fuzz=0", "-s", "-o", "-", str(base),
         str(here / "live_disposer_d4e1ba16.patch")],
        check=True, capture_output=True,
    ).stdout
    assert hashlib.sha256(live).hexdigest() == REDACTED_SHA
# Only path settings are overridden, after verification of the full source.
sys.argv = [str(here / "live_disposer_d4e1ba16.patch"), str(db)]
oracle = {"__name__": "synthetic_oracle"}
exec(compile(live, "legacy-disposal-oracle", "exec"), oracle)
oracle["BACKUP_DIR"] = str(DIR / "legacy-backups")
raise SystemExit(oracle["main"]())
