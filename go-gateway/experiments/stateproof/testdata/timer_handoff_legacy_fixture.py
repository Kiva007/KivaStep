"""Test-only pinned legacy job. Never use it as a deployable timer."""
import hashlib
import os
from pathlib import Path
import sqlite3
import stat
import sys

SENTINEL = b"KivaStep stateproof database (synthetic only)\n"
SOURCE_GIT_BLOB = "8fda52245c471def0b90c491858f7efe2153b69d"
REFUSED = 78


def require_fixture(root: Path) -> Path:
    if root != root.resolve(strict=True) or root.stat().st_mode & 0o077:
        raise RuntimeError("not a private synthetic directory")
    marker = root / ".kivastep-stateproof"
    db = root / "state.sqlite"
    for path in (marker, db):
        if not stat.S_ISREG(path.lstat().st_mode):
            raise RuntimeError("not a regular synthetic file")
    if marker.read_bytes() != SENTINEL:
        raise RuntimeError("not a marked synthetic database")
    backup = root / "fixture-legacy-backup"
    # A previous invocation might have left a directory. Check the shape,
    # including its children, before the legacy program can write into it.
    if os.path.lexists(backup):
        raise RuntimeError("fixture legacy backup must start absent")
    return db


def rollback_clear(db: Path) -> bool:
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        if conn.execute(
            "SELECT EXISTS(SELECT 1 FROM requests WHERE status='inflight')"
        ).fetchone()[0]:
            return False
        has_dispatch = conn.execute(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=? AND type='table')",
            ("go_dispatch",),
        ).fetchone()[0]
        if not has_dispatch:
            return True
        # This conservative gate blocks the whole unchanged legacy job
        # if a tracked row is still unresolved. Do not paper over evidence.
        return not conn.execute(
            "SELECT EXISTS(SELECT 1 FROM go_dispatch d "
            "LEFT JOIN requests r ON r.id=d.request_id "
            "WHERE r.id IS NULL OR r.status NOT IN ('settled','released'))"
        ).fetchone()[0]


def run_legacy(db: Path) -> int:
    source = Path(__file__).resolve().parents[4] / "auto_dispose_unknown.py"
    raw = source.read_bytes()
    blob = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
    if blob != SOURCE_GIT_BLOB:
        raise RuntimeError("unexpected pinned legacy fixture")
    scope = {"__name__": "isolated_legacy_fixture", "__file__": str(source)}
    # Use the exact checked source's common no-evidence branch. Keep all
    # filesystem destinations confined to this disposable fixture.
    sys.argv[:] = [str(source), str(db)]
    exec(compile(raw, str(source), "exec"), scope)
    scope["BACKUP_DIR"] = str(db.parent / "fixture-legacy-backup")
    return scope["main"]()


def main() -> int:
    if len(sys.argv) != 3 or sys.argv[2] not in {"hold", "run"}:
        raise RuntimeError("expected synthetic directory and fixture mode")
    db = require_fixture(Path(sys.argv[1]))
    if sys.argv[2] == "hold":
        print("legacy_tick_active", flush=True)
        if sys.stdin.readline() != "continue\n":
            return REFUSED
    if not rollback_clear(db):
        print("legacy_timer_must_stay_off")
        return REFUSED
    return run_legacy(db)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, sqlite3.Error, RuntimeError) as err:
        print(f"fixture refused: {type(err).__name__}", file=sys.stderr)
        sys.exit(REFUSED)
