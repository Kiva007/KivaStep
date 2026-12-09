"""Pinned Python Chat text hold oracle; synthetic only, never starts a gateway."""
import argparse
import hashlib
import importlib.abc
import importlib.util
import json
from pathlib import Path
import sys
import tempfile

BASE = "085e09a14892805db2cdd11abee9fe71d68c1d9a"
PINS = dict(line.split() for line in """
gateway.py a4626eb4d01b26759e7244ee30a80e47e001c43024222b3e03a03625c349921a
ledger.py 5ce27ca475fb8618f8f6b633d17673471cc8d17a618fac2a6f257f23d2783492
stepfun_adapter.py c3aa95d7afe07cd5c3133fd3aa523c2e356075a044c51856359653afdd19313a
stepfun_worker.py e81ec9ca98fabc47825d4a2a0bbe851f817acfeb2affaca8df5ba1562dbd58ec
asr_adapter.py 06d27ade44a8aafab41088bd1e6062528401c674d5df362d0369a478da025a06
audio_chat.py 94bc7104a8e176fb90c832572910a828bd01e81f7dbfd806927856051bd0ffeb
tts_adapter.py 06df8ff643745f4dd504787c4b88cb7e600f006904c9afd4469fc00d3368de9b
media_validation.py 8d1db3a44694ff0631379bc6db3f032ffe16791774b965fc683946ba0af52b57
messages_usage.py 8db61404c301fe40322a393cab907322a00fd0b053ffe7fb96992c3296af3295
model_catalog_view.py 9031196a7a97439d44323fd7b83c9b35eefe790c51ad6c052f5d26cdfd830d0a
panel_analytics.py e7783b29fa89da6f9e591381f37438b46171afc9aed637e5448d75715d31ea6f
realtime_route.py 867054cc6ca3f0273d1c58bb4b925ebb343c735d78463673d06ea381ae72cf61
realtime_usage.py a6342deb75b6f2ba7b3cd27f935ae16092fe0da0290acef91169219381b27a13
realtime_ws.py c464ccf6849c9c172cec7ac473487914ede2f83341ac78db4386a42d5fc4fb04
""".strip().splitlines())
VECTORS = (("ascii", "fixture only", 101, 1367),
           ("unicode", "中😀", 107, 1409),
           ("html-lit", "<&>", 92, 1304))


def check(condition, what):
    if not condition:
        raise SystemExit(what)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("baseline", type=Path, help="clean trusted checkout/archive, not a live data directory")
    p.add_argument("--vectors-only", action="store_true")
    args = p.parse_args()
    source = args.baseline.resolve(strict=True)
    blobs = {}
    for name, expected in PINS.items():
        f = source / name
        check(f.is_file() and not f.is_symlink(), f"baseline missing or redirected: {name}")
        content = f.read_bytes()
        check(hashlib.sha256(content).hexdigest() == expected, f"baseline mismatch: {name}")
        blobs[f.stem] = (f, content)

    class Pinned(importlib.abc.MetaPathFinder, importlib.abc.Loader):
        def find_spec(self, fullname, path=None, target=None):
            if fullname in blobs:
                return importlib.util.spec_from_file_location(fullname, blobs[fullname][0], loader=self)
            return None

        def create_module(self, spec):
            return None

        def exec_module(self, module):
            filename, content = blobs[module.__name__]
            exec(compile(content, str(filename), "exec"), module.__dict__)

    check(not set(blobs).intersection(sys.modules), "oracle names already imported")
    sys.meta_path.insert(0, Pinned())
    import gateway
    check(Path(gateway.__file__).resolve() == source / "gateway.py", "wrong gateway import")
    report = {"baseline": BASE, "vectors": {}}
    for name, text, expected_size, expected_hold in VECTORS:
        raw = json.dumps({"model": "step-5", "stream": True, "max_tokens": 5,
                          "messages": [{"role": "user", "content": text}]},
                         ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        normalized, hold, usage = gateway.validated(raw, {})
        size = len(json.dumps(normalized, ensure_ascii=True, allow_nan=False,
                              separators=(",", ":")).encode("ascii"))
        check((size, hold, usage) == (expected_size, expected_hold, False)
              and "stream_options" not in normalized, f"text hold mismatch: {name}")
        report["vectors"][name] = {"bytes": size, "hold": hold}
    if not args.vectors_only:
        with tempfile.TemporaryDirectory(prefix="kivastep-live-hold-oracle-") as directory:
            root = Path(directory)
            key = root / "synthetic.aead"
            key.write_bytes(bytes([25]) * 32)
            key.chmod(0o600)
            ledger = gateway.Ledger(root / "state.sqlite", key)
            member, token = ledger.create("synthetic-uncapped-key", 1500)
            check(ledger.authenticate(token) == member, "synthetic auth failed")
            # Supplied control amount, not a direct observation of Go.
            try:
                ledger.reserve(member, token, "step-5", 1647)
            except gateway.Rejected as exc:
                check((exc.code, exc.error) == (429, "member_budget_exhausted"), "unexpected boundary rejection")
            else:
                raise SystemExit("1647 was wrongly admitted against 1500")
            with ledger.connection() as db:
                check(db.execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0, "rejection wrote state")
            rid = ledger.reserve(member, token, "step-5", report["vectors"]["ascii"]["hold"])
            with ledger.connection() as db:
                rows = db.execute("SELECT id, reserved, status, consumed FROM requests").fetchall()
                check(len(rows) == 1 and tuple(rows[0]) == (rid, 1367, "inflight", None), "wrong admitted state")
            report["boundary"] = {"budget": 1500, "python_hold_admitted": 1367,
                                  "supplied_control_rejected": 1647, "rows": 1}
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
