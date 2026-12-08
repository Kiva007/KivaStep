#!/usr/bin/env python3
"""Zero-paid Linux isolation gates for a fixed checkout; never invokes systemctl."""
import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import shutil
import socket
import stat
import struct
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
CANARY = {
    "test_go_chat_worker.GoWorkerParity",
    "test_go_chat_worker.CanaryGateUnit",
    "test_go_chat_worker.CanaryV2Parity",
    "acceptance_native_cases.NativeCanaryControls.test_native_mode_selective_rejection",
    "acceptance_native_cases.NativeCanaryControls.test_python_marker_and_signal_drain",
}
ALL = {
    "test_go_chat_nonstream.ChatNonstreamParity",
    "test_go_messages_worker.MessagesWorkerParity",
    "test_go_messages_worker.MessagesNegotiationUnit",
    "test_go_tts_worker.TTSWorkerParity",
    "test_go_tts_worker.TTSNegotiationUnit",
    "test_go_asr_worker.ASRWorkerParity",
    "test_go_asr_worker.ASRNegotiation",
    "test_go_audio_chat_worker.AudioChatParity",
    "test_go_realtime_worker.RealtimeTunnelParity",
}
POLICIES = (
    "test_budget_reservation", "test_messages_terminal_usage",
    "test_panel_dashboard", "test_stepfun_adapter",
)
MORE_FIXTURES = (
    "V3", "MESSAGES", "TTS", "ASR", "AUDIO_CHAT", "REALTIME",
)
# Running fixture launcher functions as ordinary Go tests would skip when no
# Python-created TLS/socket context exists. Their names are excluded HERE
# alone; the strict Python pass actually exercises each selected op natively.
GO_FIXTURE = r"^TestWireFixture.*WorkerProcess$"
PYTHON_RUNNER = r"""
import sys
import unittest
sys.path[:0] = sys.argv[1:3]
suite = unittest.defaultTestLoader.loadTestsFromNames(sys.argv[3:])
if not suite.countTestCases():
    raise SystemExit("empty selected Python suite")
result = unittest.TextTestRunner(verbosity=2).run(suite)
if result.skipped:
    for test, why in result.skipped:
        print("GATE FAILURE: skipped selected test", test.id(), why, file=sys.stderr)
sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)
"""


def digest(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def command(argv, *, cwd=None, env=None, log=None, timeout=300):
    if log is None:
        return subprocess.check_output(argv, cwd=cwd, env=env, text=True,
                                       stderr=subprocess.STDOUT, timeout=timeout).strip()
    with log.open("w", encoding="utf-8") as target:
        completed = subprocess.run(argv, cwd=cwd, env=env, stdout=target,
                                   stderr=subprocess.STDOUT, timeout=timeout, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"{log.name} failed; see evidence directory")


def prove_unix(root):
    path = root / "native.sock"
    with socket.socket(socket.AF_UNIX) as listener, socket.socket(socket.AF_UNIX) as client:
        listener.bind(str(path))
        path.chmod(0o600)
        listener.listen(1)
        client.connect(str(path))
        accepted, _ = listener.accept()
        with accepted:
            same_uid = all(struct.unpack("3i", peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[1]
                           == os.geteuid() for peer in (client, accepted))
            mode = path.lstat()
            if not (same_uid and stat.S_ISSOCK(mode.st_mode) and stat.S_IMODE(mode.st_mode) == 0o600
                    and mode.st_uid == os.geteuid() and stat.S_IMODE(root.stat().st_mode) == 0o700):
                raise RuntimeError("Linux Unix mode/peer proof failed")
    path.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout", required=True, type=Path, help="clean disposable KivaStep Git checkout")
    parser.add_argument("--expect-sha", required=True, help="exact tested Git revision, 40 lowercase hex")
    parser.add_argument("--profile", required=True, choices=("canary", "all"))
    parser.add_argument("--evidence", required=True, type=Path, help="new output directory, outside checkout")
    parser.add_argument("--worker-drain", action="store_true",
                        help="test exact binary only in bubblewrap with private /run and network namespace")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-f0-9]{40}", args.expect_sha):
        parser.error("--expect-sha must be full lowercase Git SHA")
    if not sys.platform.startswith("linux") or os.geteuid() == 0:
        parser.error("use a non-root user on a separate Linux isolation host")
    checkout = args.checkout.resolve(strict=True)
    evidence = args.evidence.resolve()
    if evidence.is_relative_to(checkout) or str(evidence).startswith(("/run/", "/etc/", "/var/", "/opt/")):
        parser.error("evidence must be a new private directory outside checkout/system paths")
    os.umask(0o077)
    evidence.mkdir(mode=0o700)
    report = {
        "profile": args.profile, "expected_candidate_sha": args.expect_sha,
        "candidate_sha": None, "harness_files_sha256": {
            name: digest(HERE / name) for name in (
                "acceptance-host.py", "acceptance_native_cases.py", "acceptance_worker_drain.py")},
        "verified_gates": [], "pending_gates": ["live upstream", "systemd service sandbox", "Nginx ingress"],
        "non_fixture_requests": "not performed",
    }
    try:
        git_env = {"PATH": os.environ["PATH"], "LANG": "C", "GIT_CONFIG_NOSYSTEM": "1",
                   "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_TERMINAL_PROMPT": "0"}
        # No inherited GIT_* env can change the tree we're looking at.
        report["candidate_sha"] = command(["git", "-C", str(checkout), "rev-parse", "HEAD"], env=git_env)
        if (report["candidate_sha"] != args.expect_sha or
            command(["git", "-C", str(checkout), "status", "--porcelain=v1", "--untracked-files=all"], env=git_env)):
            raise RuntimeError("checkout must be clean and at --expect-sha")
        required = [checkout / (name.split(".")[0] + ".py")
                    for name in CANARY | (ALL if args.profile == "all" else set())
                    if name.startswith("test_")]
        if not all(p.is_file() for p in required):
            raise RuntimeError("selected profile is unsupported by this revision")
        for tool in ("go", "openssl", "git"):
            if not shutil.which(tool):
                raise RuntimeError(f"missing required executable {tool}")
        if args.worker_drain and (not shutil.which("bwrap") or not Path("/usr/bin/python3").is_file()):
            raise RuntimeError("--worker-drain requires bubblewrap and system /usr/bin/python3")
        if os.path.lexists("/run/kivastep-go/chat.sock") or os.path.lexists("/run/kivastep-go-switch/enabled"):
            raise RuntimeError("a production socket/enable path exists; this is not a safe isolation host")
        for table in ("/proc/net/tcp", "/proc/net/tcp6"):
            for row in Path(table).read_text().splitlines()[1:]:
                fields = row.split()
                if fields[3] == "0A" and int(fields[1].rsplit(":", 1)[1], 16) in {80, 443, 8765, 8775}:
                    raise RuntimeError("a conventional live ingress/gateway port is listening; use the isolation host")
        with tempfile.TemporaryDirectory(prefix="ks-ga-", dir="/tmp") as tmp:
            tmp = Path(tmp)
            (tmp / "home").mkdir(mode=0o700)
            try:
                prove_unix(tmp)
            except OSError as exc:
                raise RuntimeError(f"native AF_UNIX/SO_PEERCRED preflight failed: {exc}") from exc
            report["verified_gates"].append("native Linux Unix preflight: 0700 directory/0600 socket/same UID")
            env = {"PATH": os.environ["PATH"], "HOME": str(tmp / "home"), "TMPDIR": str(tmp),
                   "LANG": "C.UTF-8", "TZ": "UTC", "GOTOOLCHAIN": "local", "GOPROXY": "off",
                   "GOSUMDB": "off", "GOWORK": "off", "GOENV": "off", "GOFLAGS": "-mod=readonly",
                   "GOCACHE": str(tmp / "build-cache"), "GOPATH": str(tmp / "gopath")}
            go_dir = checkout / "go-gateway"
            report["go_version"] = command(["go", "version"], cwd=go_dir, env=env)
            report["go_env"] = json.loads(command(
                ["go", "env", "-json", "GOOS", "GOARCH", "GOROOT", "CGO_ENABLED"], cwd=go_dir, env=env))
            report["python_version"] = sys.version.split()[0]
            report["openssl_version"] = command(["openssl", "version"], env=env)
            command(["go", "test", "-race", "-count=1", "-json", "-skip", GO_FIXTURE, "./..."],
                    cwd=go_dir, env=env, log=evidence / "go-tests.jsonl")
            for line in (evidence / "go-tests.jsonl").read_text().splitlines():
                event = json.loads(line)
                if event.get("Action") == "skip" and event.get("Test"):
                    raise RuntimeError("selected Go test skipped: " + event["Test"])
            command(["go", "vet", "./..."], cwd=go_dir, env=env, log=evidence / "go-vet.log")
            flags = ["-trimpath", "-buildvcs=false"]
            report["binary_flags"] = ["CGO_ENABLED=0", *flags]
            prod = evidence / "kivastep-stepplan-worker"
            demo, fixture = tmp / "demo", tmp / "fixtures"
            for name, target in (("kivastep-stepplan-worker", prod), ("kivastep-transport-demo", demo)):
                command(["go", "build", *flags, "-o", str(target), "./cmd/" + name],
                        cwd=go_dir, env={**env, "CGO_ENABLED": "0"}, log=evidence / (name + "-build.log"))
            command(["go", "test", "-c", *flags, "-o", str(fixture), "./chat"],
                    cwd=go_dir, env=env, log=evidence / "fixture-build.log")
            report["binary_sha256"] = {p.name: digest(p) for p in (prod, demo, fixture)}
            report["verified_gates"].append("Go test -race (selected tests none skipped), vet, deterministic build flags")
            env.update(KIVASTEP_TEST_GO_WORKER=str(demo), KIVASTEP_TEST_GO_V2_FIXTURE=str(fixture))
            modules = CANARY | set(POLICIES)
            if args.profile == "all":
                modules |= ALL
                env.update({f"KIVASTEP_TEST_GO_{key}_FIXTURE": str(fixture) for key in MORE_FIXTURES})
            # Never set KIVASTEP_TEST_GO_IPC=tcp-fixture, never seed production credentials.
            command([sys.executable, "-I", "-B", "-W", "error::ResourceWarning", "-c", PYTHON_RUNNER,
                     str(checkout), str(HERE), *sorted(modules)], cwd=checkout, env=env,
                    log=evidence / "python-native.log")
            report["verified_gates"].append("native Python→Unix→Go→fixture TLS selected suites, zero skips; marker/drain")
            if args.worker_drain:
                worker_run = tmp / "worker-run"
                worker_run.mkdir(mode=0o700)
                (worker_run / ".kivastep-acceptance-sentinel").write_bytes(b"fixture\n")
                command(["bwrap", "--unshare-all", "--die-with-parent", "--new-session",
                         "--ro-bind", "/usr", "/usr", "--ro-bind-try", "/lib", "/lib",
                         "--ro-bind-try", "/lib64", "/lib64", "--proc", "/proc", "--dev", "/dev",
                         "--tmpfs", "/run", "--bind", str(worker_run), "/run/kivastep-go",
                         "--ro-bind", str(HERE / "acceptance_worker_drain.py"), "/drain.py",
                         "--ro-bind", str(prod), "/worker", "--chdir", "/", "--",
                         "/usr/bin/python3", "-I", "-B", "/drain.py", "/worker",
                         str(os.stat("/proc/self/ns/net").st_ino)], env=env,
                        log=evidence / "production-binary-drain.log", timeout=30)
                report["verified_gates"].append("exact Go binary isolated: native 0600 and SIGUSR1 1→0→0, SIGTERM drain")
            else:
                report["pending_gates"].append("exact Go binary isolated native drain (--worker-drain)")
        report["result"] = "selected isolation gates passed (not deploy approval)"
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as exc:
        report["result"] = "failed"
        report["error"] = str(exc)
    (evidence / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return int(report["result"] == "failed")


if __name__ == "__main__":
    raise SystemExit(main())
