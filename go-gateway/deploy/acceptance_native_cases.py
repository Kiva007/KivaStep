"""Additional host gate; imports source only after runner pins the checkout."""
import os
import signal
import stat
import threading
from unittest.mock import patch

import gateway
import stepfun_worker
from test_go_chat_worker import CanaryV2Parity, KEY, ROTATED_KEY


class NativeCanaryControls(CanaryV2Parity):
    def test_native_mode_selective_rejection(self):
        with self.phase(True, "normal", v2=True) as (_, _, _, upstream, _worker):
            private = upstream.marker.parent
            address = private / "go.sock"
            self.assertEqual(stat.S_IMODE(private.stat().st_mode), 0o700)
            self.assertTrue(stat.S_ISSOCK(address.stat().st_mode))
            self.assertEqual(stat.S_IMODE(address.stat().st_mode), 0o600)
            self.assertEqual(private.stat().st_uid, os.geteuid())
            self.assertEqual(address.stat().st_uid, os.geteuid())
            with stepfun_worker._connect(str(address)):
                pass    # production peer-credential check, no operation
            try:
                address.chmod(0o666)
                with self.assertRaises(stepfun_worker.GoWorkerFailure):
                    stepfun_worker._connect(str(address))
                address.chmod(0o600)
                private.chmod(0o755)
                with self.assertRaises(stepfun_worker.GoWorkerFailure):
                    stepfun_worker._connect(str(address))
            finally:
                private.chmod(0o700)
                address.chmod(0o600)

    def test_python_marker_and_signal_drain(self):
        with self.phase(True, "normal", v2=True, patch_probes=True) as (app, member, token, upstream, _):
            def selected():
                return app._go_worker_selected_active

            # The fixture config is same-user rather than root-owned. The
            # actual reporter and Python admission/work counters are unpatched.
            observed = []
            notified = threading.Event()
            actual_write = os.write

            def capture(fd, b):
                if fd == 2 and b.startswith(b"go_worker_selected_active="):
                    observed.append(b)
                    notified.set()
                    return len(b)
                return actual_write(fd, b)

            def report(expected):
                notified.clear()
                os.kill(os.getpid(), signal.SIGUSR1)
                self.assertTrue(notified.wait(2), "missing Python SIGUSR1 report")
                self.assertEqual(observed[-1], f"go_worker_selected_active={expected}\n".encode())

            def work():
                try:
                    first.append(self.request_complete(app, token))
                except Exception as exc:
                    first.append(exc)

            first = []
            upstream.auth_file.write_text(ROTATED_KEY)
            before_dispatch, resume_dispatch = threading.Event(), threading.Event()

            def snapshot(key):
                if key == ROTATED_KEY and not before_dispatch.is_set():
                    before_dispatch.set()
                    if not resume_dispatch.wait(3):
                        raise AssertionError("drain test failed to release admitted request")
                return {"state": "known", "observed_at_ms": 1, "buckets": []}

            with (patch.object(gateway.os, "write", side_effect=capture),
                  patch.object(gateway, "_probe_quota_snapshot", side_effect=snapshot)):

                old_handler = signal.getsignal(signal.SIGUSR1)
                app.install_go_worker_drain_reporter()
                request = threading.Thread(target=work, daemon=True)
                request.start()
                try:
                    self.assertTrue(before_dispatch.wait(1), "did not select Go before quota probe")
                    self.assertEqual(len(upstream.arrivals), 0)
                    self.assertEqual(selected(), 1)
                    upstream.marker.unlink()
                    report(1)
                    upstream.auth_file.write_text(KEY)
                    self.assertEqual(self.request_complete(app, token)[0], 200)
                    self.assertEqual(selected(), 1)
                    resume_dispatch.set()
                    request.join(2)
                    self.assertFalse(request.is_alive())
                    self.assertEqual(first[0][0], 200)
                    report(0)
                    report(0)
                    self.assertEqual(len(upstream.arrivals), 2)
                finally:
                    resume_dispatch.set()
                    request.join(2)
                    signal.signal(signal.SIGUSR1, old_handler)
