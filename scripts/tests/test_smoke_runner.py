import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "real-cri-smoke.sh"


class SmokeRunnerTests(unittest.TestCase):
    def run_mode(self, uid, mode, overrides=None):
        with tempfile.TemporaryDirectory() as directory:
            tools = Path(directory)
            for name in (
                "systemd-run", "unshare", "nsenter", "cat", "containerd", "ctr",
                "runc", "node", "gcc", "tar", "busybox", "ip", "mount", "realpath",
                "iptables", "iptables-save", "iptables-restore", "ip6tables", "ip6tables-save",
                "ip6tables-restore", "sysctl", "openssl",
            ):
                path = tools / name
                path.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
                path.chmod(0o755)
            identity = tools / "id"
            identity.write_text(f"#!/bin/sh\necho {uid}\n")
            identity.chmod(0o755)
            env = {key: value for key, value in os.environ.items() if not key.startswith("KUBERNETES_SMOKE_")}
            env["PATH"] = f"{directory}:/usr/bin:/bin"
            env["KUBERNETES_SMOKE_PRIVILEGED"] = mode
            env.update(overrides or {})
            return subprocess.run(
                ["/bin/bash", str(SCRIPT)], env=env, text=True, capture_output=True, check=False
            )

    def test_privileged_mode_requires_root(self):
        result = self.run_mode(1000, "true")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires root", result.stderr)

    def test_root_requires_explicit_opt_in(self):
        result = self.run_mode(0, "false")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("regular Linux user", result.stderr)

    def test_scope_matches_selected_mode(self):
        root = self.run_mode(0, "true")
        user = self.run_mode(1000, "false")
        self.assertEqual(root.returncode, 0, root.stderr)
        self.assertEqual(user.returncode, 0, user.stderr)
        self.assertIn("--scope", root.stdout)
        self.assertNotIn("--user", root.stdout)
        self.assertIn("--user", user.stdout)

    def test_invalid_mode_is_rejected(self):
        result = self.run_mode(1000, "invalid")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must be true or false", result.stderr)

    def test_snapshotter_is_validated_before_starting_the_scope(self):
        result = self.run_mode(0, "true", {"KUBERNETES_SMOKE_SNAPSHOTTER": "unknown"})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must be native or overlayfs", result.stderr)
        for snapshotter in ("native", "overlayfs"):
            result = self.run_mode(0, "true", {"KUBERNETES_SMOKE_SNAPSHOTTER": snapshotter})
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_parallel_execution_validates_binaries_and_process_count(self):
        settings = {
            "KUBERNETES_SMOKE_CLUSTER": "true",
            "KUBERNETES_SMOKE_MULTINODE": "true",
            "KUBERNETES_SMOKE_CNI_BIN_DIR": "/tmp",
            "KUBERNETES_SMOKE_E2E_BINARY": "/bin/true",
            "KUBERNETES_SMOKE_GINKGO_BINARY": "/bin/true",
        }
        valid = self.run_mode(0, "true", settings)
        self.assertEqual(valid.returncode, 0, valid.stderr)
        invalid_count = self.run_mode(0, "true", {**settings, "KUBERNETES_SMOKE_E2E_PROCS": "0"})
        self.assertNotEqual(invalid_count.returncode, 0)
        self.assertIn("positive integer", invalid_count.stderr)
        missing = self.run_mode(0, "true", {**settings, "KUBERNETES_SMOKE_GINKGO_BINARY": "/missing-ginkgo"})
        self.assertNotEqual(missing.returncode, 0)
        self.assertIn("Executable upstream", missing.stderr)


if __name__ == "__main__":
    unittest.main()
