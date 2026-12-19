"""Linux smoke tests for the separate task worker transport."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "evaluation_shell.py"
CLIENT = """
import runpy, sys
launch = runpy.run_path(sys.argv[1])["launch"]
sys.exit(launch(*sys.argv[2:]))
"""


@unittest.skipUnless(sys.platform == "linux", "Linux evaluation worker")
class EvaluationTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.cwd = Path(work.name)
        self.socket = self.cwd / "shell"
        self.server = subprocess.Popen(
            [sys.executable, "-I", "-c",
             "import runpy, sys; runpy.run_path(sys.argv[1])['serve'](sys.argv[2])",
             SCRIPT, self.socket],
            env={"PATH": "/usr/bin:/bin", "WORKER": "yes"},
        )
        self.addCleanup(self.stop)
        for _ in range(100):
            if self.socket.is_socket():
                return
            time.sleep(0.02)
        self.fail("worker did not start")

    def stop(self):
        self.server.terminate()
        self.server.wait(timeout=5)

    def launch(self, command, service=False):
        return subprocess.Popen(
            [sys.executable, "-I", "-c", CLIENT, SCRIPT, self.socket, self.cwd, command],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env={"BAMBOO_INPUT_COPY": "copy", "PRIVATE": "secret",
                 "BAMBOO_EVALUATION_SERVICE": "1" if service else "0"},
        )

    def test_stdio_cwd_and_environment(self):
        with self.launch('read a; echo "$a $WORKER $BAMBOO_INPUT_COPY ${PRIVATE-unset}"; pwd >&2; exit 7') as proc:
            out, err = proc.communicate(b"hello\n", timeout=5)
            self.assertEqual(proc.returncode, 7)
            self.assertEqual(out, b"hello yes copy unset\n")
            self.assertEqual(err.strip(), os.fsencode(self.cwd))

    def test_predicate_mismatch_is_distinct_from_transport_failure(self):
        with self.launch("test -f missing") as proc:
            proc.communicate(timeout=5)
            self.assertEqual(proc.returncode, 1)

    def test_worker_loss_has_no_fallback(self):
        self.stop()
        with self.launch("touch leaked") as proc:
            _, err = proc.communicate(timeout=5)
            self.assertEqual(proc.returncode, 125)
            self.assertNotIn(b"leaked", err)
        self.assertFalse((self.cwd / "leaked").exists())

    def test_success_stops_background_job(self):
        with self.launch("(sleep 1; touch late) </dev/null >/dev/null 2>&1 &") as proc:
            proc.communicate(timeout=5)
            self.assertEqual(proc.returncode, 0)
            time.sleep(1.2)
            self.assertFalse((self.cwd / "late").exists())

    def test_only_successful_service_preserves_group(self):
        for code in [0, 1]:
            command = f"(sleep 1; touch service{code}) </dev/null >/dev/null 2>&1 & exit {code}"
            with self.launch(command, service=True) as proc:
                proc.communicate(timeout=5)
                self.assertEqual(proc.returncode, code)
        time.sleep(1.2)
        self.assertTrue((self.cwd / "service0").exists())
        self.assertFalse((self.cwd / "service1").exists())

    def test_disconnect_stops_group(self):
        with self.launch("echo ready; sleep 1; touch late") as proc:
            import select
            self.assertTrue(select.select([proc.stdout], [], [], 5)[0])
            self.assertEqual(proc.stdout.readline(), b"ready\n")
            proc.kill()
            proc.wait(timeout=2)
            time.sleep(1.2)
            self.assertFalse((self.cwd / "late").exists())


if __name__ == "__main__":
    unittest.main()
