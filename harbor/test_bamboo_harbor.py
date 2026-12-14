"""Offline contract tests for the Harbor ACP launcher."""

import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import bamboo_harbor as agent


class LauncherTests(unittest.TestCase):
    def test_manifest_runs_pinned_release(self):
        manifest = json.loads(Path(agent.__file__).with_name("harbor-agent.json").read_text())
        self.assertEqual(manifest["runtime"]["entrypoint"], ["python", "-I", "bamboo_harbor.py"])
        self.assertEqual(manifest["protocol"], "acp")
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
            "HOSTED_INFERENCE_URL": "https://relay.example/v1",
            "HOSTED_INFERENCE_TOKEN": "test-token",
            "ACP_RUNNER_REQUESTED_MODEL": "provider/model",
        }, clear=True), patch.object(agent.tempfile, "mkdtemp", return_value=tmp), \
                patch.object(agent, "install", return_value=Path(tmp) / "bamboo"), \
                patch.object(os, "execve") as execute:
            agent.main()
            binary, argv, env = execute.call_args.args
            self.assertEqual(argv[:2], [str(binary), "acp"])
            self.assertEqual(argv[argv.index("--model") + 1], "openai:provider/model")
            self.assertEqual(env["BAMBOO_OPENAI_API_KEY"], "test-token")
            self.assertEqual(env["BAMBOO_OPENAI_BASE_URL"], "https://relay.example/v1")
            self.assertNotIn("HOSTED_INFERENCE_TOKEN", env)
            self.assertNotIn("test-token", argv)

    def test_direct_and_local_credentials(self):
        env = dict(HOSTED_INFERENCE_TOKEN="test", ACP_RUNNER_REQUESTED_MODEL="openai/model")
        self.assertEqual(agent.configure(env), "model")
        self.assertNotIn("BAMBOO_OPENAI_BASE_URL", env)
        env = dict(BAMBOO_OPENAI_API_KEY="test", BAMBOO_OPENAI_MODEL="model")
        self.assertEqual(agent.configure(env), "model")

    def test_missing_configuration(self):
        for env in [{}, {"BAMBOO_OPENAI_MODEL": "model"},
                    {"ACP_RUNNER_REQUESTED_MODEL": "vendor/model", "HOSTED_INFERENCE_TOKEN": "test"}]:
            with self.assertRaises(ValueError):
                agent.configure(env)

    def test_hosted_credentials_cannot_mix_with_local_endpoint_or_key(self):
        env = dict(HOSTED_INFERENCE_TOKEN="hosted", ACP_RUNNER_REQUESTED_MODEL="openai/model",
                   BAMBOO_OPENAI_BASE_URL="https://local.example", BAMBOO_OPENAI_API_KEY="local")
        self.assertEqual(agent.configure(env), "model")
        self.assertNotIn("BAMBOO_OPENAI_BASE_URL", env)
        self.assertEqual(env["BAMBOO_OPENAI_API_KEY"], "hosted")
        with self.assertRaises(ValueError):
            agent.configure(dict(HOSTED_INFERENCE_URL="https://relay.example",
                                 BAMBOO_OPENAI_API_KEY="local", BAMBOO_OPENAI_MODEL="model"))

    @patch.object(agent.platform, "system", return_value="Linux")
    @patch.object(agent.platform, "machine", return_value="x86_64")
    def test_sha_before_exec(self, *_):
        data = b"fake"
        for valid in (False, True):
            with tempfile.TemporaryDirectory() as tmp, \
                    patch.object(agent, "urlopen", return_value=io.BytesIO(gzip.compress(data))) as request, \
                    patch.dict(agent.DIGESTS, x86_64=hashlib.sha256(data).hexdigest() if valid else "bad"):
                if valid:
                    self.assertEqual(agent.install(Path(tmp)).read_bytes(), data)
                else:
                    with self.assertRaisesRegex(RuntimeError, "SHA-256"):
                        agent.install(Path(tmp))
                self.assertEqual(os.access(Path(tmp) / "bamboo", os.X_OK), valid)
                self.assertIn(f"/v{agent.VERSION}/bamboo-x86_64-", request.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
