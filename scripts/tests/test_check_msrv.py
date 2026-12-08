"""Behavior tests for scripts/check-msrv.py."""

import importlib.util
import io
import subprocess
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch


SCRIPT_PATH = Path(__file__).parents[1] / "check-msrv.py"
SPEC = importlib.util.spec_from_file_location("check_msrv", SCRIPT_PATH)
CHECK_MSRV = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(CHECK_MSRV)


def metadata_fixture(*, dependency_msrv="1.95", member_msrv="1.95.0"):
    root_id = "path+file:///workspace#bamboo-agent@0.0.0"
    member_id = "path+file:///workspace/member#member@0.0.0"
    dependency_id = "registry+https://example.invalid#index@1.0.0"
    return {
        "packages": [
            {
                "id": root_id,
                "name": "bamboo-agent",
                "version": "0.0.0",
                "rust_version": "1.95",
            },
            {
                "id": member_id,
                "name": "member",
                "version": "0.0.0",
                "rust_version": member_msrv,
            },
            {
                "id": dependency_id,
                "name": "target-only-dependency",
                "version": "1.0.0",
                "rust_version": dependency_msrv,
            },
        ],
        "workspace_members": [root_id, member_id],
        "resolve": {
            "root": root_id,
            "nodes": [
                {"id": root_id},
                {"id": member_id},
                {"id": dependency_id},
            ],
        },
    }


class AuditMetadataTests(unittest.TestCase):
    def test_accepts_equivalent_workspace_versions_and_full_locked_graph(self):
        errors, declared, workspace_count, resolved_count = CHECK_MSRV.audit_metadata(
            metadata_fixture()
        )

        self.assertEqual(errors, [])
        self.assertEqual(declared, "1.95")
        self.assertEqual(workspace_count, 2)
        self.assertEqual(resolved_count, 3)

    def test_rejects_target_only_dependency_above_declared_msrv(self):
        errors, *_ = CHECK_MSRV.audit_metadata(
            metadata_fixture(dependency_msrv="1.96")
        )

        self.assertEqual(
            errors,
            [
                "target-only-dependency 1.0.0 requires Rust 1.96, "
                "above the declared Rust 1.95"
            ],
        )

    def test_rejects_incoherent_workspace_declaration(self):
        errors, *_ = CHECK_MSRV.audit_metadata(metadata_fixture(member_msrv="1.94"))

        self.assertEqual(
            errors,
            [
                "workspace package member declares Rust 1.94, "
                "but the root package declares Rust 1.95"
            ],
        )


class PreflightTests(unittest.TestCase):
    def test_reports_distinct_failures_and_preserves_cargo_diagnostics(self):
        for diagnostic, category in (
            ("error: cannot update the lock file /workspace/Cargo.lock because --locked was passed",
             "dependency graph rejected"),
            ("error: failed to download from https://index.crates.io/config.json",
             "registry or network failure"),
            ("error: unexpected resolver output", "unclassified Cargo error"),
        ):
            with self.subTest(category=category):
                cargo = subprocess.CompletedProcess([], 101, stderr=diagnostic + "\n")
                output = io.StringIO()
                with patch.object(CHECK_MSRV.subprocess, "run", return_value=cargo), redirect_stderr(output):
                    self.assertEqual(CHECK_MSRV.preflight_locked_graph(), 1)
                self.assertIn(diagnostic, output.getvalue())
                self.assertIn(category, output.getvalue())


if __name__ == "__main__":
    unittest.main()
