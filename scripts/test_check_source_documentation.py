"""Run the source admission command on real Git diffs."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CHECKER = Path(__file__).with_name("check_source_documentation.py").resolve()
OWNED_FIXTURES = (
    "builtin_skills/admission-example/SKILL.md",
    "crates/infra/bamboo-skills/assets/bamboo-manual/references/fixture.md",
    "npm/README.md",
)


class SourceDocumentationTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.repo = Path(temp.name)
        self.git("init", "-q")
        self.git("config", "core.autocrlf", "false")
        self.add("README.md", "Project entry point\n")
        self.add("AGENTS.md", "Work in an isolated checkout.\n")
        self.add("docs/legacy-plan.md", "Existing prose\n")
        self.base = self.save()

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-c", "core.hooksPath=/dev/null", "-c", "user.name=Source Gate Fixture",
             "-c", "user.email=source-gate@example.invalid", *args],
            cwd=self.repo, text=True,
        ).strip()

    def add(self, relative_path, content="Fixture content\n"):
        path = self.repo / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    def save(self):
        self.git("add", "--all")
        self.git("commit", "-qm", "Source gate fixture")
        return self.git("rev-parse", "HEAD")

    def check(self, base=None, candidate="HEAD", pr_head=None):
        args = [sys.executable, "-B", str(CHECKER), base or self.base, candidate]
        if pr_head is not None:
            args += ["--pr-head", pr_head]
        return subprocess.run(args, cwd=self.repo, text=True, capture_output=True, check=False)

    def test_new_plan_audit_and_prose_outside_docs_are_rejected(self):
        files = ("docs/design/implementation-plan.md", "docs/AUDIT.MD",
                 "notes.mdwn", "docs/ROADMAP", "planning/README.md")
        for name in files:
            self.add(name)
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        for name in files:
            self.assertIn(repr(name), result.stderr)
        self.assertIn("File one Issue", result.stderr)

    def test_owning_inputs_contributor_controls_assets_and_legal_are_admitted(self):
        for name in (*OWNED_FIXTURES, ".github/ISSUE_TEMPLATE/bug.md",
                     "docs/evidence/schema.json", "assets/demo.png", "vendor/lib/LICENSE.txt"):
            self.add(name)
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_alternate_agent_instruction_locations_are_rejected(self):
        paths = ("CLAUDE.md", "feature/AGENTS.md", ".cursorrules", ".cursor/rules/dev.mdc",
                 ".agents/skills/extra/SKILL.md", ".codex/rules/project.rules")
        for path in paths:
            self.add(path)
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        for path in paths:
            self.assertIn(repr(path), result.stderr)

    def test_changed_root_instructions_are_bounded_in_utf8_bytes(self):
        self.add("AGENTS.md", "界" * 85 + "a")
        boundary = self.save()
        self.assertEqual(self.check().returncode, 0)
        self.add("AGENTS.md", "界" * 86)
        oversize = self.save()
        result = self.check(base=boundary)
        self.assertEqual(result.returncode, 1)
        self.assertIn("AGENTS.md is 258 bytes", result.stderr)
        self.add("src/ordinary.rs", "pub fn unrelated() {}\n")
        self.save()
        self.assertEqual(self.check(base=oversize).returncode, 0)

    def test_removing_the_root_instructions_fails(self):
        (self.repo / "AGENTS.md").unlink()
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn("regular tracked file", result.stderr)

    @unittest.skipUnless(os.name == "posix", "requires symlink support")
    def test_root_instructions_cannot_be_a_symlink(self):
        (self.repo / "AGENTS.md").unlink()
        (self.repo / "AGENTS.md").symlink_to("README.md")
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn("regular tracked file", result.stderr)

    def test_renamed_or_copied_prose_uses_the_destination(self):
        (self.repo / "docs/legacy-plan.md").rename(self.repo / "docs/new-plan.md")
        self.add("copy.md", (self.repo / "README.md").read_text(encoding="utf-8"))
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("'docs/new-plan.md'", result.stderr)
        self.assertIn("'copy.md'", result.stderr)

    def test_amending_existing_text_and_retiring_prose_are_allowed(self):
        self.add("README.md", "Updated entry point\n")
        (self.repo / "docs/legacy-plan.md").unlink()
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_integration_merge_binds_the_batch_head_and_checks_all_members(self):
        self.add("src/first.rs")
        first = self.save()
        self.git("checkout", "-q", "--detach", self.base)
        self.add("docs/hidden-plan.md")
        second = self.save()
        self.git("merge", "-q", "--no-ff", "--no-edit", first)
        tree = self.git("rev-parse", "HEAD^{tree}")
        batch = self.git("commit-tree", tree, "-p", self.base, "-p", first, "-p", second, "-m", "batch")
        merged = self.git("commit-tree", tree, "-p", self.base, "-p", batch, "-m", "dev merge")
        for member in (first, second):
            result = self.check(candidate=merged, pr_head=member)
            self.assertIn("does not match", result.stderr)
        result = self.check(candidate=merged, pr_head=batch)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("docs/hidden-plan.md", result.stderr)

    def test_stale_event_base_at_checkout_depth_two_requires_fresh_validation(self):
        self.add("src/base.rs")
        actual_base = self.save()
        self.add("src/feature.rs")
        head = self.save()
        self.git("checkout", "-q", "--detach", actual_base)
        self.git("merge", "-q", "--no-ff", "--no-edit", head)
        source = self.repo
        self.repo = source / "checkout"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("fetch", "-q", "--depth=2", source.as_uri(), "HEAD")
        self.git("checkout", "-q", "--detach", "FETCH_HEAD")
        rejected = self.check(pr_head=head)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("Stale PR event base.", rejected.stderr)
        self.assertNotIn("Git exit 128", rejected.stderr)
        self.assertEqual(self.check(base=actual_base, pr_head=head).returncode, 0)
        self.assertNotEqual(self.check(base=actual_base, pr_head=actual_base).returncode, 0)

    def test_exact_merge_and_event_head_are_bound(self):
        self.add("src/check.rs")
        pr_head = self.save()
        self.git("checkout", "-q", "--detach", self.base)
        self.git("merge", "-q", "--no-ff", "--no-edit", pr_head)
        result = self.check(pr_head=pr_head)
        self.assertEqual(result.returncode, 0, result.stderr)
        result = self.check(pr_head=self.base)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match", result.stderr)

    @unittest.skipUnless(os.name == "posix", "requires a Git path containing a newline")
    def test_git_paths_are_parsed_and_logged_without_splitting_on_newlines(self):
        name = "docs/plan\nfollow-up.md"
        self.add(name)
        self.save()
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(repr(name), result.stderr)


if __name__ == "__main__":
    unittest.main()
