"""Exercise Pages production and promotion with small archives and intercepted reads."""

from copy import deepcopy
from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import zipfile

import docs_deploy as deploy
import docs_site as site

MAIN, CUT, HEAD, TREE, TESTED, BASE, DEV = [c * 40 for c in "abcdef0"]
SOURCE = dict(GITHUB_REPOSITORY=deploy.REPO, GITHUB_SHA=TESTED, GITHUB_RUN_ID="123",
              GITHUB_RUN_ATTEMPT="1", PR_NUMBER="29", PR_HEAD_SHA=HEAD, tree=TREE)


def pr(base, parent, merge, ref, head):
    return dict(number=29, merged_at="2026-12-18T15:00:00Z", merge_commit_sha=merge,
                base=dict(ref=base, sha=parent),
                head=dict(ref=ref, sha=head, repo=dict(full_name=deploy.REPO)))


class PagesArchive(unittest.TestCase):
    def test_manifest_rejects_aliases_and_file_directory_collisions(self):
        for name in ("./entry", "a//b", ".hidden", "a/../b", "/abs", "entry/subpage"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                list(site.pages_members({"entry", name}))

    def test_tar_matches_pages_directory_and_entry_paths(self):
        with TemporaryDirectory() as root:
            doc, out = Path(root) / "doc", Path(root) / "out"
            nested = "bamboo_agent/" + "module_" * 15
            (doc / nested).mkdir(parents=True)
            (doc / nested / "index.html").write_bytes(b"nested")
            (doc / "bamboo_agent/index.html").write_bytes(b"entry")
            (doc / ".hidden").write_bytes(b"hidden")
            site.package(doc, out, SOURCE)
            archive = out / site.TAR
            # Check the actual wire names, independently of the Python verifier.
            listing = subprocess.check_output(["tar", "-tf", archive], text=True).splitlines()
            self.assertEqual(listing, [
                "./", "./" + site.SOURCE, "./bamboo_agent/", "./bamboo_agent/index.html",
                f"./{nested}/", f"./{nested}/index.html", "./index.html",
            ])
            for name, content in (("index.html", site.REDIRECT), ("bamboo_agent/index.html", b"entry"),
                                  (f"{nested}/index.html", b"nested")):
                self.assertEqual(subprocess.check_output(["tar", "-xOf", archive, "./" + name]), content)
            site.verify(archive, SOURCE)


class Docs(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.out = self.root / "output"
        self.archive = self.out / site.TAR
        self.receipt = self.out / site.RECEIPT
        self.transport = self.root / "site.zip"
        doc = self.root / "doc"
        (doc / "bamboo_agent").mkdir(parents=True)
        (doc / "bamboo_agent/index.html").write_bytes(b"original")
        (doc / ".rustdoc_fingerprint.json").write_bytes(b"hidden")
        site.package(doc, self.out, SOURCE)
        with zipfile.ZipFile(self.transport, "w", compression=zipfile.ZIP_DEFLATED) as z:
            for path in [self.archive, self.receipt]:
                z.write(path, path.name)
        self.main = pr("main", BASE, MAIN, "release/" + CUT, CUT)
        self.feature = pr("dev", DEV, CUT, "feature/example", HEAD)
        self.run = dict(id=123, run_attempt=2, head_sha=HEAD, event="pull_request", conclusion="success",
                        run_started_at="2026-12-18T14:30:00Z",
                        status="completed", path=".github/workflows/ci.yml", head_branch="feature/example",
                        repository=dict(full_name=deploy.REPO), workflow_id=10, check_suite_id=11,
                        head_repository=dict(full_name=deploy.REPO), updated_at="2026-12-18T14:59:00Z")
        self.publication = dict(
            completed=True, version="2026.12.4", identity=dict(repository=deploy.REPO, sourceRevision=CUT),
            validation=dict(kind="bamboo-frozen-dev-release/v1", repository=deploy.REPO, sourceRevision=CUT,
                            cutRevision=CUT, releaseHead=CUT, baseRevision=DEV, featurePr=29, sourceTree=TREE,
                            validatedRevision=TESTED, ciRun=deepcopy(self.run)))
        self.asset = dict(id=49, name="release-provenance.json", state="uploaded")
        self.freeze()
        self.artifact = dict(id=777, name="documentation-123-1", expired=False,
                             size_in_bytes=self.transport.stat().st_size,
                             digest="sha256:" + site.file_hash(self.transport),
                             created_at="2026-12-18T14:01:00Z", workflow_run=dict(id=123, head_sha=HEAD))
        self.direct = deepcopy(self.artifact)
        retained = dict(number=6, name="Retain the exact feature documentation site", conclusion="success",
                        started_at="2026-12-18T13:59:00Z", completed_at="2026-12-18T14:00:00Z")
        self.step = dict(number=7, name="Upload feature documentation site", conclusion="success",
                         started_at="2026-12-18T14:00:00Z", completed_at="2026-12-18T14:02:00Z")
        self.job = dict(id=901, run_id=123, run_attempt=1, head_sha=HEAD, conclusion="success",
                        runner_id=40, started_at="2026-12-18T13:55:00Z",
                        name="Documentation", completed_at="2026-12-18T14:05:00Z", steps=[retained, self.step])
        self.original = deepcopy(self.job)
        self.first = {**self.run, "run_attempt": 1, "conclusion": "failure",
                      "run_started_at": "2026-12-18T13:50:00Z", "updated_at": "2026-12-18T14:20:00Z"}
        self.merge = dict(sha=TESTED, tree=dict(sha=TREE), parents=[dict(sha=DEV), dict(sha=HEAD)])
        self.branch = dict(protected=True, commit=dict(sha=MAIN))
        self.artifacts = dict(total_count=1, artifacts=[self.artifact])
        self.routes = {
            "branches/main": self.branch,
            f"commits/{MAIN}/pulls?per_page=100": [self.main],
            f"commits/{CUT}/pulls?per_page=100": [self.feature],
            "releases?per_page=100": [dict(tag_name="v2026.12.4", target_commitish=CUT, assets=[self.asset],
                                          draft=False, prerelease=False, published_at="2026-12-18T16:00:00Z")],
            "git/ref/tags/v2026.12.4": dict(object=dict(type="commit", sha=CUT)),
            "actions/runs/123": self.run,
            "actions/runs/123/attempts/1": self.first,
            "actions/runs/123/attempts/1/jobs?per_page=100": dict(total_count=1, jobs=[self.original]),
            "actions/runs/456": {**self.run, "id": 456},
            "actions/runs/123/artifacts?per_page=100": self.artifacts,
            "actions/artifacts/777": self.direct,
            "actions/runs/123/jobs?filter=latest&per_page=100": dict(total_count=1, jobs=[self.job]),
            f"git/commits/{TESTED}": self.merge,
        }
        self.git = {
            ("rev-parse", "HEAD"): MAIN,
            ("show", "-s", "--format=%P", MAIN): BASE + " " + CUT,
            ("show", "-s", "--format=%P", CUT): DEV + " " + HEAD,
            ("rev-parse", CUT + "^{tree}"): TREE,
            ("rev-parse", MAIN + "^{tree}"): TREE,
        }
        self.log = (f"timestamp Rustdoc source {TESTED}\n"
                    f"timestamp SHA256 digest of uploaded artifact is {self.artifact['digest'][7:]}\n"
                    "timestamp Artifact documentation-123-1 successfully finalized. Artifact ID 777\n")
        env = dict(GITHUB_REPOSITORY=deploy.REPO, GITHUB_EVENT_NAME="push", GITHUB_REF_PROTECTED="true",
                   GITHUB_REF="refs/heads/main", GITHUB_SHA=MAIN, GITHUB_WORKFLOW_SHA=MAIN,
                   RUNNER_TEMP=temp.name)
        for mock in (patch.dict(os.environ, env), patch.object(deploy, "git", lambda *args: self.git[args]),
                     patch.object(deploy, "api", self.routes.__getitem__),
                     patch.object(deploy.subprocess, "check_output", self.job_log),
                     patch.object(deploy.subprocess, "run", self.download)):
            mock.start()
            self.addCleanup(mock.stop)

    def freeze(self):
        self.frozen = json.dumps(self.publication).encode()
        self.asset.update(size=len(self.frozen), digest="sha256:" + hashlib.sha256(self.frozen).hexdigest())

    def job_log(self, args, timeout):
        self.assertEqual(args[:4], ["gh", "api", "--hostname", "github.com"])
        if args[4] == f"repos/{deploy.REPO}/releases/assets/49":
            self.assertEqual(args[5:], ["-H", "Accept: application/octet-stream", "--allow-escape-sequences"])
            return self.frozen
        self.assertEqual(args[5:], ["-H", "X-GitHub-Api-Version: 2026-03-10", "--allow-escape-sequences"])
        route = f"repos/{deploy.REPO}/actions/jobs/901/steps/"
        if args[4] == route + "6/logs":
            return self.log.splitlines()[0].encode("utf-8-sig")
        self.assertEqual(args[4], route + "7/logs")
        return self.log.split("\n", 1)[1].encode("utf-8-sig")

    def download(self, args, stdout, check, timeout):
        self.assertTrue(check)
        self.assertEqual(args, ["gh", "api", "--hostname", "github.com",
                                f"repos/{deploy.REPO}/actions/artifacts/777/zip", "--allow-escape-sequences"])
        stdout.write(self.transport.read_bytes())

    def test_batch_documents_use_the_direct_parent_only(self):
        others = self.routes[f"commits/{CUT}/pulls?per_page=100"]
        others.append(pr("dev", DEV, CUT, "feature/member", "7" * 40))
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            deploy.promotion(MAIN)
        self.feature["head"]["ref"] = "bamboo/batch/" + "a" * 64
        self.git[("show", "-s", "--format=%P", HEAD)] = " ".join([DEV, "7" * 40, "8" * 40])
        self.assertEqual(deploy.promotion(MAIN)[0], self.feature)
        others.append(pr("dev", DEV, CUT, "feature/unrelated", "9" * 40))
        with self.assertRaisesRegex(ValueError, "Unrelated"):
            deploy.promotion(MAIN)
        others.pop()
        others.append(deepcopy(self.feature))
        with self.assertRaisesRegex(ValueError, "Expected one"):
            deploy.promotion(MAIN)

    def test_exact_tar_from_original_attempt_survives_later_partial_rerun(self):
        # Actions presents a synthetic job for the reused execution in the latest attempt.
        self.job.update(id=903, run_attempt=2)
        deploy.main("stage")
        transferred = self.root / "accepted-docs" / site.TAR
        self.assertEqual(transferred.read_bytes(), self.archive.read_bytes())
        deploy.main("recheck")
        transferred.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            deploy.main("recheck")

    def test_old_main_and_unprotected_or_non_push_sources(self):
        for key, value in [("GITHUB_REF_PROTECTED", "false"), ("GITHUB_EVENT_NAME", "pull_request"),
                           ("GITHUB_REF", "refs/heads/dev"), ("GITHUB_WORKFLOW_SHA", CUT)]:
            with self.subTest(key=key), patch.dict(os.environ, {key: value}), self.assertRaises(ValueError):
                deploy.main("stage")
        self.branch["commit"]["sha"] = BASE
        with self.assertRaisesRegex(ValueError, "current protected"):
            deploy.main("stage")

    def test_changed_main_after_transfer(self):
        deploy.main("stage")
        self.branch["commit"]["sha"] = BASE
        with self.assertRaisesRegex(ValueError, "current protected"):
            deploy.main("recheck")

    def test_only_published_run_snapshot_and_physical_attempt_are_eligible(self):
        self.assertEqual(deploy.locate(MAIN)["source"], SOURCE)
        with patch.dict(self.run, id=456), self.assertRaisesRegex(ValueError, "CI identity"):
            deploy.locate(MAIN)
        with patch.dict(self.run, run_attempt=3), self.assertRaisesRegex(ValueError, "CI identity"):
            deploy.locate(MAIN)
        with patch.dict(self.run, run_started_at="2026-12-18T13:40:00Z"), \
                patch.dict(self.job, run_attempt=2), self.assertRaises(ValueError):
            deploy.locate(MAIN)  # The new upload is missing, only the earlier one remains.
        self.publication["validation"]["validatedRevision"] = BASE
        self.freeze()
        with self.assertRaisesRegex(ValueError, "tested feature merge"):
            deploy.locate(MAIN)
        self.frozen += b" "
        with self.assertRaisesRegex(ValueError, "provenance"):
            deploy.locate(MAIN)

    def test_reused_job_needs_an_exact_original(self):
        self.job.update(id=903, run_attempt=2)
        for record, updates in [
            (self.original, dict(runner_id=99)), (self.original, dict(conclusion="failure")),
            (self.original, dict(completed_at="2026-12-18T14:05:01Z")),
            (self.original["steps"][1], dict(started_at="2026-12-18T14:00:01Z")),
            (self.first, dict(head_sha=BASE)), (self.first, dict(run_started_at="2026-12-18T14:01:00Z")),
            (self.first, dict(check_suite_id=10)), (self.run, dict(run_started_at="2026-12-18T14:01:00Z")),
        ]:
            with self.subTest(change=updates), patch.dict(record, updates), self.assertRaises(ValueError):
                deploy.locate(MAIN)

    def test_full_rebuild_owns_the_current_attempt(self):
        self.job.update(id=903, run_attempt=2)
        self.run.update(run_started_at="2026-12-18T13:40:00Z")
        self.assertEqual(deploy.physical_job(self.run)["id"], 903)
        with self.assertRaises(ValueError):
            deploy.locate(MAIN)  # Attempt 1's receipt cannot replace the rebuilt site.

    def test_changed_promotion_or_original_evidence(self):
        for record, updates in [
            (self.branch, dict(protected=False)), (self.main["head"], dict(ref="feature/other")),
            (self.main["head"], dict(sha=HEAD)), (self.feature["base"], dict(ref="main")),
            (self.run, dict(conclusion="failure")), (self.run, dict(updated_at="2026-12-19T00:00:00Z")),
            (self.artifacts, dict(artifacts=[], total_count=0)), (self.artifacts, dict(total_count=101)),
            (self.artifacts, dict(artifacts=[self.artifact] * 2, total_count=2)),
            (self.direct, dict(id=778)), (self.direct, dict(expired=True)),
            (self.step, dict(conclusion="skipped")), (self.step, dict(completed_at="2026-12-18T14:00:20Z")),
            (self.job, dict(run_attempt=3)), (self.job, dict(conclusion="failure")),
            (self.merge, dict(parents=[])), (self.merge["tree"], dict(sha=HEAD)),
            (self.git, {("rev-parse", MAIN + "^{tree}"): BASE}),
        ]:
            with self.subTest(change=updates), patch.dict(record, updates), self.assertRaises(ValueError):
                deploy.locate(MAIN)
        self.log = self.log.replace("ID 777", "ID 778")
        with self.assertRaisesRegex(ValueError, "identity changed"):
            deploy.locate(MAIN)

    def test_receipt_binds_all_source_fields_and_configuration(self):
        for field in SOURCE:
            with self.subTest(field=field), self.assertRaises(ValueError):
                site.verify(self.archive, {**SOURCE, field: "changed"})
        with patch.object(site, "configuration", return_value={}), self.assertRaises(ValueError):
            site.verify(self.archive, SOURCE)

    def test_wrong_archive_digest_and_extra_zip_paths(self):
        with zipfile.ZipFile(self.transport, "a") as z:
            z.writestr("../bad", b"invalid")
        with self.assertRaisesRegex(ValueError, "transport"):
            deploy.main("stage")
        with self.assertRaisesRegex(ValueError, "transport"):
            site.unpack(self.transport, self.root, SOURCE)

    def test_tar_paths_types_contents_and_duplicates(self):
        receipt = json.loads(self.receipt.read_bytes())
        with tarfile.open(self.archive) as tar:
            entries = [(m, tar.extractfile(m).read() if m.isfile() else b"") for m in tar]
        root, metadata, directory, page, redirect = entries

        def changed(entry, **updates):
            item, data = deepcopy(entry)
            for field, value in updates.items():
                setattr(item, field, value)
            return item, data

        cases = {
            "legacy flat archive": [changed(e, name=e[0].name[2:]) for e in (metadata, page, redirect)],
            "missing root": entries[1:],
            "missing directory": [root, metadata, page, redirect],
            "late directory": [root, metadata, page, directory, redirect],
            "duplicate directory": [root, metadata, directory, directory, page, redirect],
            "directory mode": [root, metadata, changed(directory, mode=0o777), page, redirect],
            "directory link": [root, metadata, changed(directory, type=tarfile.SYMTYPE, linkname=".."), page, redirect],
            "traversal": [root, metadata, directory, changed(page, name="./../escape"), redirect],
            "prefix": [root, metadata, directory, changed(page, name="bamboo_agent/index.html"), redirect],
            "hard link": [root, metadata, directory, changed(page, type=tarfile.LNKTYPE, linkname="./index.html"), redirect],
            "content": [root, metadata, directory, (page[0], b"tampered"), redirect],
            "duplicate file": entries + [redirect],
            "extra directory": entries + [changed(directory, name="./extra")],
        }
        for case, members in cases.items():
            with self.subTest(case=case):
                with tarfile.open(self.archive, "w", format=tarfile.GNU_FORMAT) as tar:
                    for item, content in members:
                        tar.addfile(item, BytesIO(content))
                receipt["sha256"] = site.file_hash(self.archive)
                self.receipt.write_text(json.dumps(receipt))
                with self.assertRaises(ValueError):
                    site.verify(self.archive, SOURCE)


if __name__ == "__main__":
    unittest.main()
