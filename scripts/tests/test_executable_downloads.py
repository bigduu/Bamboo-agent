import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
from threading import Barrier, Lock
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().parents[1] / 'executable-downloads.py'
spec = importlib.util.spec_from_file_location('executable_downloads', SCRIPT)
downloads = importlib.util.module_from_spec(spec)
spec.loader.exec_module(downloads)


class ExecutableDownloadsTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.output = self.root / 'downloads'
        self.binding = {'kind': downloads.KIND, 'version': '2026.12.2',
                        'sourceRevision': 'a' * 40, 'bambooManifestSha256': 'b' * 64}
        self.payloads = {index: target.encode() * 4096 for index, target in enumerate(downloads.TARGETS, 1)}
        self.originals = {target: {'id': index, 'size': len(self.payloads[index]),
                                   'sha256': hashlib.sha256(self.payloads[index]).hexdigest()}
                          for index, target in enumerate(downloads.TARGETS, 1)}

    def assemble(self, output):
        return downloads.assemble(output, self.binding, self.originals,
                                  lambda asset_id, path: path.write_bytes(self.payloads[asset_id]))

    def test_each_archive_is_a_deterministic_copy_of_its_published_executable(self):
        digest = self.assemble(self.output)
        self.assertEqual(digest, self.assemble(self.root / 'repeat'))
        manifest = (self.output / downloads.MANIFEST).read_bytes()
        for record in downloads.validate_manifest(manifest, self.binding):
            original = self.originals[record['target']]
            compressed = (self.output / record['assetName']).read_bytes()
            self.assertEqual(gzip.decompress(compressed), self.payloads[original['id']])
            self.assertEqual(record['archive']['sha256'], hashlib.sha256(compressed).hexdigest())

    def test_three_targets_can_pack_concurrently_and_manifest_order_is_stable(self):
        first_wave = Barrier(3, timeout=5)
        lock = Lock()
        active = 0
        peak = 0

        def download(asset_id, path):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                if asset_id <= first_wave.parties:
                    first_wave.wait()
                path.write_bytes(self.payloads[asset_id])
            finally:
                with lock:
                    active -= 1

        downloads.assemble(self.output, self.binding, self.originals, download)
        self.assertEqual(peak, 3)
        records = downloads.validate_manifest((self.output / downloads.MANIFEST).read_bytes(), self.binding)
        self.assertEqual([record['target'] for record in records], downloads.TARGETS)

    def test_rejects_foreign_originals_and_gzip_that_expands_beyond_the_raw_limit(self):
        with self.assertRaises(AssertionError):
            downloads.assemble(self.output, self.binding, self.originals,
                               lambda _, path: path.write_bytes(b'different original'))
        self.assertFalse((self.output / downloads.MANIFEST).exists())
        archive = self.root / 'tampered.gz'
        original = self.originals[downloads.TARGETS[0]]
        archive.write_bytes(gzip.compress(b'a' * (original['size'] + 1)))
        with self.assertRaisesRegex(AssertionError, 'exceeds the approved size'):
            downloads.verify_payload(archive, original)
        archive.write_bytes(gzip.compress(b'a' * original['size']))
        with self.assertRaisesRegex(AssertionError, 'does not reproduce'):
            downloads.verify_payload(archive, original)

    def test_publishes_only_missing_assets_and_commits_the_manifest_last(self):
        digest = self.assemble(self.output)
        release = {'tag_name': 'v' + self.binding['version'], 'id': 1, 'assets': []}
        payloads = {}
        uploaded = []

        def attach(path):
            raw = path.read_bytes()
            asset_id = len(payloads) + 1
            payloads[asset_id] = raw
            release['assets'].append({'name': path.name, 'id': asset_id, 'size': len(raw),
                                      'digest': 'sha256:' + hashlib.sha256(raw).hexdigest(), 'state': 'uploaded'})

        def upload(command, **options):
            self.assertNotIn('--clobber', command)
            path = Path(command[4])
            uploaded.append(path.name)
            attach(path)

        first = downloads.archive_name(downloads.TARGETS[0])
        attach(self.output / first)
        with patch.object(downloads, 'select_release', return_value=(self.binding, self.originals)), \
                patch.object(downloads, 'read_release', return_value=release), \
                patch.object(downloads.proof, 'api', side_effect=lambda route, **_: payloads[int(route.rsplit('/', 1)[1])]), \
                patch.object(downloads.subprocess, 'run', side_effect=upload):
            downloads.publish(self.output, digest)
            self.assertEqual(uploaded, [downloads.archive_name(target) for target in downloads.TARGETS[1:]] +
                             [downloads.MANIFEST])
            uploaded.clear()
            downloads.publish(self.output, digest)
            self.assertEqual(uploaded, [])
            release['assets'][0]['digest'] = 'sha256:' + 'c' * 64
            with self.assertRaises(AssertionError):
                downloads.publish(self.output, digest)
            self.assertEqual(uploaded, [])

    def test_a_frozen_source_without_the_producer_is_skipped(self):
        with patch.dict(downloads.os.environ, {'GITHUB_REF': 'refs/heads/dev', 'GITHUB_REF_PROTECTED': 'true'}), \
                patch.object(downloads.proof, 'release_inputs', return_value=({'id': 1}, '2026.12.1', 'a' * 40)), \
                patch.object(downloads.proof, 'frozen_file', side_effect=subprocess.CalledProcessError(
                    1, ['gh'], stderr=b'gh: Not Found (HTTP 404)')), \
                patch.object(downloads.proof, 'verify_release_assets') as verify:
            self.assertIsNone(downloads.select_release())
            verify.assert_not_called()
