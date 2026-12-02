"""Publish gzip transports for the exact executables from a completed Bamboo release."""
# BAMBOO_GITHUB_EXECUTABLE_DOWNLOADS_V1

from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile


spec = importlib.util.spec_from_file_location('bamboo_release_proof', Path(__file__).with_name('docker-release.py'))
proof = importlib.util.module_from_spec(spec)
spec.loader.exec_module(proof)

MANIFEST = 'bamboo-executable-downloads-v1.json'
KIND = 'bamboo-executable-downloads/v1'
TARGETS = proof.TARGETS[3]
MAX_MANIFEST = 16 * 1024
MAX_ASSET = 1024 ** 3
PACK_WORKERS = 3
PACK_JOB = 'Retain compressed Bamboo downloads'
PACK_STEP = 'Pack and verify compressed downloads'


def archive_name(target):
    assert target in TARGETS
    suffix = '.exe' if target.endswith('-windows-msvc') else ''
    return f'bamboo-{target}{suffix}.gz'


def file_identity(file, limit):
    info = file.lstat()
    assert stat.S_ISREG(info.st_mode) and 0 < info.st_size <= limit, 'Invalid download file'
    with file.open('rb') as stream:
        hash_value = hashlib.file_digest(stream, 'sha256').hexdigest()
    return {'sizeBytes': info.st_size, 'sha256': hash_value}


def select_release():
    assert os.environ['GITHUB_REF'] == 'refs/heads/dev' and os.environ['GITHUB_REF_PROTECTED'] == 'true'
    event, version, source = proof.release_inputs()
    assert event, 'Compressed downloads require the completed original Bamboo publisher'
    try:
        frozen = proof.frozen_file('scripts/executable-downloads.py', source)
    except subprocess.CalledProcessError as error:
        if b'(HTTP 404)' in (error.stderr or b''):
            return None
        raise
    assert '# BAMBOO_GITHUB_EXECUTABLE_DOWNLOADS_V1' in frozen.splitlines()
    verified = proof.verify_release_assets(event, version, source)
    assert verified['contract'] == 3
    binding = {'kind': KIND, 'version': version, 'sourceRevision': source,
               'bambooManifestSha256': hashlib.sha256(verified['manifest']).hexdigest()}
    return binding, verified['executables']


def read_release(binding):
    tag_name = 'v' + binding['version']
    release = proof.api('releases/tags/' + tag_name)
    assert release['tag_name'] == tag_name and release['target_commitish'] == binding['sourceRevision']
    assert not release['draft'] and not release['prerelease'] and release['published_at']
    ref = proof.api('git/ref/tags/' + tag_name)['object']
    assert ref['type'] == 'commit' and ref['sha'] == binding['sourceRevision']
    asset = proof.asset(release['assets'], 'bamboo-sidecars-v3.json')
    assert asset['digest'] == 'sha256:' + binding['bambooManifestSha256']
    return release


def validate_manifest(raw, binding):
    assert 0 < len(raw) <= MAX_MANIFEST, 'Invalid compressed-download manifest size'
    value = json.loads(raw)
    assert set(value) == {*binding, 'artifacts'} and all(value[key] == entry for key, entry in binding.items())
    records = value['artifacts']
    assert [record['target'] for record in records] == TARGETS, 'Unexpected compressed-download targets'
    for record in records:
        assert set(record) == {'target', 'assetName', 'archive'}
        assert record['assetName'] == archive_name(record['target'])
        archive = record['archive']
        assert set(archive) == {'sizeBytes', 'sha256'} and re.fullmatch(proof.DIGEST, archive['sha256'])
        assert type(archive['sizeBytes']) is int and 0 < archive['sizeBytes'] <= MAX_ASSET
    return records


def verify_payload(archive, original):
    digest = hashlib.sha256()
    size = 0
    with gzip.open(archive, 'rb') as stream:
        while block := stream.read(min(1024 * 1024, original['size'] + 1 - size)):
            size += len(block)
            assert size <= original['size'], 'Compressed executable exceeds the approved size'
            digest.update(block)
    assert (size, digest.hexdigest()) == (original['size'], original['sha256']), (
        'Compressed download does not reproduce the approved executable'
    )


def assemble(directory, binding, executables, download=proof.download_release_asset):
    directory.mkdir()

    def pack_target(target):
        original = executables[target]
        archive = directory / archive_name(target)
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            raw = Path(temporary) / 'bamboo'
            download(original['id'], raw)
            assert file_identity(raw, MAX_ASSET) == {'sizeBytes': original['size'], 'sha256': original['sha256']}
            with raw.open('rb') as source, archive.open('xb') as destination:
                with gzip.GzipFile(filename='', mode='wb', fileobj=destination, compresslevel=9, mtime=0) as compressed:
                    shutil.copyfileobj(source, compressed, length=1024 * 1024)
        verify_payload(archive, original)
        return {'target': target, 'assetName': archive.name, 'archive': file_identity(archive, MAX_ASSET)}

    with ThreadPoolExecutor(max_workers=PACK_WORKERS) as pool:
        records = list(pool.map(pack_target, TARGETS))
    manifest = (json.dumps({**binding, 'artifacts': records}, indent=2) + '\n').encode()
    (directory / MANIFEST).write_bytes(manifest)
    return hashlib.sha256(manifest).hexdigest()


def verify_published(release, binding):
    asset = proof.asset(release['assets'], MANIFEST)
    assert asset['size'] <= MAX_MANIFEST
    raw = proof.api(f"releases/assets/{asset['id']}", binary=True)
    assert len(raw) == asset['size'] and asset['digest'] == 'sha256:' + hashlib.sha256(raw).hexdigest()
    for record in validate_manifest(raw, binding):
        name = record['assetName']
        proof.original(release['assets'], {'assetName': name, **record['archive']}, name)


def pack(directory):
    selected = select_release()
    if selected is None:
        return
    binding, executables = selected
    release = read_release(binding)
    names = {item['name'] for item in release['assets']}
    if MANIFEST in names:
        verify_published(release, binding)
        return
    assert names.isdisjoint(map(archive_name, TARGETS)), 'Retry the original compressed-download publish job'
    run_id, attempt = int(os.environ['GITHUB_RUN_ID']), int(os.environ['GITHUB_RUN_ATTEMPT'])
    assert run_id > 0 and 1 <= attempt <= 51
    for number in range(1, attempt):
        jobs = proof.complete_list(proof.api(f'actions/runs/{run_id}/attempts/{number}/jobs?per_page=100'), 'jobs')
        assert not any(job['name'] == PACK_JOB and any(
            step['name'] == PACK_STEP and step['conclusion'] == 'success' for step in job['steps']
        ) for job in jobs), 'Reuse the original retained compressed downloads'
    digest = assemble(directory, binding, executables)
    with open(os.environ['GITHUB_OUTPUT'], 'a', encoding='utf-8') as outputs:
        outputs.write(f'manifest_sha256={digest}\n')


def publish(directory, manifest_sha256):
    selected = select_release()
    assert selected is not None
    binding, executables = selected
    manifest = directory / MANIFEST
    identity = file_identity(manifest, MAX_MANIFEST)
    assert identity['sha256'] == manifest_sha256, 'Manifest differs from the original pack job output'
    records = validate_manifest(manifest.read_bytes(), binding)
    assert {file.name for file in directory.iterdir()} == {MANIFEST, *(record['assetName'] for record in records)}
    expected = {}
    for record in records:
        name = record['assetName']
        assert file_identity(directory / name, MAX_ASSET) == record['archive']
        verify_payload(directory / name, executables[record['target']])
        expected[name] = record['archive']
    expected[MANIFEST] = identity

    release = read_release(binding)
    existing = {asset['name'] for asset in release['assets']}
    if MANIFEST in existing:
        assert set(expected) <= existing, 'Published download manifest has missing archives'
    for name, identity in expected.items():
        if name in existing:
            proof.original(release['assets'], {'assetName': name, **identity}, name)
    for name, identity in expected.items():
        if name not in existing:
            subprocess.run(['gh', 'release', 'upload', release['tag_name'], str(directory / name),
                            '--repo', proof.REPOSITORY], check=True, timeout=300)
            updated = read_release(binding)
            assert updated['id'] == release['id']
            release = updated
        proof.original(release['assets'], {'assetName': name, **identity}, name)
    verify_published(release, binding)
    print(json.dumps({'release': release['tag_name'], 'manifest': manifest_sha256, 'targets': TARGETS}))


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'pack':
        pack(Path(sys.argv[2]))
    elif len(sys.argv) == 3 and sys.argv[1] == 'publish':
        publish(Path(sys.argv[2]), os.environ['BAMBOO_DOWNLOAD_MANIFEST_SHA256'])
    else:
        sys.exit('Usage: executable-downloads.py pack|publish <directory>')
