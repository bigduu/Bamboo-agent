"""Assemble and pack npm distributions from an authenticated Bamboo v3 Release."""

import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile


ROOT = Path(__file__).resolve().parent.parent
PACKAGE = '@bigduu/bamboo-agent'
TARGETS = json.loads((ROOT / 'npm/targets.json').read_bytes())
HOST_FILES = ('browser-runtime/host.cjs', 'browser-runtime/package.json', 'browser-runtime/package-lock.json')
MANIFEST = 'bamboo-sidecars-v3.json'
LAUNCHER_FILES = {'LICENSE', 'README.md', MANIFEST, 'bin/bamboo.cjs', 'targets.json', 'package.json', *HOST_FILES}
proof_spec = importlib.util.spec_from_file_location('bamboo_release_proof', ROOT / 'scripts/docker-release.py')
release_proof = importlib.util.module_from_spec(proof_spec)
proof_spec.loader.exec_module(release_proof)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def archive_hashes(path):
    sha, integrity = hashlib.sha256(), hashlib.sha512()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            sha.update(block)
            integrity.update(block)
    return sha.hexdigest(), 'sha512-' + base64.b64encode(integrity.digest()).decode('ascii')


def read_browser_host(raw, host):
    assert len(raw) == host['sizeBytes'] and sha256(raw) == host['sha256'], 'Browser Host archive changed'
    entries = host['files']
    assert sorted(entry['path'] for entry in entries) == sorted(HOST_FILES), 'Unexpected Browser Host manifest'
    expected = {entry['path']: entry for entry in entries}
    files = {}
    with tarfile.open(fileobj=io.BytesIO(raw), mode='r|gz') as archive:
        for member in archive:
            assert member.name in expected and member.name not in files, 'Unexpected Browser Host member'
            assert member.type in (tarfile.REGTYPE, tarfile.AREGTYPE) and not member.pax_headers, 'Browser Host members must be regular files'
            entry = expected[member.name]
            assert 0 < member.size == entry['sizeBytes'] <= 4 * 1024 * 1024, 'Invalid Browser Host member size'
            data = archive.extractfile(member).read()
            assert len(data) == member.size and sha256(data) == entry['sha256'], 'Browser Host member changed'
            files[member.name] = data
    assert set(files) == set(HOST_FILES), 'Incomplete Browser Host archive'
    return files


def browser_dependencies(files):
    dependencies = json.loads(files['browser-runtime/package.json'])['dependencies']
    assert set(dependencies) == {'playwright-core'}, 'Unexpected Browser Host dependencies'
    version = dependencies['playwright-core']
    assert re.fullmatch(release_proof.VERSION, version), 'Browser Host requires an exact dependency version'
    lock = json.loads(files['browser-runtime/package-lock.json'])['packages']
    assert lock['']['dependencies'] == dependencies
    assert lock['node_modules/playwright-core']['version'] == version
    return dependencies


def download_release_asset(asset_id, destination):
    assert type(asset_id) is int and asset_id > 0
    with destination.open('xb') as stream:
        subprocess.run(['gh', 'api', '--hostname', 'github.com', '-H', 'Accept: application/octet-stream',
                        f'repos/{release_proof.REPOSITORY}/releases/assets/{asset_id}'],
                       stdout=stream, check=True, timeout=15 * 60)


def write_metadata(directory, metadata):
    (directory / 'package.json').write_text(json.dumps(metadata, indent=2) + '\n', encoding='utf-8')
    shutil.copyfile(ROOT / 'LICENSE', directory / 'LICENSE')


def package_native(directory, platform, launcher, entry, download):
    os_name, cpu = platform.split('-')
    relative = 'bin/' + entry['assetName']
    metadata = {key: launcher[key] for key in ('version', 'license', 'repository', 'publishConfig')}
    metadata.update(name=f'{PACKAGE}-{platform}', description=f'Bamboo CLI and server for {platform}',
                    os=[os_name], cpu=[cpu], files=[relative])
    if os_name == 'linux':
        metadata['libc'] = 'glibc'
    (directory / 'bin').mkdir(parents=True)
    write_metadata(directory, metadata)
    binary = directory / relative
    download(binary)
    assert binary.stat().st_size == entry['sizeBytes'], f'Unexpected Bamboo executable size for {platform}'
    digest = hashlib.sha256()
    with binary.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    assert digest.hexdigest() == entry['sha256'], f'Unexpected Bamboo executable SHA-256 for {platform}'
    binary.chmod(0o755)


def assemble(output, manifest_bytes, raw_host, executables, download=download_release_asset):
    manifest = json.loads(manifest_bytes)
    assert manifest['schemaVersion'] == 3 and re.fullmatch(release_proof.VERSION, manifest['version'])
    assert re.fullmatch(release_proof.SHA, manifest['sourceRevision'])
    assert [entry['target'] for entry in manifest['artifacts']] == release_proof.TARGETS[3]
    assert set(TARGETS.values()) == set(executables) == set(release_proof.TARGETS[3])
    entries = {entry['target']: entry for entry in manifest['artifacts']}
    files = read_browser_host(raw_host, manifest['browserHost'])
    metadata = json.loads((ROOT / 'npm/package.json').read_text(encoding='utf-8'))
    assert metadata['name'] == PACKAGE and metadata.pop('private') is True
    metadata['version'] = manifest['version']
    metadata['dependencies'] = browser_dependencies(files)
    metadata['optionalDependencies'] = {f'{PACKAGE}-{platform}': manifest['version'] for platform in TARGETS}

    output.mkdir()
    launcher = output / 'launcher'
    (launcher / 'bin').mkdir(parents=True)
    (launcher / 'browser-runtime').mkdir()
    shutil.copy2(ROOT / 'npm/bin/bamboo.cjs', launcher / 'bin/bamboo.cjs')
    shutil.copyfile(ROOT / 'npm/README.md', launcher / 'README.md')
    shutil.copyfile(ROOT / 'npm/targets.json', launcher / 'targets.json')
    write_metadata(launcher, metadata)
    (launcher / MANIFEST).write_bytes(manifest_bytes)
    for path, data in files.items():
        (launcher / path).write_bytes(data)

    def assemble_target(platform):
        target = TARGETS[platform]
        entry, asset = entries[target], executables[target]
        suffix = '.exe' if platform.startswith('win32-') else ''
        assert entry['assetName'] == f'bamboo-{target}{suffix}'
        assert (entry['sizeBytes'], entry['sha256']) == (asset['size'], asset['sha256'])
        package_native(output / platform, platform, metadata, entry, lambda path: download(asset['id'], path))

    with ThreadPoolExecutor(max_workers=len(TARGETS)) as pool:
        list(pool.map(assemble_target, TARGETS))


def pack_archive(directory, archive, name, version, files):
    filename = f"{name[1:].replace('/', '-')}-{version}.tgz"
    data = subprocess.check_output(['npm', 'pack', str(directory.resolve()), '--ignore-scripts', '--json',
                                    '--pack-destination', str(archive.resolve())], timeout=5 * 60)
    result, = json.loads(data)
    assert (result['name'], result['version'], result['filename']) == (name, version, filename)
    assert sorted(item['path'] for item in result['files']) == sorted(files), f'Unexpected files in {name}'
    digest, integrity = archive_hashes(archive / filename)
    assert result['integrity'] == integrity, f'npm archive integrity mismatch for {name}'
    return {'name': name, 'filename': filename, 'sha256': digest, 'integrity': integrity}


def pack(assembled, archive):
    manifest_bytes = (assembled / 'launcher' / MANIFEST).read_bytes()
    manifest = json.loads(manifest_bytes)
    version = manifest['version']
    entries = {entry['target']: entry for entry in manifest['artifacts']}
    archive.mkdir()
    packages = []
    for platform, target in sorted(TARGETS.items()):
        name = f'{PACKAGE}-{platform}'
        binary = 'bin/' + entries[target]['assetName']
        packages.append(pack_archive(assembled / platform, archive, name, version, {'LICENSE', 'package.json', binary}))
    packages.append(pack_archive(assembled / 'launcher', archive, PACKAGE, version, LAUNCHER_FILES))
    receipt = {'version': version, 'sourceRevision': manifest['sourceRevision'],
               'manifestSha256': sha256(manifest_bytes), 'packages': packages}
    (archive / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n', encoding='utf-8')


def main():
    if len(sys.argv) == 4 and sys.argv[1] == 'pack':
        pack(Path(sys.argv[2]), Path(sys.argv[3]))
        return
    assert len(sys.argv) == 3 and sys.argv[1] == 'assemble', (
        'Usage: npm-release.py assemble <new-package-directory> | pack <packages> <new-archive-directory>'
    )
    event_run, version, source = release_proof.release_inputs()
    assert event_run is None, 'npm publication requires a protected Dev dispatch'
    verified = release_proof.verify_release_assets(event_run, version, source)
    assert verified['contract'] == 3, 'npm publication requires a completed v3 release'
    asset = verified['browser_host']
    raw = release_proof.api(f"releases/assets/{asset['id']}", binary=True)
    assemble(Path(sys.argv[2]), verified['manifest'], raw, verified['executables'])
    print(f'Prepared @bigduu/bamboo-agent@{version} from Bamboo {source} with five verified executables')


if __name__ == '__main__':
    main()
