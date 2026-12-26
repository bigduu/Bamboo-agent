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
BROWSER_PACKAGE = '@bigduu/bamboo-browser-runtime'
TARGETS = json.loads((ROOT / 'npm/targets.json').read_bytes())
HOST_FILES = ('browser-runtime/host.cjs', 'browser-runtime/package.json', 'browser-runtime/package-lock.json')
MANIFEST = 'bamboo-sidecars-v3.json'
NPM_MANIFEST = 'bamboo-npm-assets-v1.json'
proof_spec = importlib.util.spec_from_file_location('bamboo_release_proof', ROOT / 'scripts/docker-release.py')
release_proof = importlib.util.module_from_spec(proof_spec)
proof_spec.loader.exec_module(release_proof)
download_release_asset = release_proof.download_release_asset
browser_spec = importlib.util.spec_from_file_location('bamboo_browser_release', ROOT / 'scripts/desktop-runtime-release.py')
browser_release = importlib.util.module_from_spec(browser_spec)
browser_spec.loader.exec_module(browser_release)
NOTES = 'release-notes-v1.json'
LAUNCHER_FILES = {NOTES, 'LICENSE', 'README.md', MANIFEST, NPM_MANIFEST, browser_release.MANIFEST, 'bin/bamboo.cjs', 'targets.json', 'package.json', *HOST_FILES}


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


def write_metadata(directory, metadata):
    (directory / 'package.json').write_text(json.dumps(metadata, indent=2) + '\n', encoding='utf-8')
    shutil.copyfile(ROOT / 'LICENSE', directory / 'LICENSE')


def platform_metadata(platform, launcher, package, files):
    os_name, cpu = platform.split('-')
    metadata = {key: launcher[key] for key in ('version', 'license', 'repository', 'publishConfig')}
    metadata.update(name=f'{package}-{platform}', os=[os_name], cpu=[cpu], files=files)
    if os_name == 'linux':
        metadata['libc'] = 'glibc'
    return metadata


def package_native(directory, platform, launcher, entry, download):
    relative = 'bin/' + entry['assetName']
    (directory / 'bin').mkdir(parents=True)
    write_metadata(directory, platform_metadata(platform, launcher, PACKAGE, [relative]))
    binary = directory / relative
    download(binary)
    assert binary.stat().st_size == entry['sizeBytes'], f'Unexpected Bamboo executable size for {platform}'
    digest = hashlib.sha256()
    with binary.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    assert digest.hexdigest() == entry['sha256'], f'Unexpected Bamboo executable SHA-256 for {platform}'
    binary.chmod(0o755)


def browser_selection(manifest_bytes):
    manifest = json.loads(manifest_bytes)
    host = {entry['path']: entry['sha256'] for entry in manifest['browserHost']['files']}
    return {'version': manifest['version'], 'source': manifest['sourceRevision'], 'manifest_sha': sha256(manifest_bytes),
            'host_sha': host[browser_release.HOST], 'package_sha': host[browser_release.PACKAGE],
            'package_lock_sha': host[browser_release.PACKAGE_LOCK], 'detached_receipts': True}


def published_browser(manifest_bytes):
    selection = browser_selection(manifest_bytes)
    release = browser_release.read_release(selection)
    asset = release_proof.asset(release['assets'], browser_release.MANIFEST)
    assert asset['size'] <= 1024 * 1024, 'Oversized desktop browser manifest'
    raw = release_proof.api(f"releases/assets/{asset['id']}", binary=True)
    assert len(raw) == asset['size'] and asset['digest'] == 'sha256:' + sha256(raw)
    manifest = json.loads(raw)
    browser_release.verify_published_manifest(manifest, selection, release)
    return raw, {entry['target']: (entry, release_proof.asset(release['assets'], entry['assetName'])['id'])
            for entry in manifest['artifacts']}


def package_browser(directory, platform, launcher, record, selection, download):
    directory.mkdir()
    name = record['assetName']
    assert name == browser_release.archive_name(TARGETS[platform])
    archive = directory / name
    download(archive)
    receipt = browser_release.runtime_receipt(archive, record, TARGETS[platform], selection)
    (directory / 'receipt.json').write_bytes(receipt)
    write_metadata(directory, platform_metadata(platform, launcher, BROWSER_PACKAGE, [name, 'receipt.json']))


def release_notes(version, source, repository=ROOT):
    # The workflow controller may be newer than the release. Never use HEAD.
    def git(*args):
        return subprocess.check_output(['git', '--no-replace-objects', *args],
                                       cwd=repository, encoding='utf-8', errors='replace').strip()

    assert re.fullmatch(release_proof.SHA, source)
    assert git('rev-parse', '--is-shallow-repository') == 'false', 'Release notes require complete history'
    tags = git('tag', '--merged', source, '--sort=-version:refname', '--list', 'v*').splitlines()
    current = tuple(map(int, version.split('.')))
    previous = next((tag for tag in tags if re.fullmatch(release_proof.VERSION, tag[1:])
                     and tuple(map(int, tag[1:].split('.'))) < current), None)
    span = f'refs/tags/{previous}..{source}' if previous else source
    subjects = git('log', '--no-merges', '--max-count=64', '--format=%s', span, '--')
    return {'schemaVersion': 1, 'packageName': PACKAGE, 'packageVersion': version,
            'sourceRevision': source,
            'changes': [line.strip()[:400] for line in subjects.splitlines() if line.strip()][:64]}


def assemble(output, manifest_bytes, raw_host, executables, published_runtimes, download=download_release_asset,
             *, repository=ROOT):
    runtime_bytes, browsers = published_runtimes
    manifest = json.loads(manifest_bytes)
    assert manifest['schemaVersion'] == 3 and re.fullmatch(release_proof.VERSION, manifest['version'])
    assert re.fullmatch(release_proof.SHA, manifest['sourceRevision'])
    assert [entry['target'] for entry in manifest['artifacts']] == release_proof.TARGETS[3]
    assert set(TARGETS.values()) == set(executables) == set(browsers) == set(release_proof.TARGETS[3])
    entries = {entry['target']: entry for entry in manifest['artifacts']}
    files = read_browser_host(raw_host, manifest['browserHost'])
    metadata = json.loads((ROOT / 'npm/package.json').read_text(encoding='utf-8'))
    assert metadata['name'] == PACKAGE and metadata.pop('private') is True
    metadata['version'] = manifest['version']
    metadata['dependencies'] = browser_dependencies(files)
    metadata['optionalDependencies'] = {f'{PACKAGE}-{platform}': manifest['version'] for platform in TARGETS}
    selection = browser_selection(manifest_bytes)

    output.mkdir()
    launcher = output / 'launcher'
    (launcher / 'bin').mkdir(parents=True)
    (launcher / 'browser-runtime').mkdir()
    shutil.copy2(ROOT / 'npm/bin/bamboo.cjs', launcher / 'bin/bamboo.cjs')
    shutil.copyfile(ROOT / 'npm/README.md', launcher / 'README.md')
    shutil.copyfile(ROOT / 'npm/targets.json', launcher / 'targets.json')
    write_metadata(launcher, metadata)
    notes = release_notes(manifest['version'], manifest['sourceRevision'], repository)
    (launcher / NOTES).write_text(json.dumps(notes, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    (launcher / MANIFEST).write_bytes(manifest_bytes)
    (launcher / browser_release.MANIFEST).write_bytes(runtime_bytes)
    for path, data in files.items():
        (launcher / path).write_bytes(data)

    def assemble_target(platform):
        target = TARGETS[platform]
        entry, asset = entries[target], executables[target]
        suffix = '.exe' if platform.startswith('win32-') else ''
        assert entry['assetName'] == f'bamboo-{target}{suffix}'
        assert (entry['sizeBytes'], entry['sha256']) == (asset['size'], asset['sha256'])
        package_native(output / platform, platform, metadata, entry, lambda path: download(asset['id'], path))
        runtime, asset_id = browsers[target]
        package_browser(output / f'browser-{platform}', platform, metadata, runtime, selection,
                        lambda path: download(asset_id, path))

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
    return {'name': name, 'filename': filename, 'sha256': digest, 'integrity': integrity,
            'sizeBytes': (archive / filename).stat().st_size}


def pack(assembled, archive):
    manifest_bytes = (assembled / 'launcher' / MANIFEST).read_bytes()
    manifest = json.loads(manifest_bytes)
    version = manifest['version']
    entries = {entry['target']: entry for entry in manifest['artifacts']}
    archive.mkdir()
    packages = []
    npm_artifacts = {}
    for platform, target in sorted(TARGETS.items()):
        binary = 'bin/' + entries[target]['assetName']
        executable = pack_archive(assembled / platform, archive, f'{PACKAGE}-{platform}', version,
                                  {'LICENSE', 'package.json', binary})
        browser_directory = assembled / f'browser-{platform}'
        runtime = pack_archive(browser_directory, archive, f'{BROWSER_PACKAGE}-{platform}', version,
                               {'LICENSE', 'package.json', 'receipt.json', browser_release.archive_name(target)})
        packages.extend([executable, runtime])
        npm_artifacts[target] = {
            'executable': {key: executable[key] for key in ('sha256', 'sizeBytes')},
            'browserRuntime': {key: runtime[key] for key in ('sha256', 'sizeBytes')},
            'browserReceipt': base64.b64encode((browser_directory / 'receipt.json').read_bytes()).decode('ascii'),
        }
    index = {'schemaVersion': 1, 'version': version, 'sourceRevision': manifest['sourceRevision'],
             'bambooManifestSha256': sha256(manifest_bytes), 'artifacts': npm_artifacts}
    with (assembled / 'launcher' / NPM_MANIFEST).open('x', encoding='utf-8') as file:
        file.write(json.dumps(index, indent=2) + '\n')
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
    browsers = published_browser(verified['manifest'])
    assemble(Path(sys.argv[2]), verified['manifest'], raw, verified['executables'], browsers)
    print(f'Prepared @bigduu/bamboo-agent@{version} from Bamboo {source} with five verified executable and browser pairs')


if __name__ == '__main__':
    main()
