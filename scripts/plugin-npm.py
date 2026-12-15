"""Package a signed upstream release without running its binaries or npm scripts."""

import hashlib
import io
import json
from pathlib import Path
import re
import runpy
import stat
import subprocess
import sys
import tarfile
import tempfile
import zipfile


# Only these package versions and the reviewed Bamboo publisher keys are eligible.
RELEASES = {
    'nova': ('0.3.1', 'e3c429e1be50098b12c6f45737abf457189b668535875b5b3e2b4349be86ea59'),
    'jiandu': ('0.8.0', 'bba9d0e5553401125f939bc3d844e891706d579a611fea9215545771d5306676'),
}
TARGETS = {
    'macos': 'universal-apple-darwin.tar.gz',
    'windows': 'x86_64-pc-windows-msvc.zip',
    'linux': 'x86_64-unknown-linux-gnu.tar.gz',
}
MAX_BINARY = 128 * 1024 * 1024


def download(url):
    return subprocess.check_output([
        'curl', '-q', '--proto', '=https', '--fail', '--silent', '--show-error', '--location',
        '--retry', '2', '--max-time', '90', '--max-filesize', str(MAX_BINARY), url,
    ], timeout=300)


def verify_signature(bundle, signature, key):
    if not re.fullmatch(rb'[a-fA-F0-9]{128}\s*', signature):
        raise ValueError('Invalid Ed25519 sidecar')
    # Use Node's Ed25519 implementation with the DER SPKI prefix for a raw key.
    subprocess.run(['node', '-e', """
        const { createPublicKey, verify } = require('node:crypto')
        const key = createPublicKey({format: 'der', type: 'spki',
          key: Buffer.from('302a300506032b6570032100' + process.argv[1], 'hex')})
        if (!verify(null, require('node:fs').readFileSync(0), key, Buffer.from(process.argv[2], 'hex')))
          process.exit(1)
    """, key, signature.strip().decode('ascii')], input=bundle, check=True, timeout=15)


def tar_files(data, required, limit, executable=None):
    """Read fixed file names into memory. Never extract a path supplied by a tar."""
    files = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode='r|gz') as archive:
        for member in archive:
            if member.isdir() and member.name in ('skills', 'skills/nova-grounding'):
                continue
            if (member.name not in required or member.name in files or not member.isfile()
                    or not 0 < member.size <= limit):
                raise ValueError(f'Invalid tar member {member.name!r}')
            if member.name == executable and not member.mode & 0o111:
                raise ValueError('Missing executable bit')
            files[member.name] = archive.extractfile(member).read()
    if set(files) != required:
        raise ValueError('Incomplete archive')
    return files


def binary(data, plugin, platform, name):
    required = {name, 'LICENSE'} if plugin == 'nova' else {name}
    if platform != 'windows':
        return tar_files(data, required, MAX_BINARY, name)[name]
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if len(archive.namelist()) != len(required) or set(archive.namelist()) != required:
            raise ValueError('Invalid Windows archive')
        entry = archive.getinfo(name)
        if not 0 < entry.file_size <= MAX_BINARY or stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFREG):
            raise ValueError('Invalid Windows executable')
        return archive.read(entry)


def assemble(plugin, fetch=download):
    version, key = RELEASES[plugin]
    base = f'https://github.com/bigduu/{plugin.capitalize()}/releases/download/v{version}/'
    url = base + f'{plugin}-plugin-v{version}.tar.gz'
    bundle, signature = fetch(url), fetch(url + '.sig')
    verify_signature(bundle, signature, key)
    expected = {'plugin.json', 'README.md', 'LICENSE'}
    platforms = {'macos', 'windows'}
    if plugin == 'nova':
        expected.add('skills/nova-grounding/SKILL.md')
    else:
        platforms.add('linux')
    files = tar_files(bundle, expected, 1024 * 1024)
    files.update({'bundle.tar.gz': bundle, 'bundle.tar.gz.sig': signature})
    manifest = json.loads(files['plugin.json'])
    if (manifest['id'] != plugin or manifest['version'] != version or
            sorted(manifest['platforms']) != sorted(platforms) or set(manifest['artifacts']) != platforms):
        raise ValueError('Unexpected signed plugin identity or platforms')
    for platform in sorted(platforms):
        artifact = manifest['artifacts'][platform]
        url = base + f'{plugin}-v{version}-{TARGETS[platform]}'
        if artifact['url'] != url:
            raise ValueError('Unexpected artifact URL')
        data = fetch(url)
        if hashlib.sha256(data).hexdigest() != artifact['sha256']:
            raise ValueError('Platform artifact digest mismatch')
        name = plugin + ('.exe' if platform == 'windows' else '')
        files[f'bin/{platform}/{name}'] = binary(data, plugin, platform, name)
    return files


def pack(plugin, files, output):
    version, _ = RELEASES[plugin]
    name = f'@bigduu/{plugin}-plugin'
    metadata = {
        'name': name, 'version': version, 'license': 'MIT',
        'description': f'{plugin.capitalize()} plugin for Bamboo',
        'repository': {'type': 'git', 'url': 'git+https://github.com/bigduu/Bamboo-agent.git'},
        'homepage': f'https://github.com/bigduu/{plugin.capitalize()}',
    }
    files = {**files, 'package.json': (json.dumps(metadata, indent=2) + '\n').encode()}
    output.mkdir()
    pack_archive = runpy.run_path(str(Path(__file__).with_name('npm-release.py')))['pack_archive']
    with tempfile.TemporaryDirectory() as tmp:
        package = Path(tmp) / 'package'
        for path, data in files.items():
            target = package / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            target.chmod(0o755 if path.startswith('bin/') else 0o644)
        receipt = pack_archive(package, output, name, version, files)
        # npm itself must install the prepared archive offline without postinstall.
        prefix = Path(tmp) / 'smoke'
        subprocess.run(['npm', 'install', '--prefix', str(prefix), '--offline', '--ignore-scripts',
                        '--no-audit', '--no-fund', str((output / receipt['filename']).resolve())],
                       timeout=120, check=True)
        for path, data in files.items():
            target = prefix / 'node_modules' / name / path
            if target.read_bytes() != data or (path.startswith('bin/') and not target.stat().st_mode & 0o111):
                raise ValueError(f'Installed package differs at {path}')
    bundle_sha = hashlib.sha256(files['bundle.tar.gz']).hexdigest()
    receipt.update(version=version, bundleSha256=bundle_sha)
    # A Jiandu candidate can be reviewed before the host pins official-jiandu.json.
    # The publication workflow must never modify the host's acceptance policy.
    if plugin == 'jiandu':
        receipt['release'] = {
            'version': version,
            'manifest_url': f'https://github.com/bigduu/Jiandu/releases/download/v{version}/jiandu-plugin-v{version}.tar.gz',
            'sha256': bundle_sha,
            'manifest_sha256': hashlib.sha256(files['plugin.json']).hexdigest(),
            'executable_sha256': {path.split('/')[1]: hashlib.sha256(data).hexdigest()
                                  for path, data in files.items() if path.startswith('bin/')},
        }
    (output / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(receipt))


if __name__ == '__main__':
    _, plugin_id, destination = sys.argv
    pack(plugin_id, assemble(plugin_id), Path(destination))
