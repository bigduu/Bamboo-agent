"""Offline release fixtures, signed only by this test's ephemeral key."""

import hashlib
import io
import json
from pathlib import Path
import runpy
import subprocess
import tarfile
import tempfile
import unittest
import zipfile

release = runpy.run_path(str(Path(__file__).with_name('plugin-npm.py')))


def tar(files):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode='w:gz') as archive:
        for path, content in files.items():
            entry = tarfile.TarInfo(path)
            entry.mode = 0o755
            entry.size = len(content)
            archive.addfile(entry, io.BytesIO(content))
    return out.getvalue()


def windows(plugin):
    out = io.BytesIO()
    with zipfile.ZipFile(out, mode='w') as archive:
        archive.writestr(plugin + '.exe', b'windows')
        if plugin == 'nova':
            archive.writestr('LICENSE', b'MIT')
    return out.getvalue()


def fixture(plugin, mutate=lambda manifest: None):
    version, _ = release['RELEASES'][plugin]
    base = f'https://github.com/bigduu/{plugin.capitalize()}/releases/download/v{version}/'
    files = {'README.md': b'guide', 'LICENSE': b'MIT'}
    if plugin == 'nova':
        files['skills/nova-grounding/SKILL.md'] = b'skill'
    downloads, artifacts = {}, {}
    for platform, suffix in release['TARGETS'].items():
        if platform == 'linux' and plugin == 'nova':
            continue
        url = base + f'{plugin}-v{version}-{suffix}'
        contents = {plugin: platform.encode()}
        if plugin == 'nova':
            contents['LICENSE'] = b'MIT'
        downloads[url] = windows(plugin) if platform == 'windows' else tar(contents)
        artifacts[platform] = {'url': url, 'sha256': hashlib.sha256(downloads[url]).hexdigest()}
    manifest = dict(id=plugin, version=version, platforms=list(artifacts), artifacts=artifacts)
    mutate(manifest)
    files['plugin.json'] = json.dumps(manifest).encode()
    bundle = base + f'{plugin}-plugin-v{version}.tar.gz'
    downloads[bundle] = tar(files)
    key, signature = subprocess.check_output(['node', '-e', """
        const crypto = require('node:crypto')
        const {privateKey, publicKey} = crypto.generateKeyPairSync('ed25519')
        console.log(publicKey.export({format:'der',type:'spki'}).subarray(-32).toString('hex'))
        console.log(crypto.sign(null, require('node:fs').readFileSync(0), privateKey).toString('hex'))
    """], input=downloads[bundle], timeout=10).splitlines()
    release['RELEASES'][plugin] = version, key.decode()
    downloads[bundle + '.sig'] = signature + (b'\n' if plugin == 'jiandu' else b'')
    return downloads, bundle


class TestPluginPackage(unittest.TestCase):
    def test_signed_packages(self):
        for plugin, version in [('nova', '0.3.1'), ('jiandu', '0.8.0')]:
            with self.subTest(plugin=plugin), tempfile.TemporaryDirectory() as tmp:
                downloads, bundle = fixture(plugin)
                files = release['assemble'](plugin, downloads.__getitem__)
                self.assertEqual(files['bundle.tar.gz'], downloads[bundle])
                self.assertEqual(files['bundle.tar.gz.sig'], downloads[bundle + '.sig'])
                for platform in ('macos', 'windows', 'linux'):
                    if platform == 'linux' and plugin == 'nova':
                        continue
                    suffix = '.exe' if platform == 'windows' else ''
                    self.assertEqual(files[f'bin/{platform}/{plugin}{suffix}'], platform.encode())
                output = Path(tmp).resolve() / 'output'
                release['pack'](plugin, files, output)
                receipt = (output / 'receipt.json').read_bytes()
                if plugin == 'jiandu':
                    candidate = json.loads(receipt)['release']
                    self.assertEqual(candidate['manifest_url'], bundle)
                    self.assertEqual(candidate['sha256'], hashlib.sha256(downloads[bundle]).hexdigest())
                    self.assertEqual(candidate['manifest_sha256'], hashlib.sha256(files['plugin.json']).hexdigest())
                    self.assertEqual(candidate['executable_sha256'], {
                        os: hashlib.sha256(os.encode()).hexdigest() for os in ['macos', 'linux', 'windows']
                    })
                tgz = output / json.loads(receipt)['filename']
                with tarfile.open(tgz) as packed:
                    package = json.load(packed.extractfile('package/package.json'))
                    self.assertEqual(package['name'], f'@bigduu/{plugin}-plugin')
                    self.assertEqual(package['version'], version)
                    self.assertNotIn('scripts', package)
                    self.assertNotIn('dependencies', package)

                # The fixture may only hit our local registry stubs.
                def stage(selected):
                    return subprocess.run(['bash', '-c', """
                        curl() { printf '404'; }
                        expected="./$(jq -er .filename "$3/receipt.json")"
                        npm() { [[ "$1 $2 $3" == "stage publish $expected" ]] || exit 1; }
                        source scripts/plugin-npm-publish.sh "$@"
                    """,
                        '_', 'stage', selected, str(output), hashlib.sha256(receipt).hexdigest()],
                        timeout=10).returncode

                self.assertEqual(stage(plugin), 0)
                self.assertNotEqual(stage('nova' if plugin == 'jiandu' else 'jiandu'), 0)
                tgz.write_bytes(b'changed archive')
                self.assertNotEqual(stage(plugin), 0)

    def test_reject_modified_inputs(self):
        with self.assertRaises(KeyError):
            release['assemble']('foreign', self.fail)
        downloads, bundle = fixture('jiandu')
        downloads[bundle] += b'changed'
        with self.assertRaises(subprocess.CalledProcessError):
            release['assemble']('jiandu', downloads.__getitem__)
        downloads, _ = fixture('jiandu', lambda m: m.update(version='0.7.0'))
        with self.assertRaisesRegex(ValueError, 'identity'):
            release['assemble']('jiandu', downloads.__getitem__)
        downloads, _ = fixture('nova', lambda m: m['artifacts']['macos'].update(url='file:///bad'))
        with self.assertRaisesRegex(ValueError, 'URL'):
            release['assemble']('nova', downloads.__getitem__)
        downloads, _ = fixture('nova')
        downloads[next(iter(downloads))] += b'changed'
        with self.assertRaisesRegex(ValueError, 'digest'):
            release['assemble']('nova', downloads.__getitem__)
        with self.assertRaisesRegex(ValueError, 'Invalid tar member'):
            release['tar_files'](tar({'../plugin.json': b'bad'}), {'plugin.json'}, 1024)


if __name__ == '__main__':
    unittest.main()
