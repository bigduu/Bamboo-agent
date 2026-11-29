const assert = require('node:assert/strict')
const { spawnSync } = require('node:child_process')
const { createHash } = require('node:crypto')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const test = require('node:test')

const root = path.resolve(__dirname, '..')

test('the npm launcher uses the pinned binary, passes arguments and reuses the verified cache', {
  skip: !['darwin', 'linux'].includes(process.platform) || !['x64', 'arm64'].includes(process.arch) ||
    (process.platform === 'darwin' && process.arch !== 'arm64'),
}, (t) => {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-npm-launcher-')))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  const bin = path.join(dir, 'bin')
  const cache = path.join(dir, 'cache')
  const launcher = path.join(bin, 'bamboo.cjs')
  const preload = path.join(dir, 'fetch.cjs')
  const requests = path.join(dir, 'requests')
  const version = '2026.11.22'
  const target = process.platform === 'darwin' ? 'aarch64-apple-darwin'
    : process.arch === 'arm64' ? 'aarch64-unknown-linux-gnu' : 'x86_64-unknown-linux-gnu'
  const assetName = 'bamboo-' + target
  const executable = Buffer.from('#!/bin/sh\nprintf "%s\\n" "$1" "$BAMBOO_BROWSER_HOST_SCRIPT"\nexit 7\n')
  const sha256 = createHash('sha256').update(executable).digest('hex')
  fs.mkdirSync(bin)
  fs.copyFileSync(path.join(root, 'npm/bin/bamboo.cjs'), launcher)
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version }))
  fs.writeFileSync(path.join(dir, 'bamboo-sidecars-v3.json'), JSON.stringify({
    schemaVersion: 3, version, artifacts: [{ target, assetName, sha256, sizeBytes: executable.length }],
  }))
  fs.writeFileSync(preload, [
    'const assert = require("node:assert/strict")',
    'const fs = require("node:fs")',
    'globalThis.fetch = async (url) => {',
    '  assert.equal(url, process.env.BAMBOO_TEST_URL)',
    '  fs.appendFileSync(process.env.BAMBOO_TEST_REQUESTS, "download\\n")',
    '  return new Response(Buffer.from(process.env.BAMBOO_TEST_BYTES, "base64"), { status: 200 })',
    '}',
  ].join('\n'))

  const run = (bytes) => spawnSync(process.execPath, ['--require', preload, launcher, '--version'], {
    encoding: 'utf8',
    timeout: 10_000,
    env: {
      ...process.env,
      BAMBOO_BROWSER_HOST_SCRIPT: '',
      BAMBOO_NPM_CACHE_DIR: cache,
      BAMBOO_TEST_URL: 'https://github.com/bigduu/Bamboo-agent/releases/download/v' + version + '/' + assetName,
      BAMBOO_TEST_REQUESTS: requests,
      BAMBOO_TEST_BYTES: bytes.toString('base64'),
    },
  })
  const first = run(executable), second = run(executable)
  assert.equal(first.status, 7, first.stderr)
  assert.equal(second.status, 7, second.stderr)
  assert.equal(first.stdout, '--version\n' + path.join(dir, 'browser-runtime', 'host.cjs') + '\n')
  assert.equal(second.stdout, first.stdout)
  assert.equal(fs.readFileSync(requests, 'utf8'), 'download\n')

  const cached = path.join(cache, version, target, assetName)
  const corrupted = Buffer.alloc(executable.length)
  fs.writeFileSync(cached, corrupted)
  const invalid = run(corrupted)
  assert.equal(invalid.status, 1)
  assert.match(invalid.stderr, /does not match the published binary SHA-256 and size/)
  assert.deepEqual(fs.readFileSync(cached), corrupted)
  assert.deepEqual(fs.readdirSync(path.dirname(cached)), [assetName])
})

test('npm assembly retains the release manifest and refuses an altered Browser Host', (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-npm-assembly-'))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  const result = spawnSync('python3', ['-B', '-c', [
    'import io, json, sys, tarfile',
    'from pathlib import Path',
    'from runpy import run_path',
    'packager = run_path("scripts/npm-release.py")',
    'files = {',
    '    "browser-runtime/host.cjs": b"// fixture",',
    '    "browser-runtime/package.json": b\'{"dependencies":{"playwright-core":"1.62.1"}}\',',
    '    "browser-runtime/package-lock.json": b\'{"packages":{"":{"dependencies":{"playwright-core":"1.62.1"}},"node_modules/playwright-core":{"version":"1.62.1"}}}\',',
    '}',
    'transport = io.BytesIO()',
    'with tarfile.open(fileobj=transport, mode="w:gz") as archive:',
    '    for name, data in files.items():',
    '        member = tarfile.TarInfo(name)',
    '        member.size = len(data)',
    '        archive.addfile(member, io.BytesIO(data))',
    'raw = transport.getvalue()',
    'sha256 = packager["sha256"]',
    'host = {"sizeBytes": len(raw), "sha256": sha256(raw),',
    '        "files": [{"path": name, "sha256": sha256(data), "sizeBytes": len(data)} for name, data in files.items()]}',
    'manifest = json.dumps({"schemaVersion": 3, "version": "2026.11.22", "browserHost": host}).encode()',
    'output = Path(sys.argv[1]) / "package"',
    'packager["assemble"](output, manifest, raw)',
    'metadata = json.loads((output / "package.json").read_bytes())',
    'assert metadata["name"] == "@bigduu/bamboo-agent" and metadata["version"] == "2026.11.22"',
    'assert "private" not in metadata and metadata["dependencies"] == {"playwright-core": "1.62.1"}',
    'assert (output / "bamboo-sidecars-v3.json").read_bytes() == manifest',
    'for name, data in files.items(): assert (output / name).read_bytes() == data',
    'try:',
    '    packager["assemble"](Path(sys.argv[1]) / "altered", manifest, raw[:-1] + bytes([raw[-1] ^ 1]))',
    'except AssertionError as error:',
    '    assert str(error) == "Browser Host archive changed"',
    'else:',
    '    raise AssertionError("The packager accepted changed Browser Host bytes")',
    'assert not (Path(sys.argv[1]) / "altered").exists()',
  ].join('\n'), dir], { cwd: root, encoding: 'utf8', timeout: 20_000 })
  assert.equal(result.status, 0, result.stderr)
})

test('the npm workflow keeps package verification outside the registry credential jobs', () => {
  const workflow = fs.readFileSync(path.join(root, '.github/workflows/publish-npm.yml'), 'utf8')
  const [prepare, registry] = workflow.split('\n  stage:\n')
  const [stage, publish] = registry.split('\n  publish:\n')
  assert.match(prepare, /on:\n  workflow_dispatch:/)
  assert.match(prepare, /refs\/heads\/dev' && github\.ref_protected/)
  assert.match(prepare, /npm pack "\$package" --dry-run --json --ignore-scripts/)
  assert.doesNotMatch(prepare, /secrets\.|id-token:|cargo/)
  assert.match(stage, /if: inputs\.operation == 'stage'/)
  assert.match(stage, /sha256sum --check --strict/)
  assert.match(stage, /NODE_AUTH_TOKEN:.*BAMBOO_NPM_STAGE_TOKEN/)
  assert.match(stage, /npm stage publish "\$NPM_TARBALL" --access public/)
  assert.doesNotMatch(stage, /id-token:/)
  assert.match(publish, /if: inputs\.operation == 'publish'/)
  assert.match(publish, /id-token: write/)
  assert.match(publish, /npm publish "\$NPM_TARBALL" --access public --tag latest --provenance/)
  assert.doesNotMatch(publish, /NODE_AUTH_TOKEN|secrets\./)
})

function runNpmPublish(t, responses, publishStatus = 0) {
  const workflow = fs.readFileSync(path.join(root, '.github/workflows/publish-npm.yml'), 'utf8')
  const script = workflow.match(/- name: Publish and verify the exact npm version\n[\s\S]*?\n        run: \|\n((?: {10}.*\n|\n)*)/u)?.[1]
  assert.ok(script, 'expected the workflow publication command')
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-npm-publish-'))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  const preload = path.join(dir, 'fixture.bash')
  const queue = path.join(dir, 'responses')
  const calls = path.join(dir, 'calls')
  fs.writeFileSync(queue, responses.join('\n') + '\n')
  fs.writeFileSync(calls, '')
  fs.writeFileSync(preload, String.raw`
curl() {
  local output next integrity version
  while (( $# > 1 )); do
    if [[ "$1" == --output ]]; then output="$2"; fi
    shift
  done
  [[ "$1" == "https://registry.npmjs.org/@bigduu%2fbamboo-agent/$VERSION" && -n "$output" ]] || return 99
  printf 'lookup\n' >> "$FIXTURE_CALLS"
  if IFS= read -r next < "$FIXTURE_RESPONSES"; then
    sed '1d' "$FIXTURE_RESPONSES" > "$FIXTURE_RESPONSES.next"
    mv "$FIXTURE_RESPONSES.next" "$FIXTURE_RESPONSES"
  fi
  case "$next" in
    match|mismatch|wrong-version)
      integrity="$INTEGRITY"
      version="$VERSION"
      if [[ "$next" == mismatch ]]; then integrity='sha512-different'; fi
      if [[ "$next" == wrong-version ]]; then version='9999.1.1'; fi
      printf '{"name":"@bigduu/bamboo-agent","version":"%s","dist":{"integrity":"%s"}}\n' "$version" "$integrity" > "$output"
      printf '200'
      ;;
    timeout) return 28 ;;
    '') printf '404' ;;
    *) printf '%s' "$next" ;;
  esac
}
npm() {
  [[ "$1" == publish && "$2" == "$NPM_TARBALL" ]] || return 99
  printf 'publish\n' >> "$FIXTURE_CALLS"
  return "$FIXTURE_PUBLISH_STATUS"
}
sleep() {
  printf 'sleep %s\n' "$1" >> "$FIXTURE_CALLS"
  SECONDS=$((SECONDS + $1))
}
`)
  const result = spawnSync('bash', ['-c', script], {
    cwd: root,
    encoding: 'utf8',
    timeout: 10_000,
    env: {
      ...process.env,
      BASH_ENV: preload,
      FIXTURE_RESPONSES: queue,
      FIXTURE_CALLS: calls,
      FIXTURE_PUBLISH_STATUS: String(publishStatus),
      VERSION: '9999.1.2',
      INTEGRITY: 'sha512-' + createHash('sha512').update('npm publication fixture').digest('base64'),
      NPM_TARBALL: path.join(dir, 'mock.tgz'),
    },
  })
  assert.ifError(result.error)
  return { status: result.status, log: result.stdout + result.stderr, calls: fs.readFileSync(calls, 'utf8').trim().split('\n') }
}

test('npm publication waits through delayed visibility and transient registry errors', (t) => {
  const result = runNpmPublish(t, ['404', '404', '503', 'timeout', 'match'])
  assert.equal(result.status, 0, result.log)
  assert.deepEqual(result.calls, [
    'lookup', 'publish', 'lookup', 'sleep 15', 'lookup', 'sleep 15', 'lookup', 'sleep 15', 'lookup',
  ])
  assert.match(result.log, /Verified @bigduu\/bamboo-agent@9999\.1\.2 on npm/)
})

test('npm publication verifies an existing matching version without another upload', (t) => {
  const result = runNpmPublish(t, ['match'])
  assert.equal(result.status, 0, result.log)
  assert.deepEqual(result.calls, ['lookup'])
})

test('npm publication refuses a conflicting existing version before upload', (t) => {
  const result = runNpmPublish(t, ['mismatch'])
  assert.equal(result.status, 1, result.log)
  assert.deepEqual(result.calls, ['lookup'])
  assert.match(result.log, /does not match the prepared package and integrity/)
})

test('npm publication rejects a registry response for a different version', (t) => {
  const result = runNpmPublish(t, ['404', 'wrong-version'])
  assert.equal(result.status, 1, result.log)
  assert.deepEqual(result.calls, ['lookup', 'publish', 'lookup'])
  assert.match(result.log, /does not match the prepared package and integrity/)
})

test('npm publication stops when the registry preflight cannot establish absence', (t) => {
  const result = runNpmPublish(t, ['503'])
  assert.equal(result.status, 1, result.log)
  assert.deepEqual(result.calls, ['lookup'])
  assert.match(result.log, /Could not check whether .* is already published.*503/)
})

test('npm publication verifies an upload whose result was uncertain without resending it', (t) => {
  const result = runNpmPublish(t, ['404', '404', 'match'], 1)
  assert.equal(result.status, 0, result.log)
  assert.deepEqual(result.calls, ['lookup', 'publish', 'lookup', 'sleep 15', 'lookup'])
  assert.match(result.log, /Checking the exact registry version after the publish error/)
})

test('npm publication fails at the verification deadline if the version stays absent', (t) => {
  const result = runNpmPublish(t, ['404'])
  assert.equal(result.status, 1, result.log)
  assert.equal(result.calls.filter(call => call === 'publish').length, 1)
  assert.ok(result.calls.filter(call => call.startsWith('sleep ')).length > 100)
  assert.match(result.log, /npm did not confirm .* within 30 minutes.*404/)
})
