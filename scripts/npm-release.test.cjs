const assert = require('node:assert/strict')
const { spawnSync } = require('node:child_process')
const { createHash } = require('node:crypto')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const test = require('node:test')

const root = path.resolve(__dirname, '..')
const targets = require('../npm/targets.json')
const platform = process.platform + '-' + process.arch
const nativeNames = Object.keys(targets).sort().flatMap((name) => ['bamboo-agent-' + name, 'bamboo-browser-runtime-' + name])
const packageNames = [...nativeNames, 'bamboo-agent']
const version = '9999.1.2'
const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex')

function scratch(t, label) {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), label)))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  return dir
}

test('the npm launcher runs the verified local executable using the original CLI arguments', {
  skip: process.platform === 'win32' || !targets[platform],
}, (t) => {
  const dir = scratch(t, 'bamboo-npm-launcher-')
  const name = '@bigduu/bamboo-agent'
  const native = name + '-' + platform
  const target = targets[platform]
  const assetName = 'bamboo-' + target
  const dependency = path.join(dir, 'node_modules', native)
  const executable = path.join(dependency, 'bin', assetName)
  const bytes = Buffer.from('#!/bin/sh\nprintf "%s\\n" "$1" "$BAMBOO_BROWSER_HOST_SCRIPT"\nexit 7\n')
  fs.mkdirSync(path.dirname(executable), { recursive: true })
  fs.mkdirSync(path.join(dir, 'bin'))
  fs.copyFileSync(path.join(root, 'npm/bin/bamboo.cjs'), path.join(dir, 'bin/bamboo.cjs'))
  fs.copyFileSync(path.join(root, 'npm/targets.json'), path.join(dir, 'targets.json'))
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name, version }))
  fs.writeFileSync(path.join(dir, 'bamboo-sidecars-v3.json'), JSON.stringify({
    schemaVersion: 3, version, artifacts: [{ target, assetName, sha256: sha256(bytes), sizeBytes: bytes.length }],
  }))
  const installedPackage = path.join(dependency, 'package.json')
  fs.writeFileSync(installedPackage, JSON.stringify({ name: native, version }))
  fs.writeFileSync(executable, bytes, { mode: 0o755 })
  const offline = path.join(dir, 'offline.cjs')
  fs.writeFileSync(offline, 'globalThis.fetch = async () => { throw Error("Unexpected network request") }')

  const run = () => spawnSync(process.execPath, ['--require', offline, 'bin/bamboo.cjs', 'serve'], {
    cwd: dir, encoding: 'utf8', timeout: 10_000,
    env: { ...process.env, BAMBOO_BROWSER_HOST_SCRIPT: '' },
  })
  const installed = run()
  assert.equal(installed.status, 7, installed.stderr)
  assert.equal(installed.stdout, 'serve\n' + path.join(dir, 'browser-runtime', 'host.cjs') + '\n')
  fs.writeFileSync(executable, Buffer.alloc(bytes.length))
  assert.match(run().stderr, /installed executable does not match/)
  fs.writeFileSync(installedPackage, JSON.stringify({ name: native, version: '9999.1.1' }))
  assert.match(run().stderr, /Expected @bigduu\/bamboo-agent-.*@9999.1.2/)
  fs.unlinkSync(installedPackage)
  assert.match(run().stderr, /Missing @bigduu\/bamboo-agent-.*optional dependencies enabled/)
})

test('the packer retains all executable and browser archives and their exact npm identities', (t) => {
  const dir = scratch(t, 'bamboo-npm-assembly-')
  const python = [
    'import base64, io, json, sys, tarfile',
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
    'import subprocess',
    'repo = Path(sys.argv[1])',
    'def git(*args): return subprocess.check_output(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org", "-c", "commit.gpgsign=false", *args], cwd=repo, encoding="utf8").strip()',
    'git("init", "-q")',
    'git("commit", "--allow-empty", "-qm", "Previous release")',
    'git("tag", "v9999.1.1")',
    'git("commit", "--allow-empty", "-qm", "修复启动", "-m", "Do not include body")',
    'version, source = "9999.1.2", git("rev-parse", "HEAD")',
    'git("tag", "v" + version)',
    'git("commit", "--allow-empty", "-qm", "Unreleased controller")',
    'targets = packager["TARGETS"]',
    'blobs, assets, entries = {}, {}, {}',
    'for index, target in enumerate(sorted(targets.values()), 1):',
    '    data = target.encode()',
    '    name = "bamboo-" + target + (".exe" if target.endswith("-msvc") else "")',
    '    blobs[index] = data',
    '    assets[target] = {"id": index, "size": len(data), "sha256": sha256(data)}',
    '    entries[target] = {"target": target, "assetName": name, "sizeBytes": len(data), "sha256": sha256(data)}',
    'manifest = json.dumps({"schemaVersion": 3, "version": version, "sourceRevision": source,',
    '                       "browserHost": host, "artifacts": list(entries.values())}).encode()',
    'browsers, receipts = {}, {}',
    'for index, target in enumerate(sorted(targets.values()), 11):',
    '    receipt = json.dumps({"schemaVersion": 1, "target": target, "sourceRevision": source,',
    '                          "hostSha256": sha256(files["browser-runtime/host.cjs"]),',
    '                          "packageLockSha256": sha256(files["browser-runtime/package-lock.json"]),',
    '                          "filesSha256": "2" * 64}).encode()',
    '    runtime = io.BytesIO()',
    '    with tarfile.open(fileobj=runtime, mode="w:gz") as archive:',
    '        for name, data in {**files, "browser-runtime/receipt.json": receipt}.items():',
    '            member = tarfile.TarInfo(name)',
    '            member.size = len(data)',
    '            archive.addfile(member, io.BytesIO(data))',
    '    raw_runtime = runtime.getvalue()',
    '    name = "bamboo-browser-runtime-v1-" + target + ".tar.gz"',
    '    browsers[target] = ({"assetName": name, "receiptSha256": sha256(receipt),',
    '                         "archive": {"sha256": sha256(raw_runtime), "sizeBytes": len(raw_runtime)}}, index)',
    '    receipts[target], blobs[index] = receipt, raw_runtime',
    'runtime_manifest = json.dumps({"kind": "bamboo-desktop-browser-runtimes/v1", "version": version,',
    '    "sourceRevision": source, "bambooManifestSha256": sha256(manifest),',
    '    "artifacts": [dict(record, target=t) for t, (record, _) in browsers.items()]}, indent=4).encode()',
    'scratch = Path(sys.argv[1])',
    'def copy_asset(asset_id, file): file.write_bytes(blobs[asset_id])',
    'packager["assemble"](scratch / "packages", manifest, raw, assets, (runtime_manifest, browsers), copy_asset, repository=repo)',
    'launcher = scratch / "packages/launcher"',
    'metadata = json.loads((launcher / "package.json").read_bytes())',
    'assert metadata["version"] == version and "private" not in metadata',
    'assert metadata["dependencies"] == {"playwright-core": "1.62.1"}',
    'assert metadata["optionalDependencies"] == {"@bigduu/bamboo-agent-" + p: version for p in targets}',
    'assert (launcher / "bamboo-sidecars-v3.json").read_bytes() == manifest',
    'for name, data in files.items(): assert (launcher / name).read_bytes() == data',
    'archives = scratch / "archives"',
    'packager["pack"](scratch / "packages", archives)',
    'receipt = json.loads((archives / "receipt.json").read_bytes())',
    'assert receipt["manifestSha256"] == sha256(manifest) and receipt["sourceRevision"] == source',
    'assert receipt["packages"][-1]["name"] == metadata["name"] and len(receipt["packages"]) == 11',
    'with tarfile.open(archives / receipt["packages"][-1]["filename"], mode="r:gz") as archive:',
    '    assert archive.extractfile("package/bamboo-desktop-browser-runtimes-v1.json").read() == runtime_manifest',
    '    assert json.load(archive.extractfile("package/release-notes-v1.json")) == {"schemaVersion":1,',
    '        "packageName":"@bigduu/bamboo-agent", "packageVersion":version, "sourceRevision":source, "changes":["修复启动"]}',
    'index = json.loads((launcher / "bamboo-npm-assets-v1.json").read_bytes())',
    'assert index["bambooManifestSha256"] == sha256(manifest) and index["sourceRevision"] == source',
    'for i, (platform, target) in enumerate(sorted(targets.items())):',
    '    package, browser = receipt["packages"][i*2:i*2+2]',
    '    with tarfile.open(archives / package["filename"], mode="r:gz") as archive:',
    '        metadata = json.load(archive.extractfile("package/package.json"))',
    '        os_name, cpu = platform.split("-")',
    '        assert metadata["name"] == package["name"] and metadata["version"] == version',
    '        assert metadata["os"] == [os_name] and metadata["cpu"] == [cpu]',
    '        assert metadata.get("libc") == ("glibc" if os_name == "linux" else None)',
    '        binary = archive.getmember("package/bin/" + entries[target]["assetName"])',
    '        assert binary.isfile() and binary.mode & 0o111',
    '        assert sha256(archive.extractfile(binary).read()) == entries[target]["sha256"]',
    '    record, asset_id = browsers[target]',
    '    with tarfile.open(archives / browser["filename"], mode="r:gz") as archive:',
    '        metadata = json.load(archive.extractfile("package/package.json"))',
    '        assert metadata["name"] == "@bigduu/bamboo-browser-runtime-" + platform',
    '        assert archive.extractfile("package/" + record["assetName"]).read() == blobs[asset_id]',
    '        assert archive.extractfile("package/receipt.json").read() == receipts[target]',
    '    assert base64.b64decode(index["artifacts"][target]["browserReceipt"]) == receipts[target]',
    '    for name, record in [("executable", package), ("browserRuntime", browser)]:',
    '        assert index["artifacts"][target][name] == {key: record[key] for key in ("sizeBytes", "sha256")}',
    'for output, browser, reader, error in [',
    '    ("bad-host", raw[:-1] + bytes([raw[-1] ^ 1]), copy_asset, "Browser Host archive changed"),',
    '    ("bad-exe", raw, lambda asset_id, file: file.write_bytes(b"X" * len(blobs[asset_id])),',
    '     "Unexpected Bamboo executable SHA-256"),',
    ']:',
    '    try:',
    '        packager["assemble"](scratch / output, manifest, browser, assets, (runtime_manifest, browsers), reader, repository=repo)',
    '    except AssertionError as failure:',
    '        assert error in str(failure)',
    '    else:',
    '        raise AssertionError("The packager accepted changed release bytes")',
  ].join('\n')
  const result = spawnSync('python3', ['-B', '-c', python, dir], { cwd: root, encoding: 'utf8', timeout: 60_000 })
  assert.equal(result.status, 0, result.error?.message || result.stderr)
})

test('npm workflow separates archive preparation, staging and OIDC publication', () => {
  const workflow = fs.readFileSync(path.join(root, '.github/workflows/publish-npm.yml'), 'utf8')
  const [prepare, registry] = workflow.split('\n  stage:\n')
  const [stage, publish] = registry.split('\n  publish:\n')
  assert.ok(prepare.includes("fetch-depth: ${{ github.job == 'prepare' && '0' || '1' }}"))
  assert.match(prepare, /on:\n  workflow_dispatch:/)
  assert.match(prepare, /refs\/heads\/dev' && github\.ref_protected/)
  assert.match(prepare, /scripts\/npm-release\.py assemble/)
  assert.match(prepare, /scripts\/npm-release\.py pack/)
  assert.doesNotMatch(prepare, /secrets\.|id-token:|cargo/)
  assert.match(stage, /BAMBOO_NPM_STAGE_TOKEN/)
  assert.match(stage, /scripts\/npm-publish\.sh stage/)
  assert.doesNotMatch(stage, /id-token:/)
  assert.match(publish, /needs: \[prepare, stage\]/)
  assert.match(publish, /id-token: write/)
  assert.match(publish, /mode=publish-staged/)
  assert.doesNotMatch(publish, /NODE_AUTH_TOKEN|secrets\./)
})

test('an interrupted binary transfer retries the original asset and discards partial bytes', (t) => {
  const dir = scratch(t, 'bamboo-npm-download-');
  const python = [
    'from pathlib import Path',
    'from runpy import run_path',
    'import subprocess, sys, time',
    'from unittest.mock import patch',
    'download = run_path("scripts/npm-release.py")["download_release_asset"]',
    'calls = []',
    'def request(command, stdout, **_):',
    '    calls.append(command)',
    '    stdout.write(b"partial" if len(calls) == 1 else b"official bytes")',
    '    return subprocess.CompletedProcess(command, 1, stderr=b"unexpected EOF") if len(calls) == 1 else subprocess.CompletedProcess(command, 0, stderr=b"")',
    'output = Path(sys.argv[1]) / "asset"',
    'with patch.object(subprocess, "run", side_effect=request), patch.object(time, "sleep"):',
    '    download(17, output)',
    'assert output.read_bytes() == b"official bytes" and calls[0] == calls[1]',
  ].join('\n');
  const run = spawnSync('python3', ['-B', '-c', python, dir], { cwd: root, encoding: 'utf8', timeout: 10_000 });
  assert.equal(run.status, 0, run.error?.message || run.stderr);
});

function runPublish(t, replies = {}, { mode = 'publish', publishStatus = 0, corrupt = false, measureUploads = false } = {}) {
  const dir = scratch(t, 'bamboo-npm-publish-')
  const calls = path.join(dir, 'calls')
  fs.writeFileSync(calls, '')
  for (const [name, responses] of Object.entries(replies)) {
    fs.writeFileSync(path.join(dir, name + '.responses'), responses.join('\n') + '\n')
  }
  const bytes = 'npm archive fixture'
  const integrity = 'sha512-' + createHash('sha512').update(bytes).digest('base64')
  const packages = packageNames.map((name) => {
    const filename = 'bigduu-' + name + '-' + version + '.tgz'
    fs.writeFileSync(path.join(dir, filename), bytes)
    return { name: '@bigduu/' + name, filename, sha256: sha256(bytes), integrity }
  })
  const receipt = JSON.stringify({ version, sourceRevision: '1'.repeat(40), manifestSha256: '2'.repeat(64), packages })
  fs.writeFileSync(path.join(dir, 'receipt.json'), receipt)
  if (corrupt) fs.appendFileSync(path.join(dir, packages.at(-1).filename), 'changed')
  const fixtureScript = [
    "curl() {",
    "  local output next integrity version name response_name queue required deadline",
    "  while (( $# > 1 )); do",
    "    if [[ \"$1\" == --output ]]; then output=\"$2\"; fi",
    "    shift",
    "  done",
    "  [[ \"$1\" == https://registry.npmjs.org/@bigduu%2fbamboo-*\"/$FIXTURE_VERSION\" && -n \"$output\" ]] || return 99",
    "  name=\"${1#https://registry.npmjs.org/@bigduu%2f}\"",
    "  name=\"${name%/*}\"",
    "  printf 'lookup %s\\n' \"$name\" >> \"$FIXTURE_CALLS\"",
    "  queue=\"$name.responses\"",
    "  next=match",
    "  if [[ -f \"$queue\" ]]; then",
    "    if IFS= read -r next < \"$queue\"; then",
    "      sed '1d' \"$queue\" > \"$queue.next\"",
    "      mv \"$queue.next\" \"$queue\"",
    "    else",
    "      next=404",
    "    fi",
    "  fi",
    "  case \"$next\" in",
    "    match|mismatch|wrong-version|wrong-name|parallel-match)",
    "      integrity=\"$FIXTURE_INTEGRITY\"",
    "      version=\"$FIXTURE_VERSION\"",
    "      if [[ \"$next\" == mismatch ]]; then integrity='sha512-different'; fi",
    "      if [[ \"$next\" == wrong-version ]]; then version='9999.1.1'; fi",
    "      response_name=\"$name\"",
    "      if [[ \"$next\" == wrong-name ]]; then response_name='bamboo-unexpected'; fi",
    "      printf '{\"name\":\"@bigduu/%s\",\"version\":\"%s\",\"dist\":{\"integrity\":\"%s\"}}\\n' \"$response_name\" \"$version\" \"$integrity\" > \"$output\"",
    "      if [[ \"$next\" == parallel-match ]]; then",
    "        printf 'readback-start %s\\n' \"$name\" >> \"$FIXTURE_CALLS\"",
    "        required=10",
    "        deadline=$((SECONDS + 5))",
    "        while [[ \"$(grep -c '^readback-start ' \"$FIXTURE_CALLS\")\" -lt \"$required\" ]]; do",
    "          (( SECONDS < deadline )) || return 99",
    "          command sleep 0.02",
    "        done",
    "        printf 'readback-end %s\\n' \"$name\" >> \"$FIXTURE_CALLS\"",
    "      fi",
    "      printf '200'",
    "      ;;",
    "    timeout) return 28 ;;",
    "    *) printf '%s' \"$next\" ;;",
    "  esac",
    "}",
    "npm() {",
    "  local mode=\"$1\" archive name deadline",
    "  shift",
    "  if [[ \"$mode\" == stage ]]; then",
    "    [[ \"$1\" == publish ]] || return 99",
    "    shift",
    "  else",
    "    [[ \"$mode\" == publish ]] || return 99",
    "  fi",
    "  archive=\"$1\"",
    "  [[ -f \"$archive\" ]] || return 99",
    "  name=\"${archive#./bigduu-}\"",
    "  name=\"${name%-$FIXTURE_VERSION.tgz}\"",
    "  printf '%s %s\\n' \"$mode\" \"$name\" >> \"$FIXTURE_CALLS\"",
    "  if [[ \"$FIXTURE_MEASURE_UPLOADS\" == 1 && \"$name\" != bamboo-agent ]]; then",
    "    printf 'upload-start %s\\n' \"$name\" >> \"$FIXTURE_CALLS\"",
    "    deadline=$((SECONDS + 5))",
    "    while [[ \"$(grep -c '^upload-start ' \"$FIXTURE_CALLS\")\" -lt 4 ]]; do",
    "      (( SECONDS < deadline )) || return 99",
    "      command sleep 0.02",
    "    done",
    "    printf 'upload-end %s\\n' \"$name\" >> \"$FIXTURE_CALLS\"",
    "  fi",
    "  return \"$FIXTURE_PUBLISH_STATUS\"",
    "}",
    "sleep() {",
    "  printf 'sleep %s\\n' \"$1\" >> \"$FIXTURE_CALLS\"",
    "  SECONDS=$((SECONDS + $1))",
    "}",
    "export -f curl npm sleep",
    'source scripts/npm-publish.sh "$@"',
  ].join('\n') + '\n'
  const env = {
    ...process.env, FIXTURE_CALLS: calls, FIXTURE_VERSION: version,
    FIXTURE_PUBLISH_STATUS: String(publishStatus), FIXTURE_INTEGRITY: integrity,
    FIXTURE_MEASURE_UPLOADS: measureUploads ? "1" : "0",
  }
  delete env.BASH_ENV
  const result = spawnSync('bash', ['-s', '--', mode, dir, sha256(receipt)], {
    cwd: root, encoding: 'utf8', timeout: 20_000, env, input: fixtureScript,
  })
  assert.ifError(result.error)
  return { status: result.status, log: result.stdout + result.stderr, calls: fs.readFileSync(calls, 'utf8').trim().split('\n').filter(Boolean) }
}

test('npm verifies native versions before publishing the launcher and retries reads after an uncertain upload', (t) => {
  const [first, ...other] = nativeNames
  const result = runPublish(t, { [first]: ['404', '404', '503', 'timeout', 'match'], 'bamboo-agent': ['404', '404', 'match'] }, { publishStatus: 1 })
  assert.equal(result.status, 0, result.log)
  assert.equal(result.calls[0], 'lookup bamboo-agent')
  assert.deepEqual(result.calls.slice(-3), ['lookup bamboo-agent', 'publish bamboo-agent', 'lookup bamboo-agent'])
  const platformCalls = result.calls.slice(1, -3)
  assert.deepEqual(platformCalls.filter((call) => call.endsWith(' ' + first) || call.startsWith('sleep ')), [
    'lookup ' + first, 'publish ' + first, 'lookup ' + first, 'sleep 15',
    'lookup ' + first, 'sleep 15', 'lookup ' + first, 'sleep 15', 'lookup ' + first,
  ])
  assert.deepEqual(platformCalls.filter((call) => other.some((name) => call.endsWith(' ' + name))).sort(),
    other.flatMap((name) => Array(2).fill('lookup ' + name)).sort())
})

test('npm caps uploads at four without making later uploads wait for earlier registry readbacks', (t) => {
  const replies = Object.fromEntries(nativeNames.map((name) => [
    name, ['404', 'parallel-match'],
  ]))
  replies['bamboo-agent'] = ['404', '404', 'match']
  // All ten readbacks must be able to start even while earlier reads remain pending.
  const result = runPublish(t, replies, { measureUploads: true })
  assert.equal(result.status, 0, result.log)
  assert.equal(result.calls[0], 'lookup bamboo-agent')
  assert.deepEqual(result.calls.slice(-3), ['lookup bamboo-agent', 'publish bamboo-agent', 'lookup bamboo-agent'])
  const platformCalls = result.calls.slice(1, -3)
  assert.deepEqual(platformCalls.filter((call) => call.startsWith('publish ')).sort(),
    nativeNames.map((name) => 'publish ' + name).sort())

  for (const [phase, expectedPeak] of [['upload', 4], ['readback', 10]]) {
    const active = new Set()
    let peak = 0
    for (const call of platformCalls) {
      const [action, name] = call.split(' ')
      if (action === phase + '-start') {
        active.add(name)
        peak = Math.max(peak, active.size)
      } else if (action === phase + '-end') {
        assert.ok(active.delete(name), call)
      }
    }
    assert.equal(peak, expectedPeak)
    assert.equal(active.size, 0)
  }
  const lastUpload = platformCalls.findLastIndex((call) => call.startsWith('upload-end '))
  const firstReadback = platformCalls.findIndex((call) => call.startsWith('readback-start '))
  assert.ok(lastUpload < firstReadback)
})

test('npm reuses matching versions and checks the entire retained archive set before any registry write', (t) => {
  const present = runPublish(t)
  assert.equal(present.status, 0, present.log)
  assert.equal(present.calls[0], 'lookup bamboo-agent')
  assert.equal(present.calls.at(-1), 'lookup bamboo-agent')
  assert.deepEqual(present.calls.slice(1, -1).sort(), nativeNames.flatMap((name) => Array(2).fill('lookup ' + name)).sort())
  const bad = runPublish(t, {}, { corrupt: true })
  assert.equal(bad.status, 1, bad.log)
  assert.deepEqual(bad.calls, [])
  const conflict = runPublish(t, { 'bamboo-agent': ['mismatch'], [nativeNames[0]]: ['404'] })
  assert.equal(conflict.status, 1, conflict.log)
  assert.deepEqual(conflict.calls, ['lookup bamboo-agent'])
})

test('npm blocks the launcher when a platform worker fails verification', (t) => {
  const [first, second] = nativeNames
  for (const [response, message] of [
    ['mismatch', /does not match the prepared package and integrity/],
    ['wrong-version', /does not match the prepared package and integrity/],
    ['wrong-name', /does not match the prepared package and integrity/],
    ['503', /Could not check whether .* is already published.*503/],
  ]) {
    const result = runPublish(t, { [first]: [response] })
    assert.equal(result.status, 1, result.log)
    assert.equal(result.calls[0], 'lookup bamboo-agent')
    assert.deepEqual(result.calls.slice(1).sort(), nativeNames.map((name) => 'lookup ' + name).sort())
    assert.match(result.log, message)
  }
  const changed = runPublish(t, {
    [first]: ['404', 'mismatch'], 'bamboo-agent': ['404', '404', 'match'],
  })
  assert.equal(changed.status, 1, changed.log)
  assert.match(changed.log, /does not match the prepared package and integrity/)
  assert.equal(changed.calls.filter((call) => call === 'lookup bamboo-agent').length, 1)

  const absent = runPublish(t, {
    [first]: ['404'], [second]: ['404', 'match'], 'bamboo-agent': ['404', '404', 'match'],
  })
  assert.equal(absent.status, 1, absent.log)
  assert.deepEqual(absent.calls.filter((call) => call.startsWith('publish ')).sort(),
    [first, second].map((name) => 'publish ' + name).sort())
  assert.equal(absent.calls.filter((call) => call === 'lookup bamboo-agent').length, 1)
  assert.ok(absent.calls.filter((call) => call.startsWith('sleep ')).length > 100)
  assert.match(absent.log, /npm did not confirm .* within 30 minutes.*404/)
})

test('staging uploads only natives and the same workflow can publish the launcher after approval', (t) => {
  const [first, ...other] = nativeNames
  const staged = runPublish(t, { [first]: ['404'] }, { mode: 'stage' })
  assert.equal(staged.status, 0, staged.log)
  assert.deepEqual(staged.calls, ['lookup bamboo-agent', 'lookup ' + first, 'stage ' + first, ...other.map((name) => 'lookup ' + name)])
  const approved = runPublish(t, { [first]: ['404', 'match'], 'bamboo-agent': ['404', '404', 'match'] }, { mode: 'publish-staged' })
  assert.equal(approved.status, 0, approved.log)
  assert.deepEqual(approved.calls, [
    'lookup bamboo-agent', 'lookup ' + first, 'lookup ' + first, ...other.map((name) => 'lookup ' + name),
    'lookup bamboo-agent', 'publish bamboo-agent', 'lookup bamboo-agent',
  ])
})

test('automatic npm handoff follows the manifest and preserves the original publisher identity', async () => {
  const { handoff } = require('./npm-handoff.cjs')
  const source = 'a'.repeat(40)
  const env = { GITHUB_REPOSITORY: 'bigduu/Bamboo-agent', GITHUB_REF: 'refs/heads/dev',
    GITHUB_REF_PROTECTED: 'true', GITHUB_EVENT_NAME: 'workflow_run', INPUT_VERSION: '2026.12.10',
    INPUT_SOURCE: source, INPUT_PUBLISHER_RUN_ID: '123456', INPUT_PUBLISHER_ATTEMPT: '2' }
  const release = { tag_name: 'v2026.12.10', target_commitish: source, draft: false, prerelease: false,
    assets: [{ name: 'bamboo-desktop-browser-runtimes-v1.json', state: 'uploaded' }] }
  const writes = []
  const run = (action, changes = {}, overrides = {}, published = '2026.12.9', runs = []) =>
    handoff(action, { ...env, ...changes }, (...args) => {
      if (args[0] === 'workflow') return writes.push(args)
      assert.equal(args[0], 'api')
      if (args.at(-1).endsWith('releases/latest')) return JSON.stringify({ ...release, ...overrides })
      assert.match(args.at(-1), /publish-npm\.yml\/runs\?branch=dev&event=workflow_dispatch/)
      return JSON.stringify({ workflow_runs: runs })
    }, async () => ({ name: '@bigduu/bamboo-agent', version: published }))

  for (const bad of [{ GITHUB_REF_PROTECTED: 'false' }, { GITHUB_REF: 'refs/heads/main' },
    { INPUT_SOURCE: 'head' }, { INPUT_PUBLISHER_RUN_ID: '0' }, { INPUT_PUBLISHER_ATTEMPT: '' }]) {
    await assert.rejects(run('request', bad))
  }
  for (const bad of [{ assets: [] }, { prerelease: true }, { draft: true }, { target_commitish: 'b'.repeat(40) }]) {
    await assert.rejects(run('request', {}, bad))
  }
  assert.equal(await run('request', {}, { tag_name: 'v2026.12.11' }), false)
  assert.equal(await run('request', {}, {}, '2026.12.10'), false)
  assert.equal(await run('request', {}, {}, '2026.12.11'), false)
  assert.equal(await run('request', {}, {}, '2026.12.9', [{ display_title: 'Publish Bamboo npm 2026.12.10', id: 10 }]), false)
  const queued = { GITHUB_EVENT_NAME: 'workflow_dispatch' }
  assert.equal(await run('verify', queued), true)
  assert.equal(await run('verify', queued, {}, '2026.12.11'), false)
  assert.equal(writes.length, 0)
  assert.equal(await run('request'), true)
  assert.deepEqual(writes, [['workflow', 'run', 'publish-npm.yml', '--repo', 'bigduu/Bamboo-agent', '--ref', 'dev',
    '-f', 'operation=publish', '-f', 'automatic=true', '-f', 'version=2026.12.10', '-f', 'source=' + source,
    '-f', 'publisher_run_id=123456', '-f', 'publisher_attempt=2']])
})

test('only the successful protected runtime publisher can request a new npm release', () => {
  const workflow = fs.readFileSync(path.join(root, '.github/workflows/publish-desktop-browser.yml'), 'utf8')
  const [build, handoff] = workflow.split('\n  request-npm:\n')
  assert.match(build, /version: \$\{\{ steps.release.outputs.version \}\}/)
  assert.match(handoff, /needs: \[plan, publish\]/)
  assert.match(handoff, /needs.publish.result == 'success'/)
  assert.match(handoff, /github.ref_protected/)
  assert.match(handoff, /BAMBOO_PAUSE_NPM_HANDOFF/)
  assert.match(handoff, /INPUT_SOURCE: \$\{\{ needs.plan.outputs.source \}\}/)
  assert.match(handoff, /INPUT_PUBLISHER_RUN_ID: \$\{\{ github.event.workflow_run.id \}\}/)
  assert.match(handoff, /INPUT_PUBLISHER_ATTEMPT: \$\{\{ github.event.workflow_run.run_attempt \}\}/)
  assert.doesNotMatch(handoff, /id-token:|contents: write|secrets\.|npm publish|github.run_id/)
  const publisher = fs.readFileSync(path.join(root, '.github/workflows/publish-npm.yml'), 'utf8')
  assert.match(publisher, /if: inputs.automatic[\s\S]*npm-handoff\.cjs verify[\s\S]*npm-release\.py assemble/)
})

test('signed official plugin packages install offline and reject modified release inputs', () => {
  const workflow = fs.readFileSync(path.join(root, '.github/workflows/publish-plugins.yml'), 'utf8')
  const [prepare, registry] = workflow.split('\n  stage:\n')
  const [stage, publish] = registry.split('\n  publish:\n')
  assert.match(prepare, /refs\/heads\/dev' && github.ref_protected/)
  assert.match(prepare, /default: verify/)
  assert.doesNotMatch(prepare, /secrets\.|id-token:/)
  assert.match(stage, /BAMBOO_NPM_STAGE_TOKEN/)
  assert.doesNotMatch(stage, /id-token:/)
  assert.match(publish, /id-token: write/)
  assert.doesNotMatch(publish, /NODE_AUTH_TOKEN|secrets\./)
  const result = spawnSync('python3', ['-B', 'scripts/plugin-npm.test.py'], {
    cwd: root, encoding: 'utf8', timeout: 60_000,
  })
  assert.equal(result.status, 0, result.error?.message || result.stderr)
})
