const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { spawnSync } = require('node:child_process')
const { test } = require('node:test')
require('./crate-release-timing.test.cjs')
const { archivedBootstrap } = require('./tests/main-authority-bootstrap-fixture.cjs')
const { assertVersion, assertManualVersion, validateSource, validateReceipt, nextVersion, selectVersion,
  plan, publish, sha256, githubArgs, receiptBody, readBodyReceipt, releaseNotes,
  frontendIdentity, verifyPackageArchive, preserveFrontend, verifyPreservedFrontend,
  shouldMakeLatest, gitIsAncestor, canonicalJson, signReceipt, authenticateReceipt,
  readAuthenticatedReceipt, assertSigningKey, assertSigningConfiguration, verifyRegistrySource, highestStableVersion, registryHead,
  command, spawnCommand, assertCurrentMain, currentMainWrite, createPreparation, validatePreparation,
  resumePrepared, assertAdmissionCompatibility, waitForCargoArchive, makePackagedCrateReader } = require('./crate-release.cjs')

const clone = (value) => JSON.parse(JSON.stringify(value))
const sourceRevision = 'a'.repeat(40)
const identity = { repository: 'bigduu/Bamboo-agent', sourceRevision,
  frontend: { packageName: '@bigduu/lotus-next', packageVersion: '2026.9.22',
    bundleHash: `sha256:${'b'.repeat(64)}`, lock: { sourceRevision: 'c'.repeat(40) } } }
const crates = ['bamboo-domain', 'bamboo-server', 'bamboo-agent']
const frontendBytes = { manifestSha256: 'd'.repeat(64), archiveSha256: 'e'.repeat(64) }
const checksum = 'f'.repeat(64)
const now = new Date('2026-10-07T12:00:00Z')
const signingKey = '7'.repeat(64)
const signingKeyDigest = sha256(Buffer.from(signingKey, 'hex'))

test('locate packaged crates once per publisher without querying Cargo before the first read', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-package-directory-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  const firstTarget = path.join(directory, 'first target')
  const secondTarget = path.join(directory, 'second target')
  const domainArchive = 'bamboo-domain-2026.11.39.crate'
  const agentArchive = 'bamboo-agent-2026.11.39.crate'
  for (const target of [firstTarget, secondTarget]) {
    fs.mkdirSync(path.join(target, 'package'), { recursive: true })
  }
  fs.writeFileSync(path.join(firstTarget, 'package', domainArchive), 'first domain')
  fs.writeFileSync(path.join(firstTarget, 'package', agentArchive), 'first agent')
  fs.writeFileSync(path.join(secondTarget, 'package', domainArchive), 'second domain')

  let queries = 0
  const readMetadata = (args) => {
    assert.deepEqual(args, ['cargo', 'metadata', '--format-version', '1', '--no-deps'])
    return { target_directory: [firstTarget, secondTarget][queries++] }
  }
  const readFirst = makePackagedCrateReader(readMetadata)
  assert.equal(queries, 0)
  assert.deepEqual(readFirst(domainArchive), Buffer.from('first domain'))
  assert.deepEqual(readFirst(agentArchive), Buffer.from('first agent'))
  assert.equal(queries, 1)

  const readSecond = makePackagedCrateReader(readMetadata)
  assert.equal(queries, 1)
  assert.deepEqual(readSecond(domainArchive), Buffer.from('second domain'))
  assert.equal(queries, 2)
})

test('wait for the exact Cargo download route before accepting the archived crate', async () => {
  const archive = new Response('crate bytes')
  const requests = []
  const delays = []
  const response = await waitForCargoArchive('bamboo-skills', '2026.11.30', async (url, allowMissing) => {
    requests.push([url, allowMissing])
    return requests.length === 1 ? null : archive
  }, async (seconds) => { delays.push(seconds) })
  const request = ['https://static.crates.io/crates/bamboo-skills/2026.11.30/download', true]
  assert.deepEqual(requests, [request, request])
  assert.deepEqual(delays, [10])
  assert.equal(response, archive)
})

test('a permanently missing Cargo download fails after the bounded wait', async () => {
  let reads = 0
  const delays = []
  await assert.rejects(waitForCargoArchive('bamboo-skills', '2026.11.30', async () => {
    reads++
    return null
  }, async (seconds) => { delays.push(seconds) }), /Timed out waiting for Cargo download: bamboo-skills@2026\.11\.30/)
  assert.equal(reads, 60)
  assert.deepEqual(delays, Array(59).fill(10))
})

// Public original payload; authentication below always uses the inert test key.
const original2371 = {
  "schemaVersion": 1,
  "version": "2026.10.19",
  "identity": {
    "repository": "bigduu/Bamboo-agent",
    "sourceRevision": "4786b7db862cabbebce49e288da62b284ccf5b72",
    "frontend": {
      "packageName": "@bigduu/lotus-next",
      "packageVersion": "2026.10.24",
      "bundleHash": "sha256:cef2c6028f9ef9417a94e5a58f52c6e9f5f3f5217b0e56f51465055ad5c56d56",
      "lock": {
        "schemaVersion": 1,
        "packageName": "@bigduu/lotus-next",
        "packageVersion": "2026.10.24",
        "sourceRevision": "73224b3f0bd6955c4c6c6095f874a951bb68f05e",
        "sourceDirty": false,
        "entrypoint": "index.html",
        "resourcesSha256": "071ccbfe240cf0daf8c54a42f6a4e1d83f14f376f355f6120db3b0d6a4e94e71",
        "manifestSha256": "db98f9716c66c4c83759c79215f151d47046a20dc9a9e50619ab0de8eb5c3ffe"
      }
    }
  },
  "crates": [
    "bamboo-a2a",
    "bamboo-domain",
    "bamboo-agent-core",
    "bamboo-subagent",
    "bamboo-broker",
    "bamboo-config",
    "bamboo-compression",
    "bamboo-infrastructure",
    "bamboo-llm",
    "bamboo-plugin-protocol",
    "bamboo-plugin",
    "bamboo-hooks",
    "bamboo-mcp",
    "bamboo-memory",
    "bamboo-metrics",
    "bamboo-skills",
    "bamboo-storage",
    "bamboo-tickets",
    "bamboo-permission",
    "bamboo-tools",
    "bamboo-engine",
    "bamboo-notification",
    "bamboo-projects",
    "bamboo-server-tools",
    "bamboo-sdk",
    "bamboo-orchestration",
    "bamboo-server",
    "bamboo-client-core",
    "bamboo-tui",
    "bamboo-agent"
  ],
  "frontendBytes": {
    "manifestSha256": "4124626b555f6e0663886c494514a21d0ea236670f2bed0dd0a88dc273e7ed9b",
    "archiveSha256": "1229f64a5665f69683a00facfba560d7596eacf2d387859a9bab486588386e84"
  },
  "automatic": true,
  "completed": false,
  "ciRun": "https://github.com/bigduu/Bamboo-agent/actions/runs/40588035791",
  "packageChecksums": {
    "bamboo-a2a": "f0a5d410d0324481a21764a4f28c94ae681ad4917f18a0a2aedd4d989887c8b6",
    "bamboo-domain": "6c5cce9716c093cbc2736daedb4e8da9da2c4baefa7ae4b83fecf9e64170778b",
    "bamboo-agent-core": "60a807caa62231b9cf88bb60cf3d691cc5b965e19103af13986d6a4d93e0b47d",
    "bamboo-subagent": "73a24b38e5302a8f3c3eb49ece909a14a4ee66eed02eb59d935649440c2949d8",
    "bamboo-broker": "42fd0920b635fd2ef39f11e92ace1669eea2ebeb29155c7cd4c69816a535869b",
    "bamboo-config": "04e3cf67ba023e3deb9cbccd74d25d07328cf179cf20f723c6891edbafe4eaf3",
    "bamboo-compression": "9c4c96f22ae5df2c0b258216346f45ae996382aa6f3a3f957a85cdbe81eb39b6",
    "bamboo-infrastructure": "ea01f62092fac3cdbbf3f16bc076aacac26b8d63611abadfd6a23421a804ef05",
    "bamboo-llm": "a6b609a6c9ed9fddd2fe447f799a9610570e6b8a52122bb66eef1cfe50b9f793",
    "bamboo-plugin-protocol": "c8c2db13d4acb3683c52e9e4448e21961b0c06b79a3783a94470ac6504b06fd2",
    "bamboo-plugin": "d9387e51363ce7ccfad74104f2b7cdd11687a04619738b06b5a0d2d46c4b5c8d",
    "bamboo-hooks": "354745d3c789a44b64225cdf44931fbfad703669a29ce220f540d819cf9c02cc",
    "bamboo-mcp": "f80f33f0c1f502bee641d032f9bb6ad5a528348a40ecfb1d212a5059cfe3d1a9",
    "bamboo-memory": "b051a8a794f033fadfc7524eb777b2adb7412bcc17143a0de718230a64a69167",
    "bamboo-metrics": "795864a70eb645da459a470b256fb0cd841f37509d559f1191b3028cb7a7a0a8",
    "bamboo-skills": "5d9618c4eea3e9db746bed466a7e229fb409c7448332b8b1add483133c8df183",
    "bamboo-storage": "559f0c505ea455c4d007ba941f6e76fff5f60a6a64af80b45d556c337609eb89",
    "bamboo-tickets": "8f5b7b82ce6d3355284dff18329bbd4a136b18b22d672e6a916c352c5c69e056",
    "bamboo-permission": "835aa403de57e49dde1a6599884656c149e6e1d33eeb066058daeeab2859e0c3",
    "bamboo-tools": "b2162c1ff09ba8128da5fd9ecfa4b9f5d4ffac331f13fc05f5ccbf0d29dad3bd",
    "bamboo-engine": "da8e1f2e4be0fd3ec32ded96db4108ca9cfc2b85281de1f0471acb2c431d469e",
    "bamboo-notification": "03b6e612584be85e975c998dfb59afc5b7a6d272a78f161a35619eb6655d5f17",
    "bamboo-projects": "527ab8659aa35377d00c6c1ccbabee8286aa5c9e7b5dbcde2b2c8358e21f4af0",
    "bamboo-server-tools": "c3e7508cf3ba0765b16d0174113389af5dc5c391fbf91a2fcd1acd79d0237c83",
    "bamboo-sdk": "031f5a4dbce6a3e495361f56d31a7d3d1a82f9a593128581e65b38509229d37d",
    "bamboo-orchestration": "63f9bcb0b877d3d8025560d837869c5150ab3634d3711be3d46310570aab8340",
    "bamboo-server": "e27bf09786d443f525bad90dd5579734511a59f7e36a399e6810ce38fbaceed3"
  },
  "publisherRunId": "40613036533",
  "validation": {
    "schemaVersion": 1,
    "kind": "bamboo-frozen-dev-release/v1",
    "repository": "bigduu/Bamboo-agent",
    "sourceRevision": "4786b7db862cabbebce49e288da62b284ccf5b72",
    "sourceTree": "b9735f6b88a49ee90cd2442180fd22cfcec7264b",
    "cutRevision": "4786b7db862cabbebce49e288da62b284ccf5b72",
    "releaseHead": "4786b7db862cabbebce49e288da62b284ccf5b72",
    "baseRevision": "3fe8712595e2f68c06228cfb179c6436f6ce09e4",
    "featurePr": 2369,
    "validatedRevision": "76e8ba97d68dc38c64e0373e1575d60288485ffb",
    "ciRun": {
      "id": 40588035791,
      "run_attempt": 1,
      "workflow_id": 237621118,
      "check_suite_id": 110015204391,
      "name": "CI",
      "event": "pull_request",
      "head_sha": "7b0dd9082bdd34ff90117ffc50eeedec803edd0c",
      "head_branch": "bamboo/ci/2318-combined-flow",
      "status": "completed",
      "conclusion": "success",
      "html_url": "https://github.com/bigduu/Bamboo-agent/actions/runs/40588035791",
      "repository": {
        "full_name": "bigduu/Bamboo-agent"
      },
      "head_repository": {
        "full_name": "bigduu/Bamboo-agent"
      }
    }
  }
}
const makeReceipt = (extra = {}) => signReceipt({ schemaVersion: 1, version: '2026.10.8',
  identity: clone(identity), crates: [...crates], frontendBytes: { ...frontendBytes },
  automatic: true, completed: false, ciRun: null, packageChecksums: {}, ...extra }, signingKey)
const release = (receipt, extra = {}) => ({ id: 42, tag_name: `v${receipt.version}`,
  target_commitish: receipt.identity.sourceRevision, draft: true, body: receiptBody(receipt), ...extra })

function fixture(extra = {}) {
  const calls = []
  const completions = []
  const bodies = []
  const published = new Map()
  const context = { automatic: true, identity: clone(identity), crates: [...crates],
    timing: require('./crate-release.cjs').createPublicationTiming({ crates, report: () => {} }),
    frontendBytes: { ...frontendBytes }, now,
    releases: async () => [], receipts: [], tags: async () => [], versions: async () => [],
    readReceipt: async (entry, options) => readAuthenticatedReceipt(entry, signingKey, options),
    verifyReceipt: (receipt) => authenticateReceipt(receipt, signingKey),
    assertSigningKey: () => assertSigningConfiguration(signingKey, signingKeyDigest),
    assertCurrentMain: async () => {},
    tagSource: async () => sourceRevision,
    registryFrontier: async () => [],
    isAncestor: async () => { throw new Error('Unexpected source ancestry lookup') },
    reserve: async (receipt) => {
      calls.push('reserve')
      const entry = release(signReceipt(receipt, signingKey))
      bodies.push(entry.body)
      return entry
    },
    ensureTag: async () => { calls.push('tag') },
    ensureFrontend: async () => { calls.push('frontend') },
    saveReceipt: async (_entry, receipt) => {
      signReceipt(receipt, signingKey)
      bodies.push(receiptBody(receipt))
      calls.push(`save:${Object.keys(receipt.packageChecksums).length}:${receipt.completed}`)
    },
    registry: async (crate) => published.get(crate) || null,
    package: async (crate) => { calls.push(`package:${crate}`); return checksum },
    cargoPublish: async (crate) => { calls.push(`publish:${crate}`); published.set(crate, { checksum }); return { status: 0, output: '' } },
    verifyArchive: async (crate) => { calls.push(`verify:${crate}`) },
    wait: async () => { calls.push('wait') },
    complete: async (_entry, receipt, makeLatest) => { calls.push('complete'); completions.push({ version: receipt.version, makeLatest }) }, ...extra }
  return { context, calls, published, completions, bodies }
}

const completedReceipt = (version, revision) => makeReceipt({ version,
  identity: { ...clone(identity), sourceRevision: revision }, completed: true,
  packageChecksums: Object.fromEntries(crates.map((crate) => [crate, checksum])) })

test('publication timings preserve serial writes and signed bytes through a rate limit and delayed index', async () => {
  async function run(observe) {
    let clock = 0
    let uploads = 0
    const lookups = new Map()
    const published = new Set()
    const records = []
    const timing = observe
      ? require('./crate-release.cjs').createPublicationTiming({ crates, now: () => clock, report: record => records.push(record) })
      : { run: (_version, operation) => operation(), span: (_crate, _phase, operation) => operation() }
    const { context, calls, bodies } = fixture({
      timing,
      package: async name => { calls.push(`package:${name}`); clock += 5; return checksum },
      registry: async name => {
        calls.push(`registry:${name}`)
        clock += 2
        lookups.set(name, (lookups.get(name) || 0) + 1)
        return published.has(name) && lookups.get(name) > 2 ? { checksum } : null
      },
      cargoPublish: async name => {
        calls.push(`upload:${name}`)
        clock += 3
        if (++uploads === 1) return { status: 101, output: '429 Too Many Requests TOKEN_MUST_NOT_APPEAR' }
        published.add(name)
        return { status: 0, output: 'PRIVATE_COMMAND_OUTPUT' }
      },
      wait: async seconds => { calls.push(`wait:${seconds}`); clock += seconds * 1000 },
    })
    const receipt = makeReceipt()
    await publish(context, release(receipt), receipt)
    return { calls, bodies, receipt, records }
  }
  const baseline = await run(false)
  const observed = await run(true)
  assert.deepEqual(observed.calls, baseline.calls)
  assert.deepEqual(observed.bodies, baseline.bodies)
  assert.deepEqual(observed.receipt, baseline.receipt)
  const rate = observed.records.find(record => record.phase === 'rate_limit_wait')
  assert.equal(rate.elapsed_ms, 120000)
  assert.equal(rate.wait_seconds, 120)
  assert.equal(rate.attempt, 1)
  assert.equal(observed.records.at(-1).dominant_phase, 'rate_limit_wait')
  assert.equal(observed.records.at(-1).measured_ms, observed.records.at(-1).elapsed_ms)
  assert.doesNotMatch(JSON.stringify(observed.records), /TOKEN_MUST_NOT_APPEAR|PRIVATE_COMMAND_OUTPUT|authentication|signature/)
})

test('already-visible resume reports verification only, with one fresh total per entry', async () => {
  const records = []
  const timing = require('./crate-release.cjs').createPublicationTiming({ crates, now: () => 100, report: record => records.push(record) })
  const receipt = makeReceipt({ completed: true, packageChecksums: Object.fromEntries(crates.map(name => [name, checksum])) })
  const { context, calls } = fixture({ timing, registry: async () => ({ checksum }) })
  for (let attempt = 0; attempt < 2; attempt++) await publish(context, release(receipt, { draft: false }), receipt)
  assert.deepEqual(calls, [...crates, ...crates].map(name => `verify:${name}`))
  assert.equal(records.filter(record => record.type.endsWith('summary.v1') && record.crate === null).length, 2)
  assert.ok(!records.some(record => ['upload', 'preparation', 'verification_compile', 'rate_limit_wait'].includes(record.phase)))
})

test('timed retained-original resume reads existing bytes without compiling or retaining again', async () => {
  const { prepareFrozenCrateOriginal, createPublicationTiming } = require('./crate-release.cjs')
  const [name] = crates
  const bytes = Buffer.from('synthetic original archive')
  const expected = sha256(bytes)
  let clock = 0
  let visible = false
  const records = []
  const timing = createPublicationTiming({ crates, now: () => clock, report: record => records.push(record) })
  const { context, calls } = fixture({
    crates: [name], timing,
    registry: async () => visible ? { checksum: expected } : null,
    package: async (_name, _version, reserved) => {
      const original = await prepareFrozenCrateOriginal(reserved, [{ id: 42 }], {
        load: () => timing.span(name, 'retained_read', () => {
          calls.push('retained-read'); clock += 7; return { bytes }
        }),
        compile: async () => { assert.fail('a retained original must never compile again') },
        persist: async () => { assert.fail('a retained original must never upload a second asset') },
      })
      assert.equal(original.retained, true)
      return sha256(original.bytes)
    },
    cargoPublish: async () => { calls.push('upload-original'); visible = true; return { status: 0, output: '' } },
  })
  const receipt = makeReceipt({ crates: [name], packageChecksums: { [name]: expected } })
  await publish(context, release(receipt), receipt)
  assert.deepEqual(calls.slice(0, 3), ['retained-read', 'save:1:false', 'upload-original'])
  assert.equal(records.find(record => record.phase === 'retained_read').elapsed_ms, 7)
  assert.ok(!records.some(record => ['verification_compile', 'retained_write', 'retained_readback'].includes(record.phase)))
  assert.equal(records.at(-1).dominant_phase, 'retained_read')
})

test('timed publication failures retain the exact error and never advance later writes', async () => {
  for (const method of ['package', 'saveReceipt', 'cargoPublish', 'registry', 'verifyArchive']) {
    const records = []
    const failure = new Error(`PRIVATE_FAILURE_${method}`)
    const timing = require('./crate-release.cjs').createPublicationTiming({ crates, report: record => records.push(record) })
    const { context, calls } = fixture({ timing, [method]: async () => { throw failure } })
    const receipt = makeReceipt()
    await assert.rejects(publish(context, release(receipt), receipt), error => error === failure)
    assert.equal(receipt.completed, false)
    assert.ok(!calls.includes('complete'))
    assert.equal(records.at(-1).outcome, 'failed')
    assert.doesNotMatch(JSON.stringify(records), /PRIVATE_FAILURE/)
  }
})

const preparationIdentity = { repository: identity.repository, sourceRevision, sourceTree: '1'.repeat(40),
  workflowRevision: '2'.repeat(40), runId: '123', runAttempt: 1, version: '2026.10.8', ciRun: null }

test('original signed admission tolerates only a later attempt of the identical main CI run', async () => {
  const recorded = { schemaVersion: 1, sourceRevision, ciRun: { id: 100, run_attempt: 1, html_url: 'fixture/main/100' },
    premerge: { runId: 90, runAttempt: 1, snapshotRevision: '1'.repeat(40) } }
  const current = { ...clone(recorded), ciRun: { ...recorded.ciRun, run_attempt: 2 } }
  const originalBytes = JSON.stringify(signReceipt({ validation: recorded }, signingKey))
  assert.equal(assertAdmissionCompatibility(recorded, current), true)
  assert.equal(assertAdmissionCompatibility(undefined, undefined), true)
  assert.equal(JSON.stringify(signReceipt({ validation: recorded }, signingKey)), originalBytes,
    'Original signed fields remain immutable')
  for (const value of [undefined, { ...current, ciRun: { ...current.ciRun, run_attempt: 0 } },
    { ...current, ciRun: { ...current.ciRun, run_attempt: '2' } },
    { ...current, ciRun: { ...current.ciRun, id: 101 } },
    { ...current, sourceRevision: '2'.repeat(40) },
    { ...current, premerge: { ...current.premerge, runId: 91 } },
    { ...current, premerge: { ...current.premerge, runAttempt: 2 } },
    { ...current, premerge: { ...current.premerge, snapshotRevision: '2'.repeat(40) } },
  ]) assert.throws(() => assertAdmissionCompatibility(recorded, value))
  assert.throws(() => assertAdmissionCompatibility(current, recorded))
  assert.throws(() => assertAdmissionCompatibility(undefined, current))
  const receipt = makeReceipt({ validation: recorded })
  const prepared = createPreparation({ release: release(receipt), receipt }, { ...preparationIdentity, validation: current }, 2)
  assert.deepEqual(prepared.receipt.validation, recorded)
  validatePreparation(prepared, { ...preparationIdentity, runAttempt: 2, validation: current }, 2)
  const { context } = fixture({ releases: async () => [release(receipt)] })
  const resumed = await resumePrepared(context, prepared, { ...preparationIdentity, runAttempt: 2, validation: current }, 2)
  assert.deepEqual(resumed.receipt.validation, recorded)
  const upgraded = makeReceipt({ validation: current })
  context.releases = async () => [release(upgraded)]
  await assert.rejects(() => resumePrepared(context, prepared,
    { ...preparationIdentity, runAttempt: 2, validation: current }, 2), /deep-equal/)
})

test('preparation output freezes one signed reservation and accepts later attempts of the same run', () => {
  const receipt = makeReceipt()
  const prepared = createPreparation({ release: release(receipt), receipt }, preparationIdentity, 2)
  receipt.packageChecksums['bamboo-domain'] = checksum
  assert.deepEqual(prepared.receipt.packageChecksums, {}, 'Snapshot must not mutate with the crate publisher')
  validatePreparation(prepared, { ...preparationIdentity, runAttempt: 3 }, 2)
  for (const mutate of [
    p => { p.runId = '124' }, p => { p.runAttempt = 4 }, p => { p.runAttempt = 0 },
    p => { p.workflowRevision = '3'.repeat(40) }, p => { p.sourceTree = '3'.repeat(40) },
    p => { p.sourceRevision = '3'.repeat(40) }, p => { p.repository = 'foreign/repository' },
    p => { p.releaseId = 0 }, p => { p.contractVersion = 1 },
    p => { p.receipt.version = '2026.10.9' }, p => { p.receipt.automatic = false },
    p => { delete p.receipt.authentication }, p => { p.receipt.identity.sourceRevision = '4'.repeat(40) },
  ]) {
    const changed = clone(prepared); mutate(changed)
    assert.throws(() => validatePreparation(changed, { ...preparationIdentity, runAttempt: 3 }, 2))
  }
})

for (const contractVersion of [2, 3]) test('crate fan-out v' + contractVersion + ' resumes the same version using fresh signed progress and sealed frontend bytes', async () => {
  const initial = makeReceipt()
  const prepared = createPreparation({ release: release(initial), receipt: initial }, preparationIdentity, contractVersion)
  const progress = makeReceipt({ completed: true, packageChecksums: Object.fromEntries(crates.map(name => [name, checksum])) })
  const entry = release(progress, { draft: false })
  const { context, calls } = fixture({ releases: async () => [entry], registry: async () => ({ checksum }),
    ensureFrontend: async (_release, _receipt, options) => { assert.deepEqual(options, { sealed: true }); calls.push('sealed-frontend') } })
  const resumed = await resumePrepared(context, prepared, { ...preparationIdentity, runAttempt: 2 }, contractVersion)
  await assert.rejects(resumePrepared(context, prepared, preparationIdentity, contractVersion === 2 ? 3 : 2))
  assert.equal(resumed.release.id, entry.id)
  assert.deepEqual(resumed.receipt, progress)
  assert.deepEqual(calls, ['tag', 'sealed-frontend'])
  await publish(context, resumed.release, resumed.receipt)
  assert.ok(!calls.includes('reserve'), 'No worker may allocate a second version')
  assert.ok(!calls.some(call => call.startsWith('publish:')), 'Completed closure is verified without uploading again')
})

test('crate resume refuses lost reservations, forged progress and changed prepared frontend before publication', async () => {
  const initial = makeReceipt()
  const prepared = createPreparation({ release: release(initial), receipt: initial }, preparationIdentity, 2)
  for (const entry of [null, release(initial, { id: 43 }),
    release(initial, { tag_name: 'v2026.10.9' }), release(initial, { target_commitish: 'main' }),
    release(makeReceipt({ frontendBytes: { ...frontendBytes, archiveSha256: '1'.repeat(64) } })),
    release({ ...initial, completed: true }),
    release(makeReceipt({ completed: false }), { draft: false }),
  ]) {
    const { context, calls } = fixture({ releases: async () => entry ? [entry] : [] })
    await assert.rejects(() => resumePrepared(context, prepared, preparationIdentity, 2))
    assert.deepEqual(calls, [])
  }
  const forged = clone(prepared); forged.receipt.frontendBytes.archiveSha256 = '2'.repeat(64)
  const { context, calls } = fixture({ releases: async () => [release(initial)] })
  await assert.rejects(() => resumePrepared(context, forged, preparationIdentity, 2), /authentication failed/)
  assert.deepEqual(calls, [])
})

test('automatic release accepts only the exact successful same-repository main push CI', () => {
  const base = { eventName: 'workflow_run', repository: identity.repository, sourceRevision,
    workflowRevision: 'c'.repeat(40), event: { workflow_run: { name: 'CI', event: 'push',
      conclusion: 'success', head_branch: 'main', head_sha: sourceRevision,
      repository: { full_name: identity.repository }, head_repository: { full_name: identity.repository } } } }
  assert.equal(validateSource(base), true)
  for (const [key, value] of [['name', 'Other'], ['event', 'pull_request'],
    ['conclusion', 'failure'], ['head_branch', 'dev'], ['head_sha', 'f'.repeat(40)],
    ['head_repository', { full_name: 'other/Bamboo-agent' }], ['repository', { full_name: 'other/Bamboo-agent' }]]) {
    const request = clone(base)
    request.event.workflow_run[key] = value
    assert.throws(() => validateSource(request), `${key} must be rejected`)
  }
  assert.throws(() => validateSource({ ...base, eventName: 'workflow_dispatch' }), /Unsupported/)
  assert.throws(() => validateSource({ ...base, eventName: 'push' }), /Unsupported/)
})

test('admission provenance binds the real main run and separately records full pre-merge acceptance', () => {
  const repository = identity.repository
  const run = { id: 111, run_attempt: 2, name: 'CI', event: 'push', conclusion: 'success',
    head_branch: 'main', head_sha: sourceRevision, status: 'completed',
    repository: { full_name: repository }, head_repository: { full_name: repository },
    html_url: `https://github.com/${repository}/actions/runs/111` }
  const validation = { schemaVersion: 1, kind: 'bamboo-main-release-admission/v1', repository,
    sourceRevision, sourceTree: '1'.repeat(40), releasePr: 42,
    cutRevision: '2'.repeat(40), releaseHead: '3'.repeat(40), baseRevision: '4'.repeat(40), ciRun: clone(run),
    premerge: { runId: 222, runAttempt: 1, workflowId: 333, checkSuiteId: 444,
      snapshotRevision: '5'.repeat(40), url: `https://github.com/${repository}/actions/runs/222` } }
  const request = { eventName: 'workflow_run', event: { workflow_run: run }, repository, sourceRevision,
    sourceTree: validation.sourceTree, validation }
  assert.equal(validateSource(request), true)
  for (const change of [
    proof => { proof.schemaVersion = 9 }, proof => { proof.kind = 'arbitrary-status' },
    proof => { proof.sourceRevision = '6'.repeat(40) }, proof => { proof.sourceTree = '7'.repeat(40) },
    proof => { proof.releaseHead = 'dev' }, proof => { proof.releasePr = 0 },
    proof => { proof.ciRun.run_attempt++ }, proof => { proof.ciRun.head_sha = proof.releaseHead },
    proof => { proof.ciRun.html_url = proof.premerge.url }, proof => { proof.ciRun.repository.full_name = 'foreign/repo' },
    proof => { proof.premerge.runAttempt = 0 }, proof => { delete proof.premerge.snapshotRevision },
    proof => { proof.premerge.url = 'https://example.invalid/forged' },
  ]) {
    const changed = clone(validation)
    change(changed)
    assert.throws(() => validateSource({ ...request, validation: changed }))
  }
  assert.throws(() => validateSource({ ...request, event: { workflow_run: { ...run, conclusion: 'failure' } } }),
    'provenance must never replace official publication authority')
  const body = receiptBody(makeReceipt({ ciRun: run.html_url, validation }))
  assert.ok(body.includes(`Main publication CI: ${run.html_url}`))
  assert.ok(body.includes(`Full pre-merge acceptance: ${validation.premerge.url}`))
  assert.ok(body.includes(`tested snapshot ${validation.premerge.snapshotRevision}`))
  assert.doesNotMatch(body, /Validated release CI:/)
})

test('date sequence advances beyond crate versions, tags and draft reservations in UTC', () => {
  assert.equal(nextVersion(['2026.10.7', '2026.10.12', '2026.9.200', 'v0.3.0'], now), '2026.10.13')
  assert.equal(nextVersion(['2026.9.200'], now), '2026.10.1')
  assert.equal(nextVersion(['2026.10.9'], new Date('2026-11-01T00:00:00Z')), '2026.11.1')
  assert.throws(() => nextVersion(['2026.10.999999999999999999999'], now), /u64/)
  for (const value of ['', '0.0.0', 'latest', '2026.10.8\nX=secret', '2026.10.8;false']) {
    assert.throws(() => assertVersion(value))
  }
})

test('GitHub notes use the previous published ancestor and preserve the signed receipt', () => {
  const base = '1'.repeat(40), unrelated = '2'.repeat(40), draft = '3'.repeat(40)
  const stable = { id: 10, tag_name: 'v2026.11.29', target_commitish: base, draft: false, prerelease: false,
    published_at: '2026-11-18T14:00:00Z' }
  const routes = []
  const commits = [
    { sha: '4'.repeat(40), parents: [{}], commit: { message: 'feat: add \x40team <tools>\nlast details' } },
    { sha: '5'.repeat(40), parents: [{}], commit: { message: 'fix(release): preserve checksums' } },
    { sha: '6'.repeat(40), parents: [{}, {}], commit: { message: 'Merge pull request' } },
  ]
  const notes = releaseNotes(identity.repository, sourceRevision, 13, [stable,
    { ...stable, id: 11, draft: true, target_commitish: draft, tag_name: 'v2026.11.30' },
    { ...stable, id: 14, prerelease: true, target_commitish: draft, published_at: '2026-11-18T17:00:00Z' },
    { ...stable, id: 12, target_commitish: unrelated, published_at: '2026-11-18T15:00:00Z' },
    { ...stable, id: 13, target_commitish: sourceRevision, published_at: '2026-11-18T16:00:00Z' },
  ], route => {
    routes.push(route)
    return route.includes(unrelated)
      ? { behind_by: 1, merge_base_commit: { sha: '7'.repeat(40) } }
      : { behind_by: 0, merge_base_commit: { sha: base }, commits, total_commits: commits.length }
  })
  assert.deepEqual(routes, [unrelated, base].map(sha => `compare/${sha}...${sourceRevision}?per_page=100`))
  assert.match(notes, /改了什么/)
  assert.match(notes, /add &#64;team &lt;tools&gt;/)
  assert.ok(notes.includes(`/commit/${commits[0].sha}`))
  assert.ok(notes.includes(`/compare/${base}...${sourceRevision}`))
  assert.doesNotMatch(notes, /last details|Merge pull request/)
  const receipt = makeReceipt({ completed: true })
  signReceipt(receipt, signingKey)
  const body = receiptBody(receipt, notes)
  assert.ok(body.endsWith(receiptBody(receipt)))
  assert.deepEqual(readBodyReceipt({ body }), receipt)
  assert.deepEqual(authenticateReceipt(readBodyReceipt({ body }), signingKey), receipt)
})

test('GitHub notes bound the preview and link the complete history for the first release', () => {
  const notes = releaseNotes(identity.repository, sourceRevision, 10, [], route => {
    assert.equal(route, `commits?sha=${sourceRevision}&per_page=100`)
    return Array.from({ length: 100 }, (_, i) => ({ sha: i.toString(16).padStart(40, '0'),
      parents: [], commit: { message: 'chore: document setup' } }))
  })
  assert.match(notes, /See the full history for additional commits/)
  assert.ok(notes.includes(`/commits/${sourceRevision}`))
  assert.equal(notes.match(/\/commit\//g).length, 100)
})

test('GitHub notes describe a release made from the same source as the last stable release', () => {
  const previous = { id: 9, tag_name: 'v2026.11.29', target_commitish: sourceRevision, draft: false, prerelease: false,
    published_at: '2026-11-18T14:00:00Z' }
  const notes = releaseNotes(identity.repository, sourceRevision, 10, [previous], () => ({
    behind_by: 0, merge_base_commit: { sha: sourceRevision }, commits: [], total_commits: 0,
  }))
  assert.match(notes, /uses the same source/)
  assert.match(notes, /Full Git history/)
})

test('automatic counters preserve the full Cargo u64 range and stop before reserving an exhausted month', async () => {
  assert.equal(nextVersion(['2026.10.9007199254740992'], now), '2026.10.9007199254740993')
  assert.equal(nextVersion(['2026.10.9007199254740992'], now, ['2026.10.9007199254740993']),
    '2026.10.9007199254740994')
  assert.equal(nextVersion(['2026.10.18446744073709551614'], now), '2026.10.18446744073709551615')
  assert.equal(assertVersion('2026.10.18446744073709551615'), '2026.10.18446744073709551615')
  assert.equal(nextVersion(['2026.10.18446744073709551615'], new Date('2026-11-01T00:00:00Z')), '2026.11.1')
  for (const [versions, tags] of [
    [['2026.10.18446744073709551615'], []],
    [['2026.10.18446744073709551614'], ['2026.10.18446744073709551615']],
  ]) {
    const { context, calls } = fixture({ versions: async () => versions, tags: async () => tags })
    await assert.rejects(() => plan(context), /Cargo u64 limit/)
    assert.deepEqual(calls, [], 'Exhaustion must not reserve a release, tag or upload')
  }
  const historical = makeReceipt({ automatic: false, version: '2026.10.9007199254740992' })
  const automatic = fixture({ releases: async () => [release(historical)], tagSource: async () => sourceRevision })
  assert.equal((await plan(automatic.context)).receipt.version, '2026.10.9007199254740993')
})

test('real subprocesses receive only their own publication credentials', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-child-env-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  const githubAuth = ['GH_TOKEN', 'GITHUB_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN']
  const credentials = [...githubAuth, 'GH_AUTH_TOKEN', 'GITHUB_PAT', 'GH_PAT', 'gh_token',
    'BAMBOO_RELEASE_TOKEN', 'BAMBOO_RELEASE_SIGNING_KEY', 'BAMBOO_RELEASE_SIGNING_KEY_SHA256',
    'CARGO_REGISTRY_TOKEN', 'CARGO_REGISTRIES_OTHER_TOKEN']
  const executable = `#!${process.execPath}\n` +
    `const names = ${JSON.stringify(credentials)};\n` +
    'console.log(JSON.stringify({ credentials: names.filter(name => process.env[name] !== undefined).sort(),\n' +
    '  setting: process.env.NORMAL_SETTING, cargoHome: process.env.CARGO_HOME, rustupHome: process.env.RUSTUP_HOME }));\n'
  for (const name of ['cargo', 'gh', 'git', 'python3', 'tar']) {
    fs.writeFileSync(path.join(directory, name), executable, { mode: 0o755 })
  }
  const env = { PATH: `${directory}${path.delimiter}${process.env.PATH}`, HOME: directory,
    CARGO_HOME: directory, RUSTUP_HOME: directory, NORMAL_SETTING: 'retained',
    ...Object.fromEntries(credentials.map(name => [name, `dummy-${name}`])) }
  const check = (args, expected, direct = false) => {
    const output = direct ? spawnCommand(args, { env }).stdout : command(args, { env })
    assert.deepEqual(JSON.parse(output), { credentials: [...expected].sort(), setting: 'retained',
      cargoHome: directory, rustupHome: directory }, args.join(' '))
  }
  for (const action of ['metadata', 'package', 'check', 'test']) check(['cargo', action, '--locked'], [])
  check(['cargo', 'publish', '--locked'], ['CARGO_REGISTRY_TOKEN'], true)
  check(['gh', 'api', 'repos/fixture/releases'], githubAuth)
  for (const args of [['git', 'cat-file'], ['git', 'merge-base'], ['python3', 'compute-publish-order.py'], ['tar', '-xOf']]) {
    check(args, [])
  }
  const source = fs.readFileSync(path.join(__dirname, 'crate-release.cjs'), 'utf8')
  assert.equal([...source.matchAll(/\bspawnSync\(/g)].length, 1, 'All direct child launches must use the credential filter')
})

test('automatic reruns reuse the source/frontend reservation and do not allocate another version', () => {
  const receipt = makeReceipt()
  const options = { automatic: true, identity, crates, releases: [release(receipt)], receipts: [receipt], versions: ['2026.10.90'], now }
  assert.equal(selectVersion(options), receipt.version)
  assert.throws(() => selectVersion({ ...options, receipts: [receipt, clone(receipt)] }), /Multiple automatic/)
  const changed = clone(identity)
  changed.frontend.bundleHash = `sha256:${'9'.repeat(64)}`
  assert.equal(selectVersion({ ...options, identity: changed }), '2026.10.91')
})

test('receipt is included atomically at reservation and PATCH updates do not delete recovery state', () => {
  const receipt = makeReceipt()
  const reserved = release(receipt)
  assert.deepEqual(readBodyReceipt(reserved), receipt)
  assert.equal(readBodyReceipt({ body: 'Historical release without provenance' }), null)
  assert.deepEqual(githubArgs(identity.repository, 'releases', {}),
    ['gh', 'api', `repos/${identity.repository}/releases`, '--method', 'POST', '--input', '-'])
  assert.deepEqual(githubArgs(identity.repository, 'releases/42', {}, 'PATCH'),
    ['gh', 'api', `repos/${identity.repository}/releases/42`, '--method', 'PATCH', '--input', '-'])
  assert.throws(() => validateReceipt({ ...receipt, crates: ['bamboo-agent'] }, identity, crates), /closure changed/)
  assert.throws(() => validateReceipt({ ...receipt, completed: true }, identity, crates), /every package checksum/)
})

test('receipt authentication covers every payload field and extra JSON keys with stable object ordering', () => {
  const original = makeReceipt()
  assert.deepEqual(authenticateReceipt(clone(original), signingKey), original)
  const reordered = Object.fromEntries(Object.entries(original).reverse())
  reordered.identity = Object.fromEntries(Object.entries(reordered.identity).reverse())
  authenticateReceipt(reordered, signingKey)
  const mutations = [
    (r) => { r.schemaVersion = 2 }, (r) => { r.version = '2026.9999.9999' },
    (r) => { r.identity.repository = 'foreign/repo' }, (r) => { r.identity.sourceRevision = 'b'.repeat(40) },
    (r) => { r.identity.frontend.packageName = '@bigduu/lotus' },
    (r) => { r.identity.frontend.packageVersion = '2026.9.23' },
    (r) => { r.identity.frontend.bundleHash = `sha256:${'9'.repeat(64)}` },
    (r) => { r.identity.frontend.lock.sourceRevision = 'e'.repeat(40) },
    (r) => { r.crates.reverse() }, (r) => { r.frontendBytes.manifestSha256 = '8'.repeat(64) },
    (r) => { r.frontendBytes.archiveSha256 = '8'.repeat(64) },
    (r) => { r.packageChecksums['bamboo-domain'] = checksum },
    (r) => { r.automatic = false }, (r) => { r.completed = true }, (r) => { r.ciRun = 'https://example.invalid/ci' },
    (r) => { r.extra = true }, (r) => { r.identity.extra = true },
    (r) => { Object.defineProperty(r, '__proto__', { value: { compromised: true }, enumerable: true }) },
    (r) => { r.identity.constructor = { compromised: true } },
  ]
  for (const mutate of mutations) {
    const changed = clone(original)
    mutate(changed)
    assert.throws(() => authenticateReceipt(changed, signingKey), /authentication failed/)
  }
  const proto = JSON.parse('{"__proto__":{"x":1},"constructor":2}')
  assert.equal(canonicalJson(proto), '{"__proto__":{"x":1},"constructor":2}')
  assert.equal({}.x, undefined)
})

test('missing or malformed signing keys fail before external calls without revealing their value', async () => {
  for (const key of [undefined, '', 'private-key-should-not-appear', 'f'.repeat(63), 'G'.repeat(64)]) {
    const { context, calls } = fixture({ assertSigningKey: () => assertSigningKey(key),
      releases: async () => { throw new Error('Key failure must precede any external call') } })
    await assert.rejects(() => plan(context), (error) => {
      assert.match(error.message, /SIGNING_KEY/)
      if (key) assert.ok(!String(error.stack).includes(key))
      return true
    })
    assert.deepEqual(calls, [])
  }
})

test('missing, malformed, wrong-key and modified receipt authentication cannot be resumed', () => {
  const original = makeReceipt()
  for (const authentication of [undefined, { ...original.authentication, mac: 'f' },
    { ...original.authentication, mac: 'g'.repeat(64) }, { ...original.authentication, algorithm: 'none' },
    { ...original.authentication, extra: true }]) {
    assert.throws(() => authenticateReceipt({ ...original, authentication }, signingKey), /authentication/)
  }
  assert.throws(() => authenticateReceipt(original, '8'.repeat(64)), /authentication failed/)
  assert.deepEqual(readAuthenticatedReceipt(release(original), signingKey), original)
})

test('unauthenticated drafts targeting the public current SHA only occupy their names during automatic publication', async () => {
  for (const version of ['2026.10.8', '2026.10.9999']) {
    for (const mode of ['missing', 'unsigned', 'bad-mac', 'malformed-json']) {
      const forged = makeReceipt({ version })
      if (mode === 'unsigned') delete forged.authentication
      else forged.authentication.mac = 'f'.repeat(64)
      const body = mode === 'missing' ? 'No canonical receipt' : mode === 'malformed-json'
        ? '<!-- bamboo-release-provenance\n{\n-->' : receiptBody(forged)
      const entry = release(forged, { id: 43, body })
      const original = clone(entry)
      const { context, calls, bodies, completions } = fixture({ releases: async () => [entry],
        versions: async () => ['2026.10.7'],
        tagSource: async () => { throw new Error('Unauthenticated target cannot authorize a tag lookup') } })
      const result = await plan(context)
      const expectedVersion = version === '2026.10.8' ? '2026.10.9' : '2026.10.8'
      assert.equal(result.receipt.version, expectedVersion)
      await publish(context, result.release, result.receipt)
      assert.deepEqual(completions, [{ version: expectedVersion, makeLatest: true }])
      assert.equal(calls.filter(call => call === 'reserve').length, 1)
      assert.deepEqual(entry, original, 'The attacker record must never be modified or re-signed')
      assert.ok(bodies.every(body => readAuthenticatedReceipt({ body }, signingKey).version === expectedVersion))
    }
  }
})

test('protected signing configuration rejects key drift before any history or publication call', async () => {
  assertSigningConfiguration(signingKey, signingKeyDigest)
  const configurations = [
    ['8'.repeat(64), signingKeyDigest], [signingKey, undefined], [signingKey, ''],
    [signingKey, 'F'.repeat(64)], [signingKey, 'f'.repeat(63)],
    [signingKey, sha256(Buffer.from(signingKey))],
  ]
  for (const [key, digest] of configurations) {
    let externalCalls = 0
    const { context, calls } = fixture({
      assertSigningKey: () => assertSigningConfiguration(key, digest),
      releases: async () => { externalCalls++; return [] },
      registryFrontier: async () => { externalCalls++; return [] },
    })
    const receipt = makeReceipt()
    for (const action of [() => plan(context), () => publish(context, release(receipt), receipt),
      () => shouldMakeLatest(context, release(receipt), receipt)]) {
      await assert.rejects(action, (error) => {
        assert.match(error.message, /configuration|SHA256/)
        assert.ok(!String(error.stack).includes(key))
        return true
      })
    }
    assert.equal(externalCalls, 0)
    assert.deepEqual(calls, [])
  }
})

test('unrelated forged or misplaced signed history cannot block allocation, publication or latest', async () => {
  const foreign = completedReceipt('2026.10.500', 'b'.repeat(40))
  const badMac = clone(foreign)
  badMac.authentication.mac = 'f'.repeat(64)
  const malformed = signReceipt({ ...clone(foreign), crates: null }, signingKey)
  const malformedBytes = signReceipt({ ...clone(foreign), frontendBytes: { manifestSha256: null } }, signingKey)
  const invalidVersion = signReceipt({ ...clone(foreign), version: '1.2.3-a..b' }, signingKey)
  const wrongRepository = signReceipt({ ...clone(foreign), identity: {
    ...clone(foreign.identity), repository: 'foreign/repository' } }, signingKey)
  const examples = [release(badMac), release(malformed), release(malformedBytes), release(invalidVersion), release(wrongRepository),
    release(foreign, { tag_name: 'v2026.10.9999' }),
    release(foreign, { target_commitish: 'c'.repeat(40) }), release(foreign)]
  for (const [index, entry] of examples.entries()) {
    let tagReads = 0
    const { context, completions } = fixture({ releases: async () => [{ ...entry, id: 43, draft: false }],
      versions: async () => ['2026.10.7'],
      tagSource: async () => { tagReads++; return index === examples.length - 1 ? undefined : sourceRevision },
    })
    const result = await plan(context)
    assert.equal(result.receipt.version, '2026.10.8')
    await publish(context, result.release, result.receipt)
    assert.deepEqual(completions, [{ version: '2026.10.8', makeLatest: true }])
    assert.equal(tagReads, index === examples.length - 1 ? 3 : 0,
      'Only valid authenticated metadata may reach tag lookup; unrelated invalid tag results have no authority')
  }
})

test('history tag lookup transport failures still stop every publication boundary before crate writes', async () => {
  const foreign = completedReceipt('2026.10.500', 'b'.repeat(40))
  const failures = [new Error('GitHub request failed: HTTP 403'), new TypeError('fetch failed'),
    new assert.AssertionError({ message: 'GitHub request failed: unknown HTTP 503' })]
  for (const failure of failures) {
    const { context, calls } = fixture({ releases: async () => [release(foreign, { id: 43, draft: false })],
      tagSource: async () => { throw failure } })
    const receipt = makeReceipt()
    for (const action of [() => plan(context), () => publish(context, release(receipt), receipt),
      () => shouldMakeLatest(context, release(receipt), receipt)]) {
      await assert.rejects(action, (error) => error === failure)
    }
    assert.deepEqual(calls, [])
  }
})

test('deep untrusted JSON authentication cannot block automatic history', async () => {
  const foreign = completedReceipt('2026.10.500', 'b'.repeat(40))
  const encoded = JSON.stringify(foreign).slice(0, -1) + ',"extra":' + '['.repeat(10000) + '0' + ']'.repeat(10000) + '}'
  const entry = release(foreign, { id: 43, draft: false, target_commitish: sourceRevision,
    body: `<!-- bamboo-release-provenance\n${encoded}\n-->` })
  assert.ok(Buffer.byteLength(entry.body) > 20000 && Buffer.byteLength(entry.body) < 65536)
  assert.throws(() => readAuthenticatedReceipt(entry, signingKey), RangeError)
  const { context, completions } = fixture({ releases: async () => [entry],
    versions: async () => ['2026.10.7'],
    tagSource: async () => { throw new Error('Invalid authentication must not reach tag transport') } })
  const result = await plan(context)
  assert.equal(result.receipt.version, '2026.10.8')
  await publish(context, result.release, result.receipt)
  assert.deepEqual(completions, [{ version: '2026.10.8', makeLatest: true }])
})

test('unrelated unsigned releases and huge bare tags are bounded occupancy without allocation or source-order authority', async () => {
  const forged = makeReceipt({ version: '2026.10.999999999999999999999999',
    identity: { ...clone(identity), sourceRevision: 'b'.repeat(40) }, completed: true,
    packageChecksums: Object.fromEntries(crates.map((crate) => [crate, checksum])) })
  delete forged.authentication
  const { context, completions } = fixture({ releases: async () => [release(forged, { id: 43, draft: false })],
    versions: async () => ['2026.10.7'], tags: async () => ['2026.10.8', '2026.10.9999', '2026.9999.9999'],
    tagSource: async () => { throw new Error('Unsigned history cannot authorize a source lookup') } })
  const result = await plan(context)
  assert.equal(result.receipt.version, '2026.10.9')
  await publish(context, result.release, result.receipt)
  assert.deepEqual(completions, [{ version: '2026.10.9', makeLatest: true }])
  const blocked = fixture({ versions: async () => ['2026.10.7'],
    tags: async () => Array.from({ length: 100 }, (_, i) => `2026.10.${i + 8}`) })
  await assert.rejects(() => plan(blocked.context), /Too many unauthenticated/)
  assert.deepEqual(blocked.calls, [])
})

test('a valid current receipt copied to a different tag cannot block or authorize automatic recovery', async () => {
  const receipt = makeReceipt()
  const canonical = release(receipt)
  const copied = { ...canonical, id: 43, tag_name: 'v2026.10.9999' }
  const originalCopy = clone(copied)
  for (const hasCanonical of [true, false]) {
    let tagReads = 0
    const { context, calls, completions } = fixture({
      releases: async () => hasCanonical ? [copied, canonical] : [copied],
      versions: async () => ['2026.10.7'],
      tagSource: async () => { tagReads++; return sourceRevision },
    })
    const result = await plan(context)
    assert.equal(result.receipt.version, receipt.version)
    assert.equal(result.release.tag_name, canonical.tag_name)
    assert.notEqual(result.release.id, copied.id)
    assert.equal(calls.includes('reserve'), !hasCanonical, 'Only canonical placement may authorize resume')
    await publish(context, result.release, result.receipt)
    assert.deepEqual(completions, [{ version: receipt.version, makeLatest: true }])
    assert.equal(tagReads, hasCanonical ? 1 : 0, 'The invalid copy must not reach tag transport at any boundary')
    assert.deepEqual(copied, originalCopy, 'The copied receipt must never be changed or re-signed')
  }
})

test('canonical authenticated history still rejects target, shape, repository and duplicate version replay', async () => {
  const receipt = makeReceipt()
  for (const changed of [release(receipt, { target_commitish: 'b'.repeat(40) }),
    release(signReceipt({ ...clone(receipt), crates: null }, signingKey)),
    release(makeReceipt({ identity: { ...clone(identity), repository: 'foreign/repo' } }))]) {
    const { context, calls } = fixture({ releases: async () => [changed] })
    await assert.rejects(() => plan(context))
    assert.deepEqual(calls, [])
  }
  const duplicate = fixture({ releases: async () => [release(receipt), release(receipt, { id: 43 })] })
  await assert.rejects(() => plan(duplicate.context), /Multiple authenticated reservations/)
  assert.deepEqual(duplicate.calls, [])
})

test('reservation and each partial/completed update persist a newly authenticated receipt', async () => {
  const { context, bodies } = fixture()
  const result = await plan(context)
  await publish(context, result.release, result.receipt)
  const receipts = bodies.map((body) => readAuthenticatedReceipt({ body }, signingKey, { required: true }))
  assert.deepEqual(receipts.map((r) => [Object.keys(r.packageChecksums).length, r.completed]),
    [[0, false], [1, false], [2, false], [3, false], [3, true]])
  assert.equal(new Set(receipts.map((r) => r.authentication.mac)).size, 5)
  const stale = { ...receipts[1], authentication: receipts[0].authentication }
  assert.throws(() => authenticateReceipt(stale, signingKey), /authentication failed/)
})

test('manual calendar guard rejects future stable versions while pure receipt decoding remains compatible', () => {
  for (const version of ['9999.1.1', '2026.11.1', '2026.9999.1',
    '18446744073709551615.1.1', '2026.18446744073709551615.1']) {
    const receipt = makeReceipt({ version, automatic: false })
    assert.equal(assertVersion(version), version)
    assert.equal(validateReceipt(receipt, identity, crates).version, version)
    assert.equal(readAuthenticatedReceipt(release(receipt), signingKey, { required: true }).version, version)
    assert.throws(() => assertManualVersion(version, now), /current UTC year\/month/)
  }
})

test('manual dispatch cannot enter the privileged receipt controller', async () => {
  const receipt = makeReceipt()
  const { context, calls } = fixture({ automatic: false,
    assertSigningKey: () => { throw new Error('Manual dispatch must not require signing credentials') } })
  await assert.rejects(() => plan(context), /only for automatic main publication/)
  await assert.rejects(() => publish(context, release(receipt), receipt), /only for automatic main publication/)
  assert.deepEqual(calls, [])
  const automatic = fixture()
  const manual = makeReceipt({ automatic: false })
  await assert.rejects(() => publish(automatic.context, release(manual), manual), /Manual history cannot authorize/)
  assert.deepEqual(automatic.calls, [])
})

test('manual stable limits follow UTC month and year boundaries while preserving historical and prerelease versions', () => {
  for (const [clock, version, allowed] of [
    ['2026-11-01T00:30:00+08:00', '2026.11.1', false],
    ['2026-10-31T17:00:00-07:00', '2026.11.1', true],
    ['2026-12-31T23:59:59.999Z', '2027.1.1', false],
    ['2027-01-01T00:00:00Z', '2027.1.1', true],
    ...['1.2.3', '1.18446744073709551615.1', '2026.10.18446744073709551615',
      '9999.1.1-rc.0'].map(version => [now.toISOString(), version, true]),
  ]) {
    if (allowed) assert.equal(assertManualVersion(version, new Date(clock)), version)
    else assert.throws(() => assertManualVersion(version, new Date(clock)), /current UTC year\/month/)
  }
})

test('manual versions obey Cargo SemVer before external operations and retain the existing build-metadata exclusion', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-semver-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  fs.mkdirSync(path.join(directory, 'src'))
  fs.writeFileSync(path.join(directory, 'src/lib.rs'), '')
  const valid = ['1.2.3', '1.2.3-rc.0', '1.2.3-184467440737095516160', '18446744073709551615.1.2',
    '2026.10.18446744073709551615']
  const unsupported = ['1.2.3+001', '1.2.3-rc.0+build.001']
  const invalid = ['1.2.3-a..b', '1.2.3-.', '1.2.3-01', '1.2.3-rc.01', '1.2.3+', '1.2.3+a..b',
    '01.2.3', '1.02.3', '1.2.03', '18446744073709551616.1.2', '1.18446744073709551616.2', '1.2.18446744073709551616']
  for (const version of [...valid, ...invalid, ...unsupported]) {
    fs.writeFileSync(path.join(directory, 'Cargo.toml'), `[package]\nname="bamboo-semver-fixture"\nversion=${JSON.stringify(version)}\nedition="2021"\n`)
    const cargo = spawnSync('cargo', ['metadata', '--offline', '--no-deps', '--format-version', '1'], { cwd: directory, encoding: 'utf8' })
    if (valid.includes(version)) {
      assert.equal(assertVersion(version), version)
      assert.equal(cargo.status, 0, cargo.stderr)
    } else {
      if (unsupported.includes(version)) assert.equal(cargo.status, 0, cargo.stderr)
      else assert.notEqual(cargo.status, 0, version)
      assert.throws(() => assertManualVersion(version, now), /Pass a real, explicit publish version/)
    }
  }
})

test('automatic planning trusts registry and signed reservations while tags only occupy candidates', async () => {
  const reserved = makeReceipt({ version: '2026.10.11', identity: { ...clone(identity), sourceRevision: 'b'.repeat(40) } })
  const { context, calls } = fixture({
    releases: async () => [release(reserved)],
    versions: async (names) => { assert.deepEqual(names, crates); return ['2026.10.9'] },
    tags: async () => ['2026.10.12'],
    tagSource: async () => reserved.identity.sourceRevision,
  })
  const result = await plan(context)
  assert.equal(result.receipt.version, '2026.10.13')
  assert.deepEqual(calls, ['reserve', 'tag', 'frontend'])
})

test('an interrupted draft creation resumes from its body before any asset upload', async () => {
  const receipt = makeReceipt()
  const { context, calls } = fixture({ releases: async () => [release(receipt)] })
  const result = await plan(context)
  assert.equal(result.receipt.version, receipt.version)
  assert.deepEqual(calls, ['tag', 'frontend'])
})

test('tag authority failure stops before frontend asset uploads or crate publication', async () => {
  const { context, calls } = fixture({ ensureTag: async () => { throw new Error('Workflows write authority required') } })
  await assert.rejects(() => plan(context), /Workflows write/)
  assert.deepEqual(calls, ['reserve'])
})

test('every package checksum is reserved before upload and every downloaded crate verified before public release', async () => {
  const { context, calls } = fixture()
  const receipt = makeReceipt()
  await publish(context, release(receipt), receipt)
  assert.deepEqual(calls, [
    'package:bamboo-domain', 'save:1:false', 'publish:bamboo-domain', 'verify:bamboo-domain',
    'package:bamboo-server', 'save:2:false', 'publish:bamboo-server', 'verify:bamboo-server',
    'package:bamboo-agent', 'save:3:false', 'publish:bamboo-agent', 'verify:bamboo-agent',
    'save:3:true', 'complete',
  ])
  assert.equal(receipt.completed, true)
})

test('partial upload resumes the same version without publishing or repackaging existing crates', async () => {
  const receipt = makeReceipt({ packageChecksums: { 'bamboo-domain': checksum } })
  const { context, calls, published } = fixture()
  published.set('bamboo-domain', { checksum })
  await publish(context, release(receipt), receipt)
  assert.equal(calls[0], 'verify:bamboo-domain')
  assert.ok(!calls.includes('package:bamboo-domain'))
  assert.ok(!calls.includes('publish:bamboo-domain'))
  assert.equal(calls.at(-1), 'complete')
})

test('unknown existing crate checksum and changed reserved package bytes fail without a public release', async () => {
  const first = fixture()
  first.published.set('bamboo-domain', { checksum })
  await assert.rejects(() => publish(first.context, release(makeReceipt()), makeReceipt()), /no reserved package checksum/)
  assert.deepEqual(first.calls, [])
  const second = fixture()
  second.published.set('bamboo-domain', { checksum: '8'.repeat(64) })
  const receipt = makeReceipt({ packageChecksums: { 'bamboo-domain': checksum } })
  await assert.rejects(() => publish(second.context, release(receipt), receipt), /Registry checksum mismatch/)
  assert.deepEqual(second.calls, [])
  const third = fixture({ package: async () => '8'.repeat(64) })
  await assert.rejects(() => publish(third.context, release(receipt), receipt), /Previously reserved package bytes changed/)
  assert.deepEqual(third.calls, [])
})

test('completed CI reruns verify all actual artifacts without changing latest or republishing', async () => {
  const receipt = makeReceipt({ completed: true, packageChecksums: Object.fromEntries(crates.map((crate) => [crate, checksum])) })
  const { context, calls, published } = fixture()
  for (const crate of crates) published.set(crate, { checksum })
  await publish(context, release(receipt, { draft: false }), receipt)
  assert.deepEqual(calls, crates.map((crate) => `verify:${crate}`))
})

test('older failed automatic reservations resume without replacing a newer main source as latest', async () => {
  const newerSource = 'b'.repeat(40)
  const older = makeReceipt({ packageChecksums: { 'bamboo-domain': checksum } })
  const newer = completedReceipt('2026.10.9', newerSource)
  const { context, published, completions } = fixture({
    releases: async () => [release(older), release(newer, { id: 43, draft: false })],
    tagSource: async (version) => version === older.version ? sourceRevision : newerSource,
    isAncestor: async (ancestor, descendant) => ancestor === sourceRevision && descendant === newerSource,
  })
  published.set('bamboo-domain', { checksum })
  const result = await plan(context)
  await publish(context, result.release, result.receipt)
  assert.deepEqual(completions, [{ version: older.version, makeLatest: false }])
})

test('older main CI first planned later cannot upload a higher version or become latest', async () => {
  const newerSource = 'b'.repeat(40)
  const newer = completedReceipt('2026.10.10', newerSource)
  const { context, completions, calls } = fixture({
    releases: async () => [release(newer, { id: 43, draft: false })],
    tagSource: async () => newerSource,
    isAncestor: async (ancestor, descendant) => ancestor === sourceRevision && descendant === newerSource,
  })
  const result = await plan(context)
  assert.equal(result.receipt.version, '2026.10.11')
  assert.equal(await shouldMakeLatest(context, result.release, result.receipt), false)
  await assert.rejects(() => publish(context, result.release, result.receipt), /cannot publish at or above/)
  assert.deepEqual(completions, [])
  assert.deepEqual(calls, ['reserve', 'tag', 'frontend'])
})

test('a newer main source becomes latest after a fresh completed-release ancestry check', async () => {
  const newerSource = 'b'.repeat(40)
  const older = completedReceipt('2026.10.9', sourceRevision)
  let reads = 0
  const { context, completions } = fixture({ identity: { ...clone(identity), sourceRevision: newerSource },
    releases: async () => ++reads === 1 ? [] : [release(older, { id: 43, draft: false })],
    tagSource: async () => sourceRevision,
    isAncestor: async (ancestor, descendant) => ancestor === sourceRevision && descendant === newerSource,
  })
  const result = await plan(context)
  await publish(context, result.release, result.receipt)
  assert.equal(reads, 3)
  assert.deepEqual(completions, [{ version: result.receipt.version, makeLatest: true }])
})

test('latest uses numeric versions only for the same source and rejects unproven completed tag identity', async () => {
  const current = makeReceipt({ version: '2026.10.9' })
  const other = completedReceipt('2026.10.10', sourceRevision)
  const { context } = fixture({ releases: async () => [release(other, { id: 43, draft: false })],
    tagSource: async () => sourceRevision })
  assert.equal(await shouldMakeLatest(context, release(current), current), false)
  current.version = '2026.10.11'
  assert.equal(await shouldMakeLatest(context, release(current), current), true)
  context.tagSource = async () => 'b'.repeat(40)
  await assert.rejects(() => shouldMakeLatest(context, release(current), current), /tag points to different source/)
  const divergent = completedReceipt('2026.10.1', 'b'.repeat(40))
  context.releases = async () => [release(divergent, { id: 43, draft: false })]
  context.tagSource = async () => divergent.identity.sourceRevision
  context.isAncestor = async () => false
  assert.equal(await shouldMakeLatest(context, release(current), current), false)
})

test('GitHub prereleases do not determine stable latest but their numeric crate versions still preserve source order', async () => {
  const newerSource = 'b'.repeat(40)
  const newer = completedReceipt('2026.10.10', newerSource)
  const { context, calls } = fixture({
    releases: async () => [release(newer, { id: 43, draft: false, prerelease: true })],
    tagSource: async () => newerSource, isAncestor: async () => false,
  })
  const current = makeReceipt({ version: '2026.10.11' })
  assert.equal(await shouldMakeLatest(context, release(current), current), true)
  await assert.rejects(() => publish(context, release(current), current), /cannot publish at or above/)
  assert.deepEqual(calls, [])
})

test('completed crate versions remain ordered even when the final GitHub publication left its Release draft', async () => {
  const newerSource = 'b'.repeat(40)
  const newer = completedReceipt('2026.10.10', newerSource)
  const { context, calls } = fixture({ releases: async () => [release(newer, { id: 43 })],
    tagSource: async () => newerSource, isAncestor: async () => false })
  const result = await plan(context)
  assert.equal(result.receipt.version, '2026.10.11')
  assert.equal(await shouldMakeLatest(context, result.release, result.receipt), true)
  await assert.rejects(() => publish(context, result.release, result.receipt), /cannot publish at or above/)
  assert.deepEqual(calls, ['reserve', 'tag', 'frontend'])
})

test('a newer main partial publication keeps its reserved version ahead of a late older main attempt', async () => {
  const newerSource = 'b'.repeat(40)
  const newer = makeReceipt({ version: '2026.10.10',
    identity: { ...clone(identity), sourceRevision: newerSource },
    packageChecksums: { 'bamboo-domain': checksum } })
  const { context, calls } = fixture({ releases: async () => [release(newer, { id: 43 })],
    tagSource: async () => newerSource, isAncestor: async () => false })
  const result = await plan(context)
  assert.equal(result.receipt.version, '2026.10.11')
  await assert.rejects(() => publish(context, result.release, result.receipt), /cannot publish at or above/)
  assert.deepEqual(calls, ['reserve', 'tag', 'frontend'])
})

test('a verified partial upload from a newer draft does not strand GitHub Latest during recovery', async () => {
  const newerSource = 'b'.repeat(40)
  const current = makeReceipt()
  const draft = makeReceipt({ version: '2026.10.9', identity: { ...identity, sourceRevision: newerSource },
    packageChecksums: { 'bamboo-domain': checksum } })
  const { context, completions } = fixture({
    releases: async () => [release(current), release(draft, { id: 43 })],
    tagSource: async version => version === draft.version ? newerSource : sourceRevision,
    isAncestor: async (a, b) => a === sourceRevision && b === newerSource,
    registryFrontier: async skip => {
      const entry = { name: 'bamboo-domain', version: draft.version, sourceRevision: newerSource, checksum }
      const head = await registryHead([current.version, draft.version], async version => version === draft.version
        ? entry : { ...entry, sourceRevision, version }, skip)
      return head ? [head] : []
    },
  })
  const reserved = await plan(context)
  await publish(context, reserved.release, reserved.receipt)
  assert.deepEqual(completions, [{ version: current.version, makeLatest: true }])
})

test('only exact authenticated successor draft packages may be skipped for Latest', async () => {
  const newerSource = 'b'.repeat(40)
  const current = makeReceipt()
  const draft = makeReceipt({ version: '2026.10.9', identity: { ...identity, sourceRevision: newerSource },
    packageChecksums: { 'bamboo-domain': checksum } })
  const candidate = { name: 'bamboo-domain', version: draft.version, sourceRevision: newerSource, checksum }
  const check = async (entry = candidate, other = draft, options = {}) => {
    const { context } = fixture({
      releases: async () => [release(other, { id: 43 })],
      tagSource: async () => newerSource,
      isAncestor: async (a, b) => a === sourceRevision && b === newerSource,
      registryFrontier: async skip => skip && await skip(entry) ? [] : [entry],
      ...options,
    })
    return shouldMakeLatest(context, release(current), current)
  }
  assert.equal(await check(), true)
  for (const change of [{ name: 'bamboo-server' }, { version: '2026.10.10' },
    { sourceRevision: 'c'.repeat(40) }, { checksum: '1'.repeat(64) }]) {
    assert.equal(await check({ ...candidate, ...change }), false)
  }
  assert.equal(await check(candidate, { ...draft, authentication: null }), false)
  assert.equal(await check(candidate, draft, { tagSource: async () => null }), false)
  assert.equal(await check(candidate, draft, { isAncestor: async () => false }), false)
  const completed = completedReceipt(draft.version, newerSource)
  assert.equal(await check(candidate, completed, {
    releases: async () => [release(completed, { id: 43, draft: false })],
  }), false)
})

test('draft uploads cannot hide the next highest registry proof when its GitHub history is missing', async () => {
  const versions = ['2026.10.9', '2026.10.11', '2026.10.12-beta', '2026.10.10', '2026.10.8']
  const reads = []
  const read = async version => { reads.push(version); return { version } }
  assert.deepEqual(await registryHead(versions, read), { version: '2026.10.11' })
  assert.deepEqual(reads, ['2026.10.11'])
  reads.length = 0
  const skip = async entry => ['2026.10.10', '2026.10.11'].includes(entry.version)
  assert.deepEqual(await registryHead(versions, read, skip), { version: '2026.10.9' })
  assert.deepEqual(reads, ['2026.10.11', '2026.10.10', '2026.10.9'])
  assert.equal(await registryHead(['2026.10.10'], read, skip), null)
})

test('deleting a newer receipt cannot let a late older source overtake verified registry artifacts', async () => {
  const newerSource = 'b'.repeat(40)
  for (const partial of [true, false]) {
    for (const missingMarker of [true, false]) {
      const newer = makeReceipt({ version: '2026.10.10', completed: !partial,
        identity: { ...clone(identity), sourceRevision: newerSource },
        packageChecksums: partial ? { 'bamboo-domain': checksum } : Object.fromEntries(crates.map((crate) => [crate, checksum])) })
      delete newer.authentication
      const { context, calls } = fixture({ versions: async () => ['2026.10.10'],
        releases: async () => [release(newer, { id: 43, draft: partial, ...(missingMarker ? { body: '' } : {}) })],
        registryFrontier: async () => [{ version: newer.version, sourceRevision: newerSource }], isAncestor: async () => false })
      const result = await plan(context)
      assert.equal(result.receipt.version, '2026.10.11')
      await assert.rejects(() => publish(context, result.release, result.receipt), /cannot overtake verified registry source/)
      assert.deepEqual(calls, ['reserve', 'tag', 'frontend'])
    }
  }
})

test('older reserved low versions can recover after history deletion without changing latest from newer registry source', async () => {
  const receipt = makeReceipt()
  const { context, completions } = fixture({ releases: async () => [release(receipt)],
    registryFrontier: async () => [{ version: '2026.10.9', sourceRevision: 'b'.repeat(40) }], isAncestor: async () => false })
  const result = await plan(context)
  await publish(context, result.release, result.receipt)
  assert.deepEqual(completions, [{ version: receipt.version, makeLatest: false }])
})

test('newer automatic sources cannot recover below older registry versions while same-source recovery is allowed', async () => {
  const olderSource = 'b'.repeat(40)
  const receipt = makeReceipt()
  const denied = fixture({ registryFrontier: async () => [{ version: '2026.10.9', sourceRevision: olderSource }],
    isAncestor: async () => true })
  await assert.rejects(() => publish(denied.context, release(receipt), receipt), /cannot publish below verified registry version/)
  assert.deepEqual(denied.calls, [])
  const allowed = fixture({ registryFrontier: async () => [{ version: '2026.10.9', sourceRevision }],
    isAncestor: async () => { throw new Error('Identical source needs no ancestry lookup') } })
  await publish(allowed.context, release(receipt), receipt)
  assert.deepEqual(allowed.completions, [{ version: receipt.version, makeLatest: false }])
})

test('registry source selection is refreshed at completion and uses numeric stable versions across months', async () => {
  assert.equal(highestStableVersion(['2026.9.9999', '2026.10.1', '2026.11.1-beta', '0.3.0']), '2026.10.1')
  assert.equal(highestStableVersion(['2026.11.1-beta']), null)
  let reads = 0
  const { context, completions } = fixture({ registryFrontier: async () => ++reads === 1 ? [] :
    [{ version: '2026.10.9', sourceRevision: 'b'.repeat(40) }], isAncestor: async () => false })
  const receipt = makeReceipt()
  await publish(context, release(receipt), receipt)
  assert.equal(reads, 2)
  assert.deepEqual(completions, [{ version: receipt.version, makeLatest: false }])
})

test('Git source ordering handles descendants published after checkout and rejects divergent history', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-ancestry-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  const origin = path.join(directory, 'origin')
  const checkout = path.join(directory, 'checkout')
  fs.mkdirSync(origin)
  const git = (...args) => {
    const result = spawnSync('git', args, { cwd: origin, encoding: 'utf8' })
    assert.equal(result.status, 0, result.stderr)
    return result.stdout.trim()
  }
  git('init', '-q')
  const commit = (contents) => {
    fs.writeFileSync(path.join(origin, 'source'), contents)
    git('add', 'source')
    git('-c', 'user.name=Release fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', contents)
    return git('rev-parse', 'HEAD')
  }
  const older = commit('older main')
  git('clone', '--no-local', '-q', origin, checkout)
  const newer = commit('newer main')
  assert.equal(gitIsAncestor(older, newer, checkout), true)
  assert.equal(gitIsAncestor(newer, older, checkout), false)
  assert.equal(gitIsAncestor(newer, newer, checkout), true)
  git('checkout', '-qb', 'divergent', older)
  const divergent = commit('rewritten main')
  assert.equal(gitIsAncestor(newer, divergent, checkout), false)
  assert.throws(() => gitIsAncestor(older, '0'.repeat(40), checkout), /failed/)
})

test('rate limiting is retried, while fatal publish and registry failures keep the release draft', async () => {
  let attempts = 0
  const { context, calls, published } = fixture({ cargoPublish: async (crate) => {
    if (++attempts === 1) return { status: 1, output: '429 Too Many Requests' }
    published.set(crate, { checksum }); return { status: 0, output: '' }
  } })
  await publish(context, release(makeReceipt()), makeReceipt())
  assert.ok(calls.includes('wait'))
  const fatal = fixture({ cargoPublish: async () => ({ status: 1, output: 'compiler failure' }) })
  await assert.rejects(() => publish(fatal.context, release(makeReceipt()), makeReceipt()), /compiler failure/)
  assert.ok(!fatal.calls.includes('complete'))
  const unavailable = fixture({ registry: async () => { throw new Error('Registry HTTP 503') } })
  await assert.rejects(() => publish(unavailable.context, release(makeReceipt()), makeReceipt()), /503/)
  assert.deepEqual(unavailable.calls, [])
})

test('downloaded crate bytes, source revision and server frontend must all match the reserved evidence', () => {
  const manifest = Buffer.from('{"built_at":"2026-10-07T00:00:00Z"}')
  const zip = Buffer.from('original staged zip bytes')
  const bytes = Buffer.from('crate archive bytes')
  const receipt = makeReceipt({ frontendBytes: { manifestSha256: sha256(manifest), archiveSha256: sha256(zip) } })
  const entries = { '.cargo_vcs_info.json': Buffer.from(JSON.stringify({ git: { sha1: sourceRevision, dirty: true } })),
    'frontend_package/frontend-manifest.json': manifest, 'frontend_package/lotus-frontend.zip': zip }
  const entry = (name) => entries[name]
  verifyPackageArchive(bytes, receipt, 'bamboo-server', sha256(bytes), entry)
  assert.throws(() => verifyPackageArchive(Buffer.from('foreign bytes'), receipt, 'bamboo-server', sha256(bytes), entry), /checksum mismatch/)
  entries['.cargo_vcs_info.json'] = Buffer.from(JSON.stringify({ git: { sha1: '9'.repeat(40) } }))
  assert.throws(() => verifyPackageArchive(bytes, receipt, 'bamboo-server', sha256(bytes), entry), /source revision mismatch/)
  entries['.cargo_vcs_info.json'] = Buffer.from(JSON.stringify({ git: { sha1: sourceRevision } }))
  entries['frontend_package/lotus-frontend.zip'] = Buffer.from('different frontend')
  assert.throws(() => verifyPackageArchive(bytes, receipt, 'bamboo-server', sha256(bytes), entry))
})

test('real staged frontend timestamps change but a retry restores the reserved original bytes', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-stage-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  const scriptDirectory = path.join(directory, 'scripts')
  fs.mkdirSync(scriptDirectory)
  fs.mkdirSync(path.join(directory, "crates/app/bamboo-server"), { recursive: true })
  for (const name of ['frontend-package.cjs', 'lotus-next-artifact.cjs']) {
    fs.copyFileSync(path.join(__dirname, name), path.join(scriptDirectory, name))
  }
  const dist = path.join(directory, 'node_modules/@bigduu/lotus/dist')
  fs.mkdirSync(dist, { recursive: true })
  fs.writeFileSync(path.join(dist, 'index.html'), '<main>fixed frontend fixture</main>\n')
  fs.writeFileSync(path.join(path.dirname(dist), 'package.json'), JSON.stringify({ name: '@bigduu/lotus', version: '2026.8.28' }))
  const stage = () => {
    const result = spawnSync(process.execPath, [path.join(scriptDirectory, 'frontend-package.cjs'), 'stage'], {
      cwd: directory, encoding: 'utf8', env: { ...process.env, LOTUS_SOURCE: 'package',
        LOTUS_PACKAGE_NAME: '@bigduu/lotus', LOTUS_VERSION: '2026.8.28' },
    })
    assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`)
    const root = path.join(directory, 'crates/app/bamboo-server/frontend_package')
    return { manifest: JSON.parse(fs.readFileSync(path.join(root, 'frontend-manifest.json'), 'utf8')),
      zip: fs.readFileSync(path.join(root, 'lotus-frontend.zip')) }
  }
  const first = stage()
  const second = stage()
  assert.notEqual(first.manifest.built_at, second.manifest.built_at)
  assert.notEqual(sha256(first.zip), sha256(second.zip))
  assert.deepEqual(frontendIdentity('@bigduu/lotus', '2026.8.28', first.manifest, null),
    frontendIdentity('@bigduu/lotus', '2026.8.28', second.manifest, null))
  const firstManifest = Buffer.from(`${JSON.stringify(first.manifest, null, 2)}\n`)
  const receipt = makeReceipt({ frontendBytes: { manifestSha256: sha256(firstManifest), archiveSha256: sha256(first.zip) },
    packageChecksums: { 'bamboo-domain': checksum } })
  let restored
  await preserveFrontend({ receipt, stagedBytes: { manifestSha256: '9'.repeat(64), archiveSha256: '8'.repeat(64) },
    assets: [firstManifest, first.zip], readAsset: async (asset) => asset,
    verifyFiles: async (bytes) => verifyPreservedFrontend([Buffer.from(`${JSON.stringify(second.manifest, null, 2)}\n`), second.zip], bytes),
    writeFiles: async (bytes) => { restored = bytes },
    saveReceipt: async () => { throw new Error('Must not change reserved bytes') },
    upload: async () => { throw new Error('Must not overwrite preserved assets') },
  })
  assert.deepEqual(restored, [firstManifest, first.zip])
  const trusted = [Buffer.from(`${JSON.stringify(second.manifest, null, 2)}\n`), second.zip]
  for (const field of ['schema_version', 'frontend_name', 'frontend_version', 'bundle_hash', 'entry']) {
    const changed = { ...first.manifest, [field]: 'foreign value' }
    assert.throws(() => verifyPreservedFrontend(trusted,
      [Buffer.from(`${JSON.stringify(changed, null, 2)}\n`), first.zip]), /manifest differs/)
  }
  const originalZip = path.join(directory, 'original.zip')
  fs.writeFileSync(originalZip, first.zip)
  const mutate = 'from zipfile import ZipFile,ZipInfo\nimport sys,stat\n' +
    'mode=sys.argv[3]\n' +
    'with ZipFile(sys.argv[1]) as original, ZipFile(sys.argv[2],"w") as changed:\n' +
    ' for info in original.infolist():\n' +
    '  data=original.read(info)\n' +
    '  if mode=="payload" and info.filename=="index.html": data=data.replace(b"fixed",b"evil!")\n' +
    '  if mode=="manifest" and info.filename=="frontend-manifest.json": data=data.replace(b"2026",b"2025")\n' +
    '  if mode=="symlink" and info.filename=="index.html": info.external_attr=(stat.S_IFLNK|0o777)<<16\n' +
    '  changed.writestr(info,data)\n' +
    ' if mode=="extra": changed.writestr("evil.js",b"malicious")\n' +
    ' if mode=="duplicate": changed.writestr("index.html",b"malicious")\n'
  for (const [mode, message] of [['payload', /ZIP payload differs/], ['manifest', /embedded manifest differs/],
    ['symlink', /ZIP entry type differs/], ['extra', /ZIP entry inventory differs/], ['duplicate', /ZIP entry inventory differs/]]) {
    const changedZip = path.join(directory, `${mode}.zip`)
    const mutation = spawnSync('python3', ['-c', mutate, originalZip, changedZip, mode], { encoding: 'utf8' })
    assert.equal(mutation.status, 0, mutation.stderr)
    const malicious = [firstManifest, fs.readFileSync(changedZip)]
    const forged = makeReceipt({ frontendBytes: { manifestSha256: sha256(malicious[0]), archiveSha256: sha256(malicious[1]) } })
    let wrote = false
    await assert.rejects(() => preserveFrontend({ receipt: forged, stagedBytes: frontendBytes,
      assets: malicious, readAsset: async (asset) => asset,
      verifyFiles: async (bytes) => verifyPreservedFrontend(trusted, bytes),
      writeFiles: async () => { wrote = true }, saveReceipt: async () => { wrote = true }, upload: async () => { wrote = true },
    }), message)
    assert.equal(wrote, false, `${mode}: self-consistent forged receipt must not replace trusted staging`)
  }
})

test('interrupted initial frontend upload can recover before any crate, while packaged releases never adopt changed bytes', async () => {
  const receipt = makeReceipt()
  const calls = []
  const options = { receipt, stagedBytes: { manifestSha256: '9'.repeat(64), archiveSha256: '8'.repeat(64) },
    assets: [Buffer.from('old partial manifest'), null], readAsset: async (asset) => asset,
    writeFiles: async () => { throw new Error('Should replace initial assets') },
    saveReceipt: async () => { calls.push('atomic-body') }, upload: async () => { calls.push('upload') } }
  await assert.rejects(() => preserveFrontend({ ...options, sealed: true }), /sealed frontend assets/)
  assert.deepEqual(calls, [], 'Even an empty crate closure cannot replace frontend bytes after fan-out')
  await preserveFrontend(options)
  assert.deepEqual(calls, ['atomic-body', 'upload'])
  assert.deepEqual(receipt.frontendBytes, options.stagedBytes)
  receipt.packageChecksums['bamboo-domain'] = checksum
  await assert.rejects(() => preserveFrontend(options), /lost or changed/)
  await assert.rejects(() => preserveFrontend({ ...options, assets: [Buffer.from('foreign manifest'), Buffer.from('foreign zip')] }), /lost or changed/)
  assert.deepEqual(calls, ['atomic-body', 'upload'])
})

test('minimal frozen publisher keeps Dev admission separate from historical main recovery', () => {
  const workflow = fs.readFileSync('.github/workflows/publish-crate.yml', 'utf8')
  const automatic = workflow.split('  automatic:\n')[1]
  const loader = automatic.split('      - uses: actions/checkout')[0]
  assert.match(loader, /pr\['base'\]\['ref'\] == 'dev'/)
  assert.match(loader, /pr\['merge_commit_sha'\] == source/)
  assert.match(loader, /dev\['protected'\] is True/)
  assert.match(automatic, /bamboo-release-controller\/scripts\/release-source\.cjs"/)
  assert.ok(automatic.indexOf("- &release-controller") < automatic.indexOf("id: source"))
  assert.ok(automatic.indexOf("id: source") < automatic.indexOf("ref: ${{ steps.source.outputs.revision }}"))
  assert.match(loader, /GITHUB_REF_PROTECTED.*== 'true'/)
  const preflight = fs.readFileSync('scripts/main-release-admission.py', 'utf8')
  assert.match(preflight, /assert event_name == "workflow_run"/)
  assert.match(preflight, /run = event\["workflow_run"\]/)
  assert.match(preflight, /source = run\["head_sha"\]/)
  assert.doesNotMatch(preflight, /matches\[0\]|--method=GET|accepted_ci_run/)
  assert.match(preflight, /assert binds_pr\(pre\) or pre\.get\("pull_requests"\) == \[\]/)
  assert.match(preflight, /hashlib\.sha256\(raw\)\.hexdigest\(\) in REVIEWED_PRODUCERS/)
  assert.match(preflight, /suite\["app"\]\["databaseId"\] == 15368/)
  assert.match(preflight, /actions\/runs\/\{pre\['id'\]\}\/attempts\/\{actual\}\/jobs/)
  assert.match(preflight, /--allow-escape-sequences/)
  assert.match(preflight, /assert len\(records\) == 1/)
  assert.match(preflight, /tested\["parents"\]\] == \[base, head\]/)
  assert.match(preflight, /tested\["tree"\]\["sha"\] == commit\["tree"\]\["sha"\]/)
  for (const version of [1, 2]) {
    const producer = fs.readFileSync(`scripts/tests/fixtures/main-authority-ci-v${version}.yml`)
    assert.ok(preflight.includes(`PRODUCER_V${version} = "${sha256(producer)}"`))
  }
  assert.match(preflight, /REVIEWED_PRODUCERS = frozenset\(\(PRODUCER_V1, PRODUCER_V2\)\)/)
  const grouped = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v3.yml', 'utf8')
  const normalized = grouped.replace(/ADMISSION_HELPER_SHA256: "[0-9a-f]{64}"/,
    'ADMISSION_HELPER_SHA256: "<PINNED_ADMISSION_HELPER>"')
  const groupedHelper = fs.readFileSync('scripts/tests/fixtures/main-authority-admission-v3.py')
  assert.ok(preflight.includes(`LEGACY_GROUPED_PRODUCER = "${sha256(normalized)}"`))
  assert.ok(preflight.includes(`LEGACY_GROUPED_HELPER = "${sha256(groupedHelper)}"`))
  const crates = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v4.yml', 'utf8')
  const crateHelper = fs.readFileSync('scripts/tests/fixtures/main-authority-admission-v4.py')
  const crateNormalized = crates.replace(/ADMISSION_HELPER_SHA256: "[0-9a-f]{64}"/,
    'ADMISSION_HELPER_SHA256: "<PINNED_ADMISSION_HELPER>"')
  assert.ok(preflight.includes(`LEGACY_CRATE_PRODUCER = "${sha256(crateNormalized)}"`))
  assert.ok(preflight.includes(`LEGACY_CRATE_HELPER = "${sha256(crateHelper)}"`))
  assert.match(crates, /name: Build \(\$\{\{ matrix\.os \}\}\)/)
  assert.match(crates, /run: cargo build --release --verbose/)
  const actualMain = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v4-main-3488.yml', 'utf8')
  const actualMainHelper = fs.readFileSync('scripts/tests/fixtures/main-authority-admission-v4-main-3488.py')
  assert.equal(sha256(actualMain), '4f38aa09a78e18d384da3b2f6809df54ef50066c72464c2515c6dda3dadd0cd9')
  assert.equal(sha256(actualMainHelper), '3c34f4125129fbeea199e7a826b29cb523593b513df32cc2479ebe5e8a010e68')
  assert.equal(actualMain.replace(/ADMISSION_HELPER_SHA256: "[0-9a-f]{64}"/,
    'ADMISSION_HELPER_SHA256: "<PINNED_ADMISSION_HELPER>"'), crateNormalized)
  assert.ok(preflight.includes(`LEGACY_MAIN_CRATE_HELPER = "${sha256(actualMainHelper)}"`))
  const platform = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v5.yml', 'utf8')
  const platformHelper = fs.readFileSync('scripts/tests/fixtures/main-authority-admission-v5.py')
  assert.equal(sha256(platform), '573e6f26c65a41f461a5936b19182df01725b8dbbb16d2e2db26b3acda04dbf2')
  assert.equal(sha256(platformHelper), '4b26870d8c3a978c9fab601182a8d4074ecfc3f12a3cb2840cde93e548cd0400')
  const platformNormalized = platform.replace(/ADMISSION_HELPER_SHA256: "[0-9a-f]{64}"/,
    'ADMISSION_HELPER_SHA256: "<PINNED_ADMISSION_HELPER>"')
  assert.ok(preflight.includes(`LEGACY_PLATFORM_PRODUCER = "${sha256(platformNormalized)}"`))
  assert.ok(preflight.includes(`LEGACY_PLATFORM_HELPER = "${sha256(platformHelper)}"`))
  assert.match(platform, /name: Platform Tests \(\$\{\{ matrix\.os \}\}\)/)
})

test('minimal frozen publisher has one dispatcher, allocator and three-target producer', () => {
  const workflow = fs.readFileSync('.github/workflows/publish-crate.yml', 'utf8')
  const header = workflow.split('\npermissions:')[0]
  assert.match(header, /workflow_dispatch:/); assert.doesNotMatch(header, /workflow_run:|push:|dry_run:|version:/)
  assert.deepEqual([...workflow.matchAll(/^  ([a-z][a-z-]*):$/gm)].map(m => m[1]).filter(name =>
    !['workflow_dispatch', 'contents', 'group', 'queue', 'cancel-in-progress'].includes(name)),
    ['automatic', 'publish-crates', 'executables', 'publish-executables'])
  assert.match(workflow, /group: bamboo-crate-publication\n  queue: max\n  cancel-in-progress: false/)
  assert.equal(workflow.split('crate-release.cjs" plan').length - 1, 1)
  assert.doesNotMatch(workflow, /cargo test|cargo check|manual:|dry-run:/)
  assert.match(workflow, /original_executables: \$\{\{ steps.version.outputs.original_executables \}\}/)
  assert.ok(workflow.indexOf('sidecar-build.cjs" guard') < workflow.indexOf('uses: dtolnay/rust-toolchain'))
  assert.match(workflow, /native target|native release dependencies/)
  const finalizer = workflow.split('  publish-executables:\n')[1]
  assert.ok(finalizer.indexOf('sidecar-release.cjs" publish') < finalizer.indexOf('bamboo-completed-release-${{ github.run_id }}'))
  assert.match(finalizer, /source: process.env.COMPLETED_SOURCE, version: process.env.COMPLETED_VERSION, runId: process.env.GITHUB_RUN_ID/)
  assert.match(finalizer, /bamboo-completed-release\/release.json/)
})

test('minimal frozen publisher limits CI reads and native credentials', () => {
  const workflow = fs.readFileSync('.github/workflows/publish-crate.yml', 'utf8')
  const automatic = workflow.split('  automatic:\n')[1].split('  publish-crates:\n')[0]
  const permissionBlock = automatic.match(/^    permissions:\n((?:      [a-z-]+: [a-z]+\n)+)/m)[1]
  assert.deepEqual(Object.fromEntries(permissionBlock.trim().split('\n').map(line => line.trim().split(': '))),
    { contents: 'write', actions: 'read', checks: 'read', 'pull-requests': 'read' })
  const native = workflow.split('  executables:\n')[1].split('  publish-executables:\n')[0]
  assert.doesNotMatch(native, /contents: write|secrets\.|environment:/)
  assert.match(native, /GH_TOKEN: \$\{\{ github.token \}\}/)
  const env = require('./sidecar-build.cjs').buildEnvironment({ PATH: '/bin', GH_TOKEN: 'private',
    CARGO_REGISTRY_TOKEN: 'private', BAMBOO_RELEASE_SIGNING_KEY: 'private' }, '/tmp/owned')
  for (const key of ['GH_TOKEN', 'CARGO_REGISTRY_TOKEN', 'BAMBOO_RELEASE_SIGNING_KEY']) assert.equal(env[key], undefined)
})

test('historical server producer and verifier remain byte-pinned', () => {
  const definition = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v6.yml', 'utf8')
  const helper = fs.readFileSync('scripts/tests/fixtures/main-authority-admission-v6.py')
  const normalized = definition.replace(/ADMISSION_HELPER_SHA256: "[0-9a-f]{64}"/,
    'ADMISSION_HELPER_SHA256: "<PINNED_ADMISSION_HELPER>"')
  const current = fs.readFileSync('scripts/main-release-admission.py', 'utf8')
  assert.ok(current.includes(`LEGACY_SERVER_BLOCK_PRODUCER = "${sha256(normalized)}"`))
  assert.ok(current.includes(`LEGACY_SERVER_BLOCK_HELPER = "${sha256(helper)}"`))
})

test('historical v8 admission pins the archived workflow and helper without a circular hash', () => {
  const { ci, publisher, admissionHelper: helper } = require('./tests/main-authority-bootstrap-fixture.cjs').acceptedDevData()
  const pin = /ADMISSION_HELPER_SHA256: "([0-9a-f]{64})"/g
  assert.deepEqual([...ci.matchAll(pin)].map(match => match[1]), [sha256(helper)])
  assert.deepEqual([...publisher.matchAll(pin)].map(match => match[1]), [sha256(helper)])
  const normalized = ci.replace(pin, 'ADMISSION_HELPER_SHA256: "<PINNED_ADMISSION_HELPER>"')
  assert.ok(helper.includes(`CURRENT_PRODUCER = "${sha256(normalized)}"`))
  assert.equal(archivedBootstrap('ci'), archivedBootstrap('publisher'))
  assert.match(helper, /final executable must be rebuilt for source=/)
})

test('job pagination retains its bounded capacity and leaves other API routes unchanged', () => {
  const result = spawnSync('python3', ['-c', `
import ast, pathlib, re
source = ast.parse(pathlib.Path('scripts/main-release-admission.py').read_text())
function = next(node for node in source.body if isinstance(node, ast.FunctionDef) and node.name == 'pages')
for route, field, size, limit in [
    ('actions/runs/222/jobs?filter=latest', 'jobs', 10, 200),
    ('actions/runs/222/attempts/1/jobs', 'jobs', 10, 200),
    ('commits/source/pulls', None, 100, 10),
    ('actions/workflows/ci.yml/runs?event=pull_request', 'workflow_runs', 100, 10),
]:
    for total in [size * limit - 1, size * limit]:
        calls = []
        def api(request):
            page = len(calls) + 1
            assert request == route + ('&' if '?' in route else '?') + f'per_page={size}&page={page}'
            calls.append(request)
            rows = list(range((page - 1) * size, min(page * size, total)))
            return {field: rows} if field else rows
        namespace = {'api': api, 're': re}
        exec(compile(ast.Module(body=[function], type_ignores=[]), '<production-pages>', 'exec'), namespace)
        try:
            rows = namespace['pages'](route, field)
        except AssertionError as error:
            assert total == size * limit and str(error) == 'Publication proof exceeds the bounded API page limit'
        else:
            assert total == size * limit - 1 and rows == list(range(total))
        assert len(calls) == limit
`], {encoding: 'utf8', timeout: 30000})
  assert.equal(result.status, 0, result.stderr)
})

test('temporary manifest stamping uses exact internal dependency versions and real package versions', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-stamp-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  const member = path.join(directory, 'crates/core/bamboo-domain')
  fs.mkdirSync(member, { recursive: true })
  fs.writeFileSync(path.join(directory, 'Cargo.toml'),
    '[workspace.package]\nversion = "0.0.0"\n[package]\nname = "bamboo-agent"\nversion.workspace = true\n[dependencies]\n' +
    'bamboo-domain = { path = "crates/core/bamboo-domain", version = "0.0.0" }\n' +
    '[build-dependencies]\nbamboo-domain = { path = "crates/core/bamboo-domain" }\n')
  fs.writeFileSync(path.join(member, 'Cargo.toml'), '[package]\nname = "bamboo-domain"\nversion.workspace = true\n')
  const python = ['python3', 'python3.12', 'python3.14'].find((candidate) =>
    spawnSync(candidate, ['-c', 'import tomllib']).status === 0)
  assert.ok(python, 'Python >= 3.11 is required by the publication manifest policy')
  const result = spawnSync(python, [path.join(__dirname, 'crate-release-lock.py'), 'stamp', '2026.10.8'],
    { cwd: directory, encoding: 'utf8' })
  assert.equal(result.status, 0, result.stderr)
  const stamped = fs.readFileSync(path.join(directory, 'Cargo.toml'), 'utf8')
  assert.match(stamped, /\[workspace.package\]\nversion = "2026.10.8"/)
  assert.equal((stamped.match(/version = "=2026.10.8"/g) || []).length, 2)
  assert.doesNotMatch(stamped, /\[workspace.package\]\nversion = "=/)
  assert.match(fs.readFileSync('Cargo.toml', 'utf8'), /^version = "0.0.0"$/m)
  const runner = fs.readFileSync('scripts/crate-release.cjs', 'utf8')
  assert.match(runner, /'package', '--locked', '--allow-dirty', '--no-verify'/)
  assert.match(runner, /'publish', '--locked', '--allow-dirty'/)
})

test('stamped source lockfile is refreshed before the first locked package', (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-lock-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  fs.mkdirSync(path.join(directory, 'src'))
  fs.writeFileSync(path.join(directory, 'src/lib.rs'), 'pub fn fixture() -> u32 { 1 }\n')
  const manifest = path.join(directory, 'Cargo.toml')
  fs.writeFileSync(manifest, '[package]\nname="bamboo-release-lock-fixture"\nversion="0.0.0"\nedition="2021"\nlicense="MIT"\n')
  const run = (args) => spawnSync(args[0], args.slice(1), { cwd: directory, encoding: 'utf8' })
  const success = (args) => { const result = run(args); assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`); return result }
  success(['cargo', 'generate-lockfile', '--offline'])
  success(['git', 'init', '-q'])
  success(['git', 'add', '.'])
  success(['git', '-c', 'user.name=Release fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'source'])
  const initial = fs.readFileSync(path.join(directory, 'Cargo.lock'), 'utf8')
  fs.writeFileSync(manifest, fs.readFileSync(manifest, 'utf8').replace('0.0.0', '2026.10.8'))
  success(['cargo', 'metadata', '--format-version', '1', '--no-deps', '--offline'])
  assert.equal(fs.readFileSync(path.join(directory, 'Cargo.lock'), 'utf8'), initial)
  const packageArgs = ['cargo', 'package', '--locked', '--allow-dirty', '--no-verify', '--offline']
  const stale = run(packageArgs)
  assert.notEqual(stale.status, 0)
  assert.match(stale.stderr, /lock file.*--locked/s)
  const workflow = fs.readFileSync('.github/workflows/publish-crate.yml', 'utf8')
  const marker = '      - name: Refresh the temporary stamped publication lockfile'
  assert.ok(workflow.indexOf('      - name: Prepare workspace manifests for publish') < workflow.indexOf(marker))
  assert.ok(workflow.indexOf(marker) < workflow.indexOf('      - name: Publish verified crates'))
  assert.match(workflow, /cargo metadata --format-version 1 > \/dev\/null\n          python3 scripts\/crate-release-lock.py/)
  const resolved = JSON.parse(success(['cargo', 'metadata', '--format-version', '1', '--offline']).stdout)
  const python = ['python3', 'python3.12', 'python3.14'].find((candidate) => spawnSync(candidate, ['-c', 'import tomllib']).status === 0)
  success([python, path.join(__dirname, 'crate-release-lock.py')])
  success(packageArgs)
  assert.match(fs.readFileSync(path.join(directory, 'Cargo.lock'), 'utf8'), /version = "2026.10.8"/)
  const archive = path.join(resolved.target_directory, 'package/bamboo-release-lock-fixture-2026.10.8.crate')
  const bytes = fs.readFileSync(archive)
  const entry = (name) => {
    const result = spawnSync('tar', ['-xOf', archive, `bamboo-release-lock-fixture-2026.10.8/${name}`])
    assert.equal(result.status, 0, result.stderr.toString())
    return result.stdout
  }
  assert.equal(verifyRegistrySource(bytes, sha256(bytes), entry), success(['git', 'rev-parse', 'HEAD']).stdout.trim())
  assert.throws(() => verifyRegistrySource(bytes, '0'.repeat(64), entry), /checksum mismatch/)
  assert.throws(() => verifyRegistrySource(bytes, sha256(bytes), () => Buffer.from('{"git":{}}')))
  assert.throws(() => verifyRegistrySource(bytes, sha256(bytes), () => Buffer.from('{"git":{"sha1":"invalid"}}')))
})

test('temporary lock refresh preserves the exact tested external dependency multiset', () => {
  const python = ['python3', 'python3.12', 'python3.14'].find((candidate) => spawnSync(candidate, ['-c', 'import tomllib']).status === 0)
  assert.ok(python)
  const external = { name: 'external', version: '1.0.0', source: 'registry+https://example.invalid/index', checksum: 'a'.repeat(64) }
  const source = { package: [{ name: 'workspace', version: '0.0.0' }, external] }
  const stamped = { package: [clone(external), { name: 'workspace', version: '2026.10.8' }] }
  const script = 'import importlib.util,json,sys\n' +
    'spec=importlib.util.spec_from_file_location("lock_policy",sys.argv[1])\n' +
    'module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)\n' +
    'module.assert_external_lock_unchanged(json.loads(sys.argv[2]),json.loads(sys.argv[3]))\n'
  const check = (candidate) => spawnSync(python, ['-c', script, path.join(__dirname, 'crate-release-lock.py'),
    JSON.stringify(source), JSON.stringify(candidate)], { encoding: 'utf8' })
  assert.equal(check(stamped).status, 0)
  for (const field of ['name', 'version', 'source', 'checksum']) {
    const changed = clone(stamped)
    changed.package[0][field] += '-changed'
    const result = check(changed)
    assert.notEqual(result.status, 0)
    assert.match(result.stderr, /External dependency lock changed/)
  }
  assert.notEqual(check({ package: [stamped.package[1]] }).status, 0)
  assert.notEqual(check({ package: [...stamped.package, clone(external)] }).status, 0)
})

// Exercise the real REST adapter through draft resume and attachment upload.
require('./crate-release-draft-tag.test.cjs')

// Bound recovery replays the original successful main CI without a new reservation.
require('./crate-release-recover.test.cjs')


test('automatic current-main guard fails closed before allocation, credentials or writes', async () => {
  const read = (sha) => async () => ({ name: 'main', protected: false, commit: { sha } })
  await assertCurrentMain(identity.repository, sourceRevision, read(sourceRevision))
  for (const branch of [null, {}, { name: 'dev', commit: { sha: sourceRevision } },
    { name: 'main', commit: { sha: 'b'.repeat(40) } }]) {
    await assert.rejects(assertCurrentMain(identity.repository, sourceRevision, async () => branch))
  }
  await assert.rejects(assertCurrentMain('other/repo', sourceRevision, read(sourceRevision)))
  await assert.rejects(assertCurrentMain(identity.repository, sourceRevision, async () => { throw Error('transport') }))
  let touched = false
  const stale = async () => { throw Error('stale main') }
  const { context } = fixture({ assertCurrentMain: stale,
    assertSigningKey: () => { touched = true }, releases: async () => { touched = true; return [] } })
  await assert.rejects(plan(context), /stale main/)
  await assert.rejects(publish(context, release(makeReceipt()), makeReceipt()), /stale main/)
  assert.equal(touched, false)
  for (const boundary of ['reservation', 'tag', 'receipt', 'frontend', 'cargo retry', 'complete upload', 'complete patch', 'native asset']) {
    let writes = 0
    let current = sourceRevision
    const guard = () => assertCurrentMain(identity.repository, sourceRevision, read(current))
    await currentMainWrite(guard, () => { writes++ })
    current = 'b'.repeat(40)
    await assert.rejects(currentMainWrite(guard, () => { writes++ }), /no longer current main/, boundary)
    assert.equal(writes, 1, boundary)
  }
})

test('automatic adapters guard every write and keep historical recovery on its existing path', () => {
  const code = fs.readFileSync('scripts/crate-release.cjs', 'utf8')
  assert.match(code, /frozenGuard\(JSON.parse\(env.SOURCE_VALIDATION\), env\)/)
  assert.match(code, /const frozen = requireCurrentMain && env.GITHUB_EVENT_NAME === 'workflow_dispatch'/)
  assert.match(code, /makeVerifiedContext\(env, env.GITHUB_REPOSITORY, source, run, true\)/)
  for (const fragment of ["write(() => github(repository, 'releases'", "write(() => github(repository, 'git/refs'",
    "write(() => github(repository, `releases/${release.id}`", "write(() => command(['gh', 'release', 'upload'",
    "write(() => spawnCommand(['cargo', 'publish'"]) assert.ok(code.includes(fragment), fragment)
  const sidecar = fs.readFileSync('scripts/sidecar-release.cjs', 'utf8')
  assert.ok(sidecar.indexOf('await guard()') < sidecar.indexOf('const { release, receipt } = publishedRelease'))
  assert.match(sidecar, /upload: \(file\) => currentMainWrite\(guard,/)
})

function minimalFrozenFixture(t) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-frozen-source-'))
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }))
  const [S, B, F, M, T, C] = ['a', 'b', 'c', 'd', 'e', '1'].map(value => value.repeat(40))
  const repository = 'bigduu/Bamboo-agent', repo = { full_name: repository }
  const event = { inputs: { expected_source_sha: S, feature_pr: '9', accepted_ci_run: '123' } }
  const file = path.join(directory, 'event.json'); fs.writeFileSync(file, JSON.stringify(event))
  const env = { GITHUB_REPOSITORY: repository, GITHUB_EVENT_NAME: 'workflow_dispatch', GITHUB_EVENT_PATH: file,
    GITHUB_SHA: C, GITHUB_WORKFLOW_SHA: C, GITHUB_REF: 'refs/heads/dev', GITHUB_REF_PROTECTED: 'true',
    GITHUB_WORKFLOW_REF: repository + '/.github/workflows/publish-crate.yml@refs/heads/dev' }
  const routes = {
    'branches/dev': { name: 'dev', protected: true, commit: { sha: S } },
    ['git/ref/heads/release/' + S]: { ref: 'refs/heads/release/' + S, object: { type: 'commit', sha: S } },
    ['compare/' + S + '...' + S]: { status: 'identical', base_commit: { sha: S }, merge_base_commit: { sha: S } },
    ['compare/' + C + '...' + S]: { status: 'ahead', base_commit: { sha: C }, merge_base_commit: { sha: C } },
    'pulls/9': { number: 9, state: 'closed', merged: true, draft: false, merge_commit_sha: S,
      merged_at: '2026-10-28T00:02:00Z', base: { ref: 'dev', repo }, head: { ref: 'feature', sha: F, repo } },
    'actions/runs/123': { id: 123, run_attempt: 1, workflow_id: 7, check_suite_id: 8, name: 'CI',
      path: '.github/workflows/ci.yml', status: 'completed', conclusion: 'success', event: 'pull_request',
      head_sha: F, head_branch: 'feature', repository: repo, head_repository: repo,
      html_url: 'https://github.com/' + repository + '/actions/runs/123' },
    'actions/workflows/ci.yml': { id: 7 },
    'check-suites/8': { app: { id: 15368 }, head_sha: F, status: 'completed', conclusion: 'success' },
    'actions/runs/123/jobs?filter=latest&per_page=100&page=1': { total_count: 4,
      jobs: ['Validation Source', 'Test', 'E2E Tests', 'Feature Unit and E2E'].map((name, index) => ({
        id: 20 + index, name, status: 'completed', conclusion: 'success', completed_at: '2026-10-28T00:01:00Z' })) },
    ['git/commits/' + S]: { sha: S, parents: [{ sha: B }, { sha: F }], tree: { sha: T } },
    ['git/commits/' + M]: { sha: M, parents: [{ sha: B }, { sha: F }], tree: { sha: T } },
  }
  const log = () => '2026-10-28T00:00:00Z Event source: ' + M + '; full validation: false\n'
  const read = route => { assert.ok(routes[route], 'Unexpected source read: ' + route); return clone(routes[route]) }
  return { env, routes, read, log, S, M, C }
}

test('minimal frozen publisher accepts an exact feature-tested normal Dev cut and rechecks mutable refs', t => {
  const x = minimalFrozenFixture(t), source = require('./release-source.cjs')
  const accepted = source.authorizeFrozenRelease(x.env, x.read, x.log)
  assert.equal(accepted.sourceRevision, x.S); assert.equal(accepted.validatedRevision, x.M)
  assert.equal(accepted.ciRun.head_sha, x.routes['pulls/9'].head.sha)
  assert.doesNotThrow(() => source.frozenGuard(accepted, x.env, x.read))
  x.routes['git/ref/heads/release/' + x.S].object.sha = 'f'.repeat(40)
  assert.throws(() => source.frozenGuard(accepted, x.env, x.read))
})

test('a frozen publisher write waits for complete GitHub metadata after a truncated response', async t => {
  const x = minimalFrozenFixture(t), source = require('./release-source.cjs')
  const accepted = source.authorizeFrozenRelease(x.env, x.read, x.log)
  const delays = []
  let devReads = 0
  const read = route => source.githubRead(route, args => {
    assert.deepEqual(args, ['gh', 'api', '--hostname', 'github.com', '--method', 'GET',
      'repos/bigduu/Bamboo-agent/' + route])
    if (route === 'branches/dev') {
      devReads++
      if (devReads === 1) return { status: 1, stderr: 'unexpected end of JSON input\n' }
      if (devReads === 2) return { status: 0, stdout: '{"name":"dev","protected":' }
    }
    return { status: 0, stdout: JSON.stringify(x.read(route)) }
  }, delay => delays.push(delay))

  const written = await currentMainWrite(() => source.frozenGuard(accepted, x.env, read), () => {
    assert.equal(devReads, 3)
    return 'retained original'
  })
  assert.equal(written, 'retained original')
  assert.deepEqual(delays, [1000, 2000])
})

test('GitHub metadata retries are bounded and access errors fail immediately', () => {
  const { githubRead } = require('./release-source.cjs')
  const delays = []
  const responses = [
    { error: Object.assign(new Error('timed out'), { code: 'ETIMEDOUT' }) },
    { status: 1, stderr: 'Get "https://api.github.com/...": EOF\n' },
    { status: 1, stderr: 'gh: Bad Gateway (HTTP 502)\n' },
    { status: 1, stderr: 'unexpected end of JSON input\n' },
  ]
  assert.throws(() => githubRead('branches/dev', () => responses.shift(), delay => delays.push(delay)),
    /unexpected end of JSON input/)
  assert.equal(responses.length, 0)
  assert.deepEqual(delays, [1000, 2000, 4000])

  assert.throws(() => githubRead('branches/dev', () => ({ status: 1, stderr: 'gh: Forbidden (HTTP 403)' }),
    () => assert.fail('Access denial must fail immediately')), /HTTP 403/)
})

test('minimal frozen publisher rejects incomplete, foreign, late and changed feature acceptance', t => {
  const source = require('./release-source.cjs')
  for (const change of [
    x => { x.env.GITHUB_REF = 'refs/heads/main' },
    x => { x.env.GITHUB_REF = 'refs/heads/release/' + x.S },
    x => { x.env.GITHUB_REF_PROTECTED = 'false' },
    x => { x.env.GITHUB_SHA = x.S },
    x => { x.routes['compare/' + x.C + '...' + x.S].merge_base_commit.sha = x.S },
    x => { x.routes['branches/dev'].protected = false },
    x => { x.routes['pulls/9'].merged = false },
    x => { x.routes['pulls/9'].base.ref = 'main' },
    x => { x.routes['pulls/9'].head.repo.full_name = 'foreign/repository' },
    x => { x.routes['actions/runs/123'].conclusion = 'failure' },
    x => { x.routes['actions/runs/123'].workflow_id = 99 },
    x => { x.routes['check-suites/8'].app.id = 99 },
    x => { x.routes['actions/runs/123/jobs?filter=latest&per_page=100&page=1'].jobs[2].conclusion = 'skipped' },
    x => { x.routes['actions/runs/123/jobs?filter=latest&per_page=100&page=1'].jobs[1].completed_at = '2026-10-28T00:03:00Z' },
    x => { x.routes['git/commits/' + x.M].tree.sha = 'f'.repeat(40) },
    x => { x.routes['git/commits/' + x.M].parents.reverse() },
  ]) {
    const x = minimalFrozenFixture(t); change(x)
    assert.throws(() => source.authorizeFrozenRelease(x.env, x.read, x.log))
  }
})

test('minimal frozen publisher never recompiles a successful or unverifiable native original', () => {
  const { assertNoNativeRebuild } = require('./sidecar-build.cjs'), target = 'aarch64-apple-darwin'
  const identity = { version: '2026.10.28', runId: '77', runAttempt: 2, validation: { kind: 'bamboo-frozen-dev-release/v1' } }
  const prior = { total_count: 1, jobs: [{ name: 'Complete executable (' + target + ')', steps: [
    { name: 'Build and verify the standard versioned Bamboo executable', conclusion: 'success' }] }] }
  const preparation = { receipt: { publisherRunId: '77' } }
  const read = route => { assert.ok(route.startsWith('actions/runs/77/attempts/')); return prior }
  assert.throws(() => assertNoNativeRebuild(identity, target, read, preparation), /already succeeded or remains unknown/)
  prior.jobs[0].steps[0].conclusion = 'failure'
  assert.doesNotThrow(() => assertNoNativeRebuild(identity, target, read, preparation))
  prior.total_count = 0; prior.jobs = []
  assert.throws(() => assertNoNativeRebuild(identity, target, read, preparation))
  assert.throws(() => assertNoNativeRebuild({ ...identity, runAttempt: 1 }, target,
    () => { throw new Error('No metadata read for another publisher run') }, { receipt: { publisherRunId: '88' } }), /original publisher run 88/)
})

test('native retry admits a matrix that never expanded after the original preflight failed', () => {
  const { assertNoNativeRebuild } = require('./sidecar-build.cjs')
  const target = 'aarch64-apple-darwin'
  const workflowRevision = 'a'.repeat(40)
  const identity = { workflowRevision, runId: '77', runAttempt: 2, validation: { kind: 'bamboo-frozen-dev-release/v1' } }
  const preparation = { receipt: { publisherRunId: '77' } }
  const earlier = { run_id: 77, run_attempt: 1, head_sha: workflowRevision, status: 'completed' }
  const preflight = { ...earlier, name: 'automatic', conclusion: 'failure' }
  const placeholder = { ...earlier, name: 'Complete executable (${{ matrix.target }})', conclusion: 'skipped', steps: [] }
  const guard = jobs => assertNoNativeRebuild(identity, target, route => {
    assert.equal(route, 'actions/runs/77/attempts/1/jobs?per_page=100&page=1')
    return { total_count: jobs.length, jobs }
  }, preparation)

  assert.doesNotThrow(() => guard([preflight, placeholder]))
  for (const ambiguous of [
    [preflight],
    [placeholder],
    [preflight, { ...placeholder, conclusion: 'cancelled' }],
    [preflight, { ...placeholder, run_attempt: 2 }],
    [preflight, { ...placeholder, head_sha: 'b'.repeat(40) }],
    [preflight, { ...placeholder, steps: [{ name: 'Build', conclusion: 'success' }] }],
    [{ ...preflight, conclusion: 'success' }, placeholder],
    [{ ...preflight, run_id: 78 }, placeholder],
    [preflight, placeholder, placeholder],
    [preflight, placeholder, { ...placeholder, name: 'Complete executable (' + target + ')' }],
  ]) {
    assert.throws(() => guard(ambiguous), /Unknown previous native target history/)
  }
})

test('minimal frozen publisher seals the original run and requires failed-job recovery until the native checkpoint exists', async () => {
  const { context } = fixture({ publisherRunId: '77' })
  const result = await plan(context)
  const { assertFrozenPublisherRun } = require('./crate-release.cjs')
  assert.equal(result.receipt.publisherRunId, '77')
  assert.doesNotThrow(() => assertFrozenPublisherRun(result.receipt, '77', false))
  assert.throws(() => assertFrozenPublisherRun(result.receipt, '88', false), /original publisher run 77/)
  assert.doesNotThrow(() => assertFrozenPublisherRun(result.receipt, '88', true))
  assert.throws(() => assertFrozenPublisherRun({ publisherRunId: '' }, '77', true))
})

test('frozen Dev reservation renders its real feature acceptance without historical premerge fields', async t => {
  const x = minimalFrozenFixture(t)
  const validation = require('./release-source.cjs').authorizeFrozenRelease(x.env, x.read, x.log)
  assert.equal(validation.kind, 'bamboo-frozen-dev-release/v1')
  assert.equal(validation.premerge, undefined)
  const { context, bodies } = fixture({ validation, ciRun: validation.ciRun.html_url, publisherRunId: '77' })
  const result = await plan(context)
  const body = bodies[0]
  assert.ok(body.includes('Feature CI: ' + validation.ciRun.html_url))
  assert.ok(body.includes('tested snapshot ' + validation.validatedRevision))
  assert.ok(body.includes('attempt ' + validation.ciRun.run_attempt))
  assert.doesNotMatch(body, /Main publication CI:|Full pre-merge acceptance:/)
  assert.deepEqual(readBodyReceipt({ body }), result.receipt, 'Display rendering must preserve the signed receipt')
})

test('frozen source routing rejects old Dev and triggers that would restore Main or Docker builds', () => {
  const { assertFrozenSourceWorkflows } = require('./release-source.cjs')
  const files = {
    '.github/workflows/ci.yml': '# BAMBOO_FEATURE_RELEASE_ROUTE_V1\non:\n  pull_request:\n    branches: [dev, main]\n  workflow_dispatch:\npermissions:\n  contents: read\n',
    '.github/workflows/docker-publish.yml': '# BAMBOO_RELEASE_IMAGE_CONSUMER_V1\non:\n  workflow_run:\n    workflows: [Publish Crate]\n  workflow_dispatch:\njobs:\n',
    '.github/workflows/publish-crate.yml': '# BAMBOO_FROZEN_DEV_PUBLISHER_V1\non:\n  workflow_dispatch:\njobs:\n',
  }
  const check = data => assertFrozenSourceWorkflows(file => data[file])
  assert.doesNotThrow(() => check(files))
  assert.doesNotThrow(() => check(Object.fromEntries(Object.entries(files).map(([file, body]) => [file, body.replaceAll('\n', '\r\n')]))))
  const old = require('./tests/main-authority-bootstrap-fixture.cjs').acceptedDevData()
  assert.throws(() => check({ ...files, '.github/workflows/ci.yml': old.ci,
    '.github/workflows/publish-crate.yml': old.publisher }), /reviewed cutover/, 'The real earlier accepted Dev D must stay on historical recovery')
  for (const file of Object.keys(files)) {
    for (const change of [
      text => text.replace(/^#.*\n/, ''),
      text => text.replace('on:\n', 'on:\n  push:\n'),
      text => text.replace('on:\n', 'on:\n  "push":\n'),
      text => text.replace('on:\n', 'on: [push]\n'),
      text => text + '\n"on": [push]\n',
    ]) assert.throws(() => check({ ...files, [file]: change(files[file]) }))
  }
  assert.throws(() => check({ ...files, '.github/workflows/docker-publish.yml': files['.github/workflows/docker-publish.yml'].replace('  workflow_run:\n', '') }))
  assert.throws(() => check({ ...files, '.github/workflows/publish-crate.yml': files['.github/workflows/publish-crate.yml'].replace('workflow_dispatch', 'workflow_run') }))
})

test('publisher checks the committed S cutover after source checkout and before any reservation', () => {
  const workflow = fs.readFileSync('.github/workflows/publish-crate.yml', 'utf8').split('  automatic:\n')[1].split('  publish-crates:\n')[0]
  const check = workflow.indexOf('release-source.cjs" source-contract')
  assert.ok(workflow.indexOf('ref: ${{ steps.source.outputs.revision }}') < check)
  assert.ok(check < workflow.indexOf('crate-release.cjs" plan'))
  const source = fs.readFileSync('scripts/release-source.cjs', 'utf8')
  assert.ok(source.includes("command(['git', 'rev-parse', 'HEAD']).trim(), source"))
})

function crateRetryFixture(t) {
  const source = minimalFrozenFixture(t)
  const validation = require('./release-source.cjs').authorizeFrozenRelease(source.env, source.read, source.log)
  const receipt = makeReceipt({ validation, publisherRunId: '77', ciRun: validation.ciRun.html_url })
  const env = { GITHUB_RUN_ID: '77', GITHUB_RUN_ATTEMPT: '1', GITHUB_SHA: source.C, GITHUB_WORKFLOW_SHA: source.C }
  const history = { total_count: 1, jobs: [{ name: 'Publish and verify the crate closure', run_id: 77,
    run_attempt: 1, head_sha: source.C, status: 'completed', conclusion: 'failure', steps: [
      { name: 'Publish verified crates and complete the GitHub Release', status: 'completed', conclusion: 'skipped' }] }] }
  const read = route => { assert.equal(route, 'actions/runs/77/attempts/1/jobs?per_page=100'); return clone(history) }
  return { receipt, env, history, read }
}

function interruptedPublisher(t) {
  const { prepareFrozenCrateOriginal } = require('./crate-release.cjs')
  const { uploadArchive } = require('./release-cargo-upload.cjs')
  const { receipt, env, history } = crateRetryFixture(t)
  const { context, published, bodies, completions } = fixture()
  const assets = new Map(), compiled = [], uploads = [], verified = []
  const entry = release(receipt)
  const skipped = new Set()
  const read = route => {
    if (route === 'releases/' + entry.id) return { ...entry, body: bodies.at(-1) }
    const [, attempt] = /^actions\/runs\/77\/attempts\/(\d+)\/jobs\?per_page=100$/.exec(route)
    const data = clone(history)
    data.jobs[0].run_attempt = Number(attempt)
    if (skipped.has(Number(attempt))) data.jobs[0].steps[0].conclusion = 'skipped'
    return data
  }
  history.jobs[0].steps[0].conclusion = 'failure'
  context.cratePublisher = { env, read }
  let original
  context.package = async (name, version, expected) => {
    original = await prepareFrozenCrateOriginal(expected, assets.get(name) || [], {
      compile: () => { compiled.push(name); return { bytes: Buffer.from(name + '-' + version) } },
      persist: ({ bytes }) => { assets.set(name, [bytes]); return bytes },
      load: bytes => ({ bytes }),
    })
    return sha256(original.bytes)
  }
  context.verifyArchive = async (name, receipt, digest) => {
    assert.equal(sha256(published.get(name).bytes), digest)
    verified.push(name)
  }
  const remote = () => readAuthenticatedReceipt({ body: bodies.at(-1) || entry.body }, signingKey, { required: true })
  async function run(attempt, interrupt, accepted = false) {
    env.GITHUB_RUN_ATTEMPT = String(attempt)
    context.cargoPublish = name => uploadArchive(original.bytes, { name, vers: receipt.version }, 'fixture', {
      fetchImpl: async (_url, { body }) => {
        const bytes = body.subarray(8 + body.readUInt32LE(0))
        const checksum = sha256(bytes)
        assert.equal(remote().packageChecksums[name], checksum)
        uploads.push(name)
        if (name !== interrupt || accepted) published.set(name, { checksum, bytes })
        if (name === interrupt) throw new Error('Connection reset')
        return new Response('{}')
      },
    })
    entry.body = bodies.at(-1) || entry.body
    return publish(context, entry, readBodyReceipt(entry))
  }
  return { run, entry, remote, bodies, history, skipped, assets, compiled, uploads, published, verified, completions, context }
}

test('interrupted frozen upload resumes the unstarted tail with or without a committed PUT', async t => {
  const [first, pending, last] = crates
  for (const accepted of [false, true]) {
    const x = interruptedPublisher(t)
    await assert.rejects(x.run(1, pending, accepted), /upload transport/)
    assert.deepEqual(x.compiled, [first, pending])
    assert.deepEqual(x.uploads, [first, pending])
    assert.equal(x.remote().uploadInterruption?.runAttempt, 1)
    assert.equal(x.completions.length, 0)
    await x.run(2)
    assert.deepEqual(x.compiled, crates)
    assert.deepEqual(x.uploads, accepted ? crates : [first, pending, pending, last])
    assert.deepEqual(x.verified, [first, ...crates])
    assert.equal(x.remote().completed, true)
    assert.equal(x.remote().uploadInterruption, undefined)
    assert.equal(x.completions.length, 1)
  }
})

test('each interrupted PUT seals only its own attempt, including a retained retry', async t => {
  const x = interruptedPublisher(t)
  const [first, second] = crates
  await assert.rejects(x.run(1, first), /upload transport/)
  await assert.rejects(x.run(2, first), /upload transport/)
  assert.equal(x.remote().uploadInterruption.runAttempt, 2)
  x.skipped.add(3)
  await assert.rejects(x.run(4, second, true), /upload transport/)
  assert.equal(x.remote().uploadInterruption.runAttempt, 4)
  assert.equal(x.remote().uploadInterruption.crate, second)
  await x.run(5)
  assert.deepEqual(x.compiled, crates)
  assert.deepEqual(x.uploads, [first, first, ...crates])
  assert.equal(x.remote().completed, true)
})

test('interrupted upload rejects stale or invalid evidence before another PUT or compile', async t => {
  const [first, pending, tail] = crates
  const x = interruptedPublisher(t)
  await assert.rejects(x.run(1, pending), /upload transport/)
  const saved = x.bodies.at(-1)
  const publisher = x.context.cratePublisher
  delete x.context.cratePublisher
  await assert.rejects(x.run(2), /original frozen publisher/)
  x.context.cratePublisher = publisher
  x.entry.id++
  await assert.rejects(x.run(2), /Wrong interrupted publisher/)
  x.entry.id--
  x.history.jobs[0].conclusion = 'cancelled'
  await assert.rejects(x.run(2))
  x.history.jobs[0].conclusion = 'failure'
  const forged = x.remote()
  forged.uploadInterruption.runAttempt = 2
  x.bodies.push(receiptBody(forged))
  await assert.rejects(x.run(3), /authentication failed/)
  for (const mutate of [
    r => { r.uploadInterruption.workflowRevision = '0'.repeat(40) },
    r => { r.uploadInterruption.runId = '88' },
    r => { r.uploadInterruption.crate = first },
    r => { delete r.packageChecksums[first]; r.packageChecksums[tail] = checksum },
  ]) {
    const changed = readBodyReceipt({ body: saved })
    mutate(changed)
    x.bodies.push(receiptBody(signReceipt(changed, signingKey)))
    await assert.rejects(x.run(2), /Wrong interrupted publisher|exact reserved prefix/)
  }
  x.bodies.push(saved)
  const prefix = x.published.get(first)
  x.published.delete(first)
  await assert.rejects(x.run(2), /prefix disappeared/)
  x.published.set(first, { ...prefix, checksum })
  await assert.rejects(x.run(2), /checksum mismatch/)
  x.published.set(first, { ...prefix, bytes: Buffer.from('different download') })
  await assert.rejects(x.run(2))
  x.published.set(first, prefix)
  x.assets.delete(pending)
  await assert.rejects(x.run(2), /original is missing/)
  x.assets.set(pending, [Buffer.from('different original')])
  await assert.rejects(x.run(2), /archive changed/)
  assert.deepEqual(x.compiled, [first, pending])
  assert.deepEqual(x.uploads, [first, pending])
  assert.equal(x.completions.length, 0)
})

test('a later failed readback makes an earlier upload checkpoint stale', async t => {
  const x = interruptedPublisher(t)
  const [first, pending, tail] = crates
  await assert.rejects(x.run(1, pending, true), /upload transport/)
  const prepare = x.context.package
  x.context.package = async (...args) => {
    await prepare(...args)
    throw new Error('Retained readback failed')
  }
  await assert.rejects(x.run(2), /Retained readback failed/)
  x.assets.delete(tail)
  x.context.package = prepare
  await assert.rejects(x.run(3), /Wrong interrupted publisher/)
  assert.deepEqual(x.compiled, crates)
  assert.deepEqual(x.uploads, [first, pending])
})

test('an interrupted PUT cannot seal a changed draft or a stale reservation', async t => {
  for (const change of [
    draft => { draft.target_commitish = '0'.repeat(40) },
    draft => { draft.body = receiptBody(makeReceipt()) },
  ]) {
    const x = interruptedPublisher(t)
    const { read } = x.context.cratePublisher
    x.context.cratePublisher.read = route => {
      const draft = read(route)
      change(draft)
      return draft
    }
    await assert.rejects(x.run(1, crates[0]), assert.AssertionError)
    assert.equal(x.bodies.length, 1)
    assert.equal(x.remote().uploadInterruption, undefined)
    assert.deepEqual(x.uploads, [crates[0]])
  }
})

test('a legacy reservation cannot gain tail authority by interrupting a retained retry', async t => {
  const x = interruptedPublisher(t)
  const [first] = crates
  await assert.rejects(x.run(1, first), /upload transport/)
  x.bodies.pop()
  assert.equal(x.remote().uploadInterruption, undefined)
  assert.deepEqual(x.remote().packageChecksums, { [first]: sha256(x.assets.get(first)[0]) })
  await assert.rejects(x.run(2, first, true), /upload transport/)
  assert.equal(x.remote().uploadInterruption, undefined)
  await assert.rejects(x.run(3), /Prior crate compilation started/)
  assert.deepEqual(x.compiled, [first])
  assert.deepEqual(x.uploads, [first, first])
  assert.equal(x.completions.length, 0)
})

test('frozen crate compilation permits only the original run and confirmed unstarted earlier publishers', t => {
  const { assertCrateCompilationAllowed } = require('./crate-release.cjs'), x = crateRetryFixture(t)
  assert.doesNotThrow(() => assertCrateCompilationAllowed(x.receipt, x.env, () => { throw new Error('No earlier attempt') }))
  x.env.GITHUB_RUN_ATTEMPT = '2'
  assert.doesNotThrow(() => assertCrateCompilationAllowed(x.receipt, x.env, x.read))
  const skipped = clone(x.history); skipped.jobs[0].conclusion = 'skipped'; skipped.jobs[0].steps = []
  assert.doesNotThrow(() => assertCrateCompilationAllowed(x.receipt, x.env, () => skipped))
  for (const change of [
    h => { h.jobs[0].steps[0].conclusion = 'success' },
    h => { h.jobs[0].steps[0].conclusion = 'failure' },
    h => { h.jobs[0].steps[0].conclusion = 'cancelled' },
    h => { h.jobs[0].steps[0].status = 'in_progress' },
    h => { delete h.jobs[0].steps }, h => { h.jobs[0].steps = [] },
    h => { h.jobs = []; h.total_count = 0 }, h => { h.total_count = 2 },
    h => { h.jobs[0].head_sha = 'f'.repeat(40) }, h => { h.jobs[0].run_id = 78 },
    h => { h.jobs[0].run_attempt = 2 }, h => { h.jobs[0].status = 'in_progress' },
    h => { h.jobs[0].conclusion = 'skipped' },
  ]) {
    const history = clone(x.history); change(history)
    assert.throws(() => assertCrateCompilationAllowed(x.receipt, x.env, () => history))
  }
  assert.throws(() => assertCrateCompilationAllowed(x.receipt, { ...x.env, GITHUB_RUN_ID: '88' }, x.read), /original publisher run 77/)
})

test('frozen crate originals persist before signed progress and a failed save cannot cause another compilation', async t => {
  const { prepareFrozenCrateOriginal, assertCrateCompilationAllowed } = require('./crate-release.cjs')
  const x = crateRetryFixture(t), originalBytes = Buffer.from('verified original crate bytes'), digest = sha256(originalBytes)
  const remoteReceipt = clone(x.receipt), assets = [], calls = []
  const operations = {
    compile: () => {
      assertCrateCompilationAllowed(remoteReceipt, x.env, x.read)
      calls.push('compile'); return { bytes: Buffer.from(originalBytes) }
    },
    persist: original => { calls.push('retain'); assets.push({ bytes: Buffer.from(original.bytes) }); return Buffer.from(original.bytes) },
    load: asset => { calls.push('load'); return { bytes: Buffer.from(asset.bytes) } },
  }
  const { context } = fixture({ validation: x.receipt.validation, ciRun: x.receipt.ciRun,
    package: async (_name, _version, expected) => sha256((await prepareFrozenCrateOriginal(expected, assets, operations)).bytes),
    saveReceipt: async (_release, receipt) => { calls.push('save'); signReceipt(receipt, signingKey); throw new Error('signed progress write failed') },
    cargoPublish: async () => { throw new Error('Registry upload must wait for signed progress') },
  })
  await assert.rejects(() => publish(context, release(x.receipt), x.receipt), /signed progress write failed/)
  assert.deepEqual(calls, ['compile', 'retain', 'save'])
  assert.equal(remoteReceipt.packageChecksums[crates[0]], undefined, 'The remote signed save did not happen')
  assert.deepEqual(assets[0].bytes, originalBytes, 'Original bytes survive before the failed signed save')
  x.env.GITHUB_RUN_ATTEMPT = '2'
  await assert.rejects(() => prepareFrozenCrateOriginal(undefined, assets, operations), /Unrecorded crate original/)
  assert.equal(calls.filter(call => call === 'compile').length, 1)
  // An uncertain save that really committed can use its authenticated checksum.
  const committed = authenticateReceipt(clone(x.receipt), signingKey)
  assert.equal(committed.packageChecksums[crates[0]], digest)
  const recovered = await prepareFrozenCrateOriginal(committed.packageChecksums[crates[0]], assets, operations)
  assert.deepEqual(recovered.bytes, originalBytes); assert.equal(recovered.retained, true)
  assert.equal(calls.filter(call => call === 'compile').length, 1)
})

test('frozen crate failed retention and lost signed originals fail closed instead of recompiling', async t => {
  const { prepareFrozenCrateOriginal, assertCrateCompilationAllowed } = require('./crate-release.cjs')
  const x = crateRetryFixture(t), bytes = Buffer.from('verified original crate bytes'); let compilations = 0
  const operations = {
    compile: () => { assertCrateCompilationAllowed(x.receipt, x.env, x.read); compilations++; return { bytes } },
    persist: () => { throw new Error('original upload failed') },
    load: asset => ({ bytes: asset.bytes }),
  }
  await assert.rejects(() => prepareFrozenCrateOriginal(undefined, [], operations), /original upload failed/)
  x.env.GITHUB_RUN_ATTEMPT = '2'; x.history.jobs[0].steps[0].conclusion = 'failure'
  await assert.rejects(() => prepareFrozenCrateOriginal(undefined, [], operations), /Prior crate compilation started/)
  assert.equal(compilations, 1)
  await assert.rejects(() => prepareFrozenCrateOriginal(sha256(bytes), [], operations), /original is missing/)
  await assert.rejects(() => prepareFrozenCrateOriginal(sha256(bytes), [{ bytes: Buffer.from('changed') }], operations), /archive changed/)
  const readback = crateRetryFixture(t); let readbackCompilations = 0
  await assert.rejects(() => prepareFrozenCrateOriginal(undefined, [], { ...operations,
    compile: () => { assertCrateCompilationAllowed(readback.receipt, readback.env, readback.read); readbackCompilations++; return { bytes } },
    persist: () => Buffer.from('changed readback') }), /readback changed/)
  assert.equal(readbackCompilations, 1); assert.equal(compilations, 1)
})

const recovery2371 = require('./crate-release-frozen-recovery.cjs')
const producer2371 = { runId: '50000000001', runAttempt: 1, controllerRevision: '1'.repeat(40) }
function reservation2371(receipt) {
  return { id: recovery2371.TARGET.releaseId, tag_name: 'v2026.10.19', target_commitish: original2371.identity.sourceRevision,
    draft: true, prerelease: false, body: receiptBody(receipt), assets: [
      ...Object.entries(receipt.packageChecksums).map(([name, checksum], index) => ({ id: 100 + index,
        name: name + '-2026.10.19.crate', state: 'uploaded', size: 1, digest: 'sha256:' + checksum })),
      ...[['frontend-manifest.json', receipt.frontendBytes.manifestSha256], ['lotus-frontend.zip', receipt.frontendBytes.archiveSha256]]
        .map(([name, checksum], index) => ({ id: 200 + index, name, state: 'uploaded', size: 1, digest: 'sha256:' + checksum })),
    ] }
}
function frozenRecoveryEvidence(target, attempts, originalArtifacts, expiresAt) {
  const routes = {
    ['actions/runs/' + target.runId]: { id: target.runId, run_attempt: attempts.length, workflow_id: target.workflowId,
      check_suite_id: target.suiteId, name: 'Publish Crate', path: '.github/workflows/publish-crate.yml',
      event: 'workflow_dispatch', head_branch: 'dev', head_sha: target.publisherController ?? target.source, status: 'completed', conclusion: 'failure',
      html_url: 'https://github.com/' + target.repository + '/actions/runs/' + target.runId,
      repository: { full_name: target.repository }, head_repository: { full_name: target.repository } },
    ['check-suites/' + target.suiteId]: { app: { id: 15368 }, head_sha: target.publisherController ?? target.source, status: 'completed', conclusion: 'failure' },
    'actions/workflows/publish-crate.yml': { id: target.workflowId },
    ['actions/runs/' + target.runId + '/artifacts?per_page=100']: { total_count: originalArtifacts.length,
      artifacts: originalArtifacts.map(([artifactId, name, size, checksum]) => ({ id: artifactId, name, size_in_bytes: size,
        digest: 'sha256:' + checksum, expired: false, expires_at: expiresAt,
        workflow_run: { id: target.runId, repository_id: 1164779771, head_repository_id: 1164779771,
          head_branch: 'dev', head_sha: target.publisherController ?? target.source } })) },
  }
  for (const [index, {jobs, log}] of attempts.entries()) {
    const attempt = index + 1
    routes['actions/runs/' + target.runId + '/attempts/' + attempt + '/jobs?per_page=100'] = {
      total_count: jobs.length,
      jobs: jobs.map(([jobId, name, conclusion]) => ({ id: jobId, name, conclusion, status: 'completed',
        run_id: target.runId, run_attempt: attempt, head_sha: target.publisherController ?? target.source, steps: jobId === log.jobId
          ? Array.from({ length: 11 }, (_, mockStep) => ({ number: mockStep + 1, status: 'completed',
            name: mockStep === 10 ? 'Publish verified crates and complete the GitHub Release' : 'Original step ' + mockStep,
            conclusion: mockStep === 10 ? 'failure' : 'success' })) : [] })),
    }
  }
  return { routes, read: route => { assert.ok(routes[route], route); return clone(routes[route]) } }
}

function evidence2371() {
  const { TARGET, JOBS, ARTIFACTS } = recovery2371
  return frozenRecoveryEvidence(TARGET, [{ jobs: JOBS, log: { jobId: TARGET.jobId } }], ARTIFACTS,
    '2026-10-31T01:00:00Z')
}

test('frozen recovery retries transient registry GET responses with a bounded delay', async () => {
  const { retryRegistryRead } = require('./frozen-crate-recovery-controller.cjs')
  for (const [statuses, expectedStatus, expectedWaits] of [
    [[503, 502, 504, 200], 200, [2000, 4000, 8000]],
    [[429, 200], 200, [30000]],
    [[429, 429, 429, 429, 429], 429, [30000, 30000, 30000, 30000]],
    [[404], 404, []],
    [[403], 403, []],
    [[503, 503, 503, 503, 503], 503, [2000, 4000, 8000, 16000]],
  ]) {
    let requests = 0, closed = 0
    const waits = []
    const observed = await retryRegistryRead(async () => {
      assert.ok(requests < statuses.length)
      return {status: statuses[requests++], body: { cancel: async () => { closed++ } }}
    }, async delay => { waits.push(delay) })
    assert.equal(observed.status, expectedStatus)
    assert.equal(requests, statuses.length)
    assert.equal(closed, expectedWaits.length)
    assert.deepEqual(waits, expectedWaits)
  }
})

test('2840 retries a truncated registry body and returns the complete verified download', async () => {
  const { retryRegistryRead } = require('./frozen-crate-recovery-controller.cjs')
  const incomplete = new TypeError('terminated', { cause: { code: 'UND_ERR_RES_CONTENT_LENGTH_MISMATCH' } })
  const truncated = { ok: true, status: 200, body: {}, arrayBuffer: async () => { throw incomplete } }
  const calls = []
  let reads = 0
  const result = await retryRegistryRead(async () => {
    reads++
    return reads === 1 ? truncated : new Response('complete archive')
  }, async delay => { calls.push(delay) }, true)
  assert.equal(await result.text(), 'complete archive')
  assert.equal(reads, 2)
  assert.deepEqual(calls, [2000])

  reads = 0
  calls.length = 0
  await assert.rejects(retryRegistryRead(async () => {
    reads++
    return truncated
  }, async delay => { calls.push(delay) }, true), error => error === incomplete)
  assert.equal(reads, 5)
  assert.deepEqual(calls, [2000, 4000, 8000, 16000])
})

test('2840 binds the failed execution, exact unstarted tail and retained native transports', () => {
  const recovery = require('./crate-release-2026-11-31-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS } = recovery
  const now = Date.parse('2026-11-19T03:00:00Z')
  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-11-22T02:00:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, 44437436231)
  assert.deepEqual(TAIL, ['bamboo-server', 'bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  assert.equal(ARTIFACTS.filter(([, name]) => name.startsWith('bamboo-executable-')).length, 5)
  const receipt = { crates: [...Array.from({ length: 25 }, (_, index) => 'retained-' + index), 'bamboo-sdk', ...TAIL] }
  assert.throws(() => recovery.verifyRegistryMetadata(receipt, 'bamboo-sdk', TARGET.version, null), /published prefix disappeared/)
  assert.equal(recovery.verifyRegistryMetadata(receipt, 'bamboo-server', TARGET.version, null), null)
  const artifact = routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts.at(-1)
  const expected = artifact.digest
  artifact.digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now), { code: 'ERR_ASSERTION', actual: artifact.digest, expected })
})

test('3053 binds the original publisher, six unstarted crates and five native transports', () => {
  const recovery = require('./crate-release-2026-11-43-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS } = recovery
  const expires = '2026-11-27T18:06:59Z'
  const now = Date.parse('2026-11-24T19:00:00Z')
  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, expires)
  assert.equal(recovery.originalEvidence(read, now).id, 45451853467)
  assert.deepEqual(TAIL, [
    'bamboo-server-tools', 'bamboo-sdk', 'bamboo-server', 'bamboo-client-core', 'bamboo-tui', 'bamboo-agent',
  ])
  assert.equal(ARTIFACTS.filter(([, name]) => name.startsWith('bamboo-executable-')).length, 5)
  const artifacts = routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts
  artifacts[1].digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now), { code: 'ERR_ASSERTION' })
})

test('3053 requires its published prefix and permits a retry only from the retained upload', () => {
  const { TARGET, TAIL, verifyRegistryMetadata } = require('./crate-release-2026-11-43-recovery.cjs')
  const prefix = [...Array.from({ length: 23 }, (_, index) => 'published-' + index), 'bamboo-notification']
  const checksum = 'a'.repeat(64)
  const receipt = { crates: [...prefix, 'bamboo-projects', ...TAIL], packageChecksums: { 'bamboo-projects': checksum } }
  assert.throws(() => verifyRegistryMetadata(receipt, 'bamboo-notification', TARGET.version, null), /published prefix disappeared/)
  assert.equal(verifyRegistryMetadata(receipt, 'bamboo-projects', TARGET.version, null), null)
  const uploaded = { yanked: false, checksum }
  assert.equal(verifyRegistryMetadata(receipt, 'bamboo-projects', TARGET.version, uploaded), uploaded)
  assert.throws(() => verifyRegistryMetadata(receipt, 'bamboo-projects', TARGET.version, {
    ...uploaded, checksum: 'b'.repeat(64),
  }), /Registry checksum changed/)
  assert.throws(() => verifyRegistryMetadata(receipt, TAIL[0], TARGET.version, uploaded), /no reserved package checksum/)
})

test('3078 binds the original failure and all five successful native transports', () => {
  const recovery = require('./crate-release-2026-11-47-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS } = recovery
  const now = Date.parse('2026-11-25T13:00:00Z')
  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-11-28T12:04:41Z')
  assert.equal(recovery.originalEvidence(read, now).id, 45610087197)
  assert.deepEqual(TAIL, ['bamboo-server', 'bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  assert.equal(ARTIFACTS.filter(([, name]) => name.startsWith('bamboo-executable-')).length, 5)
  routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts.at(-1).expired = true
  assert.throws(() => recovery.originalEvidence(read, now), { code: 'ERR_ASSERTION' })
})

test('3078 reconciles the retained SDK and requires the original published prefix', () => {
  const { TARGET, TAIL, verifyRegistryMetadata } = require('./crate-release-2026-11-47-recovery.cjs')
  const checksum = 'a'.repeat(64)
  const prefix = [...Array.from({ length: 25 }, (_, index) => 'published-' + index), 'bamboo-server-tools']
  const receipt = { crates: [...prefix, 'bamboo-sdk', ...TAIL], packageChecksums: { 'bamboo-sdk': checksum } }
  assert.throws(() => verifyRegistryMetadata(receipt, 'bamboo-server-tools', TARGET.version, null), /published prefix disappeared/)
  assert.equal(verifyRegistryMetadata(receipt, 'bamboo-sdk', TARGET.version, null), null)
  const uploaded = { yanked: false, checksum }
  assert.equal(verifyRegistryMetadata(receipt, 'bamboo-sdk', TARGET.version, uploaded), uploaded)
  assert.throws(() => verifyRegistryMetadata(receipt, 'bamboo-sdk', TARGET.version, {
    ...uploaded, checksum: 'b'.repeat(64),
  }), /Registry checksum changed/)
  assert.throws(() => verifyRegistryMetadata(receipt, TAIL[0], TARGET.version, uploaded), /no reserved package checksum/)
})

test('3115 binds the original config failure and five retained native transports', () => {
  const recovery = require('./crate-release-2026-11-48-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS } = recovery
  const now = Date.parse('2026-11-26T00:40:00Z')
  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-11-29T00:40:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, 45729058776)
  assert.equal(TAIL.length, 25)
  assert.equal(new Set(TAIL).size, TAIL.length)
  assert.equal(TAIL[0], 'bamboo-compression')
  assert.equal(TAIL.at(-1), 'bamboo-agent')
  assert.ok(!TAIL.includes('bamboo-config'))
  assert.equal(ARTIFACTS.filter(([, name]) => name.startsWith('bamboo-executable-')).length, 5)
  const artifacts = routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts
  artifacts[1].digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now), { code: 'ERR_ASSERTION' })
})

test('3115 requires the published prefix and reconciles only the retained config archive', () => {
  const { TARGET, TAIL, verifyRegistryMetadata } = require('./crate-release-2026-11-48-recovery.cjs')
  const prefix = ['bamboo-a2a', 'bamboo-domain', 'bamboo-agent-core', 'bamboo-subagent', 'bamboo-broker']
  const checksum = 'a'.repeat(64)
  const receipt = { crates: [...prefix, 'bamboo-config', ...TAIL], packageChecksums: { 'bamboo-config': checksum } }
  for (const name of prefix) {
    assert.throws(() => verifyRegistryMetadata(receipt, name, TARGET.version, null), /published prefix disappeared/)
  }
  assert.equal(verifyRegistryMetadata(receipt, 'bamboo-config', TARGET.version, null), null)
  const uploaded = { yanked: false, checksum }
  assert.equal(verifyRegistryMetadata(receipt, 'bamboo-config', TARGET.version, uploaded), uploaded)
  assert.throws(() => verifyRegistryMetadata(receipt, 'bamboo-config', TARGET.version, {
    ...uploaded, checksum: 'b'.repeat(64),
  }), /Registry checksum changed/)
  assert.throws(() => verifyRegistryMetadata(receipt, TAIL[0], TARGET.version, uploaded), /no reserved package checksum/)
})

test('3362 binds the v2026.11.58 upload failure, eight-crate prefix and five native originals', () => {
  const recovery = require('./crate-release-2026-11-58-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS } = recovery
  const now = Date.parse('2026-11-30T06:40:00Z')
  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-03T06:40:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, 46366205752)
  assert.equal(ARTIFACTS.filter(([, name]) => name.startsWith('bamboo-executable-')).length, 5)
  assert.equal(TAIL.length, 22)
  assert.equal(new Set(TAIL).size, 22)
  assert.equal(TAIL[0], 'bamboo-llm')
  assert.equal(TAIL.at(-1), 'bamboo-agent')
  const artifacts = routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts
  artifacts[1].digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now), { code: 'ERR_ASSERTION' })

  const prefix = ['bamboo-a2a', 'bamboo-domain', 'bamboo-agent-core', 'bamboo-subagent',
    'bamboo-broker', 'bamboo-config', 'bamboo-compression', 'bamboo-infrastructure']
  const interrupted = 'bamboo-litellm-llms-types'
  const checksum = 'a'.repeat(64)
  const receipt = { crates: [...prefix, interrupted, ...TAIL], packageChecksums: { [interrupted]: checksum } }
  for (const name of prefix) {
    assert.throws(() => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, null), /published prefix disappeared/)
  }
  assert.equal(recovery.verifyRegistryMetadata(receipt, interrupted, TARGET.version, null), null)
  const uploaded = { yanked: false, checksum }
  assert.equal(recovery.verifyRegistryMetadata(receipt, interrupted, TARGET.version, uploaded), uploaded)
  assert.throws(() => recovery.verifyRegistryMetadata(receipt, TAIL[0], TARGET.version, uploaded), /no reserved package checksum/)
})

const recovery2762 = require('./crate-release-2026-11-22-recovery.cjs')
test('2762 binds the failed attempt and all five original native transports', () => {
  const { TARGET, ATTEMPTS, ARTIFACTS } = recovery2762
  const now = Date.parse('2026-11-15T12:00:00Z')
  const originalRun = 'actions/runs/' + TARGET.runId
  const latestJobs = originalRun + '/attempts/1/jobs?per_page=100'
  const makeEvidence = () => frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-11-18T11:00:00Z')
  assert.equal(recovery2762.originalEvidence(makeEvidence().read, now).run_attempt, 1)
  for (const alter of [
    routes => { routes[originalRun].run_attempt = 2 },
    routes => { delete routes[latestJobs] },
    routes => { routes[latestJobs].jobs[1].id++ },
    routes => { routes[latestJobs].jobs[1].steps[10].conclusion = 'success' },
    routes => { routes[originalRun + '/artifacts?per_page=100'].artifacts.pop() },
  ]) {
    const evidence = makeEvidence()
    alter(evidence.routes)
    assert.throws(() => recovery2762.originalEvidence(evidence.read, now))
  }
})

test('2762 separates the recovery controller from the historical workflow and original publisher', () => {
  const { TARGET, WORKFLOW, TAIL } = recovery2762
  const sha = 'a'.repeat(40)
  const env = { GITHUB_REPOSITORY: TARGET.repository, GITHUB_EVENT_NAME: 'workflow_dispatch', GITHUB_REF: 'refs/heads/dev',
    GITHUB_REF_TYPE: 'branch', GITHUB_REF_PROTECTED: 'true', EXPECTED_CONTROLLER_SHA: sha, GITHUB_SHA: sha,
    GITHUB_WORKFLOW_SHA: sha, GITHUB_WORKFLOW_REF: TARGET.repository + '/.github/workflows/' + WORKFLOW + '@refs/heads/dev',
    GITHUB_RUN_ID: '79999999999', GITHUB_RUN_ATTEMPT: '1' }
  assert.equal(recovery2762.request(env).controllerRevision, sha)
  assert.throws(() => recovery2371.request(env))
  assert.throws(() => recovery2762.request({ ...env, GITHUB_RUN_ID: String(TARGET.runId) }))
  assert.throws(() => recovery2762.request({ ...env, GITHUB_REF_PROTECTED: 'false' }))
  assert.equal(TAIL.length, 22)
  assert.equal(TAIL[0], 'bamboo-llm')
  const prefix = { crates: ['bamboo-a2a', 'bamboo-domain', 'bamboo-agent-core', 'bamboo-subagent', 'bamboo-broker',
    'bamboo-config', 'bamboo-compression', 'bamboo-infrastructure', ...TAIL], packageChecksums: {} }
  assert.throws(() => recovery2762.verifyRegistryMetadata(prefix, 'bamboo-infrastructure', TARGET.version, null), /prefix disappeared/)
  assert.equal(recovery2762.verifyRegistryMetadata(prefix, TAIL[0], TARGET.version, null), null)
  assert.throws(() => recovery2762.verifyRegistryMetadata(prefix, TAIL[0], TARGET.version, { yanked: false }), /no reserved package checksum/)
})

test('2371 binds final official original attempt, jobs and retained native artifacts', () => {
  const now = Date.parse('2026-10-28T03:00:00Z')
  assert.equal(recovery2371.originalEvidence(evidence2371().read, now).id, 40613036533)
  for (const change of [
    x => { x.routes['actions/runs/40613036533'].run_attempt = 2 },
    x => { x.routes['actions/runs/40613036533'].head_sha = 'e'.repeat(40) },
    x => { x.routes['actions/runs/40613036533'].status = 'in_progress' },
    x => { x.routes['check-suites/110081656847'].app.id = 9 },
    x => { x.routes['actions/runs/40613036533/attempts/1/jobs?per_page=100'].total_count++ },
    x => { x.routes['actions/runs/40613036533/attempts/1/jobs?per_page=100'].jobs[3].steps[10].conclusion = 'success' },
    x => { x.routes['actions/runs/40613036533/attempts/1/jobs?per_page=100'].jobs[5].conclusion = 'success' },
    x => { x.routes['actions/runs/40613036533/artifacts?per_page=100'].artifacts.pop() },
    x => { x.routes['actions/runs/40613036533/artifacts?per_page=100'].artifacts[1].expired = true },
    x => { x.routes['actions/runs/40613036533/artifacts?per_page=100'].artifacts[0].digest = 'sha256:' + 'f'.repeat(64) },
    x => { x.routes['actions/runs/40613036533/artifacts?per_page=100'].artifacts[2].workflow_run.head_sha = 'd'.repeat(40) },
  ]) { const x = evidence2371(); change(x); assert.throws(() => recovery2371.originalEvidence(x.read, now)) }
  assert.throws(() => recovery2371.originalEvidence(evidence2371().read, Date.parse('2026-11-01T00:00:00Z')), /expired/)
})

test('2371 authenticates the original 27 checksums and rejects drift or unrecorded originals', () => {
  const receipt = signReceipt(clone(original2371), signingKey), entry = reservation2371(receipt)
  authenticateReceipt(receipt, signingKey)
  assert.equal(recovery2371.validateReservation(entry, receipt), receipt)
  for (const change of [
    r => { delete r.packageChecksums['bamboo-domain'] },
    r => { r.packageChecksums['bamboo-server'] = 'a'.repeat(64) },
    r => { r.publisherRunId = producer2371.runId },
    r => { r.identity.sourceRevision = 'a'.repeat(40) },
    r => { r.validation.validatedRevision = 'e'.repeat(40) },
    r => { r.frontendBytes.archiveSha256 = 'a'.repeat(64) },
    r => { r.packageChecksums['bamboo-tui'] = 'b'.repeat(64) },
  ]) { const changed = clone(receipt); change(changed); signReceipt(changed, signingKey); assert.throws(() => recovery2371.validateReservation(reservation2371(changed), changed)) }
  for (const change of [
    e => { e.assets.pop() }, e => { e.assets[0].digest = 'sha256:' + 'a'.repeat(64) },
    e => { e.assets.push({ name: 'bamboo-client-core-2026.10.19.crate', digest: 'sha256:' + 'a'.repeat(64) }) },
    e => { e.draft = false }, e => { e.target_commitish = producer2371.controllerRevision },
  ]) { const changed = clone(entry); change(changed); assert.throws(() => recovery2371.validateReservation(changed, receipt)) }
  receipt.recovery2371 = recovery2371.newState(producer2371)
  assert.throws(() => authenticateReceipt(receipt, signingKey), /authentication failed/)
  signReceipt(receipt, signingKey); authenticateReceipt(receipt, signingKey)
  assert.doesNotThrow(() => recovery2371.validateReservation(reservation2371(receipt), receipt))
})

function admission2371(t) {
  const x = minimalFrozenFixture(t), v = original2371.validation, repo = { full_name: identity.repository }
  const env = { ...x.env, EXPECTED_CONTROLLER_SHA: x.C, GITHUB_REF_TYPE: 'branch', GITHUB_RUN_ID: producer2371.runId,
    GITHUB_RUN_ATTEMPT: '1', GITHUB_WORKFLOW_REF: identity.repository + '/.github/workflows/recover-frozen-crate-release.yml@refs/heads/dev' }
  fs.writeFileSync(env.GITHUB_EVENT_PATH, JSON.stringify({ inputs: { expected_controller_sha: x.C } }))
  const run = { ...clone(v.ciRun), path: '.github/workflows/ci.yml' }
  const routes = {
    'branches/dev': { name: 'dev', protected: true, commit: { sha: x.C } },
    ['git/ref/heads/release/' + v.sourceRevision]: { ref: 'refs/heads/release/' + v.sourceRevision, object: { type: 'commit', sha: v.sourceRevision } },
    ['compare/' + v.sourceRevision + '...' + x.C]: { status: 'ahead', base_commit: { sha: v.sourceRevision }, merge_base_commit: { sha: v.sourceRevision } },
    ['compare/' + x.C + '...' + x.C]: { status: 'identical', base_commit: { sha: x.C }, merge_base_commit: { sha: x.C } },
    'pulls/2369': { number: 2369, state: 'closed', merged: true, draft: false, merge_commit_sha: v.sourceRevision,
      merged_at: '2026-10-28T00:05:00Z', base: { ref: 'dev', repo }, head: { ref: run.head_branch, sha: run.head_sha, repo } },
    ['actions/runs/' + run.id]: run, 'actions/workflows/ci.yml': { id: run.workflow_id },
    ['check-suites/' + run.check_suite_id]: { app: { id: 15368 }, head_sha: run.head_sha, status: 'completed', conclusion: 'success' },
    ['actions/runs/' + run.id + '/jobs?filter=latest&per_page=100&page=1']: x.routes['actions/runs/123/jobs?filter=latest&per_page=100&page=1'],
    ['git/commits/' + v.sourceRevision]: { sha: v.sourceRevision, tree: { sha: v.sourceTree }, parents: [{ sha: v.baseRevision }, { sha: run.head_sha }] },
    ['git/commits/' + v.validatedRevision]: { sha: v.validatedRevision, tree: { sha: v.sourceTree }, parents: [{ sha: v.baseRevision }, { sha: run.head_sha }] },
  }
  return { env, routes, read: route => { assert.ok(routes[route], route); return clone(routes[route]) },
    featureLog: () => 'Event source: ' + v.validatedRevision + '; full validation: false\n' }
}
test('2371 uses its own protected physical controller and reuses the full exact feature admission', t => {
  const source = require('./release-source.cjs'), x = admission2371(t)
  assert.deepEqual(source.authorizeFrozenRecovery(x.env, x.read, x.featureLog), original2371.validation)
  assert.doesNotThrow(() => recovery2371.request(x.env))
  for (const change of [
    env => { env.GITHUB_SHA = recovery2371.TARGET.source },
    env => { env.GITHUB_RUN_ID = '40613036533' },
    env => { env.GITHUB_REF_PROTECTED = 'false' },
    env => { env.GITHUB_WORKFLOW_REF = env.GITHUB_WORKFLOW_REF.replace('recover-frozen-crate-release.yml', 'publish-crate.yml') },
  ]) { const env = { ...x.env }; change(env); assert.throws(() => recovery2371.request(env)) }
  x.routes['pulls/2369'].head.sha = 'f'.repeat(40)
  assert.throws(() => source.authorizeFrozenRecovery(x.env, x.read, x.featureLog))
  const y = admission2371(t), evidence = evidence2371()
  for (const artifact of evidence.routes['actions/runs/40613036533/artifacts?per_page=100'].artifacts) artifact.expires_at = '2100-01-01T00:00:00Z'
  Object.assign(y.routes, evidence.routes)
  const secret = 'untrusted-log-body-do-not-print'
  assert.throws(() => recovery2371.authorize(y.env, y.read, route => route === 'actions/jobs/20/logs'
    ? Buffer.from(y.featureLog()) : Buffer.from(secret)), error => {
    assert.match(error.message, /Original completed failure log is missing or changed/)
    assert.equal(error.message.includes(secret), false); return true
  })
})

test('2371 restore with a release token has no GitHub write path and altered original bytes stop before local writes', t => {
  const x = admission2371(t), official = evidence2371(), receipt = signReceipt(clone(original2371), signingKey)
  Object.assign(x.routes, official.routes, {
    'releases/426156779': reservation2371(receipt),
    'git/ref/tags/v2026.10.19': { ref: 'refs/tags/v2026.10.19', object: { type: 'commit', sha: recovery2371.TARGET.source } },
  })
  for (const artifact of x.routes['actions/runs/40613036533/artifacts?per_page=100'].artifacts) artifact.expires_at = '2100-01-01T00:00:00Z'
  const originalLog = Buffer.alloc(recovery2371.TARGET.logBytes, 65), calls = [], writes = []
  const core = require('./crate-release.cjs'), proxy = { ...core,
    // Isolate the fixed original log's crypto boundary; real mismatched hashes
    // are rejected by the preceding case. No production override exists.
    sha256: bytes => bytes.equals(originalLog) ? recovery2371.TARGET.logSha256 : core.sha256(bytes),
    command: args => {
      calls.push(args)
      if (args[0] === 'git') return recovery2371.TARGET.source + '\n'
      assert.equal(args[0], 'gh'); assert.equal(args[1], 'api')
      assert.ok(!args.some(arg => ['--method', '--input', '-f', '-F'].includes(arg)), 'Restore cannot issue an external write')
      const route = args.find(arg => arg.startsWith('repos/')).slice(('repos/' + identity.repository + '/').length)
      if (route === 'actions/jobs/122569588592/logs') return originalLog
      if (route === 'actions/jobs/20/logs') return Buffer.from(x.featureLog())
      if (route === 'actions/artifacts/12784515163/zip') return Buffer.from('altered original')
      return JSON.stringify(x.read(route))
    },
  }
  const vm = require('node:vm'), realFs = require('node:fs')
  const load = (file, resolve) => {
    const module = { exports: {} }
    vm.runInNewContext(fs.readFileSync(file, 'utf8'), { module, Buffer, JSON, console, process, require: resolve })
    return module.exports
  }
  const controller = load('scripts/frozen-crate-recovery-controller.cjs', name => {
    if (name === './crate-release.cjs') return proxy
    if (name === 'node:fs') return { ...realFs, writeFileSync: (...args) => { writes.push(args); throw Error('Unexpected local write') } }
    return require(name)
  })
  const historical = load('scripts/crate-release-frozen-recovery.cjs',
    name => name === './frozen-crate-recovery-controller.cjs' ? controller : require(name))
  const env = { ...x.env, GH_TOKEN: 'dummy-release-write-token', BAMBOO_RELEASE_SIGNING_KEY: signingKey,
    BAMBOO_RELEASE_SIGNING_KEY_SHA256: signingKeyDigest }
  // restore is intentionally reached through its CLI-independent function only
  // in this test; production still authenticates the real official log bytes.
  assert.throws(() => historical.restore(env), /Original frontend artifact bytes changed/)
  assert.equal(writes.length, 0)
  assert.ok(calls.some(args => args.some(arg => arg.endsWith('/releases/426156779'))))
  assert.equal(calls.some(args => args.includes('cargo')), false)
  assert.equal(JSON.stringify(calls).includes(env.GH_TOKEN), false)
})

function runtime2371({ stored, published, fail } = {}) {
  const receipt = stored ? clone(stored) : signReceipt(clone(original2371), signingKey)
  authenticateReceipt(receipt, signingKey); recovery2371.stateOf(receipt)
  const entry = reservation2371(receipt), calls = []
  published ||= new Map(original2371.crates.slice(0, 26).map(name => [name, { checksum: receipt.packageChecksums[name], yanked: false }]))
  let remote = clone(receipt), writes = 0
  const context = { automatic: true, identity: receipt.identity, crates: receipt.crates,
    assertCurrentMain: async () => { authenticateReceipt(remote, signingKey); recovery2371.baseline(remote) },
    assertSigningKey: () => assertSigningConfiguration(signingKey, signingKeyDigest),
    verifyReceipt: value => authenticateReceipt(value, signingKey), readReceipt: async () => remote,
    releases: async () => [entry], registryFrontier: async () => [],
    registry: async name => published.get(name) || null,
    package: async (name, version, expected) => {
      assert.equal(version, '2026.10.19')
      if (expected) { calls.push('reuse:' + name); return expected }
      await recovery2371.beginCompilation(receipt, name, producer2371, () => context.saveReceipt(entry, receipt))
      assert.equal(remote.recovery2371.pending.name, name)
      calls.push('compile:' + name)
      if (fail?.('compile', name)) throw Error('compile interrupted')
      const checksum = sha256(Buffer.from(name))
      entry.assets.push({ name: name + '-2026.10.19.crate', digest: 'sha256:' + checksum, state: 'uploaded', size: 1 })
      calls.push('retain:' + name)
      return checksum
    },
    saveReceipt: async (_release, value) => {
      recovery2371.sealProgress(value, producer2371); signReceipt(value, signingKey)
      writes++
      if (fail?.('save-before', writes)) throw Error('receipt write rejected')
      remote = clone(value); authenticateReceipt(remote, signingKey)
      calls.push('readback:' + (remote.recovery2371.pending?.name || remote.recovery2371.sealed.length))
      if (fail?.('save-after', writes)) throw Error('receipt acknowledgement lost')
      assert.deepEqual(value, remote)
    },
    cargoPublish: async name => {
      calls.push('upload:' + name)
      if (fail?.('upload', name)) throw Error('upload transport unknown')
      published.set(name, { checksum: receipt.packageChecksums[name], yanked: false }); return { status: 0, output: '' }
    },
    verifyArchive: async (name, value, expected) => { assert.equal(published.get(name).checksum, expected); assert.equal(value.identity.sourceRevision, recovery2371.TARGET.source); calls.push('verify:' + name) },
    wait: async () => { throw Error('Unexpected polling') },
    complete: async () => { throw Error('Recovery must not finalize or rebuild native') },
  }
  const authority = { receipt, release: entry, finish() {
    assert.equal(recovery2371.stateOf(receipt).sealed.length, 3)
    receipt.recovery2371.completed = true; receipt.recovery2371.completedBy = clone(producer2371)
  }, guard() { authenticateReceipt(remote, signingKey); assert.deepEqual(remote, receipt); recovery2371.validateReservation(entry, remote); calls.push('final-readback') } }
  return { context, authority, calls, published, remote: () => remote }
}

test('2371 reuses server original, compiles only the unstarted tail and seals before original-run handoff', async () => {
  const x = runtime2371()
  await recovery2371.recoveryPublish(x.context, x.authority)
  assert.deepEqual(x.calls.filter(call => call.startsWith('compile:')), recovery2371.TAIL.map(name => 'compile:' + name))
  assert.deepEqual(x.calls.filter(call => call.startsWith('reuse:')), ['reuse:bamboo-server'])
  for (const name of recovery2371.TAIL) {
    assert.ok(x.calls.indexOf('readback:' + name) < x.calls.indexOf('compile:' + name))
    assert.ok(x.calls.indexOf('retain:' + name) < x.calls.indexOf('upload:' + name))
  }
  assert.equal(x.calls.filter(call => call.startsWith('verify:')).length, 30)
  assert.equal(x.remote().publisherRunId, '40613036533'); assert.equal(x.remote().completed, false)
  assert.equal(x.remote().recovery2371.completed, true); assert.equal(x.remote().recovery2371.pending, undefined)
  assert.equal(x.calls.at(-1), 'final-readback')
  const retry = runtime2371({ stored: x.remote(), published: x.published })
  await recovery2371.recoveryPublish(retry.context, retry.authority)
  assert.equal(retry.calls.filter(call => /^(?:compile|reuse|upload):/.test(call)).length, 0)
  assert.equal(retry.calls.some(call => call.startsWith('readback:')), false, 'Completed recovery is read-only on retry')
  const preparedIdentity = { ...original2371.identity, version: '2026.10.19', sourceTree: recovery2371.TARGET.tree,
    workflowRevision: recovery2371.TARGET.source, runId: '40613036533', runAttempt: 1,
    ciRun: original2371.ciRun, validation: original2371.validation }
  const prepared = createPreparation({ release: reservation2371(original2371),
    receipt: signReceipt({ ...clone(original2371), packageChecksums: {} }, signingKey) }, preparedIdentity, 2)
  const resumed = await resumePrepared({ ...retry.context, ensureTag: async () => {}, ensureFrontend: async () => {} },
    prepared, { ...preparedIdentity, runAttempt: 2 }, 2)
  assert.deepEqual(resumed.receipt.recovery2371, retry.remote().recovery2371)
  assert.equal(Object.keys(resumed.receipt.packageChecksums).length, 30)
})

test('2371 stops ambiguous write-ahead/compile failures and resumes only sealed originals', async () => {
  const before = runtime2371({ fail: (stage, value) => stage === 'save-before' && value === 2 })
  await assert.rejects(recovery2371.recoveryPublish(before.context, before.authority), /receipt write rejected/)
  assert.equal(before.calls.some(call => call.startsWith('compile:')), false)
  assert.equal(before.remote().recovery2371.pending, undefined)
  for (const fail of [
    (stage, value) => stage === 'save-after' && value === 2,
    (stage, value) => stage === 'compile' && value === 'bamboo-client-core',
    (stage, value) => stage === 'save-before' && value === 3,
  ]) {
    const x = runtime2371({ fail })
    await assert.rejects(recovery2371.recoveryPublish(x.context, x.authority))
    assert.equal(x.remote().recovery2371.pending.name, 'bamboo-client-core')
    assert.throws(() => runtime2371({ stored: x.remote(), published: x.published }), /Ambiguous in-progress/)
    assert.ok(x.calls.filter(call => call.startsWith('compile:')).length <= 1)
  }
  const x = runtime2371({ fail: (stage, value) => stage === 'upload' && value === 'bamboo-client-core' })
  await assert.rejects(recovery2371.recoveryPublish(x.context, x.authority), /upload transport unknown/)
  assert.equal(x.remote().recovery2371.pending, undefined)
  const retry = runtime2371({ stored: x.remote(), published: x.published })
  await recovery2371.recoveryPublish(retry.context, retry.authority)
  assert.deepEqual(retry.calls.filter(call => call.startsWith('compile:')), ['compile:bamboo-tui', 'compile:bamboo-agent'])
  assert.ok(retry.calls.includes('reuse:bamboo-client-core'))
  const changed = clone(retry.remote()); changed.recovery2371.sealed[0].producer.runId = '40613036533'
  signReceipt(changed, signingKey); assert.throws(() => recovery2371.stateOf(changed))
  const foreign = runtime2371()
  foreign.published.set('bamboo-client-core', { checksum: 'a'.repeat(64), yanked: false })
  await assert.rejects(recovery2371.recoveryPublish(foreign.context, foreign.authority), /no reserved package checksum/)
  assert.equal(foreign.calls.some(call => call.startsWith('compile:')), false)
  const missing = runtime2371(); missing.published.delete('bamboo-domain')
  await assert.rejects(recovery2371.recoveryPublish(missing.context, missing.authority), /Original published prefix disappeared/)
  assert.equal(missing.calls.some(call => /^(?:reuse|compile|upload):/.test(call)), false)
  const serverComplete = runtime2371()
  serverComplete.published.set('bamboo-server', { checksum: original2371.packageChecksums['bamboo-server'], yanked: false })
  await recovery2371.recoveryPublish(serverComplete.context, serverComplete.authority)
  assert.equal(serverComplete.calls.some(call => /^(?:reuse|upload):bamboo-server$/.test(call)), false)
})

test('2371 registry acceptance rejects yanked and unknown yank state before publishing or compiling', async () => {
  for (const name of ['bamboo-domain', 'bamboo-server']) {
    for (const state of [{ yanked: true }, {}]) {
      const x = runtime2371()
      x.published.set(name, { checksum: original2371.packageChecksums[name], ...state })
      await assert.rejects(recovery2371.recoveryPublish(x.context, x.authority), /Registry package must be explicitly unyanked/)
      assert.equal(x.calls.some(call => /^(?:compile|reuse|upload|readback):/.test(call)), false)
      assert.equal(x.remote().recovery2371, undefined)
    }
  }
})

test('2371 frontend verification and upload classification never substitute bytes or disclose response secrets', () => {
  const files = { 'frontend-manifest.json': Buffer.from('original manifest'), 'lotus-frontend.zip': Buffer.from('original zip') }
  const receipt = { frontendBytes: { manifestSha256: sha256(files['frontend-manifest.json']), archiveSha256: sha256(files['lotus-frontend.zip']) } }
  assert.equal(recovery2371.verifyFrontendFiles(files, receipt), files)
  assert.throws(() => recovery2371.verifyFrontendFiles({ ...files, 'lotus-frontend.zip': Buffer.from('repacked') }, receipt))
  assert.throws(() => recovery2371.verifyFrontendFiles({ ...files, 'extra-file': Buffer.from('unexpected') }, receipt))
  assert.throws(() => recovery2371.restoredFrontend(Buffer.from('other run artifact'), receipt), /artifact bytes changed/)
  const secret = 'dummy-release-token-do-not-log'
  for (const category of ['timeout', 'network', 'invalid-response', secret]) {
    const result = recovery2371.safeUploadResult({ status: 1, output: 'crates.io upload transport or response validation failed' }, category)
    assert.equal(result.status, 1); assert.equal(result.output.includes(secret), false)
    assert.match(result.output, /^Recovery crates\.io upload failed \((?:timeout|network|invalid-response|generic)\)$/)
  }
  const child = spawnCommand(['node', '-p', 'JSON.stringify(process.env)'], { env: { PATH: process.env.PATH,
    CARGO_REGISTRY_TOKEN: secret, BAMBOO_RELEASE_SIGNING_KEY: secret, GH_TOKEN: secret } })
  assert.equal(child.status, 0); assert.equal(child.stdout.includes(secret), false)
})

for (const [version, publisher, failedJobs] of [
  ['2026.12.15', 49499238126, [152387435876, 152415658552]],
  ['2026.12.20', 49979259654, [154056725375, 154077855451]],
]) test('v' + version + ' recovery requires both failures, all transports and the published server', () => {
  const recovery = require('./crate-release-' + version.replaceAll('.', '-') + '-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.deepEqual(TAIL, ['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  assert.equal(TARGET.version, version)
  assert.deepEqual(ATTEMPTS.map(a => a.log.jobId), failedJobs)
  assert.equal(TARGET.jobId, failedJobs[0])
  assert.equal(TARGET.logSha256, ATTEMPTS[0].log.sha256)
  assert.equal(ARTIFACTS.length, 6)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  const now = Date.parse('2026-12-15T10:00:00Z')
  const make = () => frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-18T10:00:00Z')
  assert.equal(recovery.originalEvidence(make().read, now).id, publisher)
  for (const path of ['attempts/1/jobs', 'attempts/2/jobs', 'artifacts']) {
    const { read, routes } = make()
    delete routes['actions/runs/' + TARGET.runId + '/' + path + '?per_page=100']
    assert.throws(() => recovery.originalEvidence(read, now))
  }
  const receipt = { crates: [...Array(27).fill('earlier'), 'bamboo-server', ...TAIL], packageChecksums: {} }
  assert.throws(() => recovery.verifyRegistryMetadata(receipt, 'bamboo-server', TARGET.version, null), /prefix disappeared/)
  for (const name of TAIL) {
    assert.equal(recovery.verifyRegistryMetadata(receipt, name, TARGET.version, null), null)
    assert.throws(() => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, { yanked: false }), /no reserved/)
  }
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes('publisherRunId=' + publisher))
  assert.ok(workflow.includes('controller/scripts/crate-release-' + version.replaceAll('.', '-') + '-recovery.cjs publish'))
  assert.ok(workflow.includes("TARGET_VERSION: '" + TARGET.version + "'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.27 keeps the signed orchestration package and compiles only the unstarted suffix', () => {
  const recovery = require('./crate-release-2026-12-27-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, 50585546162)
  assert.equal(TARGET.source, 'a2c6758a4d1d92f60bb03e8fcd3e993d2c4e87c4')
  assert.deepEqual(TAIL, [
    'bamboo-skills', 'bamboo-storage', 'bamboo-tools', 'bamboo-engine', 'bamboo-notification',
    'bamboo-projects', 'bamboo-server-tools', 'bamboo-sdk', 'bamboo-server', 'bamboo-client-core',
    'bamboo-tui', 'bamboo-agent',
  ])
  const receipt = { crates: Array(17).fill('published').concat('bamboo-tickets', 'bamboo-orchestration', TAIL),
    packageChecksums: { 'bamboo-orchestration': 'cc317d4af39c168fc05075212baf6ed0d576a40032cecb633f6da9cd6e645d8f' } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  const entry = { yanked: false, checksum: receipt.packageChecksums['bamboo-orchestration'] }
  assert.throws(() => check('bamboo-tickets', null))
  assert.equal(check('bamboo-orchestration', null), null)
  assert.equal(check('bamboo-orchestration', entry), entry)
  assert.throws(() => check('bamboo-orchestration', { ...entry, checksum: '0'.repeat(64) }))
  assert.throws(() => check('bamboo-orchestration', { ...entry, yanked: true }))
  assert.throws(() => check(TAIL[0], entry))

  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-23T05:25:00Z')
  const now = Date.parse('2026-12-20T06:00:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts[0].digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now))
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.27'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.29 keeps the signed server package and compiles only the unstarted suffix', () => {
  const recovery = require('./crate-release-2026-12-29-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, 50618655224)
  assert.equal(TARGET.source, '2c825a23296367ffd1c794b3fdf04bebeb5a8dd7')
  assert.deepEqual(TAIL, ['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  const receipt = { crates: Array(26).fill('published').concat('bamboo-sdk', 'bamboo-server', TAIL),
    packageChecksums: { 'bamboo-server': 'dabd548abc2be852663eaa5c7c7eee78369f9d1436c953a711a04e4fdbbe0564' } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  const entry = { yanked: false, checksum: receipt.packageChecksums['bamboo-server'] }
  assert.throws(() => check('bamboo-sdk', null))
  assert.equal(check('bamboo-server', null), null)
  assert.equal(check('bamboo-server', entry), entry)
  assert.throws(() => check('bamboo-server', { ...entry, checksum: '0'.repeat(64) }))
  assert.throws(() => check('bamboo-server', { ...entry, yanked: true }))
  assert.throws(() => check(TAIL[0], entry))

  const { read, routes } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-23T05:25:00Z')
  const jobs = attempt => routes['actions/runs/' + TARGET.runId + '/attempts/' + attempt + '/jobs?per_page=100'].jobs
  const admission = jobs(1).find(job => job.name === 'automatic')
  admission.steps = [{ ...ATTEMPTS[0].log.beforePublish, status: 'completed', conclusion: 'failure' }]
  const resume = jobs(2).find(job => job.id === ATTEMPTS[1].log.jobId)
  Object.assign(resume.steps[7], ATTEMPTS[1].log.beforePublish, { conclusion: 'failure' })
  resume.steps[10].conclusion = 'skipped'
  const now = Date.parse('2026-12-20T06:00:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  resume.steps[10].conclusion = 'failure'
  assert.throws(() => recovery.originalEvidence(read, now))
  resume.steps[10].conclusion = 'skipped'
  admission.steps[0].name = 'unexpected failure'
  assert.throws(() => recovery.originalEvidence(read, now))
  admission.steps[0].name = ATTEMPTS[0].log.beforePublish.name
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts[0].digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now))
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.29'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.22 binds original controller separately and reuses the retained llm crate', () => {
  const recovery = require('./crate-release-2026-12-22-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.source, '595c24ad7d7e552172751f1edd67dbbf9c90efa3')
  assert.equal(TARGET.publisherController, 'd8fbfaaf4b0e8a93fa07fbd28b3730c0848291c4')
  assert.equal(TARGET.runId, 50066881003)
  assert.equal(ARTIFACTS.length, 6)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  assert.equal(TAIL.length, 21)
  assert.equal(TAIL[0], 'bamboo-plugin-protocol')
  assert.ok(!TAIL.includes('bamboo-llm'))
  const now = Date.parse('2026-12-17T14:00:00Z')
  const make = () => frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-19T10:00:00Z')
  assert.equal(recovery.originalEvidence(make().read, now).id, TARGET.runId)
  const root = 'actions/runs/' + TARGET.runId
  for (const select of [
    routes => routes[root],
    routes => routes['check-suites/' + TARGET.suiteId],
    routes => routes[root + '/attempts/1/jobs?per_page=100'].jobs[0],
    routes => routes[root + '/artifacts?per_page=100'].artifacts[0].workflow_run,
  ]) {
    const { routes, read } = make()
    select(routes).head_sha = TARGET.source
    assert.throws(() => recovery.originalEvidence(read, now))
  }
  const receipt = { crates: Array(9).fill('published').concat('bamboo-llm', TAIL),
    packageChecksums: { 'bamboo-llm': 'a'.repeat(64) } }
  assert.throws(() => recovery.verifyRegistryMetadata(receipt, 'published', TARGET.version, null))
  assert.equal(recovery.verifyRegistryMetadata(receipt, 'bamboo-llm', TARGET.version, null), null)
  assert.throws(() => recovery.verifyRegistryMetadata(receipt, 'bamboo-llm', TARGET.version,
    { yanked: false, checksum: 'b'.repeat(64) }))
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.22'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('pending reconciliation requires the reviewed receipt, asset and exact original archive', t => {
  const { createFrozenRecovery } = require('./frozen-crate-recovery-controller.cjs')
  const core = require('./crate-release.cjs')
  const fs = require('node:fs')
  const dir = fs.mkdtempSync(require('node:path').join(require('node:os').tmpdir(), 'retained-'))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  const name = 'bamboo-tools', source = 'a'.repeat(40), version = '2026.12.22'
  const prefix = name + '-' + version
  fs.mkdirSync(dir + '/' + prefix)
  fs.writeFileSync(dir + '/' + prefix + '/.cargo_vcs_info.json', JSON.stringify({ git: { sha1: source } }))
  const bytes = require('node:child_process').execFileSync('tar', ['-czf', '-', prefix], { cwd: dir })
  const receipt = { identity: { sourceRevision: source }, fixed: { pending: { name } } }
  const pin = { name, assetId: 123, checksum: core.sha256(bytes), size: bytes.length,
    receiptDigest: core.sha256(Buffer.from(core.canonicalJson(receipt))) }
  const asset = { id: 123, name: prefix + '.crate', digest: 'sha256:' + pin.checksum, state: 'uploaded', size: bytes.length }
  const profile = { target: { version, source }, stateKey: 'fixed' }
  const { reviewedOriginal } = createFrozenRecovery({ ...profile, retainedPending: pin })
  const read = route => { assert.equal(route, 'releases/assets/123'); return bytes }
  assert.deepEqual(reviewedOriginal({ assets: [asset] }, receipt, read), { name, checksum: pin.checksum })
  assert.equal(createFrozenRecovery(profile).reviewedOriginal({ assets: [asset] }, receipt, read), null)
  assert.throws(() => reviewedOriginal({ assets: [asset] }, { ...receipt, extra: true }, read))
  for (const change of [{ id: 124 }, { state: 'new' }, { size: 1 }, { digest: 'sha256:' + 'f'.repeat(64) }]) {
    assert.throws(() => reviewedOriginal({ assets: [{ ...asset, ...change }] }, receipt, read))
  }
  assert.throws(() => reviewedOriginal({ assets: [asset] }, receipt, () => Buffer.alloc(bytes.length)))
})

function checkServerArchiveRecovery(recovery, { version, runId, source, now, expires, checksum }) {
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, runId)
  assert.equal(TARGET.source, source)
  assert.deepEqual(TAIL, ['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  assert.equal(ARTIFACTS.length, 6)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  const { routes, read } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, expires)
  assert.equal(recovery.originalEvidence(read, Date.parse(now)).id, TARGET.runId)
  routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts[1].size_in_bytes++
  assert.throws(() => recovery.originalEvidence(read, Date.parse(now)))
  const receipt = { crates: Array(27).fill('published').concat('bamboo-server', TAIL),
    packageChecksums: { 'bamboo-server': checksum } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  assert.throws(() => check('published', null))
  assert.equal(check('bamboo-server', null), null)
  assert.throws(() => check('bamboo-server', { yanked: false, checksum: 'a'.repeat(64) }))
  assert.throws(() => check(TAIL[0], { yanked: false, checksum }))
  assert.equal(check('bamboo-server', { yanked: false, checksum }).checksum, checksum)
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes(`TARGET_VERSION: '${version}'`))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
}

test('v2026.12.23 reuses the exact server archive and only builds the three unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-23-recovery.cjs')
  checkServerArchiveRecovery(recovery, {
    version: '2026.12.23', runId: 50097290287, source: '2bd231b9bded313a3817640e70b82b6dc8451597',
    now: '2026-12-17T17:17:00Z', expires: '2026-12-19T10:00:00Z',
    checksum: 'e3b51b07556dc4288c1310fefa0795a9388cc2f77258bbb9526ec041725a428c',
  })
})

test('v2026.12.24 reuses the exact server archive and only builds the three unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-24-recovery.cjs')
  checkServerArchiveRecovery(recovery, {
    version: '2026.12.24', runId: 50287255358, source: '6bbae61acd7a22ff07472311b3d9a3af3269ee44',
    now: '2026-12-18T12:37:00Z', expires: '2026-12-20T10:00:00Z',
    checksum: 'a92a80ecd60a39d903c44ff96ee334cbc1bf9a340bf62678aa3631d2545a20c6',
  })
})

test('frozen recovery honors rate-limit hints and stops when they exceed its retry budget', async () => {
  const { retryRegistryRead } = require('./frozen-crate-recovery-controller.cjs')
  for (const [hint, expected] of [['10', 10000], ['invalid', 30000], ['121', null]]) {
    let requests = 0
    const waits = []
    const result = await retryRegistryRead(async () => ++requests === 1
      ? new Response(null, { status: 429, headers: { 'Retry-After': hint } }) : new Response(null),
    async delay => { waits.push(delay) })
    assert.equal(result.status, expected === null ? 429 : 200)
    assert.deepEqual(waits, expected === null ? [] : [expected])
  }
})

test('v2026.12.25 requires the full uploaded prefix and pins its separate publisher controller', () => {
  const recovery = require('./crate-release-2026-12-25-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, 50318977605)
  assert.equal(TARGET.source, '9948c85628ac76fbe0d57de2cba614e03fe61255')
  assert.equal(TARGET.publisherController, 'ea0906b25142252ff55b324929582a330c178c2b')
  assert.equal(ARTIFACTS.length, 6)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  assert.equal(TAIL.length, 13)
  assert.equal(TAIL[0], 'bamboo-orchestration')
  assert.equal(TAIL.at(-1), 'bamboo-agent')
  const now = Date.parse('2026-12-18T15:30:00Z')
  const { routes, read } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-20T10:00:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  routes['actions/runs/' + TARGET.runId].head_sha = TARGET.source
  assert.throws(() => recovery.originalEvidence(read, now))
  const checksum = 'bc907c339b9acd51313cbc8ee882c5f2bbad3e3600ff846681b6f766ab9fc717'
  const receipt = { crates: Array(17).fill('published').concat('bamboo-tickets', TAIL),
    packageChecksums: { 'bamboo-tickets': checksum } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  assert.throws(() => check('bamboo-tickets', null))
  assert.throws(() => check('bamboo-tickets', { yanked: false, checksum: 'a'.repeat(64) }))
  assert.equal(check('bamboo-tickets', { yanked: false, checksum }).checksum, checksum)
  assert.equal(check(TAIL[0], null), null)
  assert.throws(() => check(TAIL[0], { yanked: false, checksum }))
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.25'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.26 reuses the signed server and defers the failed Windows ARM64 job', () => {
  const recovery = require('./crate-release-2026-12-26-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, 50580025264)
  assert.equal(TARGET.source, 'eea0a0c4220fe6ea25af52d642d4fe02957223d3')
  assert.deepEqual(TAIL, ['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  assert.equal(ARTIFACTS.length, 5)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  assert.ok(!ARTIFACTS.some(([, name]) => name.includes('aarch64-pc-windows-msvc')))
  const now = Date.parse('2026-12-20T05:30:00Z')
  const { routes, read } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-23T04:22:24Z')
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  const jobs = routes['actions/runs/' + TARGET.runId + '/attempts/1/jobs?per_page=100'].jobs
  const arm = jobs.find(job => job.id === 156072073692)
  assert.equal(arm.conclusion, 'failure')
  arm.conclusion = 'success'
  assert.throws(() => recovery.originalEvidence(read, now))

  const checksum = '3114a00abd6024a3991bd07c0a2ea4c16371787d2ac3c03bfd2cb1d6414c6da2'
  const receipt = { crates: Array(26).fill('published').concat('bamboo-sdk', 'bamboo-server', TAIL),
    packageChecksums: { 'bamboo-server': checksum } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  assert.throws(() => check('bamboo-sdk', null))
  assert.equal(check('bamboo-server', null), null)
  assert.equal(check('bamboo-server', { yanked: false, checksum }).checksum, checksum)
  assert.throws(() => check('bamboo-server', { yanked: false, checksum: 'a'.repeat(64) }))
  assert.throws(() => check(TAIL[0], { yanked: false, checksum }))
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.26'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.30 reuses the exact server archive and only builds the three unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-30-recovery.cjs')
  checkServerArchiveRecovery(recovery, {
    version: '2026.12.30', runId: 50835297922, source: '9b85b6b65c0d0d5416d4bc937138af46ab5a230f',
    now: '2026-12-21T16:32:00Z', expires: '2026-12-23T10:00:00Z',
    checksum: '7d8ae0bfbd347e833cd090708fbf38492225649cb038d45fe392246be44d0a44',
  })
})

test('v2026.12.31 reuses the exact server archive and only builds the three unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-31-recovery.cjs')
  checkServerArchiveRecovery(recovery, {
    version: '2026.12.31', runId: 50952610562, source: '48a3e7bb84eca213ac03ef9c85c0ba7a77edf1c0',
    now: '2026-12-22T03:14:00Z', expires: '2026-12-23T10:00:00Z',
    checksum: '6910b6d0a3f9b4c953be039e638de65f30ae202c0ad76cb8bd62eef702ad5324',
  })
})

test('v2026.12.32 reuses the exact server archive and only builds the three unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-32-recovery.cjs')
  checkServerArchiveRecovery(recovery, {
    version: '2026.12.32', runId: 50988269390, source: 'a906590919c3507eab8cf8bf5f2b09c6808d3ef6',
    now: '2026-12-22T07:20:00Z', expires: '2026-12-23T10:00:00Z',
    checksum: 'ba905d7a30167ac73772fd47d64bcdfd28bd1fd15e7a5e5a32c239f5415993e9',
  })
})

test('v2026.12.33 reuses the exact server-tools archive and only builds the five unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-33-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, 51275102132)
  assert.equal(TARGET.source, '34a0ef41367ff18c4c8f3d550c60b4e08e17e872')
  assert.deepEqual(TAIL, ['bamboo-sdk', 'bamboo-server', 'bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
  assert.equal(ARTIFACTS.length, 6)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  const now = Date.parse('2026-12-23T08:23:00Z')
  const { routes, read } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-24T10:00:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts[1].size_in_bytes++
  assert.throws(() => recovery.originalEvidence(read, now))
  const checksum = '57d50fc6fef29b63d325eef53f0cca69286c6d8a5b69fe52b4a4e209cb90fb32'
  const receipt = { crates: Array(25).fill('published').concat('bamboo-server-tools', TAIL),
    packageChecksums: { 'bamboo-server-tools': checksum } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  assert.throws(() => check('published', null))
  assert.equal(check('bamboo-server-tools', null), null)
  assert.throws(() => check('bamboo-server-tools', { yanked: false, checksum: 'a'.repeat(64) }))
  for (const name of TAIL) assert.throws(() => check(name, { yanked: false, checksum }))
  assert.equal(check('bamboo-server-tools', { yanked: false, checksum }).checksum, checksum)
  const workflow = require('node:fs').readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.33'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.34 reuses the exact server archive and only builds the three unstarted crates', () => {
  const recovery = require('./crate-release-2026-12-34-recovery.cjs')
  checkServerArchiveRecovery(recovery, {
    version: '2026.12.34', runId: 51621250301, source: '45be1754e57216800108c25d053446bd6f18789a',
    now: '2026-12-24T17:16:00Z', expires: '2026-12-26T10:00:00Z',
    checksum: 'dcf71e921143fd52636641f63adab53bfdfec86f995950fdb26ada18af121185',
  })
})

test('v2026.12.38 requires the twelve published originals before bamboo-hooks', () => {
  const recovery = require('./crate-release-2026-12-38-recovery.cjs')
  const { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW } = recovery
  assert.equal(TARGET.runId, 52125353172)
  assert.equal(TARGET.source, 'c4427bacf81063e2447175d043c1ef9c5af987c5')
  assert.equal(TARGET.releaseId, 499664341)
  assert.equal(TARGET.jobId, 161181521204)
  assert.equal(ARTIFACTS.length, 6)
  assert.equal(ARTIFACTS[0][1], 'bamboo-prepared-frontend-attempt-1')
  assert.equal(TAIL.length, 19)
  assert.equal(TAIL[0], 'bamboo-hooks')
  assert.equal(TAIL.at(-1), 'bamboo-agent')
  const now = Date.parse('2026-12-27T16:00:00Z')
  const { routes, read } = frozenRecoveryEvidence(TARGET, ATTEMPTS, ARTIFACTS, '2026-12-28T16:00:00Z')
  assert.equal(recovery.originalEvidence(read, now).id, TARGET.runId)
  routes['actions/runs/' + TARGET.runId + '/artifacts?per_page=100'].artifacts[1].digest = 'sha256:' + '0'.repeat(64)
  assert.throws(() => recovery.originalEvidence(read, now))
  const checksum = '5f118a609acb51395e9909be1d07712ff2bb52ccb1e4d4e0e303bd31125a539e'
  const receipt = { crates: Array(11).fill('published').concat('bamboo-plugin', TAIL),
    packageChecksums: { 'bamboo-plugin': checksum } }
  const check = (name, entry) => recovery.verifyRegistryMetadata(receipt, name, TARGET.version, entry)
  assert.throws(() => check('bamboo-plugin', null), /prefix disappeared/)
  assert.throws(() => check('bamboo-plugin', { yanked: false, checksum: '0'.repeat(64) }))
  assert.equal(check('bamboo-plugin', { yanked: false, checksum }).checksum, checksum)
  assert.equal(check('bamboo-hooks', null), null)
  assert.throws(() => check('bamboo-hooks', { yanked: false, checksum }), /no reserved package checksum/)
  const workflow = fs.readFileSync('.github/workflows/' + WORKFLOW, 'utf8')
  assert.ok(workflow.includes('ref: ' + TARGET.source))
  assert.ok(workflow.includes("TARGET_VERSION: '2026.12.38'"))
  assert.ok(workflow.includes("github.ref == 'refs/heads/dev' && github.ref_protected"))
  assert.ok(workflow.includes('group: bamboo-crate-publication'))
})

test('v2026.12.38 waits for a matching non-yanked sparse index entry before advancing', async () => {
  const { TARGET, confirmIndex } = require('./crate-release-2026-12-38-recovery.cjs')
  const name = 'bamboo-llm', checksum = 'be56bad72514ec0c77da67330292c71f13ab40301290e41617732833df3102e4'
  const current = { name, vers: TARGET.version, cksum: checksum, yanked: false }
  const old = JSON.stringify({ ...current, vers: '2026.12.37' })
  const waits = []
  let calls = 0
  await confirmIndex(name, checksum, async (url, options) => {
    assert.equal(url, 'https://index.crates.io/ba/mb/bamboo-llm')
    assert.equal(options.redirect, 'error')
    return new Response(++calls === 1 ? old : old + '\n' + JSON.stringify(current))
  }, async ms => waits.push(ms))
  assert.deepEqual(waits, [15000])
  for (const patch of [{ yanked: true }, { cksum: '0'.repeat(64) }, { name: 'bamboo-hooks' }]) {
    await assert.rejects(confirmIndex(name, checksum, async () => new Response(JSON.stringify({ ...current, ...patch }))), assert.AssertionError)
  }
  await assert.rejects(confirmIndex(name, checksum, async () => new Response(old), async () => {}), /still lacks/)
  await assert.rejects(confirmIndex(name, checksum, async () => new Response(null, { status: 403 })), /Cannot read/)
})
