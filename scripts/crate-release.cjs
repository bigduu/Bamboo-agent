#!/usr/bin/env node
// Publication policy and its small CLI share the same paths exercised by tests.
const assert = require('node:assert/strict')
const crypto = require('node:crypto')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { spawnSync } = require('node:child_process')
const { isDeepStrictEqual } = require('node:util')
const { AsyncLocalStorage } = require('node:async_hooks')
const { performance } = require('node:perf_hooks')

const RECEIPT_NAME = 'release-provenance.json'
const SHA = /^[0-9a-f]{40}$/
const DIGEST = /^[0-9a-f]{64}$/
const U64_MAX = 18446744073709551615n
const VERSION = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$/
const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex')
const AUTH_DOMAIN = 'bamboo-release-provenance/hmac-sha256/v1\0'

function canonicalJson(value) {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  if (value !== null && typeof value === 'object') {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`).join(',')}}`
  }
  return JSON.stringify(value)
}

function assertSigningKey(key) {
  // Never put a secret in an assertion's actual/expected fields or logs.
  assert.ok(typeof key === 'string' && DIGEST.test(key), 'BAMBOO_RELEASE_SIGNING_KEY must be 32 bytes of lowercase hex')
}

function assertSigningConfiguration(key, expectedDigest) {
  assertSigningKey(key)
  assert.ok(typeof expectedDigest === 'string' && DIGEST.test(expectedDigest),
    'Missing or invalid Environment BAMBOO_RELEASE_SIGNING_KEY_SHA256')
  assert.ok(crypto.timingSafeEqual(Buffer.from(sha256(Buffer.from(key, 'hex')), 'hex'),
    Buffer.from(expectedDigest, 'hex')), 'Release signing key does not match the protected Environment configuration')
}

function receiptMac(receipt, key) {
  assertSigningKey(key)
  const { authentication, ...payload } = receipt
  return crypto.createHmac('sha256', Buffer.from(key, 'hex')).update(AUTH_DOMAIN).update(canonicalJson(payload)).digest()
}

function signReceipt(receipt, key) {
  receipt.authentication = { schemaVersion: 1, algorithm: 'hmac-sha256', mac: receiptMac(receipt, key).toString('hex') }
  return receipt
}

function authenticateReceipt(receipt, key) {
  const authentication = receipt?.authentication
  assert.ok(authentication?.schemaVersion === 1 && authentication.algorithm === 'hmac-sha256' &&
    typeof authentication.mac === 'string' && DIGEST.test(authentication.mac) &&
    Object.keys(authentication).sort().join(',') === 'algorithm,mac,schemaVersion', 'Missing or invalid release receipt authentication')
  assert.ok(crypto.timingSafeEqual(receiptMac(receipt, key), Buffer.from(authentication.mac, 'hex')),
    'Release receipt authentication failed')
  return receipt
}

function readAuthenticatedReceipt(release, key, { required = false } = {}) {
  let receipt
  try {
    receipt = readBodyReceipt(release)
  } catch (error) {
    if (required) throw error
    return null
  }
  // Required reservations never accept or re-sign unauthenticated bytes.
  if (receipt && Object.prototype.hasOwnProperty.call(receipt, 'authentication')) {
    return authenticateReceipt(receipt, key)
  }
  assert.ok(!required, 'Missing release receipt authentication')
  return null
}

function assertVersion(version) {
  const match = typeof version === 'string' && VERSION.exec(version)
  assert.ok(match && version !== '0.0.0' && match.slice(1, 4).every((part) =>
    part.length <= 20 && BigInt(part) <= U64_MAX) &&
    (!match[4] || match[4].split('.').every((part) => !/^\d+$/.test(part) || !/^0\d/.test(part))),
    'Pass a real, explicit publish version; source 0.0.0 is a placeholder')
  return version
}

function assertManualVersion(version, now = new Date()) {
  const stable = /^(\d+)\.(\d+)\.\d+$/.exec(assertVersion(version))
  if (stable) {
    const year = BigInt(now.getUTCFullYear())
    assert.ok(BigInt(stable[1]) < year || (BigInt(stable[1]) === year &&
      BigInt(stable[2]) <= BigInt(now.getUTCMonth() + 1)),
    'Manual stable version must not be later than the current UTC year/month')
  }
  return version
}

function validateSource({ eventName, event, repository, sourceRevision, sourceTree, validation }) {
  assert.match(sourceRevision, SHA)
  if (eventName === 'workflow_dispatch' && validation?.kind === 'bamboo-frozen-dev-release/v1') {
    assert.equal(event.inputs.expected_source_sha, sourceRevision)
    assert.equal(validation.repository, repository); assert.equal(validation.sourceRevision, sourceRevision)
    assert.equal(validation.sourceTree, sourceTree)
    assert.equal(validation.ciRun.event, 'pull_request'); assert.equal(validation.ciRun.conclusion, 'success')
    return true // Production callers independently re-read GitHub through release-source.cjs.
  }
  // A caller-supplied historical dispatch proof is not new publication authority.
  assert.equal(eventName, 'workflow_run', 'Unsupported release trigger')
  const run = event.workflow_run
  assert.equal(run?.name, 'CI')
  assert.equal(run?.event, 'push')
  assert.equal(run?.conclusion, 'success')
  assert.equal(run?.head_branch, 'main')
  assert.equal(run?.head_repository?.full_name, repository)
  assert.equal(run?.repository?.full_name, repository)
  assert.equal(sourceRevision, run?.head_sha, 'Release source must equal the successful main CI commit')
  if (validation !== undefined) {
    assert.equal(validation?.schemaVersion, 1)
    assert.equal(validation.kind, 'bamboo-main-release-admission/v1')
    assert.equal(validation.repository, repository)
    assert.equal(validation.sourceRevision, sourceRevision)
    assert.match(sourceTree, SHA)
    assert.equal(validation.sourceTree, sourceTree, 'Admission tree differs from publication checkout')
    for (const key of ['cutRevision', 'releaseHead', 'baseRevision']) assert.match(validation[key], SHA)
    assert.ok(Number.isSafeInteger(validation.releasePr) && validation.releasePr > 0)
    for (const key of ['id', 'run_attempt', 'name', 'event', 'head_sha', 'head_branch', 'conclusion']) {
      assert.deepEqual(validation.ciRun?.[key], run[key], 'Admission must retain the actual successful main CI identity')
    }
    assert.ok(Number.isSafeInteger(run.id) && run.id > 0 && Number.isSafeInteger(run.run_attempt) && run.run_attempt > 0)
    assert.equal(validation.ciRun.status, 'completed')
    assert.equal(validation.ciRun.repository?.full_name, repository)
    assert.equal(validation.ciRun.head_repository?.full_name, repository)
    assert.equal(validation.ciRun.html_url, `https://github.com/${repository}/actions/runs/${run.id}`)
    const pre = validation.premerge
    for (const key of ['runId', 'runAttempt', 'workflowId', 'checkSuiteId']) {
      assert.ok(Number.isSafeInteger(pre?.[key]) && pre[key] > 0, 'Missing full pre-merge CI identity')
    }
    assert.match(pre.snapshotRevision, SHA)
    assert.equal(pre.url, `https://github.com/${repository}/actions/runs/${pre.runId}`)
  }
  return true
}

function validateReceipt(receipt, identity, crates, version = receipt?.version) {
  assert.equal(receipt?.schemaVersion, 1, 'Missing or unsupported release provenance')
  assert.equal(receipt.version, assertVersion(version))
  assert.deepEqual(receipt.identity, identity, 'Release version belongs to a different source/frontend identity')
  assert.deepEqual(receipt.crates, crates, 'Release publish closure changed')
  assert.equal(typeof receipt.automatic, 'boolean')
  assert.equal(typeof receipt.completed, 'boolean')
  assert.match(receipt.frontendBytes?.manifestSha256, DIGEST)
  assert.match(receipt.frontendBytes?.archiveSha256, DIGEST)
  assert.ok(receipt.packageChecksums && typeof receipt.packageChecksums === 'object')
  for (const [crate, checksum] of Object.entries(receipt.packageChecksums)) {
    assert.ok(crates.includes(crate), 'Unexpected crate in release provenance')
    assert.match(checksum, DIGEST)
  }
  if (receipt.completed) {
    assert.deepEqual(Object.keys(receipt.packageChecksums).sort(), [...crates].sort(),
      'Completed release must record every package checksum')
  }
  return receipt
}

// Preserve original signed acceptance when the same main CI is rerun.
function assertAdmissionCompatibility(recorded, current) {
  if (recorded === undefined && current === undefined) return true
  assert.ok(recorded && current, 'Both original and current source admission records are required')
  const previous = recorded.ciRun?.run_attempt, latest = current.ciRun?.run_attempt
  assert.ok(Number.isSafeInteger(previous) && previous >= 1 &&
    Number.isSafeInteger(latest) && latest >= previous, 'Source admission main CI attempt must not move backwards')
  // Only a rerun of the same main CI may advance. Source, premerge runtime
  // acceptance and every other field remain identical to the signed original.
  assert.deepEqual({ ...recorded, ciRun: { ...recorded.ciRun, run_attempt: latest } }, current,
    'Source admission changed beyond the same main CI run attempt')
  return true
}

function validatePreparation(preparation, identity, contractVersion) {
  assert.equal(preparation?.schemaVersion, 1)
  assert.equal(preparation.kind, 'bamboo-release-preparation/v1')
  require('./sidecar-release.cjs').contractForVersion(contractVersion)
  assert.equal(preparation.contractVersion, contractVersion)
  for (const key of ['repository', 'sourceRevision', 'sourceTree', 'workflowRevision', 'runId']) {
    assert.equal(preparation[key], identity[key], `Release preparation mismatch: ${key}`)
  }
  for (const key of ['sourceRevision', 'sourceTree', 'workflowRevision']) assert.match(preparation[key], SHA)
  assert.match(preparation.runId, /^[1-9][0-9]*$/)
  assert.ok(Number.isSafeInteger(preparation.runAttempt) && preparation.runAttempt >= 1 &&
    preparation.runAttempt <= identity.runAttempt, 'Preparation must belong to this run or an earlier successful attempt')
  assert.ok(Number.isSafeInteger(preparation.releaseId) && preparation.releaseId > 0)
  const receipt = preparation.receipt
  validateReceipt(receipt, receipt?.identity, receipt?.crates, identity.version)
  assert.equal(receipt.identity.repository, identity.repository)
  assert.equal(receipt.identity.sourceRevision, identity.sourceRevision)
  assert.equal(receipt.automatic, true)
  assert.equal(receipt.ciRun, identity.ciRun)
  assertAdmissionCompatibility(receipt.validation, identity.validation)
  assert.ok(receipt.crates.includes('bamboo-agent'))
  assert.equal(receipt.authentication?.schemaVersion, 1)
  assert.equal(receipt.authentication.algorithm, 'hmac-sha256')
  assert.deepEqual(Object.keys(receipt.authentication).sort(), ['algorithm', 'mac', 'schemaVersion'])
  assert.match(receipt.authentication.mac, DIGEST, 'Preparation requires the existing signed reservation')
  return preparation
}

function createPreparation({ release, receipt }, identity, contractVersion) {
  assert.equal(release.tag_name, `v${identity.version}`)
  assert.equal(release.target_commitish, identity.sourceRevision)
  return validatePreparation({ schemaVersion: 1, kind: 'bamboo-release-preparation/v1',
    repository: identity.repository, sourceRevision: identity.sourceRevision, sourceTree: identity.sourceTree,
    workflowRevision: identity.workflowRevision, runId: identity.runId, runAttempt: identity.runAttempt,
    contractVersion, releaseId: release.id, receipt: JSON.parse(JSON.stringify(receipt)) }, identity, contractVersion)
}

async function resumePrepared(context, preparation, identity, contractVersion) {
  validatePreparation(preparation, identity, contractVersion)
  await context.assertCurrentMain()
  context.assertSigningKey()
  context.verifyReceipt(preparation.receipt)
  validateReceipt(preparation.receipt, context.identity, context.crates, identity.version)
  const release = (await context.releases()).find((entry) => entry.id === preparation.releaseId)
  assert.ok(release, 'Prepared Release disappeared; never allocate a replacement during fan-out')
  assert.equal(release.tag_name, `v${identity.version}`)
  assert.equal(release.target_commitish, identity.sourceRevision)
  const receipt = await context.readReceipt(release, { required: true })
  validateReceipt(receipt, context.identity, context.crates, identity.version)
  assert.equal(receipt.automatic, true)
  assert.equal(receipt.ciRun, preparation.receipt.ciRun)
  assert.deepEqual(receipt.validation, preparation.receipt.validation)
  assert.deepEqual(receipt.frontendBytes, preparation.receipt.frontendBytes, 'Prepared frontend bytes changed')
  assert.ok(release.draft || receipt.completed, 'Public release has incomplete provenance')
  for (const [name, checksum] of Object.entries(preparation.receipt.packageChecksums)) {
    assert.equal(receipt.packageChecksums[name], checksum, 'Previously prepared package checksum changed')
  }
  if (preparation.receipt.completed) assert.equal(receipt.completed, true)
  await context.ensureTag(release, receipt)
  // Preparation sealed these bytes before either worker started. Missing assets
  // now fail closed rather than allowing the crate worker to race native readers.
  await context.ensureFrontend(release, receipt, { sealed: true })
  return { release, receipt }
}

function nextVersion(versions, now = new Date(), occupiedVersions = []) {
  const prefix = `${now.getUTCFullYear()}.${now.getUTCMonth() + 1}.`
  let maximum = 0n
  for (const version of versions) {
    if (!version.startsWith(prefix) || !/^\d+$/.test(version.slice(prefix.length))) continue
    const counter = BigInt(version.slice(prefix.length))
    assert.ok(counter <= U64_MAX, 'Published release counter exceeds Cargo u64 range')
    if (counter > maximum) maximum = counter
  }
  const occupied = new Set(occupiedVersions)
  // Unauthenticated names can occupy a candidate, but cannot raise the max or
  // push publication through an unbounded number of attacker-created tags.
  for (let attempt = 0; attempt < 100; attempt++) {
    assert.ok(++maximum <= U64_MAX, 'No automatic version remains in this UTC month: Cargo u64 limit')
    const candidate = `${prefix}${maximum.toString()}`
    if (!occupied.has(candidate)) return candidate
  }
  assert.fail('Too many unauthenticated release/tag collisions; refusing automatic publication')
}

function selectVersion({ identity, crates, receipts, versions, occupiedVersions = [], now }) {
  const matches = receipts.filter((receipt) => receipt.automatic &&
    isDeepStrictEqual(receipt.identity, identity))
  assert.ok(matches.length <= 1, 'Multiple automatic reservations for one source identity')
  if (matches.length) return validateReceipt(matches[0], identity, crates).version
  return nextVersion(versions, now, occupiedVersions)
}

async function plan(context) {
  assert.equal(context.automatic, true, 'Receipt controller is only for automatic main publication')
  const { identity, crates } = context
  await context.assertCurrentMain()
  context.assertSigningKey()
  const releases = await context.releases()
  const receipts = []
  for (const release of releases) {
    const receipt = await readReleaseReceipt(context, release, identity)
    if (receipt) receipts.push(receipt)
  }
  assert.equal(new Set(receipts.map((receipt) => receipt.version)).size, receipts.length,
    'Multiple authenticated reservations for one version')
  const versions = [...await context.versions(crates), ...receipts.map((receipt) => receipt.version)]
  const occupiedVersions = [
    ...releases.map((release) => release.tag_name.replace(/^v/, '')),
    ...await context.tags()]
  const version = selectVersion({ ...context, releases, receipts, versions, occupiedVersions })
  const release = releases.find((entry) => entry.tag_name === `v${version}`)
  if (release) {
    assert.equal(release.target_commitish, identity.sourceRevision, 'Reserved release target commit changed')
    const receipt = validateReceipt(receipts.find((entry) => entry.version === version), identity, crates, version)
    assert.ok(release.draft || receipt.completed, 'Public release has incomplete provenance')
    await context.ensureTag(release, receipt)
    await context.ensureFrontend(release, receipt)
    return { receipt, release }
  }
  const receipt = { schemaVersion: 1, version, identity, crates,
    frontendBytes: context.frontendBytes, automatic: true, completed: false,
    ciRun: context.ciRun || null, packageChecksums: {},
    ...(context.publisherRunId ? { publisherRunId: context.publisherRunId } : {}),
    ...(context.validation ? { validation: context.validation } : {}) }
  // Reserve before uploading any crate. An uncertain GitHub write is recovered
  // by reading this exact tag on a rerun, never by allocating another version.
  const reserved = await context.reserve(receipt)
  await context.ensureTag(reserved, receipt)
  await context.ensureFrontend(reserved, receipt)
  return { receipt, release: reserved }
}

// This controller is copied alone by existing frozen/recovery installers.
// Keep observation self-contained, with only fixed phases/public identities.
const TIMING_PHASES = new Set([
  'publication', 'preflight', 'registry_frontier', 'crate', 'registry_lookup',
  'preparation', 'preparation_authority', 'verification_compile', 'package_creation',
  'retained_lookup', 'retained_read', 'retained_write', 'retained_readback',
  'receipt_persistence', 'upload', 'rate_limit_wait', 'registry_visibility',
  'registry_visibility_wait', 'archive_verification', 'archive_visibility',
  'archive_download', 'archive_check', 'archive_visibility_wait', 'cargo_publish',
  'completion_receipt', 'completion',
])

function createPublicationTiming({ crates, now = () => performance.now(),
  report = record => console.log(JSON.stringify(record)) } = {}) {
  const known = new Set((Array.isArray(crates) ? crates : []).filter(name =>
    typeof name === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(name)).slice(0, 256))
  const active = new AsyncLocalStorage()
  const clock = () => {
    try { const value = now(); return Number.isFinite(value) ? value : null }
    catch { return null }
  }
  const emit = record => { try { report(record) } catch { /* Observation cannot change publication. */ } }
  const round = value => value === null ? null : Math.round(value * 1000) / 1000

  function finish(node, parent, outcome, detail) {
    const end = clock()
    const elapsed = node.start === null || end === null ? null : Math.max(0, end - node.start)
    const self = elapsed === null ? null : Math.max(0, elapsed - node.children)
    if (parent && elapsed !== null) parent.children += elapsed
    if (self === null) node.state.unknown++
    else {
      const key = node.crate || ''
      let phases = node.state.totals.get(key)
      if (!phases) node.state.totals.set(key, phases = new Map())
      phases.set(node.phase, (phases.get(node.phase) || 0) + self)
    }
    const fields = {}
    for (const field of ['attempt', 'wait_seconds']) {
      if (Number.isSafeInteger(detail?.[field]) && detail[field] >= 0 && detail[field] <= 1200) {
        fields[field] = detail[field]
      }
    }
    emit({
      type: 'bamboo.crate_release.timing.v1', version: node.state.version,
      crate: node.crate, phase: node.phase, parent_phase: parent?.phase || null,
      outcome, elapsed_ms: round(elapsed), self_ms: round(self), ...fields,
    })
    return elapsed
  }

  function summary(state, elapsed, outcome) {
    const aggregate = new Map()
    const view = phases => {
      const entries = [...phases].sort(([a], [b]) => a.localeCompare(b))
      const dominant = entries.reduce((best, entry) =>
        !best || entry[1] > best[1] ? entry : best, null)
      return {
        measured_ms: round(entries.reduce((total, [, duration]) => total + duration, 0)),
        dominant_phase: dominant?.[0] || null,
        phases_ms: Object.fromEntries(entries.map(([phase, duration]) => [phase, round(duration)])),
      }
    }
    for (const [crate, phases] of state.totals) {
      for (const [phase, duration] of phases) aggregate.set(phase, (aggregate.get(phase) || 0) + duration)
      if (crate) emit({ type: 'bamboo.crate_release.summary.v1', version: state.version,
        crate, ...view(phases) })
    }
    emit({ type: 'bamboo.crate_release.summary.v1', version: state.version,
      crate: null, outcome, elapsed_ms: round(elapsed),
      unknown_timings: state.unknown, ...view(aggregate) })
  }

  return {
    async run(version, operation) {
      // Nested publication entry points share one observation, not two totals.
      if (active.getStore()) return operation()
      const state = { version: typeof version === 'string' && /^\d{4}\.\d{1,2}\.\d{1,20}$/.test(version)
        ? version : null, totals: new Map(), unknown: 0 }
      const root = { state, crate: null, phase: 'publication', start: clock(), children: 0 }
      return active.run(root, async () => {
        let outcome = 'ok'
        try { return await operation() }
        catch (error) { outcome = 'failed'; throw error }
        finally { summary(state, finish(root, null, outcome), outcome) }
      })
    },
    async span(crate, phase, operation, detail) {
      const parent = active.getStore()
      if (!parent) return operation()
      const node = { state: parent.state, crate: known.has(crate) ? crate : null,
        phase: TIMING_PHASES.has(phase) ? phase : 'publication', start: clock(), children: 0 }
      return active.run(node, async () => {
        let outcome = 'ok'
        try {
          const value = await operation()
          if (node.phase === 'upload' && value?.status !== 0) outcome = 'unconfirmed'
          return value
        } catch (error) { outcome = 'failed'; throw error }
        finally { finish(node, parent, outcome, detail) }
      })
    },
  }
}

function publicationTiming(context) {
  return context.timing || createPublicationTiming({ crates: context.crates })
}

async function publishCrates(context, release, receipt, timing = publicationTiming(context)) {
  return timing.run(receipt.version, async () => {
    await timing.span(null, 'preflight', async () => {
      assert.equal(context.automatic, true, 'Receipt controller is only for automatic main publication')
      await context.assertCurrentMain()
      context.assertSigningKey()
      context.verifyReceipt(receipt)
      validateReceipt(receipt, context.identity, context.crates)
      assert.equal(receipt.automatic, true, 'Manual history cannot authorize automatic receipt recovery')
      assert.equal(release.target_commitish, receipt.identity.sourceRevision)
      if (Object.hasOwn(receipt, 'uploadInterruption')) {
        assert.ok(context.cratePublisher, 'Only the original frozen publisher may resume an interrupted upload')
      }
      await assertAutomaticVersionOrder(context, release, receipt)
    })
    let publisher
    for (const crate of receipt.crates) {
      if (context.cratePublisher && !publisher &&
          (Object.hasOwn(receipt, 'uploadInterruption') || !receipt.packageChecksums[crate])) {
        const { env, read } = context.cratePublisher
        publisher = await timing.span(crate, 'preparation_authority', () =>
          assertCrateCompilationAllowed(receipt, env, read, release))
      }
      await timing.span(crate, 'crate', () => publishCrate(context, release, receipt, crate, timing, publisher))
    }
  })
}

async function publishCrate(context, release, receipt, crate, timing, publisher) {
  let existing = await timing.span(crate, 'registry_lookup', () => context.registry(crate, receipt.version))
  if (!existing) {
    if (receipt.uploadInterruption && receipt.packageChecksums[crate]) {
      assert.equal(crate, receipt.uploadInterruption.crate, 'Previously verified registry prefix disappeared')
    }
    const checksum = await timing.span(crate, 'preparation',
      () => context.package(crate, receipt.version, receipt.packageChecksums[crate], release, receipt))
    assert.match(checksum, DIGEST)
    if (receipt.packageChecksums[crate]) {
      assert.equal(checksum, receipt.packageChecksums[crate], `Previously reserved package bytes changed for ${crate}`)
    }
    delete receipt.uploadInterruption
    receipt.packageChecksums[crate] = checksum
    // Persist the exact package checksum before cargo can make the upload
    // irreversible, including a crash between upload and registry visibility.
    await timing.span(crate, 'receipt_persistence', () => context.saveReceipt(release, receipt))
    for (let attempt = 1; attempt <= 25; attempt++) {
      const result = await timing.span(crate, 'upload', () => context.cargoPublish(crate), { attempt })
      if (result.status === 0 || /already exists on crates.io index/i.test(result.output)) break
      if (publisher && result.output === 'crates.io upload transport or response validation failed') {
        const current = context.cratePublisher.read(`releases/${publisher.releaseId}`)
        context.verifyReceipt(receipt)
        assertDraftReservation(current, publisher.releaseId, receipt)
        receipt.uploadInterruption = uploadInterruption(receipt, publisher, crate)
        await timing.span(crate, 'receipt_persistence', () => context.saveReceipt(release, receipt))
        assert.fail(`Failed to publish ${crate}: ${result.output}`)
      }
      assert.ok(/429 Too Many Requests/i.test(result.output) && attempt < 25,
        `Failed to publish ${crate}: ${result.output}`)
      const advertised = result.output.match(/try again after ([A-Za-z0-9:, ]*GMT)/i)?.[1]
      const wait = advertised ? Math.ceil((Date.parse(advertised) - Date.now()) / 1000) + 10 : 120
      const seconds = Math.max(15, Math.min(1200, Number.isFinite(wait) ? wait : 120))
      await timing.span(crate, 'rate_limit_wait', () => context.wait(seconds), { attempt, wait_seconds: seconds })
    }
    await timing.span(crate, 'registry_visibility', async () => {
      for (let attempt = 0; attempt < 30 && !existing; attempt++) {
        existing = await timing.span(crate, 'registry_lookup', () => context.registry(crate, receipt.version))
        if (!existing) await timing.span(crate, 'registry_visibility_wait', () => context.wait(10))
      }
      assert.ok(existing, `Timed out waiting for ${crate}@${receipt.version}`)
    })
  }
  const expected = receipt.packageChecksums[crate]
  assert.ok(expected, `Existing ${crate}@${receipt.version} has no reserved package checksum`)
  assert.equal(existing.checksum, expected, `Registry checksum mismatch for ${crate}`)
  await timing.span(crate, 'archive_verification', () => context.verifyArchive(crate, receipt, expected))
}

async function publish(context, release, receipt) {
  const timing = publicationTiming(context)
  return timing.run(receipt.version, async () => {
    await publishCrates(context, release, receipt, timing)
    if (!receipt.completed || release.draft) {
      delete receipt.uploadInterruption
      receipt.completed = true
      await timing.span(null, 'completion_receipt', () => context.saveReceipt(release, receipt))
      await timing.span(null, 'completion', async () =>
        context.complete(release, receipt, await shouldMakeLatest(context, release, receipt)))
    }
  })
}

async function readReleaseReceipt(context, release, identity) {
  // Public target SHAs do not establish receipt relevance without authentication.
  let required = false
  let receipt
  try {
    receipt = await context.readReceipt(release, { required })
  } catch (error) {
    if (required || !(error instanceof assert.AssertionError || error instanceof SyntaxError || error instanceof RangeError)) throw error
    return null
  }
  if (!receipt) return null
  required ||= receipt.identity?.sourceRevision === identity.sourceRevision &&
    release.tag_name === `v${receipt.version}`
  try {
    assert.ok(receipt.identity && Array.isArray(receipt.crates), 'Invalid release receipt shape')
    validateReceipt(receipt, receipt.identity, receipt.crates)
    assert.equal(receipt.identity.repository, identity.repository)
    assert.match(receipt.identity.sourceRevision, SHA)
    assert.equal(release.target_commitish, receipt.identity.sourceRevision)
    assert.equal(release.tag_name, `v${receipt.version}`)
  } catch (error) {
    if (required) throw error
    return null
  }
  const allowMissing = !receipt.completed && Object.keys(receipt.packageChecksums).length === 0
  // Transport failures must propagate; only a successfully read, invalid tag
  // placement can be ignored for unrelated history.
  const source = await context.tagSource(receipt.version, { allowMissing })
  if ((allowMissing && source === null) || source === receipt.identity.sourceRevision) return receipt
  assert.ok(!required, 'Automatic release tag points to different source')
  return null
}

async function automaticReceipts(context, currentRelease, receipt) {
  context.assertSigningKey()
  const receipts = []
  for (const release of await context.releases()) {
    if (release.id === currentRelease.id) continue
    const previous = await readReleaseReceipt(context, release, receipt.identity)
    if (previous?.automatic) receipts.push({ release, receipt: previous })
  }
  return receipts
}

function compareAutomaticVersions(left, right) {
  const components = (version) => {
    assert.match(version, /^\d+\.\d+\.\d+$/, 'Automatic versions must be numeric')
    return version.split('.').map(BigInt)
  }
  const first = components(left)
  const second = components(right)
  const difference = first.findIndex((value, index) => value !== second[index])
  return difference < 0 ? 0 : first[difference] > second[difference] ? 1 : -1
}

async function assertAutomaticVersionOrder(context, release, receipt) {
  for (const { receipt: previous } of await automaticReceipts(context, release, receipt)) {
    if (previous.identity.sourceRevision !== receipt.identity.sourceRevision &&
        compareAutomaticVersions(receipt.version, previous.version) >= 0) {
      assert.ok(await context.isAncestor(previous.identity.sourceRevision, receipt.identity.sourceRevision),
        'Older or unproven main source cannot publish at or above a reserved newer source version')
    }
  }
  for (const previous of await context.registryFrontier()) {
    if (previous.sourceRevision !== receipt.identity.sourceRevision) {
      if (compareAutomaticVersions(receipt.version, previous.version) >= 0) {
        assert.ok(await context.isAncestor(previous.sourceRevision, receipt.identity.sourceRevision),
          'Older or unproven main source cannot overtake verified registry source')
      } else {
        assert.ok(!await context.isAncestor(previous.sourceRevision, receipt.identity.sourceRevision),
          'Newer main source cannot publish below verified registry version')
      }
    }
  }
}

async function shouldMakeLatest(context, currentRelease, receipt) {
  // A retry may finish after a newer main source. Release numbers describe
  // allocation time, so a late first attempt for old CI can have a larger one.
  const drafts = new Map()
  for (const { release, receipt: previous } of await automaticReceipts(context, currentRelease, receipt)) {
    if (release.draft && !previous.completed && !release.prerelease &&
        compareAutomaticVersions(previous.version, receipt.version) > 0) {
      drafts.set(previous.version, previous)
    }
    if (release.draft || release.prerelease || !previous.completed) continue
    if (previous.identity.sourceRevision === receipt.identity.sourceRevision) {
      if (compareAutomaticVersions(previous.version, receipt.version) > 0) return false
    } else if (!await context.isAncestor(previous.identity.sourceRevision, receipt.identity.sourceRevision)) {
      // Only a proven descendant can take latest from a completed auto source;
      // old recovery and divergent/rewritten history both retain the latest.
      return false
    }
  }
  // A later publisher may have uploaded some crates before failing. Only
  // discount the exact bytes covered by its signed, tag-bound draft. Cargo
  // publication order above always uses the unfiltered registry frontier.
  const pendingUpload = async ({ name, version, sourceRevision, checksum }) => {
    const draft = drafts.get(version)
    if (!draft || draft.identity.sourceRevision !== sourceRevision ||
        !Object.hasOwn(draft.packageChecksums, name) || draft.packageChecksums[name] !== checksum) return false
    return sourceRevision === receipt.identity.sourceRevision ||
      context.isAncestor(receipt.identity.sourceRevision, sourceRevision)
  }
  for (const previous of await context.registryFrontier(pendingUpload)) {
    if (previous.sourceRevision === receipt.identity.sourceRevision) {
      if (compareAutomaticVersions(previous.version, receipt.version) > 0) return false
    } else if (!await context.isAncestor(previous.sourceRevision, receipt.identity.sourceRevision)) return false
  }
  return true
}

function gitIsAncestor(ancestor, descendant, cwd) {
  for (const revision of [ancestor, descendant]) {
    assert.match(revision, SHA)
    const exists = spawnCommand(['git', 'cat-file', '-e', `${revision}^{commit}`], { cwd })
    if (exists.error) throw exists.error
    if (exists.status !== 0) command(['git', 'fetch', '--no-tags', 'origin', revision], { cwd })
  }
  const result = spawnCommand(['git', 'merge-base', '--is-ancestor', ancestor, descendant], { cwd })
  if (result.error) throw result.error
  assert.ok(result.status === 0 || result.status === 1, `Unable to compare release source ancestry: ${result.stderr}`)
  return result.status === 0
}

function childProcessEnv(args, env = process.env) {
  const githubAuth = new Set(['GH_TOKEN', 'GITHUB_TOKEN', 'GH_ENTERPRISE_TOKEN', 'GITHUB_ENTERPRISE_TOKEN'])
  return Object.fromEntries(Object.entries(env).filter(([name]) => {
    if (/^BAMBOO_RELEASE_/i.test(name)) return false
    if (/^(GH|GITHUB)_.*(TOKEN|PAT)/i.test(name)) return args[0] === 'gh' && githubAuth.has(name)
    if (/^CARGO_(REGISTRY_TOKEN|REGISTRIES_.*_TOKEN)$/i.test(name)) {
      return args[0] === 'cargo' && args[1] === 'publish' && name === 'CARGO_REGISTRY_TOKEN'
    }
    return true
  }))
}

function spawnCommand(args, options = {}) {
  return spawnSync(args[0], args.slice(1), { encoding: 'utf8', maxBuffer: 32 * 1024 * 1024, ...options,
    env: childProcessEnv(args, options.env || process.env) })
}

function command(args, options = {}) {
  const result = spawnCommand(args, options)
  if (result.error) throw result.error
  assert.equal(result.status, 0, `${args.join(' ')} failed: ${result.stderr || result.stdout}`)
  return result.stdout
}

function jsonCommand(args) { return JSON.parse(command(args)) }

function makePackagedCrateReader(readMetadata = jsonCommand) {
  let packageDirectory
  return (filename) => {
    packageDirectory ??= path.join(
      readMetadata(['cargo', 'metadata', '--format-version', '1', '--no-deps']).target_directory, 'package')
    return fs.readFileSync(path.join(packageDirectory, filename))
  }
}

function githubArgs(repository, route, payload, method = payload === undefined ? 'GET' : 'POST') {
  const args = ['gh', 'api', `repos/${repository}/${route}`]
  if (payload !== undefined) args.push('--method', method, '--input', '-')
  return args
}

function github(repository, route, payload, method, allowMissing = false) {
  const args = githubArgs(repository, route, payload, method)
  const result = spawnCommand(args, {
    input: payload === undefined ? undefined : JSON.stringify(payload) })
  if (result.error) throw result.error
  const parsed = result.stdout ? JSON.parse(result.stdout) : null
  if (allowMissing && result.status !== 0 && String(parsed?.status) === '404') return null
  assert.equal(result.status, 0, `GitHub request failed: ${result.stderr || result.stdout}`)
  return parsed
}

function receiptBody(receipt, notes = '') {
  const { repository, sourceRevision, frontend } = receipt.identity
  const frozen = receipt.validation?.kind === 'bamboo-frozen-dev-release/v1'
  return (notes ? notes + '\n\n' : '') + `${receipt.completed ? 'Published' : 'Reserved'} Bamboo ${receipt.version}.\n\n` +
    `Source: [${sourceRevision}](https://github.com/${repository}/commit/${sourceRevision})\n\n` +
    `Frontend: ${frontend.packageName}@${frontend.packageVersion}\n\n` +
    (receipt.ciRun ? `${frozen ? 'Feature CI' : 'Main publication CI'}: ${receipt.ciRun}\n\n` : '') +
    (frozen ? `Feature acceptance: PR #${receipt.validation.featurePr}, attempt ${receipt.validation.ciRun.run_attempt}, ` +
      `tested snapshot ${receipt.validation.validatedRevision}.\n\n` : receipt.validation ? `Full pre-merge acceptance: ${receipt.validation.premerge.url} ` +
      `(attempt ${receipt.validation.premerge.runAttempt}, tested snapshot ${receipt.validation.premerge.snapshotRevision}).\n\n` : '') +
    'Provenance binds the source, preserved frontend bytes and each crate checksum.\n\n' +
    `<!-- bamboo-release-provenance\n${JSON.stringify(receipt)}\n-->`
}

function releaseNotes(repository, source, releaseId, releases, read) {
  const limit = 100
  const candidates = releases.filter(release => release.id !== releaseId &&
    release.draft === false && release.prerelease === false && SHA.test(release.target_commitish) &&
    /^v\d+\.\d+\.\d+$/.test(release.tag_name) && Number.isFinite(Date.parse(release.published_at)))
  candidates.sort((left, right) => Date.parse(right.published_at) - Date.parse(left.published_at))

  const url = 'https://github.com/' + repository
  let history = url + '/commits/' + source
  let comparison
  for (const previous of candidates) {
    const base = previous.target_commitish
    const result = read('compare/' + base + '...' + source + '?per_page=' + limit)
    if (result?.behind_by === 0 && result.merge_base_commit?.sha === base) {
      comparison = result
      history = url + '/compare/' + base + '...' + source
      break
    }
  }
  const commits = comparison ? comparison.commits : read('commits?sha=' + source + '&per_page=' + limit)
  assert.ok(Array.isArray(commits) && commits.length <= limit, 'Invalid GitHub commit history for release notes')
  const groups = new Map([['新功能 / Features', []], ['修复 / Fixes', []], ['其他改动 / Other changes', []]])
  for (const { sha, commit, parents } of commits) {
    assert.match(sha, SHA)
    assert.ok(Array.isArray(parents) && typeof commit?.message === 'string', 'Invalid release note commit')
    if (parents.length > 1) continue
    const subject = commit.message.split(/\r?\n/, 1)[0].slice(0, 300) || 'Untitled commit'
    const text = subject.replace(/[&<>@]/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '@': '&#64;' }[char]))
      .replace(/[\\`*_[\]]/g, '\\$&')
    const heading = /^feat(?:\([^)]*\))?!?:/.test(subject) ? '新功能 / Features'
      : /^fix(?:\([^)]*\))?!?:/.test(subject) ? '修复 / Fixes' : '其他改动 / Other changes'
    groups.get(heading).push('- [`' + sha.slice(0, 8) + '`](' + url + '/commit/' + sha + ') ' + text)
  }
  const notes = ['## 改了什么 / What changed']
  for (const [heading, entries] of groups) {
    if (entries.length) notes.push('', '### ' + heading, '', ...entries)
  }
  if (comparison?.total_commits === 0) notes.push('', '本次发布沿用同一源码。 / This release uses the same source.')
  if (comparison ? comparison.total_commits > commits.length : commits.length === limit) {
    notes.push('', '更多提交见完整记录。 / See the full history for additional commits.')
  }
  notes.push('', '[完整 Git 提交记录 / Full Git history](' + history + ')')
  return notes.join('\n')
}

function readBodyReceipt(release) {
  const encoded = release.body?.match(/<!-- bamboo-release-provenance\n([^\n]+)\n-->/)?.[1]
  return encoded ? JSON.parse(encoded) : null
}

function frontendIdentity(packageName, packageVersion, manifest, lock) {
  assert.equal(manifest.frontend_version, packageVersion)
  assert.match(manifest.bundle_hash, /^sha256:[0-9a-f]{64}$/)
  // Staging timestamps and zip mtimes are deliberately outside the immutable
  // identity. The original packaged bytes are stored once as draft assets.
  return { packageName, packageVersion, bundleHash: manifest.bundle_hash,
    lock: packageName === '@bigduu/lotus-next' ? lock : null }
}

function verifyPackageArchive(bytes, receipt, name, expected, entry) {
  assert.equal(verifyRegistrySource(bytes, expected, entry), receipt.identity.sourceRevision,
    `Published ${name} source revision mismatch`)
  if (name === 'bamboo-server') {
    assert.equal(sha256(entry('frontend_package/frontend-manifest.json')), receipt.frontendBytes.manifestSha256)
    assert.equal(sha256(entry('frontend_package/lotus-frontend.zip')), receipt.frontendBytes.archiveSha256)
  }
}

function verifyRegistrySource(bytes, checksum, entry) {
  assert.match(checksum, DIGEST)
  assert.equal(sha256(bytes), checksum, 'Downloaded package checksum mismatch')
  const revision = JSON.parse(entry('.cargo_vcs_info.json').toString('utf8')).git?.sha1
  assert.match(revision, SHA, 'Registry archive has no valid source revision')
  return revision
}

function highestStableVersion(versions) {
  return versions.filter((version) => /^\d+\.\d+\.\d+$/.test(version))
    .reduce((highest, version) => highest === null || compareAutomaticVersions(version, highest) > 0 ? version : highest, null)
}

// A draft can mask a published version whose GitHub history was deleted.
// Walk back to the first non-draft proof for each crate, even across retries.
async function registryHead(versions, readProof, skip) {
  let version = highestStableVersion(versions)
  while (version !== null) {
    const proof = await readProof(version)
    if (!skip || !await skip(proof)) return proof
    versions = versions.filter(candidate => candidate !== version)
    version = highestStableVersion(versions)
  }
  return null
}

function verifyPreservedFrontend(staged, restored) {
  const semanticManifest = (bytes) => {
    const source = bytes.toString('utf8')
    const manifest = JSON.parse(source)
    assert.equal(source, `${JSON.stringify(manifest, null, 2)}\n`, 'Preserved frontend manifest must be canonical')
    assert.equal(new Date(manifest.built_at).toISOString(), manifest.built_at)
    const { built_at, ...semantic } = manifest
    return semantic
  }
  assert.deepEqual(semanticManifest(restored[0]), semanticManifest(staged[0]),
    'Preserved frontend manifest differs from the verified pinned package')
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'bamboo-release-frontend-'))
  try {
    for (const [prefix, bytes] of [['staged', staged], ['restored', restored]]) {
      fs.writeFileSync(path.join(directory, `${prefix}.json`), bytes[0])
      fs.writeFileSync(path.join(directory, `${prefix}.zip`), bytes[1])
    }
    command(['python3', path.join(__dirname, 'crate-release-frontend.py'), directory])
  } finally {
    fs.rmSync(directory, { recursive: true, force: true })
  }
}

async function preserveFrontend({ receipt, stagedBytes, assets, readAsset, verifyFiles, writeFiles, saveReceipt, upload, sealed = false }) {
  if (assets.every(Boolean)) {
    const bytes = await Promise.all(assets.map(readAsset))
    if (sha256(bytes[0]) === receipt.frontendBytes.manifestSha256 &&
        sha256(bytes[1]) === receipt.frontendBytes.archiveSha256) {
      await verifyFiles(bytes)
      await writeFiles(bytes)
      return
    }
  }
  assert.equal(sealed, false, 'Prepared release has lost or changed its sealed frontend assets')
  assert.deepEqual(receipt.packageChecksums, {}, 'Partial release has lost or changed its preserved frontend assets')
  // Only before the first package is reserved can interrupted initial asset
  // uploads adopt freshly staged bytes of the same verified immutable bundle.
  receipt.frontendBytes = stagedBytes
  await saveReceipt(receipt)
  await upload()
}

async function registryFetch(url, allowMissing = false, retryRead = read => read()) {
  const read = () => fetch(url, { headers: { 'User-Agent': 'bamboo-publish-crate/2.0 (+https://github.com/bigduu/Bamboo-agent)' } })
  const response = await retryRead(read)
  if (allowMissing && response.status === 404) return null
  assert.ok(response.ok, `Registry request failed (${response.status}): ${url}`)
  return response
}

async function waitForCargoArchive(name, version, read, wait) {
  // The crates.io API download redirect can become available before the
  // static path Cargo uses when the index's dl URL has no markers.
  const url = `https://static.crates.io/crates/${name}/${version}/download`
  for (let attempt = 1; attempt <= 60; attempt++) {
    const response = await read(url, true)
    if (response) return response
    if (attempt < 60) await wait(10)
  }
  throw new Error(`Timed out waiting for Cargo download: ${name}@${version} (${url})`)
}

// A successful queued run does not authorize publication after main advances.
// Re-read the fixed repository immediately before each external write; failures
// stop before the write. Historical recovery keeps its existing authority path.
async function assertCurrentMain(repository, sourceRevision, readBranch = () => github(repository, 'branches/main')) {
  assert.equal(repository, 'bigduu/Bamboo-agent')
  assert.match(sourceRevision, /^[0-9a-f]{40}$/)
  const branch = await readBranch()
  assert.equal(branch.name, 'main')
  assert.equal(branch.commit?.sha, sourceRevision, 'Publication source is no longer current main')
}

async function currentMainWrite(guard, write) {
  await guard()
  return write()
}

function assertDraftReservation(current, releaseId, receipt) {
  assert.equal(current.id, releaseId)
  assert.equal(current.draft, true)
  assert.equal(current.target_commitish, receipt.identity.sourceRevision)
  assert.equal(current.tag_name, `v${receipt.version}`)
  assert.deepEqual(readBodyReceipt(current), receipt, 'Signed reservation changed')
}

function uploadInterruption(receipt, publisher, crate) {
  const count = Object.keys(receipt.packageChecksums).length
  assert.ok(count > 0 && receipt.crates[count - 1] === crate &&
    receipt.crates.slice(0, count).every(name => Object.hasOwn(receipt.packageChecksums, name)),
    'Interrupted upload must end the exact reserved prefix')
  return { ...publisher, crate }
}

function assertCrateCompilationAllowed(receipt, env, read, release) {
  assert.equal(receipt.validation?.kind, 'bamboo-frozen-dev-release/v1')
  assertFrozenPublisherRun(receipt, env.GITHUB_RUN_ID, false)
  const runId = Number(env.GITHUB_RUN_ID), attempt = Number(env.GITHUB_RUN_ATTEMPT)
  assert.ok(Number.isSafeInteger(runId) && runId > 0 && Number.isSafeInteger(attempt) && attempt > 0)
  assert.match(env.GITHUB_SHA || '', SHA); assert.equal(env.GITHUB_WORKFLOW_SHA, env.GITHUB_SHA)
  let failedAttempt
  for (let prior = 1; prior < attempt; prior++) {
    const data = read(`actions/runs/${runId}/attempts/${prior}/jobs?per_page=100`)
    assert.equal(data.total_count, data.jobs.length, 'Incomplete prior crate jobs')
    const jobs = data.jobs.filter(job => job.name === 'Publish and verify the crate closure')
    assert.equal(jobs.length, 1, 'Missing or ambiguous prior crate publisher')
    const [job] = jobs
    for (const [key, value] of Object.entries({ run_id: runId, run_attempt: prior, head_sha: env.GITHUB_SHA, status: 'completed' })) {
      assert.equal(job[key], value, 'Unknown prior crate publisher: ' + key)
    }
    assert.ok(Array.isArray(job.steps), 'Missing prior crate steps')
    if (job.conclusion === 'skipped') { assert.equal(job.steps.length, 0); continue }
    const steps = job.steps.filter(step => step.name === 'Publish verified crates and complete the GitHub Release')
    assert.equal(steps.length, 1, 'Unknown prior crate compilation')
    assert.equal(steps[0].status, 'completed')
    if (steps[0].conclusion === 'skipped') continue
    assert.equal(job.conclusion, 'failure')
    assert.equal(steps[0].conclusion, 'failure')
    failedAttempt = prior
  }
  if (failedAttempt) assert.ok(release && receipt.uploadInterruption,
    'Prior crate compilation started; require its retained signed original and terminal upload checkpoint')
  if (!release) return
  assert.ok(Number.isSafeInteger(release.id) && release.id > 0 && !receipt.completed)
  assertDraftReservation(release, release.id, receipt)
  const publisher = { releaseId: release.id, workflowRevision: env.GITHUB_WORKFLOW_SHA,
    runId: env.GITHUB_RUN_ID, runAttempt: attempt }
  if (Object.hasOwn(receipt, 'uploadInterruption')) {
    assert.ok(failedAttempt && receipt.uploadInterruption, 'Missing failed crate publisher')
    assert.deepEqual(receipt.uploadInterruption, uploadInterruption(receipt,
      { ...publisher, runAttempt: failedAttempt }, receipt.uploadInterruption.crate), 'Wrong interrupted publisher')
  }
  return publisher
}

async function prepareFrozenCrateOriginal(expected, assets, { load, compile, persist }) {
  assert.ok(assets.length <= 1, 'Ambiguous retained crate original')
  let original
  if (expected) {
    assert.equal(assets.length, 1, 'Previously verified crate original is missing; do not rebuild')
    original = await load(assets[0])
    assert.equal(sha256(original.bytes), expected, 'Retained crate archive changed')
  } else {
    assert.equal(assets.length, 0, 'Unrecorded crate original needs explicit recovery')
    original = await compile()
    const stored = await persist(original)
    assert.equal(sha256(stored), sha256(original.bytes), 'Retained crate archive readback changed')
  }
  original.retained = true
  return original
}

function makeContext(env = process.env) {
  const repository = env.GITHUB_REPOSITORY
  assert.equal(repository, 'bigduu/Bamboo-agent')
  const sourceRevision = command(['git', 'rev-parse', 'HEAD']).trim()
  const event = JSON.parse(fs.readFileSync(env.GITHUB_EVENT_PATH, 'utf8'))
  const supplied = env.SOURCE_VALIDATION ? JSON.parse(env.SOURCE_VALIDATION) : undefined
  const validation = env.GITHUB_EVENT_NAME === 'workflow_dispatch'
    ? require('./release-source.cjs').authorizeFrozenRelease(env) : supplied
  if (env.GITHUB_EVENT_NAME === 'workflow_dispatch' && supplied) assert.deepEqual(supplied, validation)
  const automatic = validateSource({ eventName: env.GITHUB_EVENT_NAME, event, repository, sourceRevision,
    sourceTree: command(['git', 'rev-parse', 'HEAD^{tree}']).trim(), validation })
  const context = makeVerifiedContext({ ...env, ...(validation ? { SOURCE_VALIDATION: JSON.stringify(validation) } : {}) }, repository, sourceRevision, validation?.ciRun || event.workflow_run, automatic, true)
  if (validation) context.validation = validation
  return context
}

function makeRecoveryContext(env = process.env) {
  const source = command(['git', 'rev-parse', 'HEAD']).trim()
  const run = require('./crate-release-recover.cjs').authorize(env, undefined, source)
  return makeVerifiedContext(env, env.GITHUB_REPOSITORY, source, run, true)
}

function makeFrozenRecoveryContext(env = process.env, makeAuthority = require('./crate-release-frozen-recovery.cjs').makeAuthority) {
  const recovery = makeAuthority(env)
  assert.equal(command(['git', 'rev-parse', 'HEAD']).trim(), recovery.receipt.identity.sourceRevision)
  const context = makeVerifiedContext(env, env.GITHUB_REPOSITORY, recovery.receipt.identity.sourceRevision,
    recovery.receipt.validation.ciRun, true, true, recovery)
  context.validation = recovery.receipt.validation
  assert.deepEqual(context.identity, recovery.receipt.identity)
  assert.deepEqual(context.crates, recovery.receipt.crates)
  assert.deepEqual(context.frontendBytes, recovery.receipt.frontendBytes, 'Recovery must restore the original frontend bytes')
  return { context, recovery }
}

function makeVerifiedContext(env, repository, sourceRevision, run, automatic, requireCurrentMain = false, recovery) {
  assert.ok(env.CARGO_REGISTRY_TOKEN, 'Missing CARGO_REGISTRY_TOKEN')
  assertSigningConfiguration(env.BAMBOO_RELEASE_SIGNING_KEY, env.BAMBOO_RELEASE_SIGNING_KEY_SHA256)
  const frontendDirectory = 'crates/app/bamboo-server/frontend_package'
  const manifest = JSON.parse(fs.readFileSync(`${frontendDirectory}/frontend-manifest.json`, 'utf8'))
  const identity = { repository, sourceRevision, frontend: frontendIdentity(
    env.FRONTEND_PACKAGE, env.FRONTEND_VERSION, manifest,
    JSON.parse(fs.readFileSync('scripts/frontend-package-lock.json', 'utf8')),
  ) }
  const stagedFrontend = [fs.readFileSync(`${frontendDirectory}/frontend-manifest.json`),
    fs.readFileSync(`${frontendDirectory}/lotus-frontend.zip`)]
  const frontendBytes = {
    manifestSha256: sha256(stagedFrontend[0]),
    archiveSha256: sha256(stagedFrontend[1]),
  }
  assert.ok(['@bigduu/lotus-next', '@bigduu/lotus'].includes(identity.frontend.packageName))
  assertVersion(identity.frontend.packageVersion)
  const crates = command(['python3', 'scripts/compute-publish-order.py']).trim().split('\n')
  assert.ok(crates.length && crates.includes('bamboo-agent'))
  for (const crate of crates) assert.match(crate, /^[a-zA-Z0-9_-]+$/)
  assert.equal(new Set(crates).size, crates.length)
  const timing = createPublicationTiming({ crates })
  const directory = path.join(env.RUNNER_TEMP || os.tmpdir(), `bamboo-release-${env.GITHUB_RUN_ID}`)
  fs.mkdirSync(directory, { recursive: true })
  const receiptFile = path.join(directory, RECEIPT_NAME)
  const verifiedSources = new Map()
  const paginated = (route) => jsonCommand(['gh', 'api', '--paginate', '--slurp', `repos/${repository}/${route}`]).flat()
  const readRegistry = (url, allowMissing) => registryFetch(url, allowMissing, recovery?.retryRegistryRead)
  const registryVersions = async (name) => {
    const response = await readRegistry(`https://crates.io/api/v1/crates/${name}`, true)
    return response ? (await response.json()).versions.map((version) => version.num) : []
  }
  const downloadArchive = async (name, version, available) => {
    const response = available ?? await readRegistry(`https://crates.io/api/v1/crates/${name}/${version}/download`)
    const bytes = Buffer.from(await response.arrayBuffer())
    const archive = path.join(directory, `${name}-${version}.crate`)
    fs.writeFileSync(archive, bytes)
    return { bytes, entry: (file) => command(['tar', '-xOf', archive, `${name}-${version}/${file}`], { encoding: null }) }
  }
  const frozen = requireCurrentMain && env.GITHUB_EVENT_NAME === 'workflow_dispatch'
  if (frozen) assert.match(env.GITHUB_RUN_ID || '', /^[1-9][0-9]*$/)
  const originals = new Map()
  const readPackagedCrate = makePackagedCrateReader()
  const guard = recovery ? () => recovery.guard() : requireCurrentMain ? frozen
    ? () => require('./release-source.cjs').frozenGuard(JSON.parse(env.SOURCE_VALIDATION), env)
    : () => assertCurrentMain(repository, sourceRevision) : async () => {}
  const write = (action) => currentMainWrite(guard, action)
  const { GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT, GITHUB_SHA, GITHUB_WORKFLOW_SHA } = env
  const context = { automatic, identity, frontendBytes, crates, receiptFile, timing,
    ...(frozen ? { publisherRunId: recovery ? recovery.receipt.publisherRunId : env.GITHUB_RUN_ID } : {}),
    ...(frozen && !recovery ? { cratePublisher: {
      env: { GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT, GITHUB_SHA, GITHUB_WORKFLOW_SHA },
      read: route => github(repository, route),
    } } : {}),
    assertCurrentMain: guard,
    ciRun: run.html_url,
    releases: async () => paginated('releases?per_page=100'),
    tags: async () => paginated('tags?per_page=100').map((tag) => tag.name.replace(/^v/, '')),
    versions: async (names) => {
      const versions = []
      for (const name of names) {
        versions.push(...await registryVersions(name))
      }
      return versions
    },
    registryFrontier: async (skip) => timing.span(null, 'registry_frontier', async () => {
      const frontier = []
      // Refresh each list at both publication boundaries. Only immutable
      // archive/version/checksum proofs are cached, never a moving latest.
      for (const name of crates) {
        const head = await registryHead(await registryVersions(name), async version => {
          const metadata = await context.registry(name, version)
          assert.ok(metadata, 'Registry frontier version disappeared')
          const key = `${name}@${version}:${metadata.checksum}`
          if (!verifiedSources.has(key)) {
            const { bytes, entry } = await downloadArchive(name, version)
            verifiedSources.set(key, verifyRegistrySource(bytes, metadata.checksum, entry))
          }
          return { name, version, checksum: metadata.checksum, sourceRevision: verifiedSources.get(key) }
        }, skip)
        if (head) frontier.push(head)
      }
      return frontier
    }),
    readReceipt: async (release, options) => readAuthenticatedReceipt(release, env.BAMBOO_RELEASE_SIGNING_KEY, options),
    verifyReceipt: (receipt) => authenticateReceipt(receipt, env.BAMBOO_RELEASE_SIGNING_KEY),
    assertSigningKey: () => assertSigningConfiguration(env.BAMBOO_RELEASE_SIGNING_KEY, env.BAMBOO_RELEASE_SIGNING_KEY_SHA256),
    isAncestor: async (ancestor, descendant) => gitIsAncestor(ancestor, descendant),
    tagSource: async (version, { allowMissing = false } = {}) => {
      const tag = github(repository, `git/ref/tags/v${assertVersion(version)}`, undefined, undefined, allowMissing)
      if (!tag) return null
      return tag.object?.type === 'commit' ? tag.object.sha : undefined
    },
    reserve: async (receipt) => write(() => github(repository, 'releases', {
      tag_name: `v${receipt.version}`, target_commitish: sourceRevision,
      name: `Bamboo v${receipt.version}`, draft: true,
      body: receiptBody(signReceipt(receipt, env.BAMBOO_RELEASE_SIGNING_KEY)),
    })),
    ensureTag: async (_release, receipt) => {
      const ref = `tags/v${receipt.version}`
      let tag = github(repository, `git/ref/${ref}`, undefined, undefined, true)
      // Tag creation checks repository/workflow write authority before the
      // first crates.io upload. Queued historical source must never discover
      // a release-token permission failure only after publishing all crates.
      if (!tag) tag = await write(() => github(repository, 'git/refs', { ref: `refs/${ref}`, sha: sourceRevision }))
      assert.equal(tag.object.type, 'commit', 'Reserved release tag must be a direct commit ref')
      assert.equal(tag.object.sha, sourceRevision, 'Reserved release tag points to different source')
    },
    saveReceipt: async (release, receipt) => {
      if (recovery) recovery.prepareSave(receipt)
      signReceipt(receipt, env.BAMBOO_RELEASE_SIGNING_KEY)
      fs.writeFileSync(receiptFile, `${JSON.stringify(receipt, null, 2)}\n`)
      await write(() => github(repository, `releases/${release.id}`, { tag_name: `v${receipt.version}`, body: receiptBody(receipt) }, 'PATCH'))
      if (recovery) recovery.readback(receipt)
    },
    ensureFrontend: async (release, receipt, { sealed = false } = {}) => {
      const current = github(repository, `releases/${release.id}`)
      const names = ['frontend-manifest.json', 'lotus-frontend.zip']
      const assets = names.map((name) => current.assets.find((asset) => asset.name === name))
      await preserveFrontend({ receipt, stagedBytes: frontendBytes, assets, sealed,
        readAsset: async (asset) => command(['gh', 'api', `repos/${repository}/releases/assets/${asset.id}`,
          '-H', 'Accept: application/octet-stream'], { encoding: null }),
        verifyFiles: async (bytes) => verifyPreservedFrontend(stagedFrontend, bytes),
        writeFiles: async (bytes) => bytes.forEach((content, index) => fs.writeFileSync(path.join(frontendDirectory, names[index]), content)),
        saveReceipt: async () => context.saveReceipt(release, receipt),
        upload: async () => write(() => command(['gh', 'release', 'upload', `v${receipt.version}`,
          ...names.map((name) => path.join(frontendDirectory, name)), '--clobber', '--repo', repository])),
      })
    },
    registry: async (name, version) => {
      const response = await readRegistry(`https://crates.io/api/v1/crates/${name}/${version}`, true)
      return response ? (await response.json()).version : null
    },
    package: async (name, version, expected, release, receipt) => {
      const filename = `${name}-${version}.crate`
      if (frozen) {
        const current = await timing.span(name, 'retained_lookup', () => github(repository, 'releases/' + release.id))
        if (!recovery) assertDraftReservation(current, release.id, receipt)
        const assets = current.assets.filter(asset => asset.name === filename), file = path.join(directory, filename)
        const seal = bytes => {
          const metadata = require('./release-cargo-upload.cjs').describeArchive(bytes, name, version)
          fs.writeFileSync(file, bytes, { flag: 'wx' })
          if (recovery) recovery.verifyOriginal(name, bytes, file)
          return { bytes, metadata, file, tag: release.tag_name, releaseId: release.id }
        }
        const original = await prepareFrozenCrateOriginal(expected, assets, {
          load: asset => timing.span(name, 'retained_read', () => seal(command(['gh', 'api', 'repos/' + repository + '/releases/assets/' + asset.id,
            '-H', 'Accept: application/octet-stream'], { encoding: null, maxBuffer: 64 * 1024 * 1024,
            ...(recovery ? { timeout: 120000 } : {}) }))),
          compile: async () => {
            const reservation = authenticateReceipt(readBodyReceipt(current), env.BAMBOO_RELEASE_SIGNING_KEY)
            validateReceipt(reservation, identity, crates, version)
            assert.equal(reservation.packageChecksums[name], expected, 'Crate checksum advanced; reread the signed reservation')
            if (recovery) await timing.span(name, 'preparation_authority', () =>
              recovery.beforeCompile(name, reservation, context))
            assert.ok(!fs.existsSync(file), 'Unexplained crate original in scratch; do not rebuild')
            await timing.span(name, 'verification_compile', () =>
              command(['cargo', 'package', '--locked', '--allow-dirty', '-p', name])) // One isolated verification compile.
            return seal(readPackagedCrate(filename))
          },
          persist: async original => {
            await timing.span(name, 'retained_write', () =>
              write(() => command(['gh', 'release', 'upload', original.tag, original.file, '--repo', repository])))
            return timing.span(name, 'retained_readback', () => {
              const matches = github(repository, 'releases/' + release.id).assets.filter(asset => asset.name === filename)
              assert.equal(matches.length, 1, 'Retained crate original did not become visible')
              return command(['gh', 'api', 'repos/' + repository + '/releases/assets/' + matches[0].id,
                '-H', 'Accept: application/octet-stream'], { encoding: null, maxBuffer: 64 * 1024 * 1024,
                ...(recovery ? { timeout: 120000 } : {}) })
            })
          },
        })
        originals.set(name, original)
        return sha256(original.bytes)
      }
      await timing.span(name, 'package_creation', () =>
        command(['cargo', 'package', '--locked', '--allow-dirty', '--no-verify', '-p', name]))
      return sha256(readPackagedCrate(filename))
    },
    cargoPublish: async (name) => {
      if (frozen) {
        const original = originals.get(name); assert.ok(original, 'Require the original verified crate Buffer')
        assert.equal(original.retained, true, 'Crate original must be retained before checksum reservation/upload')
        return write(() => require('./release-cargo-upload.cjs').uploadArchive(original.bytes, original.metadata, env.CARGO_REGISTRY_TOKEN,
          recovery ? { fetchImpl: recovery.uploadFetch } : {}))
      }
      const result = await timing.span(name, 'cargo_publish', () => write(() => spawnCommand(['cargo', 'publish', '--locked', '--allow-dirty', '-p', name], {
        encoding: 'utf8', maxBuffer: 32 * 1024 * 1024,
      })))
      if (result.error) throw result.error
      const output = `${result.stdout || ''}${result.stderr || ''}`
      process.stdout.write(output)
      return { status: result.status, output }
    },
    verifyArchive: async (name, receipt, checksum) => {
      const available = frozen && (!recovery || recovery.verifyCargoDownload)
        ? await timing.span(name, 'archive_visibility', () =>
          waitForCargoArchive(name, receipt.version, readRegistry,
            seconds => timing.span(name, 'archive_visibility_wait', () => context.wait(seconds))))
        : undefined
      const { bytes, entry } = await timing.span(name, 'archive_download', () =>
        downloadArchive(name, receipt.version, available))
      await timing.span(name, 'archive_check', () => verifyPackageArchive(bytes, receipt, name, checksum, entry))
    },
    wait: async (seconds) => new Promise((resolve) => setTimeout(resolve, seconds * 1000)),
    complete: async (release, receipt, makeLatest) => {
      const notes = frozen && !recovery
        ? releaseNotes(repository, sourceRevision, release.id, await context.releases(), route => github(repository, route, undefined, 'GET', true))
        : ''
      const body = receiptBody(receipt, notes)
      await write(() => command(['gh', 'release', 'upload', `v${receipt.version}`, receiptFile, '--clobber', '--repo', repository]))
      const published = await write(() => github(repository, `releases/${release.id}`, {
        tag_name: `v${receipt.version}`, draft: false, make_latest: makeLatest ? 'true' : 'false', body,
      }, 'PATCH'))
      if (notes) assert.ok(published.body === body, 'Published release notes differ from the generated body')
      return published
    },
  }
  return context
}

async function main() {
  const context = makeContext()
  if (process.argv[2] === 'plan') {
    const result = await plan(context)
    const version = result.receipt.version
    fs.writeFileSync(context.receiptFile, `${JSON.stringify(result.receipt, null, 2)}\n`)
    context.verifyReceipt(result.receipt)
    const identity = preparationIdentity(context, version)
    const prepared = createPreparation(result, identity, Number(process.env.BAMBOO_EXECUTABLE_CONTRACT_VERSION))
    const output = JSON.stringify(prepared)
    assert.ok(Buffer.byteLength(output) <= 64 * 1024, 'Release preparation exceeds its job-output bound')
    const originalExecutables = context.validation?.kind === 'bamboo-frozen-dev-release/v1'
      && require('./sidecar-release.cjs').completedNativeOriginals(result.release, identity, process.env.BAMBOO_RELEASE_SIGNING_KEY)
    if (context.validation?.kind === 'bamboo-frozen-dev-release/v1') {
      assertFrozenPublisherRun(result.receipt, process.env.GITHUB_RUN_ID, originalExecutables)
    }
    fs.appendFileSync(process.env.GITHUB_OUTPUT, `version=${version}\nreceipt_file=${context.receiptFile}\nprepared_release=${output}\noriginal_executables=${originalExecutables}\n`)
    console.log(`Resolved exact release: ${version}`)
  } else if (process.argv[2] === 'resume') {
    const prepared = JSON.parse(process.env.PREPARED_RELEASE)
    const result = await resumePrepared(context, prepared, preparationIdentity(context, process.env.TARGET_VERSION),
      Number(process.env.BAMBOO_EXECUTABLE_CONTRACT_VERSION))
    fs.writeFileSync(context.receiptFile, `${JSON.stringify(result.receipt, null, 2)}\n`)
  } else {
    assert.equal(process.argv[2], 'publish')
    const receipt = JSON.parse(fs.readFileSync(context.receiptFile, 'utf8'))
    const release = (await context.releases()).find((entry) => entry.tag_name === `v${receipt.version}`)
    assert.ok(release, 'Reserved draft Release disappeared')
    await publish(context, release, receipt)
  }
}

function assertFrozenPublisherRun(receipt, runId, complete) {
  assert.match(receipt.publisherRunId || '', /^[1-9][0-9]*$/)
  assert.ok(complete || receipt.publisherRunId === runId,
    'Native checkpoint is incomplete; rerun failed jobs of original publisher run ' + receipt.publisherRunId)
}

function preparationIdentity(context, version, env = process.env) {
  return { ...context.identity, version, sourceTree: command(['git', 'rev-parse', 'HEAD^{tree}']).trim(),
    workflowRevision: env.GITHUB_WORKFLOW_SHA, runId: env.GITHUB_RUN_ID, runAttempt: Number(env.GITHUB_RUN_ATTEMPT),
    ciRun: context.ciRun, ...(context.validation ? { validation: context.validation } : {}) }
}

module.exports = { assertVersion, assertManualVersion, validateSource, validateReceipt, nextVersion, selectVersion,
  plan, publish, publishCrates, makeContext, makeRecoveryContext, makeFrozenRecoveryContext, assertCurrentMain, currentMainWrite, sha256, githubArgs, receiptBody, readBodyReceipt, releaseNotes,
  frontendIdentity, verifyPackageArchive, waitForCargoArchive, preserveFrontend, verifyPreservedFrontend, shouldMakeLatest, gitIsAncestor,
  canonicalJson, signReceipt, authenticateReceipt, readAuthenticatedReceipt, assertSigningKey, assertSigningConfiguration,
  verifyRegistrySource, highestStableVersion, registryHead, spawnCommand, command, createPreparation, validatePreparation, resumePrepared,
  assertAdmissionCompatibility, assertFrozenPublisherRun, assertCrateCompilationAllowed, prepareFrozenCrateOriginal,
  makePackagedCrateReader, createPublicationTiming }
if (require.main === module) main().catch((error) => { console.error(error); process.exitCode = 1 })
