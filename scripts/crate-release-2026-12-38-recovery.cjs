#!/usr/bin/env node
// Cargo could not resolve the freshly published bamboo-llm while preparing
// bamboo-hooks. No hooks archive was produced. Keep all 12 earlier originals.
const assert = require('node:assert/strict')
const { createFrozenRecovery, retryRegistryRead, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.38',
  source: 'c4427bacf81063e2447175d043c1ef9c5af987c5',
  tree: '26c261a2f4aaff95d228cdf340733f80aedb1206',
  runId: 52125353172,
  workflowId: 242748806,
  suiteId: 140931907652,
  releaseId: 499664341,
  featurePr: 5126,
  featureRunId: 52118882464,
  jobId: 161181521204,
  logSha256: 'b388a8dd1e109eef55e22aa80fd2c3af713d59d467ee9456d3408c40da0792c3',
  logBytes: 209563,
  baselineSha256: 'd4d51d7439b61e88a5c150b291873d0b117f55d7127a4e3f280ff4708e1198a8',
  checksumsSha256: '90b87a0667d2e250b193f8054dfc6f26e4190aa9d8fa370315d00db5befb357b',
})
const TAIL = Object.freeze([
  'bamboo-hooks',
  'bamboo-mcp',
  'bamboo-memory',
  'bamboo-metrics',
  'bamboo-permission',
  'bamboo-tickets',
  'bamboo-orchestration',
  'bamboo-skills',
  'bamboo-storage',
  'bamboo-tools',
  'bamboo-engine',
  'bamboo-notification',
  'bamboo-projects',
  'bamboo-server-tools',
  'bamboo-sdk',
  'bamboo-server',
  'bamboo-client-core',
  'bamboo-tui',
  'bamboo-agent',
])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [161179526898, 'automatic', 'success'],
    [161181521204, 'Publish and verify the crate closure', 'failure'],
    [161181521240, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [161181521259, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [161181521271, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [161181521372, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [161181521382, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [161194376610, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17982886862, 'bamboo-prepared-frontend-attempt-1', 4441600, '04ebfe93d5c6a88c96097dee05b532b6c2da787e4aee5a31a604bd2bd303da61'],
  [17983214430, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 98477931, '26daa997482b5d7db25205d14cdf732d48916786e816cc00c8d32f7b656311c8'],
  [17983246756, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 103400456, '0bc12c6d36c1154f6f989ffcc8927d5681102fd6f0f6829df5dc268d048608fd'],
  [17983431639, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 95084873, '4a52ede68c61677dffe9d8e1546a243c3040fa3c8af2adf7ae54be50422e4acc'],
  [17983822289, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 76867624, '8592dd24356c63bf17d60ce3c2c517c45b6604b98c50c8121b3063f23370de6e'],
  [17984056959, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 80121221, 'c6df28a102ba496e54df41eb943fcc2e9e924955c0a82447b72752aa54029659'],
])
const WORKFLOW = 'recover-crate-2026-12-38.yml'

async function confirmIndex(name, checksum, read = fetch, wait = ms => new Promise(resolve => setTimeout(resolve, ms))) {
  assert.match(name, /^bamboo-[a-z0-9-]+$/)
  for (let attempt = 0; attempt < 20; attempt++) {
    if (attempt) await wait(15000)
    const response = await retryRegistryRead(() => read('https://index.crates.io/ba/mb/' + name,
      { redirect: 'error', signal: AbortSignal.timeout(30000) }), wait, true)
    assert.equal(response.status, 200, 'Cannot read the Cargo index for ' + name)
    const rows = (await response.text()).trim().split('\n').map(line => JSON.parse(line))
      .filter(row => row.vers === TARGET.version)
    if (!rows.length) continue
    assert.equal(rows.length, 1)
    assert.equal(rows[0].name, name)
    assert.equal(rows[0].yanked, false)
    assert.equal(rows[0].cksum, checksum)
    return
  }
  throw new Error('Cargo index still lacks ' + name + '@' + TARGET.version)
}

const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261238', workflow: WORKFLOW, publishedPrefix: 12,
  retryRegistry: true, verifyCargoDownload: true, confirmIndex,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, confirmIndex, ...controller }
if (require.main === module) runRecoveryCli(controller)
