#!/usr/bin/env node
// The first 25 crates were published. The signed draft retains bamboo-server-tools.
// Only the five packages after bamboo-server-tools may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.33',
  source: '34a0ef41367ff18c4c8f3d550c60b4e08e17e872',
  tree: '2e5d3514228e59f9eec64db766c28ad34061b7cf',
  runId: 51275102132,
  workflowId: 242748806,
  suiteId: 138538013725,
  releaseId: 494179980,
  featurePr: 4695,
  featureRunId: 51265265766,
  jobId: 158391410681,
  logSha256: '80152a064bbf6d1002755857d0d6fda41e70915fe6c1d2549407917ae3fbc286',
  logBytes: 265892,
  baselineSha256: 'e9a37faf7eafdb67ec01d17290a358852afb0cb7cb2c3c0a76f75cb856ac0a6a',
  checksumsSha256: '087b5706e5123cba329d51d8dd2f8de5f26cda65bde7c29d82f15350d7f1d51c',
})
const TAIL = Object.freeze(['bamboo-sdk', 'bamboo-server', 'bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [158388945247, 'automatic', 'success'],
    [158391410681, 'Publish and verify the crate closure', 'failure'],
    [158391410694, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [158391410706, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [158391410723, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [158391410727, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [158391410768, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [158424144458, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17637769989, 'bamboo-prepared-frontend-attempt-1', 4441619, '69bc4d32edb0f26594065c12d012204b6d46268b0049df84c578b665cd89ac8a'],
  [17639028352, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 93962300, '2e821f6c056959563b9f8bb30777d60d3d6ead6797e2897e77eeb3b0e61f0087'],
  [17639438531, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 75133664, 'e95a387709ca7b09d4cf77be483c536a5fba3ad0d9709fe1c17bb2efc5c7952c'],
  [17639961778, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 102315502, '61dce02da9bea088fee1b8d428ee81f5b1e1c0bb96991b60f2a58522ade911f4'],
  [17640161948, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 79067129, 'f71ec70d089fae7196f1d8472504a2e04b87e328c0829c26e5a0f04f8b61640d'],
  [17640357303, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 97506581, 'fd40921cf1e7dac0295dbdf9ad929b55249b4e56e0aac307e9dcdd9cfc4d538a'],
])
const WORKFLOW = 'recover-crate-2026-12-33.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261233', workflow: WORKFLOW, publishedPrefix: 25,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
