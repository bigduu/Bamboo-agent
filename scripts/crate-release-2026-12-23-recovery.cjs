#!/usr/bin/env node
// The first 27 crates were published. The signed draft retains bamboo-server.
// Only the three packages after bamboo-server may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.23',
  source: '2bd231b9bded313a3817640e70b82b6dc8451597',
  tree: '0c530ba635b009c66277fc433ec98372369cd089',
  runId: 50097290287,
  workflowId: 242748806,
  suiteId: 135401615085,
  releaseId: 486657532,
  featurePr: 4267,
  featureRunId: 50088017431,
  jobId: 154464584427,
  logSha256: '57f867cd6aca41e3df20399531407d9315f5f95c200a41d8f586673cdb0a0a48',
  logBytes: 155892,
  baselineSha256: '0f4ddfd7a8126aa2736c78b77e60c62e1e12f1dea591c67a39577fcd0687e856',
  checksumsSha256: '85777bf492e642f18456d1f58f51acb7bca3335ba12758edd9dc3b49ef3c9b78',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [154459255591, 'automatic', 'success'],
    [154464584427, 'Publish and verify the crate closure', 'failure'],
    [154464584767, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [154464584778, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [154464584861, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [154464585030, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [154464585232, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [154509519538, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17135953572, 'bamboo-prepared-frontend-attempt-1', 4436333, 'b437b03e44e8d5c820ae4fd96dcd46cd0742251c5a6d3dac4449eecaedef1d5f'],
  [17138388283, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 90996071, '8c7d1e10e7a24c8cc379c2b72e5915db5200ef32a032ec40206a9b1592ddc2e1'],
  [17138931416, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 98810972, '418fe0bf34e3be6b8dea52b3515f857a05e164d46854834ec526b06b93c0b836'],
  [17139694840, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 73190669, '136f2ac77d8729d95cf2e346195d5d7757c317642addfc17999092e2631aa45d'],
  [17139938575, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 94185896, 'c7fff4285ed377352c3d11b6c4d91af5f13ce0ab09201bda1206613de385aff0'],
  [17141357116, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 76975479, '77f2d9f395210dba5b9f6e7f8c887401aa16ba927c4e73f809b2fb32f6a9b966'],
])
const WORKFLOW = 'recover-crate-2026-12-23.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261223', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
