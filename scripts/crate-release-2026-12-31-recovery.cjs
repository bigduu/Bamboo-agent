#!/usr/bin/env node
// The first 27 crates were published. The signed draft retains bamboo-server.
// Only the three packages after bamboo-server may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.31',
  source: '48a3e7bb84eca213ac03ef9c85c0ba7a77edf1c0',
  tree: '11bf123ab1a7a3dd95eb8e8ad89bd3d51c3d2c13',
  runId: 50952610562,
  workflowId: 242748806,
  suiteId: 137660875486,
  releaseId: 492149010,
  featurePr: 4608,
  featureRunId: 50948542709,
  jobId: 157296451879,
  logSha256: 'a691443aca953f7fa941ab488e4ef7c686ccbc4441322b5863b5ba9b9e29e7c0',
  logBytes: 276021,
  baselineSha256: '3564a50c5312e4f81b36f6f33f8c57105103d01d30e3ee98e8535c9df19c2fdf',
  checksumsSha256: '0010f8d3cf3927cff06c8218686428fddffd1be37299291f459ff64539116fb6',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [157295440806, 'automatic', 'success'],
    [157296451879, 'Publish and verify the crate closure', 'failure'],
    [157296451990, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [157296451991, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [157296452029, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [157296452034, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [157296452087, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [157323681787, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17502008227, 'bamboo-prepared-frontend-attempt-1', 4441600, '5eb2772b98b1a960c7dbbc8f8784dae5d3af6f340d9bbd3f2903b58ac4ce62aa'],
  [17503373956, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 74216304, '75bb520c1b9bb5ea88c183c949c4807bfa72607bf617c144b12652e48003de7d'],
  [17503504245, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 92688260, '06b5c2a3a835a7d821ab47cd04c61f446b53b693ac7ab863909ca7455378b690'],
  [17504093014, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 100885757, 'b9aa61160b31aa4ed3dbc394047391fbfb3aaa5f420257ce0425d9bf3924fd82'],
  [17504227800, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 96274529, 'fa19b25db94db1691fb0e99bdd56c96f55fe7dd28790aeb8019877b03d2250eb'],
  [17504842667, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 78139998, '323bf966ff2fe08579595a39c0de70627cb44e22b893e7c810219bf3fbc0098e'],
])
const WORKFLOW = 'recover-crate-2026-12-31.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261231', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
