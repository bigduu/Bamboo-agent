#!/usr/bin/env node
// The bamboo-server upload failed after its signed original was retained.
// Require all 27 earlier publications and reuse the server archive verbatim.
// Windows ARM64 remains with the original publisher after crate recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.26',
  source: 'eea0a0c4220fe6ea25af52d642d4fe02957223d3',
  publisherController: 'eea0a0c4220fe6ea25af52d642d4fe02957223d3',
  tree: '02908379f53f4e9eb009676e4121a6e15721e3d0',
  runId: 50580025264,
  workflowId: 242748806,
  suiteId: 136679734908,
  releaseId: 489701394,
  featurePr: 4468,
  featureRunId: 50578178044,
  jobId: 156072073599,
  logSha256: 'c4c9d502adc531204cff7bb506ee8f587bdf8107389e77f98366ab6e5a7aa0c9',
  logBytes: 155432,
  baselineSha256: '54e1c61494cac6e0b416c0803f4b0a8487b4320da9a68f94ef3b617ac90f6b3b',
  checksumsSha256: 'ee0ea1aa61f1df51a385e7b22327413d4e212037abb4b25074398528081dddad',
})
const TAIL = Object.freeze([
  'bamboo-client-core',
  'bamboo-tui',
  'bamboo-agent',
])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [156070904619, 'automatic', 'success'],
    [156072073599, 'Publish and verify the crate closure', 'failure'],
    [156072073663, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [156072073682, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [156072073692, 'Complete executable (aarch64-pc-windows-msvc)', 'failure'],
    [156072073717, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [156072073720, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [156088249147, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17347805266, 'bamboo-prepared-frontend-attempt-1', 4441631, 'f0b13679704d2b602585b4bd1d69d9bac373ff25394e6cd5b0e6f3dcd4fbb211'],
  [17347503061, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 100606742, '93dd7911ec2b777f02a73bc751f888a60ac8b85c2de38a0fb72b827ec70a9b7a'],
  [17348027393, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 92358536, '7df1b1f7ddfa3bfbf75803a7cc5596b884892ae839304e908538ec02c5a98d8b'],
  [17348456240, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 77761217, '3b8410dc70e5c43f4e2afd4d4a4bfe6f475e2881575e1cd19369bceda6b4a8d4'],
  [17348711294, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 95791922, 'f32776be1da3aa90e64050cbeb16ea6aa8b2126b5010c0d46e80d2e8c13d0f41'],
])
const WORKFLOW = 'recover-crate-2026-12-26.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261226', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
