#!/usr/bin/env node
// The first 27 crates were published. The signed draft retains bamboo-server.
// Only the three packages after bamboo-server may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.24',
  source: '6bbae61acd7a22ff07472311b3d9a3af3269ee44',
  tree: 'aa7d7152b5bb8a592c32d37f51fd838ab0a17228',
  runId: 50287255358,
  workflowId: 242748806,
  suiteId: 135902360320,
  releaseId: 487806407,
  featurePr: 4339,
  featureRunId: 50273864871,
  jobId: 155109853482,
  logSha256: '7a33ec717b35aa1637907de2d041a8e467551c142bac1380a3454eb423a01fb8',
  logBytes: 155879,
  baselineSha256: '430d68ec292f2da1c4f68bdacb84ed61272b9842e65fe4c89ff409822f4a47ca',
  checksumsSha256: 'cfc1dae54d1a4db320da0266d4a3c0626c599018cd44e0a64fc2fb8febeeaec1',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [155108202283, 'automatic', 'success'],
    [155109853453, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [155109853456, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [155109853482, 'Publish and verify the crate closure', 'failure'],
    [155109853526, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [155109853692, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [155109853825, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [155139639469, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17222865694, 'bamboo-prepared-frontend-attempt-1', 4441601, '55adaede9735c6e0991cb32119bee9c6cd7521623b1436ec26ae8ba0a7f39591'],
  [17221634512, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 98977425, '49c5fb8ce2d60b8eab8d3b5b816a7a72699907ceee56954aa1eabd245adcb0a8'],
  [17223407065, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 73221035, '35997425a474df3987e34a77437bc15a06ff48d02f6ae157be91d253aea4ef54'],
  [17224031060, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 91119348, '8d1900d0dfb360a21bee0d9b4c220cf10bbea5f38e985f1d864592c1749b7fae'],
  [17224321729, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 77057287, 'b4d9b4d5e5f27e15547ae479ff459e4d30d9c1a37d36fe695510253693a881c5'],
  [17225051023, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 94350404, 'fcee94770aefb3cdc81e4781cec98b921b0719c851b8e29c6ef289729dd08503'],
])
const WORKFLOW = 'recover-crate-2026-12-24.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261224', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
