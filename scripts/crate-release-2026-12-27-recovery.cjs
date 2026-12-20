#!/usr/bin/env node
// The bamboo-orchestration upload failed after its original was retained.
// Require the first 18 publications and allow only the 12 untouched crates to compile.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.27',
  source: 'a2c6758a4d1d92f60bb03e8fcd3e993d2c4e87c4',
  publisherController: 'a2c6758a4d1d92f60bb03e8fcd3e993d2c4e87c4',
  tree: '3d5ca1be0fef7320007311d5218df0a646840506',
  runId: 50585546162,
  workflowId: 242748806,
  suiteId: 136694262720,
  releaseId: 489733876,
  featurePr: 4472,
  featureRunId: 50583331319,
  jobId: 156088787271,
  logSha256: '0c35fdcd97777f36a4c61d341523a01a4c2068f1b3540677e1c8cad5934abc09',
  logBytes: 155897,
  baselineSha256: 'e4aa2b0221abbd9ad2776a18ca5d31fee1bc81c93371bfb5ba5c7fdf6ba4aa6a',
  checksumsSha256: 'a17582e682bd0c1507d47478cc777f37f54d20ffaa640d948e5d443f46e64878',
})
const TAIL = Object.freeze([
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
    [156088249346, 'automatic', 'success'],
    [156088787271, 'Publish and verify the crate closure', 'failure'],
    [156088787272, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [156088787278, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [156088787287, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [156088787289, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [156088787323, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [156097857278, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17349199140, 'bamboo-prepared-frontend-attempt-1', 4441599, 'ade8fd5689a1e0e335f0721b5302245b823875e263461f8f45d243cf55c2116e'],
  [17350192212, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 92382067, '2bc27b5f8069bb15274dd1e30d2ec454094cfa16ade40c166c84bc02bfe2179f'],
  [17350837432, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 77764859, '0f120dca7702b1549cd7a10350ed19e78145876b4c0b5ab6a1edb8faedf7071c'],
  [17350585653, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 100638511, 'f36844ea1a20364c19acbb32801cc98de31c7140eca2e700e85ef3b19f3ace2d'],
  [17350183532, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 73810330, 'db82f854606994dd992a9770e3b054a30b0a5f49dc022e2abaf2f9e3ef1d3052'],
  [17350542753, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 95738562, '744c631018bc56c22df7bcdc1a0982378329934a8f328a74a166a3e83ebba593'],
])
const WORKFLOW = 'recover-crate-2026-12-27.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261227', workflow: WORKFLOW, publishedPrefix: 18,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
