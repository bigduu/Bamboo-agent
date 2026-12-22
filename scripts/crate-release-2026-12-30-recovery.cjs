#!/usr/bin/env node
// The first 27 crates were published. The signed draft retains bamboo-server.
// Only the three packages after bamboo-server may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.30',
  source: '9b85b6b65c0d0d5416d4bc937138af46ab5a230f',
  tree: 'd898d5dfe8a3d622abe852d1a44bed0d57013166',
  runId: 50835297922,
  workflowId: 242748806,
  suiteId: 137349735955,
  releaseId: 491434218,
  featurePr: 4586,
  featureRunId: 50825502178,
  jobId: 156894360206,
  logSha256: 'e2b6a182da938e07d2f19a0a1889036145cf7bbed15cec590f6c772be1e4ffe5',
  logBytes: 157247,
  baselineSha256: '2ca703f6c865ff4e0aadf6de743db4a9f7ebacb62a206783a96556e4912426dd',
  checksumsSha256: '8022bad49a39c7411e428f24a248ffc8d6109a700ea1635937bb71c8f50af975',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [156892916817, 'automatic', 'success'],
    [156894360206, 'Publish and verify the crate closure', 'failure'],
    [156894360526, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [156894360529, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [156894360554, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [156894360669, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [156894360903, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [156933256191, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17451159091, 'bamboo-prepared-frontend-attempt-1', 4441601, '7847f3573b58f55ab81f81d4f7095b678c9d9bfff690d2b6fa4afea6a6426e64'],
  [17453407363, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 101190546, 'f2839a31a3b750c54a592e243b76334e86c77a00ba2b4dee93aa38f68b55339a'],
  [17454019294, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 74400870, '22e5ff3b0b694e645d3f49e45fe347a1f9fb8f7db9f6c3f0cc411c81b0e71805'],
  [17454258812, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 96486252, '6a7ebccccd0ae174011280994193b25b9483d5ea331994742811816df11605ba'],
  [17454385939, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 92846729, '3a3ad928d75b6d7c3346940a2ac54e73b266f818a1e7b453fc07f921810705c8'],
  [17455880995, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 78354925, 'eb52743c294a71744bb06a365b943ac904d190094809e5a36b6ed2d6072e70c7'],
])
const WORKFLOW = 'recover-crate-2026-12-30.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261230', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
