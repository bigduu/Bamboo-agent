#!/usr/bin/env node
// The first 27 crates were published. The signed draft retains bamboo-server.
// Only the three packages after bamboo-server may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.32',
  source: 'a906590919c3507eab8cf8bf5f2b09c6808d3ef6',
  tree: 'ca5a167be1d4ea073c90e8e280ef51fc7d325ac0',
  runId: 50988269390,
  workflowId: 242748806,
  suiteId: 137755400309,
  releaseId: 492343175,
  featurePr: 4622,
  featureRunId: 50985027495,
  jobId: 157413797580,
  logSha256: 'c407c520393f17df7272951121ed40c3e8afdfa239a2151e0cdba0deb9860cac',
  logBytes: 276876,
  baselineSha256: 'f563924821804b5eb3febcd89ddcc41746ef0bd6360ffa7c30d9635ff2569dd1',
  checksumsSha256: '4135c2708786ff5978383d3ddd309cb5ec3df1323adce3aaa706a4dfa1e62991',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [157412421430, 'automatic', 'success'],
    [157413797268, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [157413797276, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [157413797277, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [157413797280, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [157413797292, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [157413797580, 'Publish and verify the crate closure', 'failure'],
    [157447430737, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17518186204, 'bamboo-prepared-frontend-attempt-1', 4441602, '834c1d3808e31886c2c7ff812e567d9cd1b6457a0e7bb9f3c097a0f409eb670e'],
  [17519470160, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 100930300, 'fc5ba0d2787d2bee91210121878e86e1b02884cdba369f466a7087cd05255cb8'],
  [17519571093, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 92663929, 'ac4664cd421523c78d5fe77b767254f5dea5c0dbab44d4101ec9c3cf257010f8'],
  [17519787081, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 74259590, 'd5dea9d80b3f15b10dc77b4c890ea10896180e7712eb175b52b4ed452b8ba0bd'],
  [17519941207, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 96240666, 'f309401c065fd1689e6296da4b74af06562856700c652bb53e4ea8b43f7f7013'],
  [17520570244, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 78151403, '178dc0f7b458a024c21349fbadb829347ce80615c2007ed79396bdcd26d56e64'],
])
const WORKFLOW = 'recover-crate-2026-12-32.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261232', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
