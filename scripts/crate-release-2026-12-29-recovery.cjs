#!/usr/bin/env node
// The bamboo-server upload failed after its original was retained.
// Require the first 27 publications and allow only the 3 untouched crates to compile.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.29',
  source: '2c825a23296367ffd1c794b3fdf04bebeb5a8dd7',
  publisherController: '2c825a23296367ffd1c794b3fdf04bebeb5a8dd7',
  tree: '0a411d0e183267563996d37a3cdaed9591b49e52',
  runId: 50618655224,
  workflowId: 242748806,
  suiteId: 136780834884,
  releaseId: 489957144,
  featurePr: 4479,
  featureRunId: 50613501748,
  jobId: 156196956449,
  logSha256: 'ccefbac16255db48cb66b2e16fba0e72e365e5ea48a55f23baaa07ab0505c21f',
  logBytes: 156030,
  baselineSha256: '783da9f7904c4ebdc4982edad2d8184eae6ec9c5e9c6b63856593c724b2d2c57',
  checksumsSha256: 'bf881a64b86bf93fa17d9016d16a1cbeec66b5585331859f78ea1182497a9742',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [156191051534, 'automatic', 'failure'],
    [156191116517, 'Publish and verify the crate closure', 'skipped'],
    [156191116587, 'Complete executable (${{ matrix.target }})', 'skipped'],
    [156191117574, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: 156191051534, size: 6430, sha256: '79d56c5701488bdbe2abd91c067b1a183a20bd40b49a4e6efe04c03b58d5c4c5',
    beforePublish: { number: 2, name: 'Require a frozen normal Dev admission before source checkout' } } },
  { jobs: [
    [156191840790, 'automatic', 'success'],
    [156192471197, 'Complete executable (x86_64-unknown-linux-gnu)', 'failure'],
    [156192471213, 'Complete executable (x86_64-pc-windows-msvc)', 'failure'],
    [156192471222, 'Complete executable (aarch64-apple-darwin)', 'failure'],
    [156192471233, 'Complete executable (aarch64-pc-windows-msvc)', 'failure'],
    [156192471242, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [156192471247, 'Publish and verify the crate closure', 'failure'],
    [156196822113, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: 156192471247, size: 83037, sha256: '8c703d7cdfe27c18543bf912e3d5a1b94af88a82840c82ef78caaa17dd4c0e87',
    beforePublish: { number: 8, name: 'Authenticate and resume the prepared reservation without reallocating' } } },
  { jobs: [
    [156196956449, 'Publish and verify the crate closure', 'failure'],
    [156196956749, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [156196956826, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [156196956837, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [156196956873, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [156196958179, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [156196999365, 'automatic', 'success'],
    [156219284413, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17362633392, 'bamboo-prepared-frontend-attempt-2', 4441601, '70b1fecc3e68fd6b27aafc2aac3d10186eb8dabcf30c3aa68a40a1c16c88853a'],
  [17363717977, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-2', 100798383, '923d1453280c994f4c2433f39ab5dfb56877d27cb253c626c1371663814cb323'],
  [17363763473, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-3', 92531028, 'c6e2d25eb971ce948ec186afeb71a53eaadccf8bb5d95f46fbffd23f2a446f44'],
  [17363803236, 'bamboo-executable-aarch64-apple-darwin-attempt-3', 95983241, 'f772526af0044da26989a810c08e1b45d16c0bcfa5c9d4c58c377976b8c394cc'],
  [17364493392, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-3', 74075042, 'b49573b29baec02a70aecddd9f29fd9539488fb52ea7608ca4a24865be10756d'],
  [17365010409, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-3', 78022862, '5903c3473cc875088416fcf796b4db7e8bf6899d86d42958e416ecff443fb384'],
])
const WORKFLOW = 'recover-crate-2026-12-29.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261229', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
