#!/usr/bin/env node
// Only the three crates after bamboo-server were never reached. Attempt 1
// stopped on the server upload. Attempt 2 stopped before compiling any crate.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.15',
  source: '85642e515ea62bbdeea3f118efdc673f1311c23a',
  tree: '46fea6681c81bd5dcdbef1fa433e2fc3824efa4d',
  runId: 49499238126,
  workflowId: 242748806,
  suiteId: 133803836887,
  releaseId: 482901775,
  featurePr: 4123,
  featureRunId: 49493839093,
  jobId: 152387435876,
  logSha256: 'dd6f72990b099c364e975b34e3cffa953802e945bbef7d86dbd3c6c42706f38e',
  logBytes: 150376,
  baselineSha256: '0b6b4aa64e38dfc9b929db03d2fcb095205370066ac67d6cd5ce8985949d380c',
  checksumsSha256: '76cd317307d93adc4e757b67210f44ee9539a8e9e289dc4769abc0c669e1f816',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [152385170780, 'automatic', 'success'],
    [152387435876, 'Publish and verify the crate closure', 'failure'],
    [152387435914, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [152387435948, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [152387435954, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [152387435960, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [152387435991, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [152415057923, 'Publish and verify complete executable assets', 'skipped'],
  ], log: {jobId: 152387435876, size: 150376, sha256: 'dd6f72990b099c364e975b34e3cffa953802e945bbef7d86dbd3c6c42706f38e'} },
  { jobs: [
    [152415658552, 'Publish and verify the crate closure', 'failure'],
    [152415660875, 'automatic', 'success'],
    [152415661724, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [152415661795, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [152415662411, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [152415662829, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [152415735472, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [152416965112, 'Publish and verify complete executable assets', 'skipped'],
  ], log: {jobId: 152415658552, size: 151240, sha256: '07637bf94bce1de09382c5080eea791cfd6ab208dbe634c550a62f85806870db'} },
])
const ARTIFACTS = Object.freeze([
  [16860141359, 'bamboo-prepared-frontend-attempt-1', 4436336, 'e20e6d68a438b8232892c533610fb3f57047207d25182582230e4e0fad0db132'],
  [16860666168, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 71930035, '3bb8abd4ea015bb386789e8f7a48a1835783d04365f635c03ade6d376d069900'],
  [16860968703, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 91739750, '5a5063a42c17874ee5df7b354a49a14988282ed28ee75899ee94287c9924edde'],
  [16860976114, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 96104737, '9f2528148367e9cdeb17254bdcc64ac16a7e10707da54c00a24d4523f2327cea'],
  [16861156400, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 88953864, '5391ac3f858c7528f2301914d8f4a03301fa70f7e4b3eaa7141ac0f1016021bc'],
  [16861996023, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 75593668, 'e9304e21100369a364166ae82414d2f600730e77a0298e4550754d3aa9259cb3'],
])
const WORKFLOW = 'recover-crate-2026-12-15.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261215', workflow: WORKFLOW, publishedPrefix: 28,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
