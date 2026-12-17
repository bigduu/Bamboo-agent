#!/usr/bin/env node
// Only the three crates after bamboo-server were never reached. Attempt 1
// stopped on the server upload. Attempt 2 stopped before compiling any crate.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.20',
  source: '2fdf8c23b764f0ef79e9c2283cd3884f9eafc0c6',
  tree: 'd212440716bb47ed107e72587c566486ab342328',
  runId: 49979259654,
  workflowId: 242748806,
  suiteId: 135087755541,
  releaseId: 485856289,
  featurePr: 4223,
  featureRunId: 49976870029,
  jobId: 154056725375,
  logSha256: '5f90526b9a78850476e567d5bbf7baeaa49394e1bc03a5a2a766a8b2affb7ba4',
  logBytes: 155067,
  baselineSha256: '6a37e267f2c6a9e15b46cae3bb04b64174444aff4dd33f31af401e5c59b6be20',
  checksumsSha256: '50c503219138a0b8d17ad1885be182a4b7701cbc581c101de693b6a801d1405b',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [154056125208, 'automatic', 'success'],
    [154056725375, 'Publish and verify the crate closure', 'failure'],
    [154056725392, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [154056725402, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [154056725403, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [154056725429, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [154056725442, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [154077250994, 'Publish and verify complete executable assets', 'skipped'],
  ], log: {jobId: 154056725375, size: 155067, sha256: '5f90526b9a78850476e567d5bbf7baeaa49394e1bc03a5a2a766a8b2affb7ba4'} },
  { jobs: [
    [154077855451, 'Publish and verify the crate closure', 'failure'],
    [154077856312, 'automatic', 'success'],
    [154077856912, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [154077857354, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [154077858188, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [154077915149, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [154077920428, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [154078992315, 'Publish and verify complete executable assets', 'skipped'],
  ], log: {jobId: 154077855451, size: 155938, sha256: '1e7da4a2b0c7fee76794fc93b386f1dbddc1d16fd1e463385499a7f86926faed'} },
])
const ARTIFACTS = Object.freeze([
  [17081912383, 'bamboo-prepared-frontend-attempt-1', 4436328, '753edfec7acd0689781999d4a258e89f37f3168d04bcbc5617cd669a228b8972'],
  [17081559603, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 98600994, '23e162fa00046a696fd7352b48ce9487761c1c9f41e02090ed578782a6f3307f'],
  [17082453101, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 90773262, '15995ad6858c692ddfdc66817775dacba0cde8ea3cc1f32dbbe147052f2ef624'],
  [17083561776, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 76774078, 'f821541edfb35c992d9db8d08e1a3ea4db8d0f27544a0c7d72a4552ffc9455ee'],
  [17083736043, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 72989645, '37acf4e1c192871060aa91cda2681b921b5ec129848050640c9518880ad2d5ed'],
  [17083851832, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 93942704, '6e84eac2aaa9b926f848e4282469cdaa165ca719f340f1079f06bc6a29b8a2d4'],
])
const WORKFLOW = 'recover-crate-2026-12-20.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261220', workflow: WORKFLOW, publishedPrefix: 28,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
