#!/usr/bin/env node
// #3362 only. The registry returned HTTP 500 after the model-types crate was retained.
// The original signed reservation and terminal job log bind the 22 unstarted crates.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.11.58',
  source: 'f37c1bd97dfed7d7aa7d56bdd28ea617a6da9e18',
  tree: 'df98e417eb075d92f2bd02b6d047baa577ead09e',
  runId: 46366205752,
  workflowId: 242748806,
  suiteId: 125414251130,
  releaseId: 462989645,
  featurePr: 3361,
  featureRunId: 46363813803,
  jobId: 141672985351,
  logSha256: '8b9cd00c5663bfaa34933230e8489580e91119e65a79e81298382b9de6d19dcb',
  logBytes: 145566,
  baselineSha256: '52369fa6e89e100aa0a71cc9386d9431e9d3114de88095e6c166e40e4ba29e44',
  checksumsSha256: 'a372282c18c0c569eb301b245ba69542b751c56022987b6a2038aef2580ee56d',
})
const TAIL = Object.freeze([
  'bamboo-llm',
  'bamboo-plugin-protocol',
  'bamboo-plugin',
  'bamboo-hooks',
  'bamboo-mcp',
  'bamboo-memory',
  'bamboo-metrics',
  'bamboo-permission',
  'bamboo-tickets',
  'bamboo-orchestration',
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
const JOBS = Object.freeze([
  [141672393858, 'automatic', 'success'],
  [141672985351, 'Publish and verify the crate closure', 'failure'],
  [141672985443, 'Complete executable (aarch64-apple-darwin)', 'success'],
  [141672985405, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
  [141672985365, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
  [141672985453, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
  [141672985420, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
  [141684522055, 'Publish and verify complete executable assets', 'skipped'],
])
const ATTEMPTS = Object.freeze([
  { jobs: JOBS, log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [15351804161, 'bamboo-prepared-frontend-attempt-1', 4366250, '9fc1afbcdd33128ffee1a4bece94aebb560a37320b4767d056cf16054ecf7981'],
  [15353568558, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 96968112, '5b0199f608bb43e70aaa5499e3d5462a97433f2a7a38f282b2f5b82f6ac9208b'],
  [15353792313, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 88743953, '507229260f1d076b78af1218de403c57ada6b7ec2dd8a2be2e44e9be2c7318ce'],
  [15352793867, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 106975052, '831db44370bc58716cd9a681592b93803e0f8a17425eb6cb2c2ed04bdbe634c1'],
  [15353168348, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 94845459, '435a2eaeac5c9544437be80c363824e88d5e184734d647a81b64f3a0d46d86d7'],
  [15352523951, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 104231430, '2a2345be74028bd04035b510a0e730dfad49f563055289a1f8a20d0ba7cc9308'],
])
const WORKFLOW = 'recover-crate-2026-11-58.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261158', workflow: WORKFLOW, publishedPrefix: 8,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
