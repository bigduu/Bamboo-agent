#!/usr/bin/env node
// The failed upload retained bamboo-llm. The first nine checksums were
// public. Only the 21 crates following bamboo-llm may compile here.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.22',
  source: '595c24ad7d7e552172751f1edd67dbbf9c90efa3',
  tree: 'bffd418de444356fee67476960a84360d67aa319',
  publisherController: 'd8fbfaaf4b0e8a93fa07fbd28b3730c0848291c4',
  runId: 50066881003,
  workflowId: 242748806,
  suiteId: 135318655302,
  releaseId: 486440126,
  featurePr: 4251,
  featureRunId: 50003090787,
  jobId: 154353195727,
  logSha256: 'e5e949b1ed8859c4353172211ffc7816a2a36af18763bf1fdfb436e32783062b',
  logBytes: 155183,
  baselineSha256: '1bef9cdf126b39f52d16ff8599012b4e3f1848cac34f6372c00fb3fdbba99dc6',
  checksumsSha256: 'cd3e7de807647a4071078aec4a60607587a6efd22e39162d00021c7dbdebfd5d',
})
const TAIL = Object.freeze([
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
const ATTEMPTS = Object.freeze([
  { jobs: [
    [154351849383, 'automatic', 'success'],
    [154353195727, 'Publish and verify the crate closure', 'failure'],
    [154353195825, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [154353195830, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [154353195884, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [154353195962, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [154353195980, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [154381257216, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17123350886, 'bamboo-prepared-frontend-attempt-1', 4436325, '0b8f2db75214b464951e0f4502cff852a5548d64a1b9fb934838f27b3f247870'],
  [17125040918, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 90845167, '8bcbbd9fbd023e6e8f5ace8eb6bb0a663a4178ab76c2cccbbc7e298b20ad514a'],
  [17124894270, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 76843917, '3bd6db3594cacfbba7fe2d6e49af97b8c4f6a6604bb7cf9b3cb383bc635495fd'],
  [17125386173, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 98628499, '253b24908179c0367fb879b58f7bda58becd634d7b40c205f33106bebecd2742'],
  [17124862516, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 73021683, '44280f60e8f380b6f6f6b785cc059d9c7449942ca015c2c99710e2666ff64cb2'],
  [17125524378, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 93944099, '7863a5f6888e78032017cf9f403627195ed855ec50d394ea50930ebb0e0311ec'],
])
const WORKFLOW = 'recover-crate-2026-12-22.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261222', workflow: WORKFLOW, publishedPrefix: 9,
  retryRegistry: true, verifyCargoDownload: true,
  // The signed compilation marker and this exact original survived run
  // 50087890465. No other in-flight package can resume from a draft asset.
  retainedPending: Object.freeze({
    name: 'bamboo-tools', assetId: 896537031, size: 293920,
    receiptDigest: '9931fa3eed77336232cb931e8560cfdd8f8706552df0d5fbdb2f66b24cfbf988',
    checksum: '8939369a04f5c340ded08335c99d3b49cafe81e89afcacdfb7e95e1e98fc89e2',
  }),
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
