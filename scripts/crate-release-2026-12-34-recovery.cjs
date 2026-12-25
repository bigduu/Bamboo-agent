#!/usr/bin/env node
// The first 27 crates were published. The signed draft retains bamboo-server.
// Only the three packages after bamboo-server may compile during recovery.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.34',
  source: '45be1754e57216800108c25d053446bd6f18789a',
  tree: '1bfe59c0e1b66d979d4b284a490271209e7dadc5',
  runId: 51621250301,
  workflowId: 242748806,
  suiteId: 139496242562,
  releaseId: 496338147,
  featurePr: 4820,
  featureRunId: 51607900338,
  jobId: 159561525442,
  logSha256: 'a27e1ca7b6ece7c557e929109f7d474677149d5acf9030393fe9b9d45c205288',
  logBytes: 274063,
  baselineSha256: 'd9d2929e6f161d97a6814d9d530f2493d29ee728a618e7d61ecaf58be074663a',
  checksumsSha256: '829ae6fc2aee6371f5a8816360588a883009f79815b79653492c6380ec9b3a15',
})
const TAIL = Object.freeze(['bamboo-client-core', 'bamboo-tui', 'bamboo-agent'])
const ATTEMPTS = Object.freeze([
  { jobs: [
    [159557374583, 'automatic', 'success'],
    [159561525442, 'Publish and verify the crate closure', 'failure'],
    [159561525586, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [159561525596, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [159561525606, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [159561525610, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [159561525626, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [159593534048, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17782382793, 'bamboo-prepared-frontend-attempt-1', 4441602, 'e7796543c532b5fc0cfe7833d8145d40c60e2d985208180f86f7163f20efa2a6'],
  [17783873370, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 94259043, '9b56b286cfabcbf61bbaaf6900398ee2a98e8addb8d315f296b4c6785ea7e6e7'],
  [17784397630, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 79430895, 'abc65499fb36ec68861df564d9790e982d0ae1a5798f9efa8f37358f3740879e'],
  [17784671265, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 102546333, '08517512a7b99e2e342b15c3ab12d6a03072ec4978530cc87eca219b2c87b3dc'],
  [17785411307, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 76214350, '1c254a2798c97d9d684097b9137673479813982ba5dbf5b7c69501e770c9cd18'],
  [17785489072, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 97694323, 'bcc373d26e72fd344418e10f0678d13dcf909d6829f75f1ff0ae4b559daaa58d'],
])
const WORKFLOW = 'recover-crate-2026-12-34.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261234', workflow: WORKFLOW, publishedPrefix: 27,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
