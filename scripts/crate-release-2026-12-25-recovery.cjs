#!/usr/bin/env node
// Readback of bamboo-tickets returned HTTP 429 after upload. All 18 published
// archives match the signed reservation. Only the untouched tail can compile.
const { createFrozenRecovery, runRecoveryCli } = require('./frozen-crate-recovery-controller.cjs')

const TARGET = Object.freeze({
  repository: 'bigduu/Bamboo-agent',
  version: '2026.12.25',
  source: '9948c85628ac76fbe0d57de2cba614e03fe61255',
  publisherController: 'ea0906b25142252ff55b324929582a330c178c2b',
  tree: 'b7e2e0b7097049e2221ae4700a7622823723e1de',
  runId: 50318977605,
  workflowId: 242748806,
  suiteId: 135988790870,
  releaseId: 488049752,
  featurePr: 4354,
  featureRunId: 50306387657,
  jobId: 155221829770,
  logSha256: '1e5520a407c0031c53cf4abbd486fc0ab0672e7d65d3a7af6e6af9b1fe00d08c',
  logBytes: 156198,
  baselineSha256: 'a2201963abe7706d064769be3f56e6816aa6de534c55208753ce080d848e74b3',
  checksumsSha256: 'bb8c59274f40b819d83f87a85b7c36d336e68d0d928287c0f52ce315d2528651',
})
const TAIL = Object.freeze([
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
    [155220599388, 'automatic', 'success'],
    [155221829770, 'Publish and verify the crate closure', 'failure'],
    [155221829859, 'Complete executable (x86_64-pc-windows-msvc)', 'success'],
    [155221829861, 'Complete executable (aarch64-pc-windows-msvc)', 'success'],
    [155221829878, 'Complete executable (aarch64-apple-darwin)', 'success'],
    [155221829966, 'Complete executable (aarch64-unknown-linux-gnu)', 'success'],
    [155221829974, 'Complete executable (x86_64-unknown-linux-gnu)', 'success'],
    [155243018645, 'Publish and verify complete executable assets', 'skipped'],
  ], log: { jobId: TARGET.jobId, size: TARGET.logBytes, sha256: TARGET.logSha256 } },
])
const ARTIFACTS = Object.freeze([
  [17237846230, 'bamboo-prepared-frontend-attempt-1', 4441595, '49cc55fa27cecb33c3d0833ea4475e59455cb29b896af9b692dc2646a364a219'],
  [17237857536, 'bamboo-executable-aarch64-unknown-linux-gnu-attempt-1', 99019670, 'cc9e74b13573f34973d82804b55305ce621204637b4159389e55b3c49b71de7c'],
  [17238542615, 'bamboo-executable-x86_64-unknown-linux-gnu-attempt-1', 91086179, '31f0038c425a2802d5f2c907a57cc24803d39dc6a4ab027d0c1d39aa6b11f523'],
  [17238643753, 'bamboo-executable-aarch64-pc-windows-msvc-attempt-1', 73252024, '7cbc65e77a6d8ba509670d25651ee8338e9294a4b848d5c98107e872b35471ac'],
  [17238883588, 'bamboo-executable-x86_64-pc-windows-msvc-attempt-1', 77077540, '10ba24ab9f1bc34fc91a021293b3467cba2b6bb02200da0998171defc0a7f3dc'],
  [17239038066, 'bamboo-executable-aarch64-apple-darwin-attempt-1', 94388561, 'e0092c25c001ff3d0c4a2af5e0e46e8424c539192eec55fcea601bd52933d7b2'],
])
const WORKFLOW = 'recover-crate-2026-12-25.yml'
const controller = createFrozenRecovery({
  target: TARGET, tail: TAIL, attempts: ATTEMPTS, artifacts: ARTIFACTS,
  stateKey: 'recovery20261225', workflow: WORKFLOW, publishedPrefix: 18,
  retryRegistry: true, verifyCargoDownload: true,
})
module.exports = { TARGET, TAIL, ATTEMPTS, ARTIFACTS, WORKFLOW, ...controller }
if (require.main === module) runRecoveryCli(controller)
