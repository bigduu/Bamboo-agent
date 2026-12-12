// Hand only a fully published, current v3 release to the protected npm workflow.
const assert = require('node:assert/strict')
const { execFileSync } = require('node:child_process')

const repository = 'bigduu/Bamboo-agent'
const launcher = '@bigduu/bamboo-agent'
const workflow = 'publish-npm.yml'
const versionPattern = /^[1-9][0-9]*\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/

function gh(...args) {
  return execFileSync('gh', args, { encoding: 'utf8', timeout: 30_000, maxBuffer: 16 * 1024 * 1024 })
}

async function currentLauncher() {
  const result = await fetch('https://registry.npmjs.org/@bigduu%2fbamboo-agent/latest', {
    redirect: 'error', signal: AbortSignal.timeout(15_000), headers: { 'Cache-Control': 'no-cache' },
  })
  assert.equal(result.status, 200, 'Check the enrolled npm launcher before automatic publication')
  return result.json()
}

function newer(candidate, published) {
  assert.match(candidate, versionPattern)
  assert.match(published, versionPattern)
  const prior = published.split('.').map(BigInt)
  for (const [i, value] of candidate.split('.').map(BigInt).entries()) {
    if (value !== prior[i]) return value > prior[i]
  }
  return false
}

async function handoff(operation, env, github = gh, registry = currentLauncher) {
  assert.ok(['request', 'verify'].includes(operation))
  assert.equal(env.GITHUB_REPOSITORY, repository)
  assert.equal(env.GITHUB_REF, 'refs/heads/dev')
  assert.equal(env.GITHUB_REF_PROTECTED, 'true')
  assert.equal(env.GITHUB_EVENT_NAME, operation === 'request' ? 'workflow_run' : 'workflow_dispatch')
  const { INPUT_VERSION: version, INPUT_SOURCE: source, INPUT_PUBLISHER_RUN_ID: id, INPUT_PUBLISHER_ATTEMPT: attempt } = env
  assert.match(version, versionPattern)
  assert.match(source, /^[0-9a-f]{40}$/)
  assert.match(id, /^[1-9][0-9]{0,15}$/)
  assert.match(attempt, /^[1-9][0-9]?$/)
  const api = (route) => JSON.parse(github('api', '--hostname', 'github.com', 'repos/' + repository + '/' + route))
  const release = api('releases/latest')
  if (release.tag_name !== 'v' + version) return false
  assert.equal(release.target_commitish, source)
  assert.equal(release.draft, false)
  assert.equal(release.prerelease, false)
  assert.ok(release.assets.some((asset) => asset.name === 'bamboo-desktop-browser-runtimes-v1.json' && asset.state === 'uploaded'))
  const latest = await registry()
  assert.equal(latest.name, launcher)
  if (!newer(version, latest.version)) return false
  if (operation === 'verify') return true

  const { workflow_runs: runs } = api('actions/workflows/' + workflow + '/runs?branch=dev&event=workflow_dispatch&per_page=100')
  const existing = runs.find((run) => run.display_title === 'Publish Bamboo npm ' + version)
  if (existing) {
    console.log('Inspect or resume the original npm workflow run ' + existing.id)
    return false
  }
  github('workflow', 'run', workflow, '--repo', repository, '--ref', 'dev',
    '-f', 'operation=publish', '-f', 'automatic=true', '-f', 'version=' + version, '-f', 'source=' + source,
    '-f', 'publisher_run_id=' + id, '-f', 'publisher_attempt=' + attempt)
  return true
}

if (require.main === module) {
  const operation = process.argv[2]
  handoff(operation, process.env).then((ready) => {
    if (operation === 'verify') assert.ok(ready, 'This queued release has been superseded. Do not move npm latest backwards.')
    if (!ready) console.log('No new npm publication requested')
  }).catch((error) => {
    console.error(error.message)
    process.exitCode = 1
  })
}

module.exports = { handoff }
