'use strict'

const assert = require('node:assert/strict')
const { readFileSync } = require('node:fs')
const { test } = require('node:test')
const { verifyCut, latest, verifyCandidate } = require('./dev-source.cjs')

const [source, dev, head, tested, tree, tip] = 'abcdef'.split('').map(x => x.repeat(40))
const repo = { full_name: 'bigduu/Bamboo-agent' }
const candidate = { dev, head, number: 7 }
const names = ['Validation Source', 'Test', 'E2E Tests', 'Feature Unit and E2E']
const proof = { source, number: 7, head, base: dev, tree, tested, runId: 21, attempt: 1 }

function fixture(open = false) {
  const pr = { number: 7, state: open ? 'open' : 'closed', merged: !open, draft: false,
    merge_commit_sha: source, merged_at: open ? null : '2026-01-01T01:00:00Z',
    base: { ref: 'dev', sha: dev, repo }, head: { ref: 'feature', sha: head, repo },
    mergeable: open, mergeable_state: 'clean' }
  const run = { id: 21, run_attempt: 1, workflow_id: 1, check_suite_id: 2, head_sha: head,
    status: 'completed', conclusion: 'success', name: 'CI', path: '.github/workflows/ci.yml',
    event: 'pull_request', head_branch: 'feature', repository: repo, head_repository: repo,
    html_url: 'https://github.com/bigduu/Bamboo-agent/actions/runs/21', pull_requests: open ? [{ number: 7 }] : [] }
  const jobs = names.map((name, id) => ({ id: id + 10, name, status: 'completed',
    conclusion: 'success', completed_at: '2026-01-01T00:58:00Z' }))
  const rule = { requiresStrictStatusChecks: true,
    requiredStatusChecks: names.slice(1).map(context => ({ context, app: { databaseId: 15368 } })) }
  const threads = { pageInfo: { hasNextPage: false }, nodes: [{ isResolved: true }] }
  const merge = sha => ({ sha, parents: [{ sha: dev }, { sha: head }], tree: { sha: tree } })
  const routes = {
    'rules/branches/dev': [
      { type: 'pull_request', parameters: { required_review_thread_resolution: true, allowed_merge_methods: ['merge'] } },
      { type: 'required_status_checks', parameters: { strict_required_status_checks_policy: true,
        required_status_checks: [...names.slice(1), 'Dev queue'].map(context => ({ context, integration_id: 15368 })) } },
    ],
    'branches/dev': { name: 'dev', protected: true, commit: { sha: source } },
    ['git/commits/' + source]: merge(source), ['git/commits/' + tested]: merge(tested),
    ['commits/' + source + '/pulls?per_page=100']: [pr], 'pulls/7': pr,
    ['actions/workflows/ci.yml/runs?event=pull_request&head_sha=' + head + '&per_page=100']:
      { total_count: 1, workflow_runs: [run] },
    'actions/workflows/ci.yml': { id: 1 }, 'actions/runs/21': { ...run },
    'check-suites/2': { app: { id: 15368 }, status: 'completed', conclusion: 'success', head_sha: head },
    'actions/runs/21/jobs?filter=latest&per_page=100&page=1': { total_count: jobs.length, jobs },
  }
  const api = {
    actions: false,
    read(route) {
      if (route.startsWith('contents/.github/workflows/') && route.endsWith('?ref=' + source)) {
        return { encoding: 'base64', content: readFileSync(route.split('?')[0].slice(9), 'base64') }
      }
      assert.ok(routes[route], 'Unexpected read ' + route)
      return structuredClone(routes[route])
    },
    review(number) {
      assert.equal(number, pr.number)
      return { ref: { target: { oid: dev }, branchProtectionRule: rule },
        pullRequest: { headRefOid: head, reviewThreads: threads } }
    },
    log(id) {
      assert.equal(id, 10)
      return 'Event source: ' + tested + '; full validation: false'
    },
  }
  return { pr, api, run, jobs, rule, threads, routes }
}

test('open and closed candidates require identical original CI evidence without a release ref', () => {
  assert.deepEqual(verifyCandidate(candidate, fixture(true).api), proof)
  assert.deepEqual(verifyCut(source, fixture().api), proof)
  assert.throws(() => verifyCut(source, fixture(true).api))
  assert.throws(() => verifyCandidate(candidate, fixture().api))
})

test('no merge on stale review, weakened protection, ambiguous CI or an unclean PR', () => {
  for (const mutate of [
    x => x.pr.mergeable_state = 'behind', x => x.pr.draft = true, x => x.pr.base.sha = tip,
    x => x.rule.requiresStrictStatusChecks = false, x => x.rule.requiredStatusChecks.pop(),
    x => x.rule.requiredStatusChecks[0].app.databaseId = 42,
    x => x.threads.pageInfo.hasNextPage = true, x => x.threads.nodes[0].isResolved = false,
    x => x.run.pull_requests = [], x => x.run.pull_requests = [{ number: 9 }],
    x => x.routes['actions/runs/21'].run_attempt++, x => x.pr.head.sha = tip,
  ]) {
    const x = fixture(true)
    mutate(x)
    assert.throws(() => verifyCandidate(candidate, x.api))
  }
})

test('fail closed on unrelated CI, reruns, duplicate jobs, skipped checks and mismatched trees', () => {
  for (const mutate of [
    x => x.run.event = 'workflow_dispatch', x => x.run.head_repository = { full_name: 'fork/repo' },
    x => x.run.head_sha = tip, x => x.run.head_branch = 'another', x => x.run.status = 'in_progress',
    x => x.routes['check-suites/2'].app.id = 42, x => x.jobs[1].name = names[2],
    x => x.jobs[0].conclusion = 'skipped', x => x.jobs[2].conclusion = 'failure',
    x => x.jobs.pop(), x => x.jobs[2].id = x.jobs[0].id,
    x => x.api.log = () => '', x => x.api.log = () => ('Event source: ' + tested + '; full validation: false').repeat(2),
    x => x.routes['git/commits/' + source].parents.pop(), x => x.routes['git/commits/' + tested].parents.reverse(),
    x => x.routes['git/commits/' + tested].tree.sha = tip,
    x => { const page = Object.values(x.routes).find(r => r.workflow_runs); page.total_count++; page.workflow_runs.push(x.run) },
  ]) {
    for (const open of [true, false]) {
      const x = fixture(open)
      mutate(x)
      assert.throws(() => open ? verifyCandidate(candidate, x.api) : verifyCut(source, x.api))
    }
  }
})

test('post-merge checks require prior validation, source workflow contract and protected dev history', () => {
  for (const mutate of [
    x => x.routes['branches/dev'].protected = false, x => x.pr.merged = false,
    x => x.jobs[0].completed_at = x.pr.merged_at, x => x.pr.merge_commit_sha = head,
    x => x.routes['commits/' + source + '/pulls?per_page=100'].push(x.pr),
    x => { const read = x.api.read; x.api.read = route => route.startsWith('contents/')
      ? { encoding: 'base64', content: '' } : read(route) },
  ]) {
    const x = fixture()
    mutate(x)
    assert.throws(() => verifyCut(source, x.api))
  }
})

test('latest follows first parents past rejected sources and refuses unrelated or missing history', () => {
  const { api, routes } = fixture()
  const warnings = []
  api.warn = line => warnings.push(line)
  routes['branches/dev'].commit.sha = tip
  routes['git/commits/' + tip] = { sha: tip, parents: [{ sha: source }] }
  routes['compare/' + source + '...' + tip] = { status: 'ahead', base_commit: { sha: source }, merge_base_commit: { sha: source } }
  assert.throws(() => verifyCut(tip, api), /two-parent/)
  assert.deepEqual(latest(api), { ...proof, tip, behindBy: 1 })
  assert.equal(warnings.length, 1)
  routes['compare/' + source + '...' + tip].merge_base_commit.sha = tested
  assert.throws(() => verifyCut(source, api))
  routes['git/commits/' + source].parents = []
  assert.throws(() => latest(api), /No verified source/)
})

test('latest skips an unverified two-parent merge and keeps the previous release cut', () => {
  const { api, routes } = fixture()
  const integration = '1'.repeat(40)
  const warnings = []
  api.warn = line => warnings.push(line)
  routes['branches/dev'].commit.sha = tip
  routes['git/commits/' + tip] = { sha: tip, parents: [{ sha: source }, { sha: integration }] }
  routes['commits/' + tip + '/pulls?per_page=100'] = []
  routes['compare/' + source + '...' + tip] = {
    status: 'ahead', base_commit: { sha: source }, merge_base_commit: { sha: source },
  }
  const reads = []
  const read = api.read
  api.read = route => { reads.push(route); return read(route) }
  assert.deepEqual(latest(api), { ...proof, tip, behindBy: 1 })
  assert.equal(warnings.length, 1)
  assert.ok(warnings[0].includes(tip))
  assert.ok(!reads.includes('git/commits/' + integration))
})

test('each dev push records source readiness without starting a publisher or checking out a PR', () => {
  const yaml = readFileSync('.github/workflows/dev-source.yml', 'utf8')
  assert.match(yaml, /on:\n  push:\n    branches: \[dev\]/)
  assert.match(yaml, /ref: \$\{\{ github.sha \}\}\n          persist-credentials: false/)
  assert.match(yaml, /run: node scripts\/dev-source.cjs check "\$GITHUB_SHA"/)
  assert.doesNotMatch(yaml, /: write|secrets\.|pull_request_target|workflow_dispatch|cancel-in-progress|continue-on-error/)
})

test('a moving dev tip cannot leave latest reporting a stale zero-distance cut', () => {
  const { api } = fixture()
  const read = api.read
  let calls = 0
  api.read = route => {
    const value = read(route)
    if (route === 'branches/dev' && ++calls === 3) value.commit.sha = tip
    return value
  }
  assert.throws(() => latest(api), /Dev moved/)
})

test('final merge verifies the live ruleset with or without classic protection', () => {
  const { api, routes, threads } = fixture(true)
  const review = api.review
  api.review = number => {
    const data = review(number)
    data.ref.branchProtectionRule = null
    return data
  }
  assert.deepEqual(verifyCandidate(candidate, api), proof)
  threads.nodes[0].isResolved = false
  assert.throws(() => verifyCandidate(candidate, api), /Unresolved/)
  threads.nodes[0].isResolved = true
  routes['rules/branches/dev'][1].parameters.required_status_checks.pop()
  assert.throws(() => verifyCandidate(candidate, api), /Dev must require/)
  api.review = review
  assert.throws(() => verifyCandidate(candidate, api), /Dev must require/)
})

test('only the queue admission step accepts a blocked head with a full proof and active strict rules', () => {
  function blocked() {
    const x = fixture(true)
    x.pr.mergeable_state = 'blocked'
    x.routes['branches/dev'].commit.sha = dev
    x.routes['compare/' + dev + '...' + head] = { status: 'ahead', merge_base_commit: { sha: dev } }
    return x
  }
  const admission = { ...candidate, admission: true }
  assert.deepEqual(verifyCandidate(admission, blocked().api), proof)
  assert.throws(() => verifyCandidate(candidate, blocked().api))
  for (const change of [
    x => x.routes['rules/branches/dev'][0].parameters.allowed_merge_methods.push('squash'),
    x => x.routes['rules/branches/dev'][1].parameters.required_status_checks.pop(),
    x => x.routes['rules/branches/dev'][1].parameters.required_status_checks[0].integration_id = 42,
    x => x.routes['rules/branches/dev'][1].parameters.strict_required_status_checks_policy = false,
    x => x.routes['compare/' + dev + '...' + head].merge_base_commit.sha = tip,
    x => x.routes['branches/dev'].commit.sha = tip,
    x => x.jobs[3].conclusion = 'skipped',
    x => x.routes['git/commits/' + tested].tree.sha = tip,
  ]) {
    const x = blocked()
    change(x)
    assert.throws(() => verifyCandidate(admission, x.api))
  }
})

test('only verified Markdown may follow the docs route and it never becomes a release source', () => {
  const comparison = 'compare/' + dev + '...' + head
  function docs(open) {
    const x = fixture(open)
    x.pr.changed_files = 1
    x.jobs[3].conclusion = 'skipped'
    x.jobs.push({ ...x.jobs[0], name: 'Quick Checks', id: 14 })
    x.routes['actions/runs/21/jobs?filter=latest&per_page=100&page=1'].total_count++
    x.routes[comparison] = { status: 'ahead', merge_base_commit: { sha: dev }, files: [{ filename: 'docs/help.md', status: 'modified' }] }
    return x
  }
  assert.deepEqual(verifyCandidate(candidate, docs(true).api), { ...proof, documentationOnly: true })
  assert.throws(() => verifyCut(source, docs(false).api))
  assert.deepEqual(verifyCut(source, { ...docs(false).api, reportPush: true }), { ...proof, documentationOnly: true })
  for (const change of [
    x => x.pr.changed_files++,
    x => x.routes[comparison].files[0].filename = 'lib.rs',
    x => x.routes[comparison].files[0] = { filename: 'README.md', status: 'renamed', previous_filename: 'lib.rs' },
    x => x.routes[comparison].files[0].status = 'renamed',
    x => x.routes[comparison].merge_base_commit.sha = tip,
    x => x.jobs[4].conclusion = 'skipped',
    x => x.jobs[3].conclusion = 'failure',
    x => x.jobs[1].conclusion = 'skipped',
  ]) {
    const x = docs(true)
    change(x)
    assert.throws(() => verifyCandidate(candidate, x.api))
  }
})

function checkBatchTracking(requests) {
  const { api, pr, run, routes } = fixture()
  const members = [1, 2, 3, 4, 5].slice(0, requests?.length).map(number => ({
    number, head: String(number).repeat(40), runId: number + 100, attempt: 1, checks: 'f'.repeat(64),
  }))
  const batch = requests ? { dev, members, requests } : { dev, members }
  const branch = 'bamboo/batch/' + require('./dev-batch.cjs').digest(batch)
  pr.head.ref = run.head_branch = branch
  const identity = routes['git/commits/' + head] = {
    sha: head, tree: { sha: tree }, message: 'Bamboo dev batch v1\n\n' + JSON.stringify(batch),
    parents: [dev, ...members.map(m => m.head)].map(sha => ({ sha })),
  }
  const merged = routes['commits/' + source + '/pulls?per_page=100']
  merged.unshift(...members.map(m => ({ ...pr, number: m.number, head: { sha: m.head } })))
  assert.deepEqual(latest(api), { ...proof, tip: source, behindBy: 0, members })
  merged.push(merged[0])
  assert.throws(() => verifyCut(source, api), /Duplicate/)
  merged.pop()
  merged[0].number = 99
  assert.throws(() => verifyCut(source, api), /Unrelated/)
  merged[0].number = 1
  identity.parents.pop()
  assert.throws(() => verifyCut(source, api))
}

test('release tracking follows the tested integration PR and its frozen batch members', () => {
  checkBatchTracking()
})

test('release tracking verifies all five scheduled members and a disjoint single replay', () => {
  checkBatchTracking([41, 42, 43, 44, 45])
  checkBatchTracking([41])
})

test('the Actions merge reader needs no administration fields and still checks protected dev, apps and reviews', () => {
  function setup() {
    const x = fixture(true)
    const branch = x.routes['branches/dev']
    branch.commit.sha = dev
    branch.protection = { required_status_checks: {
      checks: names.slice(1).map(context => ({ context, app_id: 15368 })),
    } }
    const { review } = x.api
    delete x.api.review
    x.api.actions = true
    x.api.graphql = (query, number) => {
      assert.doesNotMatch(query, /branchProtectionRule/)
      assert.match(query, /reviewThreads/)
      const data = review(number)
      delete data.ref.branchProtectionRule
      return { data: { repository: data } }
    }
    return x
  }
  assert.deepEqual(verifyCandidate(candidate, setup().api), proof)
  const rulesOnly = setup()
  rulesOnly.routes['branches/dev'].protection = {}
  assert.deepEqual(verifyCandidate(candidate, rulesOnly.api), proof)
  for (const change of [
    x => delete x.routes['branches/dev'].protection,
    x => x.routes['branches/dev'].protection = [],
    x => x.routes['branches/dev'].protection.enabled = false,
    x => x.routes['branches/dev'].protection.required_status_checks = null,
    x => x.routes['branches/dev'].protection.required_status_checks = false,
    x => x.routes['branches/dev'].protected = false,
    x => x.routes['branches/dev'].commit.sha = tip,
    x => x.routes['branches/dev'].protection.required_status_checks.checks[0].app_id = 99,
    x => x.routes['branches/dev'].protection.required_status_checks.checks.pop(),
    x => x.routes['rules/branches/dev'][1].parameters.strict_required_status_checks_policy = false,
    x => x.routes['rules/branches/dev'][1].parameters.required_status_checks.pop(),
    x => x.routes['rules/branches/dev'][1].parameters.required_status_checks[0].integration_id = 42,
    x => x.routes['rules/branches/dev'][0].parameters.required_review_thread_resolution = false,
    x => x.threads.nodes[0].isResolved = false,
    x => x.threads.pageInfo.hasNextPage = true,
    x => x.api.graphql = () => ({ errors: [{ message: 'Resource not accessible by integration' }] }),
  ]) {
    const x = setup()
    change(x)
    assert.throws(() => verifyCandidate(candidate, x.api))
  }
})

test('release tracking accepts reordered shards but requires the original summary before merge', () => {
  const x = fixture()
  const summary = x.jobs.find(job => job.name === 'Feature Unit and E2E')
  const shards = require('./run-feature-tests.cjs').FEATURE_SHARDS.map((name, index) => ({
    ...summary, name: 'Feature Unit and E2E (' + name + ')', id: 100 + index,
  }))
  x.jobs.reverse().unshift(...shards.reverse())
  const page = x.routes['actions/runs/21/jobs?filter=latest&per_page=100&page=1']
  page.total_count = x.jobs.length
  assert.deepEqual(verifyCut(source, x.api), proof)
  summary.completed_at = x.pr.merged_at
  assert.throws(() => verifyCut(source, x.api), /precede Dev admission/)
  summary.completed_at = '2026-01-01T00:59:00Z'
  x.jobs.splice(x.jobs.indexOf(summary), 1)
  page.total_count = x.jobs.length
  assert.throws(() => verifyCut(source, x.api), /Feature Unit and E2E/)
})
