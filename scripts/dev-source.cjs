#!/usr/bin/env node
'use strict'

const assert = require('node:assert/strict')
const { execFileSync } = require('node:child_process')
const { appendFileSync } = require('node:fs')
const { FEATURE_CHECKS, githubRead, verifyFeatureTree, assertFrozenSourceWorkflows } = require('./release-source.cjs')

const batches = require('./dev-batch.cjs')
const sha = /^[a-f0-9]{40}$/
const positive = id => Number.isSafeInteger(id) && id > 0

function checkedTip(branch) {
  assert.equal(branch.name, 'dev')
  assert.equal(branch.protected, true)
  assert.match(branch.commit.sha, sha)
  return branch.commit.sha
}

function protectedDev(read) {
  return checkedTip(read('branches/dev'))
}

function queryReview(query, number) {
  return JSON.parse(execFileSync('gh', ['api', '--hostname', 'github.com', 'graphql',
    '-f', 'query=' + query, '-F', 'number=' + number], { timeout: 30000, encoding: 'utf8' }))
}

function reviewState(number, actions, graphql) {
  const classic = actions ? '' : 'branchProtectionRule { requiresStrictStatusChecks requiredStatusChecks { context app { databaseId } } }'
  const query = `query($number:Int!) {
    repository(owner:"bigduu", name:"Bamboo-agent") {
      ref(qualifiedName:"refs/heads/dev") {
        target { oid }
        ${classic}
      }
      pullRequest(number:$number) {
        headRefOid
        reviewThreads(first:100) { pageInfo { hasNextPage } nodes { isResolved } }
      }
    }
  }`
  const response = graphql(query, number)
  assert.ok(!response.errors?.length, 'Incomplete GitHub review state')
  return response.data.repository
}

function confirmDocumentation(pr, read) {
  const diff = read('compare/' + pr.base.sha + '...' + pr.head.sha)
  assert.equal(diff.status, 'ahead')
  assert.equal(diff.merge_base_commit.sha, pr.base.sha)
  assert.equal(diff.files.length, pr.changed_files, 'Incomplete documentation diff')
  const paths = diff.files.flatMap(file => {
    assert.ok(['modified', 'added', 'removed', 'renamed'].includes(file.status))
    assert.equal(typeof file.filename, 'string')
    if (file.status !== 'renamed') return [file.filename]
    assert.equal(typeof file.previous_filename, 'string')
    return [file.previous_filename, file.filename]
  })
  assert.ok(require('./ci-change-scope.cjs').documentationOnly(paths), 'Product changes require all feature checks')
}

function evidence(pr, deadline, read, log, allowDocs = false) {
  const source = pr.merge_commit_sha
  assert.match(source, sha)
  assert.match(pr.head.sha, sha)
  assert.equal(pr.base.ref, 'dev')
  assert.equal(pr.draft, false)
  const route = 'actions/workflows/ci.yml/runs?event=pull_request&head_sha=' + pr.head.sha + '&per_page=100'
  const page = read(route)
  assert.equal(page.total_count, page.workflow_runs.length, 'Incomplete CI history')
  // A closed PR may disappear from the run's pull_requests list. The merge
  // commit, head, branch, original log and exact parents still have to agree.
  const matches = page.workflow_runs.filter(r => r.head_branch === pr.head.ref &&
    (r.pull_requests?.some(p => p.number === pr.number) || (pr.merged && r.pull_requests?.length === 0)))
  assert.equal(matches.length, 1, 'Expected one unambiguous CI run for this head')
  const [run] = matches
  assert.ok(positive(run.id) && positive(run.run_attempt) && positive(run.check_suite_id))
  assert.equal(run.html_url, 'https://github.com/bigduu/Bamboo-agent/actions/runs/' + run.id)
  const checkDocs = allowDocs ? confirmDocumentation : undefined
  const { merged, tested, documentationOnly } = verifyFeatureTree(source, pr, run, deadline, read, log, checkDocs)
  assert.match(merged.tree.sha, sha)
  assert.equal(merged.parents[0].sha, pr.base.sha)
  const fresh = read('actions/runs/' + run.id)
  for (const key of ['id', 'run_attempt', 'workflow_id', 'check_suite_id', 'head_sha', 'status', 'conclusion']) {
    assert.equal(fresh[key], run[key], 'CI changed during verification: ' + key)
  }
  return { source, number: pr.number, head: pr.head.sha, base: pr.base.sha, tree: merged.tree.sha,
    tested: tested.sha, runId: run.id, attempt: run.run_attempt, ...(documentationOnly && { documentationOnly }) }
}

function assertQueueRules(read) {
  const rules = read('rules/branches/dev')
  const checks = [...FEATURE_CHECKS.slice(1), 'Dev queue']
  assert.ok(rules.some(({ type, parameters }) => type === 'required_status_checks' &&
    parameters.strict_required_status_checks_policy === true && checks.every(name =>
      parameters.required_status_checks.some(c => c.context === name && c.integration_id === 15368))),
  'Dev must require original CI and the Actions queue check')
  assert.ok(rules.some(({ type, parameters }) => type === 'pull_request' &&
    parameters.required_review_thread_resolution === true && parameters.allowed_merge_methods.length === 1 &&
    parameters.allowed_merge_methods[0] === 'merge'), 'Dev must require reviewed merge commits')
}

function verifyCandidate({ number, head, dev, admission = false }, {
  read = githubRead, log, actions = false, graphql = queryReview,
  review = number => reviewState(number, actions, graphql),
} = {}) {
  assert.ok(positive(number))
  assert.match(head, sha)
  assert.match(dev, sha)
  const pr = read('pulls/' + number)
  assert.equal(pr.number, number)
  assert.equal(pr.head.sha, head)
  assert.equal(pr.base.sha, dev)
  assert.equal(pr.state, 'open')
  assert.equal(pr.merged, false)
  assert.equal(pr.mergeable, true)
  assert.equal(pr.mergeable_state, admission ? 'blocked' : 'clean')
  const proof = evidence(pr, Math.floor(Date.now() / 1000) * 1000, read, log, true)
  assertQueueRules(read)
  if (admission) {
    if (!proof.documentationOnly) {
      const diff = read('compare/' + dev + '...' + head)
      assert.equal(diff.status, 'ahead')
      assert.equal(diff.merge_base_commit.sha, dev)
    }
    assert.equal(protectedDev(read), dev)
    return proof
  }
  const { ref, pullRequest } = review(number)
  assert.equal(ref.target.oid, dev)
  if (actions) {
    const branch = read('branches/dev')
    assert.equal(checkedTip(branch), dev)
    // The branch summary is required. A ruleset-only branch may omit its
    // classic status policy, but malformed evidence must never mean absent.
    const { protection } = branch
    assert.ok(protection && typeof protection === 'object' && !Array.isArray(protection),
      'Missing dev protection summary')
    if (Object.hasOwn(protection, 'enabled')) assert.equal(protection.enabled, true)
    if (Object.hasOwn(protection, 'required_status_checks')) {
      const required = protection.required_status_checks
      assert.ok(Array.isArray(required?.checks), 'Incomplete dev status checks')
      for (const name of FEATURE_CHECKS.slice(1)) {
        assert.ok(required.checks.some(c => c.context === name && c.app_id === 15368),
          'Missing Actions check ' + name)
      }
    }
  } else if (ref.branchProtectionRule !== null) {
    const rule = ref.branchProtectionRule
    assert.equal(rule.requiresStrictStatusChecks, true)
    for (const name of FEATURE_CHECKS.slice(1)) {
      assert.ok(rule.requiredStatusChecks.some(c => c.context === name && c.app?.databaseId === 15368),
        'Missing Actions check ' + name)
    }
  }
  assert.equal(pullRequest.headRefOid, head)
  assert.equal(pullRequest.reviewThreads.pageInfo.hasNextPage, false, 'Incomplete review history')
  assert.ok(pullRequest.reviewThreads.nodes.every(t => t.isResolved === true), 'Unresolved review threads')
  return proof
}

function verifyCut(source, { read = githubRead, log, reportPush = false } = {}) {
  assert.match(source, sha)
  const dev = protectedDev(read)
  if (source !== dev) {
    const diff = read('compare/' + source + '...' + dev)
    assert.equal(diff.status, 'ahead')
    assert.equal(diff.base_commit.sha, source)
    assert.equal(diff.merge_base_commit.sha, source)
  }
  const commit = read('git/commits/' + source)
  assert.equal(commit.sha, source)
  assert.equal(commit.parents.length, 2, 'Expected a normal two-parent dev merge')
  const prs = read('commits/' + source + '/pulls?per_page=100')
  assert.ok(prs.length < 100, 'Incomplete merge history')
  const merged = prs.filter(p => p.merge_commit_sha === source && p.base.ref === 'dev' && p.merged_at)
  const direct = merged.filter(p => p.head.sha === commit.parents[1].sha)
  assert.equal(direct.length, 1, 'Expected one merged dev PR')
  assert.ok(positive(direct[0].number))
  const pr = read('pulls/' + direct[0].number)
  assert.equal(pr.number, direct[0].number)
  assert.equal(pr.head.sha, commit.parents[1].sha)
  assert.equal(pr.merge_commit_sha, source)
  assert.equal(pr.state, 'closed')
  assert.equal(pr.merged, true)
  const receipt = evidence(pr, Date.parse(pr.merged_at), read, log, reportPush)
  if (pr.head.ref.startsWith(batches.prefix)) {
    assert.ok(!receipt.documentationOnly, 'Batch requires full feature CI')
    const batch = batches.sourceCommit(read, pr.head.sha, pr.head.ref, pr.base.sha, receipt.tree)
    assert.equal(new Set(merged.map(p => p.number)).size, merged.length, 'Duplicate batch association')
    for (const indirect of merged.filter(p => p !== direct[0])) {
      assert.ok(batch.members.some(m => m.number === indirect.number && m.head === indirect.head.sha),
        'Unrelated PR associated with batch')
    }
    receipt.members = batch.members
  } else assert.equal(merged.length, 1, 'Expected one merged dev PR')
  assertFrozenSourceWorkflows(file => {
    const data = read('contents/' + file + '?ref=' + source)
    assert.equal(data.encoding, 'base64')
    return Buffer.from(data.content, 'base64').toString('utf8')
  })
  return receipt
}

// Walk first parents, never workflow completion times. Missing evidence cannot
// advance the candidate, and every fallback is visible to the release operator.
function latest({ read = githubRead, log, warn = console.error } = {}) {
  const tip = protectedDev(read)
  let source = tip
  for (let i = 0; i < 25 && source; i++) {
    assert.match(source, sha)
    const commit = read('git/commits/' + source)
    assert.equal(commit.sha, source)
    if (commit.parents.length === 2) {
      let proof
      try {
        proof = verifyCut(source, { read, log })
      } catch (error) {
        warn('Unverified ' + source + ': ' + error.message.split('\n')[0])
      }
      if (proof) {
        assert.equal(protectedDev(read), tip, 'Dev moved during selection. Run latest again.')
        return { ...proof, tip, behindBy: i }
      }
    } else warn('Ineligible parent count at ' + source)
    source = commit.parents[0]?.sha
  }
  throw new Error('No verified source in the most recent 25 dev commits')
}

module.exports = { verifyCandidate, verifyCut, latest }
if (require.main === module) {
  const args = process.argv.slice(2)
  const inspect = args.length === 2 && args[0] === 'check'
  if (!inspect && !(args.length === 1 && args[0] === 'latest')) {
    throw new Error('Usage: node scripts/dev-source.cjs check MERGE_SHA | latest')
  }
  const reportPush = process.env.GITHUB_ACTIONS === 'true'
  if (reportPush) {
    assert.ok(inspect && process.env.GITHUB_EVENT_NAME === 'push' && process.env.GITHUB_REF === 'refs/heads/dev')
    assert.equal(process.env.GITHUB_SHA, args[1])
  }
  const receipt = inspect ? verifyCut(args[1], { reportPush }) : latest()
  if (reportPush) {
    assert.equal(process.env.GITHUB_SHA, receipt.source)
    const title = receipt.documentationOnly ? 'Documentation only. Use latest for a verified release source.' : 'Verified dev source'
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, '## ' + title + '\n\n```json\n' + JSON.stringify(receipt, null, 2) + '\n```\n')
  }
  console.log(JSON.stringify(receipt, null, 2))
}
