// Run the archived admission workflows against the original Git and API fixtures.
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const { test } = require('node:test')
const { createHash } = require('node:crypto')
const sha256 = bytes => createHash('sha256').update(bytes).digest('hex')
const { verify, archivedBootstrap } = require('./tests/main-authority-bootstrap-fixture.cjs')

test('automatic inline bootstrap requires actual normal merge and CI evidence without main protection', async (t) => {
  await verify(t, archivedBootstrap('publisher'))
})

test('reviewed historical CI v2 preserves source admission', async (t) => {
  const v1 = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v1.yml', 'utf8')
  const v2 = fs.readFileSync('scripts/tests/fixtures/main-authority-ci-v2.yml', 'utf8')
  const sourceJob = (definition) => definition.split('  validation-source:\n')[1].split('\n  quick-checks:')[0]
  assert.equal(sourceJob(v2), sourceJob(v1))
  assert.notEqual(sha256(v1), sha256(v2))
  await verify(t, archivedBootstrap('publisher'), 'v2')
})

test('real 274-block E2E inventory is authenticated across both matrices and every API page', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v3', 'publication', {
      inventoryFixture: path.join(__dirname, 'tests/fixtures/grouped-inventory-46b52ce8.json.gz'),
      exercise: ({run, plans, blockName}) => {
        const plan = plans.find(p => p.profile === 'all-features')
        assert.equal(plan.blocks.length, 274)
        assert.equal(plan.inventory, 12397)
        assert.equal(plan.blocks.reduce((n, b) => n + b.ignored, 0), 38)
        assert.deepEqual([1, 2].map(f => plan.blocks.filter(b => b.matrixFamily === f).length), [137, 137])
        const good = run(); assert.equal(good.status, 0, good.stderr)
        assert.match(good.calls, /actions\/runs\/222\/jobs\?filter=latest&per_page=10&page=30/)
        const secondName = blockName(plan, plan.blocks.find(b => b.matrixFamily === 2))
        const fifteenMinutes = run(x => {
          const job = x.routes['actions/runs/222/jobs?filter=latest&per_page=10&page=1'].jobs.find(j => j.name === secondName)
          const route = x.routes[`actions/jobs/${job.id}/logs`]
          const record = JSON.parse(Buffer.from(route.raw.trim().split(' ').at(-1), 'base64'))
          record.testDurationMs = 900000
          route.raw = `2026-10-20T02:58:00Z GROUPED_TEST_RESULT ${Buffer.from(JSON.stringify(record)).toString('base64')}\n`
        })
        assert.equal(fifteenMinutes.status, 0, fifteenMinutes.stderr)
        for (const mutate of [
          jobs => jobs.splice(jobs.findIndex(j => j.name === secondName), 1),
          jobs => jobs.push({...jobs.find(j => j.name === secondName), id: 999999}),
          jobs => { jobs.find(j => j.name === secondName).conclusion = 'skipped' },
        ]) {
          const bad = run(x => mutate(x.routes['actions/runs/222/jobs?filter=latest&per_page=10&page=1'].jobs))
          assert.notEqual(bad.status, 0, 'a missing, duplicate or skipped second-family block must fail admission')
        }
      },
    })
})

test('historical grouped CI retains independently authenticated complete release evidence', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v3')
})

test('historical native crate CI retains its original Build evidence', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v4')
})

test('actual main3488 native crate CI retains its original verifier and Build evidence', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v4-main-3488')
})

test('published native crate CI retains its original Platform Tests evidence', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v5')
})

test('historical server blocks retain their complete original test contract', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v6')
})

test('historical v8 feature workflow preserves authenticated legacy release acceptance', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v8')
})

test('eighty native CI jobs require every latest and original-attempt page', async (t) => {
  await verify(t,
    archivedBootstrap('publisher'), 'v5', 'publication', {
      exercise: async ({run}) => {
        const latest = 'actions/runs/222/jobs?filter=latest&per_page=10&page=1'
        const attempt = 'actions/runs/222/attempts/1/jobs?per_page=10&page=1'
        const paged = (change = () => {}) => input => {
          for (const route of [latest, attempt]) {
            const jobs = input.routes[route].jobs
            jobs.unshift(...['Quick Checks', 'Main Release Admission'].map((name, index) => ({
              ...jobs[0], id: 99000 + index, name, conclusion: 'skipped',
            })))
            assert.ok(jobs.length >= 80)
          }
          change(input)
        }
        await t.test('all pages are aggregated with ten jobs per request', () => {
          const result = run(paged())
          assert.equal(result.status, 0, result.stderr)
          for (const route of [latest, attempt]) assert.ok(result.calls.includes(route.replace(/&page=1$/, '&page=9')))
          assert.doesNotMatch(result.calls, /\/jobs\?[^\n]*per_page=100/)
          assert.match(result.calls, /\/pulls\?per_page=100&page=1/)
          assert.match(result.calls, /\/runs\?event=pull_request[^\n]*per_page=100&page=1/)
        })
        for (const route of [latest, attempt]) await t.test(`later page transport failure rejects ${route}`, () => {
          const failedRoute = route.replace(/&page=1$/, '&page=8')
          const result = run(paged(), {FIXTURE_API_FAILURE_ROUTE: failedRoute})
          assert.notEqual(result.status, 0)
          assert.equal(result.output, '')
          assert.equal(result.calls.trim().split('\n').filter(call => call === failedRoute).length, 1)
        })
        for (const [name, route, change] of [
          ['missing later job', latest, jobs => jobs.pop()],
          ['duplicate on a later page', latest, jobs => jobs.push({...jobs.at(-1)})],
          ['failed later job', latest, jobs => { jobs.at(-1).conclusion = 'failure' }],
          ['missing original-attempt membership', attempt, jobs => jobs.pop()],
          ['duplicate original-attempt membership', attempt, jobs => jobs.push({...jobs.at(-1)})],
        ]) await t.test(name, () => {
          const result = run(paged(input => change(input.routes[route].jobs)))
          assert.notEqual(result.status, 0, name)
          assert.equal(result.output, '')
          assert.ok(result.calls.includes(route.replace(/&page=1$/, '&page=8')))
        })
      },
    })
})

test('historical main-push admission executes the same pinned verifier with read-only authority', async (t) => {
  await verify(t,
    archivedBootstrap('ci'), 'v8', 'main')
})
