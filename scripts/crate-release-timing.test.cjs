'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const { createPublicationTiming } = require('./crate-release.cjs')

test('nested monotonic phases account for self time without counting children twice', async () => {
  let clock = 0
  const records = []
  const timing = createPublicationTiming({ crates: ['bamboo-agent'], now: () => clock, report: record => records.push(record) })
  const value = await timing.run('2026.12.7', () => timing.span('bamboo-agent', 'preparation', async () => {
    clock += 2
    await timing.span('bamboo-agent', 'verification_compile', () => { clock += 19 })
    clock += 3
    return 'unchanged'
  }))
  assert.equal(value, 'unchanged')
  const spans = records.filter(record => record.type.endsWith('timing.v1'))
  assert.deepEqual(spans.map(record => [record.phase, record.elapsed_ms, record.self_ms]),
    [['verification_compile', 19, 19], ['preparation', 24, 5], ['publication', 24, 0]])
  const summary = records.at(-1)
  assert.equal(summary.measured_ms, 24)
  assert.equal(summary.elapsed_ms, 24)
  assert.equal(summary.dominant_phase, 'verification_compile')
  assert.equal(records.find(record => record.crate && record.type.endsWith('summary.v1')).measured_ms, 24)
})

test('failed phases preserve the exact exception and never emit payloads or unrecognized fields', async () => {
  const records = []
  const secret = 'TOKEN=DO_NOT_LOG\nhttps://private.example/path?token=123'
  const failure = new Error(secret)
  const timing = createPublicationTiming({ crates: ['bamboo-agent'], now: () => 1, report: record => records.push(record) })
  await assert.rejects(timing.run(secret, () =>
    timing.span(secret, secret, () => { throw failure }, { attempt: 1, wait_seconds: 120, output: secret, error: failure })),
  error => error === failure)
  assert.equal(records.at(-1).outcome, 'failed')
  assert.ok(records.every(record => record.version === null && record.crate === null))
  assert.doesNotMatch(JSON.stringify(records), /DO_NOT_LOG|private\.example|output|TOKEN/)
  assert.equal(records[0].attempt, 1)
  assert.equal(records[0].wait_seconds, 120)
})

test('broken reporting or clocks cannot change successful or failed publication', async () => {
  for (const now of [() => { throw new Error('clock') }, () => NaN, () => Infinity]) {
    const timing = createPublicationTiming({ crates: [], now, report: () => { throw new Error('sink') } })
    assert.equal(await timing.run('2026.12.1', () => timing.span(null, 'preflight', () => 42)), 42)
    const failure = new Error('original failure')
    await assert.rejects(timing.run('2026.12.1', () => timing.span(null, 'preflight', () => { throw failure })),
      error => error === failure)
  }
})

test('nested entry points do not reset state and later retries get fresh summaries', async () => {
  let clock = 0
  const records = []
  const timing = createPublicationTiming({ crates: ['bamboo-agent'], now: () => clock, report: record => records.push(record) })
  for (let attempt = 1; attempt <= 2; attempt++) {
    await timing.run('2026.12.1', () => timing.run('2026.12.1',
      () => timing.span('bamboo-agent', 'upload', () => { clock += 3; return { status: 0, output: 'not logged' } })))
  }
  const summaries = records.filter(record => record.type.endsWith('summary.v1') && record.crate === null)
  assert.equal(summaries.length, 2)
  assert.deepEqual(summaries.map(record => record.measured_ms), [3, 3])
})
