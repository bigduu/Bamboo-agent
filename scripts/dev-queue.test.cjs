"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const { github, run, selectQueue } = require("./dev-queue.cjs");

const dev = "d".repeat(40);
const pr = (number, fields = {}) => ({
  number, createdAt: "2026-12-24T10:00:00Z", state: "OPEN", base: "dev",
  repo: "bigduu/Bamboo-agent", branch: `feature/${number}`, head: String(number).padStart(40, "a"),
  draft: false, labels: ["review:agent"], review: null, mergeable: "MERGEABLE",
  mergeState: "BEHIND", checks: "SUCCESS", ...fields,
});
const sync = ({ number, head }) => ["--sync", String(number), head];
const validating = { mergeState: "BLOCKED", checks: "PENDING" };

test("status is read-only and all agents see the same order regardless of GitHub list order", () => {
  const prs = [pr(1), pr(3, validating), pr(4, { mergeState: "CLEAN" }),
    pr(2), pr(5, { createdAt: "2026-12-23T10:00:00Z" })];
  const api = { read: () => ({ dev, prs }) };
  const status = run([], api);
  assert.match(status, /#4 +ready +clean/);
  assert.match(status, /#3 +wait for #4 +checks running/);
  assert.match(status, /#5 +wait for #4 +behind dev/);
  assert.equal(run([], { read: () => ({ dev, prs: [...prs].reverse() }) }), status);
  assert.deepEqual(selectQueue({ dev, prs }).rows.map((p) => p.number), [4, 3, 5, 1, 2]);
});

test("only the oldest eligible behind PR can update and it keeps the turn through validation", () => {
  const first = pr(1);
  const second = pr(2);
  let state = { dev, prs: [second, first] };
  const writes = [];
  const api = { read: () => state, update: (...args) => writes.push(args) };
  assert.throws(() => run(sync(second), api));
  run(sync(first), api);
  for (const fields of [
    { mergeable: "UNKNOWN", mergeState: "UNKNOWN", checks: undefined },
    { mergeState: "BLOCKED", checks: undefined }, validating, { mergeState: "CLEAN" },
  ]) {
    state = { dev, prs: [second, pr(1, { head: "f".repeat(40), ...fields })] };
    assert.throws(() => run(sync(second), api));
    assert.throws(() => run(sync(first), api));
  }
  assert.deepEqual(writes, [[1, first.head]]);
  state = { dev: "c".repeat(40), prs: [second] };
  run(sync(second), api);
  assert.deepEqual(writes, [[1, first.head], [2, second.head]]);
});

test("invalid selectors, excluded PRs, failures and unknown states never write", () => {
  const writes = [];
  const reject = (p, args = sync(p)) => assert.throws(() => run(args, {
    read: () => ({ dev, prs: [p] }), update: (...args) => writes.push(args),
  }));
  for (const args of [["--sync"], ["--sync", "1", "abc"], [...sync(pr(1)), "--force"],
    ["--merge", "1", pr(1).head], ["--sync", "1x", pr(1).head], sync(pr(2)), sync(pr(1, { head: dev }))]) {
    reject(pr(1), args);
  }
  for (const fields of [
    { state: "CLOSED" }, { draft: true }, { base: "main" }, { repo: "fork/Bamboo-agent" },
    { branch: "main" }, { branch: "dev" }, { branch: "release/abc" }, { branch: "bamboo/release/abc" },
    { labels: [] }, { labels: ["review:agent", "review:needed"] },
    { labels: ["review:agent", "review:changes"] }, { review: "CHANGES_REQUESTED" },
    { review: "REVIEW_REQUIRED" }, { mergeable: "CONFLICTING" }, { mergeState: "DIRTY" },
    { mergeable: "UNKNOWN" }, { mergeState: "UNKNOWN" }, { checks: "FAILURE" },
    { checks: "ERROR" }, { checks: "EXPECTED" }, { checks: undefined },
    { mergeState: "BLOCKED" }, { mergeState: "CLEAN" }, validating,
  ]) reject(pr(1, fields));
  assert.deepEqual(writes, []);
  assert.equal(selectQueue({ dev, prs: [pr(1, { checks: "FAILURE" }), pr(2)] }).front.number, 2);
});

test("a new dev, head, branch, review, eligibility or queue leader invalidates sync", () => {
  const candidate = pr(1);
  const writes = [];
  for (const fresh of [
    { dev: "c".repeat(40), prs: [candidate] }, { dev, prs: [] },
    { dev, prs: [candidate, pr(2, validating)] },
    ...[{ head: dev }, { head: undefined }, { base: "main" }, { branch: "other" }, { labels: [] }, { repo: "fork/Bamboo-agent" },
      { checks: "FAILURE" }, { mergeState: "CLEAN" }].map((fields) => ({ dev, prs: [pr(1, fields)] })),
  ]) {
    const reads = [{ dev, prs: [candidate] }, fresh];
    assert.throws(() => run(sync(candidate), {
      read: () => reads.shift(), update: (...args) => writes.push(args),
    }));
  }
  assert.deepEqual(writes, []);
});

function graphQL() {
  const { head } = pr(1);
  const page = (...nodes) => ({ pageInfo: { hasNextPage: false }, nodes });
  const node = {
    number: 1, createdAt: "2026-12-24T10:00:00Z", state: "OPEN", baseRefName: "dev",
    headRepository: { nameWithOwner: "bigduu/Bamboo-agent" }, headRefName: "feature/1",
    headRefOid: head, headRef: { target: { oid: head } }, isDraft: false, reviewDecision: null,
    labels: page({ name: "review:agent" }), latestOpinionatedReviews: page(),
    mergeable: "MERGEABLE", mergeStateStatus: "BEHIND",
    commits: { nodes: [{ commit: { oid: head, statusCheckRollup: { state: "SUCCESS" } } }] },
  };
  const pullRequests = page(node);
  const response = { data: { repository: { dev: { target: { oid: dev } }, pullRequests } } };
  return { node, pullRequests, response };
}

test("GitHub receives only the intended update with expected_head_sha after complete, consistent reads", () => {
  const writes = [];
  const attempt = ({ response }) => run(sync(pr(1)), github((...args) => {
    if (args[0] === "graphql") return JSON.stringify(response);
    writes.push(args);
  }));
  for (const invalidate of [
    ({ response }) => response.errors = [{ message: "partial data" }],
    ({ pullRequests }) => pullRequests.pageInfo.hasNextPage = true,
    ({ node }) => node.labels.pageInfo.hasNextPage = true,
    ({ node }) => node.latestOpinionatedReviews.pageInfo.hasNextPage = true,
    ({ node }) => node.latestOpinionatedReviews.nodes.push({ state: "CHANGES_REQUESTED" }),
    ({ node }) => node.headRef = null,
    ({ node }) => node.headRef.target.oid = dev,
    ({ node }) => node.commits.nodes[0].commit.oid = dev,
  ]) {
    const data = graphQL();
    invalidate(data);
    assert.throws(() => attempt(data));
  }
  assert.deepEqual(writes, []);
  attempt(graphQL());
  assert.deepEqual(writes, [["--method", "PUT", "repos/bigduu/Bamboo-agent/pulls/1/update-branch",
    "-f", `expected_head_sha=${pr(1).head}`]]);
});
