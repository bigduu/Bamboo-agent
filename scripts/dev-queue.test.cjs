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
    labels: page({ name: "review:agent" }), latestOpinionatedReviews: page(), reviewThreads: page(),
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
    ({ node }) => node.reviewThreads.nodes.push({ isResolved: false }),
    ({ node }) => node.reviewThreads.pageInfo.hasNextPage = true,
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

const land = ({ number, head }) => ["--land", String(number), head];
const ready = pr(2, { mergeState: "CLEAN" });
const proof = { runId: 77, tree: "c".repeat(40), tested: "b".repeat(40) };
const merged = { merged: true, sha: "9".repeat(40) };
const commit = { sha: merged.sha, parents: [{ sha: dev }, { sha: ready.head }], tree: { sha: proof.tree } };

test("land waits locally through another turn and GitHub transitions then verifies and merges its own exact head", () => {
  const earlier = pr(1, { mergeState: "CLEAN" });
  const reads = [[ready, earlier], [pr(2, { mergeable: "UNKNOWN" })], [pr(2, validating)], [ready], [ready]];
  const calls = [];
  const result = run(land(ready), {
    read: () => ({ dev, prs: reads.shift() }),
    wait: (seconds) => calls.push(seconds),
    verify: (candidate) => { calls.push(candidate); return proof; },
    merge: (...args) => { calls.push(args); return merged; },
    commit: (id) => { calls.push(id); return commit; },
  });
  assert.match(result, /Merged #2 /);
  assert.deepEqual(calls, [5, 10, 20, { number: 2, head: ready.head, dev }, [2, ready.head], merged.sha]);
  assert.equal(reads.length, 0);
});

test("land bounds waiting and stops at a changed head, rejection or failure", () => {
  let waits = 0;
  const read = () => ({ dev, prs: [pr(2, validating)] });
  assert.throws(() => run(land(ready), { read, wait: (s) => { assert.ok(s <= 60); waits++; } }), /Timed out/);
  assert.equal(waits, 120);
  for (const fields of [{ head: dev }, { labels: ["review:needed"] }, { review: "CHANGES_REQUESTED" },
    { checks: "FAILURE" }, { branch: "renamed" }]) {
    let state = read();
    assert.throws(() => run(land(ready), {
      read: () => state, wait: () => { state = { dev, prs: [{ ...ready, ...fields }] }; },
    }), /changed|cannot land/);
  }
});

test("land refreshes once without adopting a new head or merging after sync", () => {
  const writes = [];
  let candidate = pr(2);
  const api = {
    read: () => ({ dev, prs: [candidate] }),
    update: (...args) => { writes.push(args); candidate = { ...ready, head: proof.tree }; },
  };
  assert.throws(() => run(land(ready), api), /Not merged. Review the new head/);
  assert.throws(() => run(land(ready), api), /changed/);
  assert.deepEqual(writes, [[2, ready.head]]);
});

test("land rechecks the queue after CI verification and never retries an ambiguous write", () => {
  const initial = { dev, prs: [ready] };
  let writes = 0;
  const api = {
    read: () => initial, verify: () => proof,
    merge: () => { writes++; throw new Error("connection closed"); },
  };
  assert.throws(() => run(land(ready), { ...api, verify: () => { throw new Error("stale CI"); } }), /stale CI/);
  assert.throws(() => run(land(ready), { ...api, verify: () => null }), /Missing CI proof/);
  for (const fresh of [
    { ...initial, dev: proof.tree }, { dev, prs: [ready, { ...ready, number: 1 }] },
    ...[{ labels: [] }, { checks: "FAILURE" }, { mergeState: "BEHIND" }, { head: dev },
      { mergeState: "BLOCKED" }, { unresolved: true }, { draft: true }].map((fields) => ({ dev, prs: [{ ...ready, ...fields }] })),
  ]) {
    const reads = [initial, fresh];
    assert.throws(() => run(land(ready), { ...api, read: () => reads.shift() }), /changed/);
  }
  assert.equal(writes, 0);
  assert.throws(() => run(land(ready), api), /connection closed/);
  assert.equal(writes, 1);
});

test("land uses a normal pinned merge and fails closed on missing receipts or wrong parents or tree", () => {
  const { response, node } = graphQL();
  node.mergeStateStatus = "CLEAN";
  const writes = [];
  const attempt = (receipt, actual) => {
    const api = github((...args) => {
      if (args[0] === "graphql") return JSON.stringify(response);
      if (args[0] === "--method") { writes.push(args); return JSON.stringify(receipt); }
      assert.equal(args[0], "repos/bigduu/Bamboo-agent/git/commits/" + merged.sha);
      return JSON.stringify(actual);
    });
    return run(land(pr(1)), { ...api, verify: () => proof });
  };
  assert.throws(() => attempt({ ...merged, merged: false }), /unconfirmed/);
  const parents = [{ sha: dev }, { sha: pr(1).head }];
  for (const fields of [{ parents: [parents[0]] }, { parents: [{ sha: proof.tree }, parents[1]] },
    { parents: commit.parents }, { tree: { sha: dev } }, { sha: dev }]) {
    assert.throws(() => attempt(merged, { ...commit, parents, ...fields }), /Do not release/);
  }
  assert.match(attempt(merged, { ...commit, parents }), /Merged #1/);
  assert.equal(writes.length, 7);
  for (const write of writes) assert.deepEqual(write, ["--method", "PUT", "repos/bigduu/Bamboo-agent/pulls/1/merge",
    "-f", "merge_method=merge", "-f", `sha=${pr(1).head}`]);
});

test("sync stops the landing attempt for fresh approval, even with two agents targeting the same head", () => {
  let state = { dev, prs: [pr(2)] };
  const writes = [];
  const api = {
    read: () => state,
    update: (...args) => {
      writes.push(args);
      state = { dev, prs: [{ ...ready, head: "f".repeat(40) }] };
    },
  };
  let outer = true;
  api.read = () => {
    const before = state;
    if (outer) {
      outer = false;
      assert.throws(() => run(land(ready), api), /Review the new head/);
    }
    return before;
  };
  assert.throws(() => run(land(ready), api), /changed/);
  assert.deepEqual(writes, [[2, ready.head]]);
});

test("a lost sync response never replays the update", () => {
  let writes = 0;
  assert.throws(() => run(land(ready), {
    read: () => ({ dev, prs: [pr(2)] }),
    update: () => { writes++; throw new Error("EOF"); },
  }), /Update unconfirmed/);
  assert.equal(writes, 1);
});

test("a green PR with unresolved threads cannot starve the next reviewed PR", () => {
  const { response, node, pullRequests } = graphQL();
  node.mergeStateStatus = "CLEAN";
  node.reviewThreads.nodes.push({ isResolved: false });
  const second = graphQL().node;
  second.number = 2;
  pullRequests.nodes.push(second);
  const status = run([], github(() => JSON.stringify(response)));
  assert.match(status, /#1 +skip +unresolved/);
  assert.match(status, /#2 +sync/);
});

test("land retries transient polling reads with a bound and never retries a write", () => {
  const waits = [];
  const api = {
    read() { throw new Error("EOF"); },
    wait(s) { waits.push(s); },
    merge() { assert.fail("never merge on a failed read"); },
  };
  assert.throws(() => run(land(ready), api), /EOF/);
  assert.deepEqual(waits, [2, 4, 8]);
  assert.throws(() => run(land(ready), { ...api, read() { throw new Error("HTTP 403"); } }), /HTTP 403/);
  assert.deepEqual(waits, [2, 4, 8]);
});
