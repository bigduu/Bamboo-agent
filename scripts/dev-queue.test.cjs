"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const { github, run, selectQueue } = require("./dev-queue.cjs");

const dev = "d".repeat(40);
const pr = (number, fields = {}) => ({
  number, createdAt: "2026-12-24T10:00:00Z", state: "OPEN", base: "dev",
  repo: "bigduu/Bamboo-agent", branch: `feature/${number}`, head: String(number).padStart(40, "a"),
  draft: false, labels: ["review:agent"], review: null, mergeable: "MERGEABLE",
  mergeState: "BEHIND", checks: "SUCCESS", grant: `dev-queue/${number}/${dev}/123/77/1`, ...fields,
});
const sync = ({ number, head }) => ["--sync", String(number), head];
const validating = { mergeState: "BLOCKED", checks: "PENDING", grant: undefined };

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

function refreshedQueue() {
  const { response, node, pullRequests } = graphQL();
  const next = graphQL().node;
  next.number = 2;
  next.headRefName = pr(2).branch;
  next.headRefOid = next.headRef.target.oid = next.commits.nodes[0].commit.oid = pr(2).head;
  pullRequests.nodes.push(next);
  node.labels.nodes = [];
  node.mergeStateStatus = "BLOCKED";
  const commit = node.commits.nodes[0].commit;
  commit.committedDate = new Date(Date.now() - 60_000).toISOString();
  commit.parents = { nodes: [{ oid: "f".repeat(40) }, { oid: dev }] };
  commit.statusCheckRollup.state = "PENDING";
  const writes = [];
  const api = github((...args) => {
    if (args[0] === "graphql") return JSON.stringify(response);
    writes.push(args);
  });
  return { node, commit, api, writes };
}

test("a fresh dev sync keeps its turn while the new head awaits review", () => {
  const { node, commit, api, writes } = refreshedQueue();
  for (const labels of [[], [{ name: "review:needed" }]]) {
    node.labels.nodes = labels;
    assert.throws(() => run(sync(pr(2)), api), /not next to sync/);
    assert.match(run([], api), /#1 +hold +.*review/);
    assert.throws(() => run(sync(pr(1)), api), /not next to sync/);
    commit.statusCheckRollup.state = "SUCCESS";
  }
  assert.deepEqual(writes, []);
  node.labels.nodes = [{ name: "review:agent" }];
  commit.statusCheckRollup.state = "PENDING";
  assert.match(run([], api), /#1 +validating/);
});

test("a held turn never authorizes a grant or a merge on green CI", () => {
  const { commit, api, writes } = refreshedQueue();
  commit.statusCheckRollup = admissionFixture().rollup;
  assert.throws(() => run(["--admit", "1", pr(1).head, dev], api, dispatch), /Not the next dev admission/);
  assert.throws(() => run(land(pr(1)), { ...api, wait() {} }), /Timed out/);
  assert.deepEqual(writes, []);
});

test("a newly green PR cannot take a freshly synchronized turn before review or CI finishes", () => {
  const waiting = pr(1, { mergeState: "BLOCKED", freshSync: true, grant: undefined });
  const green = pr(2, { mergeState: "BLOCKED", missingGate: true, grant: undefined });
  for (const fields of [{ labels: [] }, { checks: "PENDING" }, { missingGate: true }]) {
    const state = { dev, prs: [green, { ...waiting, ...fields }] };
    assert.equal(selectQueue(state).front.number, 1);
    assert.throws(() => run(["--admit", "2", green.head, dev], { read: () => state }, dispatch),
      /Not the next dev admission/);
  }
  const granted = pr(2, { mergeState: "CLEAN" });
  assert.equal(selectQueue({ dev, prs: [granted, waiting] }).front.number, 2);
});

test("the next PR can sync after a parked, failed, stale or superseded refresh", () => {
  for (const change of [
    ({ node }) => node.isDraft = true,
    ({ node }) => node.labels.nodes.push({ name: "review:changes" }),
    ({ node }) => node.reviewDecision = "CHANGES_REQUESTED",
    ({ node }) => node.mergeable = "CONFLICTING",
    ({ node }) => node.reviewThreads.nodes.push({ isResolved: false }),
    ({ commit }) => commit.statusCheckRollup.state = "FAILURE",
    ({ commit }) => commit.committedDate = new Date(Date.now() - 30 * 60_000).toISOString(),
    ({ commit }) => commit.committedDate = new Date(Date.now() + 60_000).toISOString(),
    ({ commit }) => commit.parents.nodes[1].oid = "b".repeat(40),
    ({ commit }) => commit.parents.nodes.pop(),
    ({ commit }) => commit.parents.nodes.push({ oid: "b".repeat(40) }),
  ]) {
    const fixture = refreshedQueue();
    change(fixture);
    run(sync(pr(2)), fixture.api);
    assert.equal(fixture.writes.length, 1);
  }
});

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
const proof = { runId: 77, attempt: 1, tree: "c".repeat(40), tested: "b".repeat(40) };
const merged = { merged: true, sha: "9".repeat(40) };
const workflow = { id: 123, event: "workflow_dispatch", head_sha: dev, path: ".github/workflows/dev-queue.yml",
  head_branch: "dev", run_attempt: 1, status: "completed", conclusion: "success" };
const workflowStatus = () => workflow;
const commit = { sha: merged.sha, parents: [{ sha: dev }, { sha: ready.head }], tree: { sha: proof.tree } };

test("land waits locally through another turn and GitHub transitions then verifies and merges its own exact head", () => {
  const earlier = pr(1, { mergeState: "CLEAN" });
  const reads = [[ready, earlier], [pr(2, { mergeable: "UNKNOWN" })], [pr(2, validating)], [ready], [ready]];
  const calls = [];
  const result = run(land(ready), {
    read: () => ({ dev, prs: reads.shift() }), workflow: workflowStatus,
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
    read: () => initial, workflow: workflowStatus, verify: () => proof,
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
  node.commits.nodes[0].commit.statusCheckRollup.contexts = { pageInfo: { hasNextPage: false }, nodes: [
    ...["Validation Source", "Test", "E2E Tests", "Feature Unit and E2E"].map(name => ({
      name, status: "COMPLETED", conclusion: "SUCCESS", checkSuite: { app: { databaseId: 15368 } },
    })),
    { name: "Dev queue", status: "COMPLETED", conclusion: "SUCCESS", externalId: `dev-queue/1/${dev}/123/77/1`,
      checkSuite: { app: { databaseId: 15368 } } },
  ] };
  const writes = [];
  const attempt = (receipt, actual) => {
    const api = github((...args) => {
      if (args[0] === "graphql") return JSON.stringify(response);
      if (args[0] === "--method") { writes.push(args); return JSON.stringify(receipt); }
      assert.equal(args[0], "repos/bigduu/Bamboo-agent/git/commits/" + merged.sha);
      return JSON.stringify(actual);
    });
    return run(land(pr(1)), { ...api, workflow: workflowStatus, verify: () => proof });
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

const dispatch = {
  GITHUB_ACTIONS: "true", GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_REPOSITORY: "bigduu/Bamboo-agent",
  GITHUB_REF: "refs/heads/dev", GITHUB_SHA: dev, GITHUB_WORKFLOW_SHA: dev, GITHUB_REF_PROTECTED: "true",
  GITHUB_WORKFLOW_REF: "bigduu/Bamboo-agent/.github/workflows/dev-queue.yml@refs/heads/dev", GITHUB_RUN_ID: "123", GITHUB_RUN_ATTEMPT: "1",
};

function admissionFixture() {
  const { node, response } = graphQL();
  node.mergeStateStatus = "BLOCKED";
  const checks = ["Validation Source", "Feature Unit and E2E", "Test", "E2E Tests"].map(name => ({
    name, status: "COMPLETED", conclusion: "SUCCESS", checkSuite: { app: { databaseId: 15368 } },
  }));
  const rollup = node.commits.nodes[0].commit.statusCheckRollup;
  rollup.contexts = { pageInfo: { hasNextPage: false }, nodes: checks };
  const writes = [];
  const api = github((...args) => {
    if (args[0] === "graphql") return JSON.stringify(response);
    writes.push(args);
    return JSON.stringify({ head_sha: pr(1).head, app: { id: 15368 }, name: "Dev queue", conclusion: "success",
      external_id: `dev-queue/1/${dev}/123/77/1` });
  });
  api.verify = (candidate) => {
    assert.deepEqual(candidate, { number: 1, head: pr(1).head, dev, admission: true });
    return proof;
  };
  return { api, writes, node, checks, rollup };
}

test("the trusted dispatch grants exactly one successful Actions check to the verified leader", () => {
  const args = ["--admit", "1", pr(1).head, dev];
  const { api, writes } = admissionFixture();
  for (const key of Object.keys(dispatch)) {
    assert.throws(() => run(args, api, { ...dispatch, [key]: "false" }));
  }
  for (const change of [
    x => x.node.reviewThreads.nodes.push({ isResolved: false }),
    x => x.checks.pop(), x => x.checks[1].checkSuite.app.databaseId = 42,
    x => x.checks[0].conclusion = "SKIPPED", x => x.checks[3].status = "IN_PROGRESS",
    x => x.rollup.contexts.pageInfo.hasNextPage = true,
    x => x.rollup.state = "FAILURE",
    x => x.api.verify = () => null,
    x => x.api.verify = () => { x.node.labels.nodes = []; return proof; },
    x => x.api.verify = () => { x.node.mergeStateStatus = "BEHIND"; return proof; },
  ]) {
    const x = admissionFixture();
    change(x);
    assert.throws(() => run(args, x.api, dispatch));
    assert.deepEqual(x.writes, []);
  }
  assert.deepEqual(writes, []);
  assert.match(run(args, api, dispatch), /Admitted #1/);
  assert.deepEqual(writes, [["--method", "POST", "repos/bigduu/Bamboo-agent/check-runs",
    "-f", "name=Dev queue", "-f", `head_sha=${pr(1).head}`, "-f", "status=completed", "-f", "conclusion=success",
    "-f", `external_id=dev-queue/1/${dev}/123/77/1`, "-f", "details_url=https://github.com/bigduu/Bamboo-agent/actions/runs/123"]]);
});

test("land dispatches once for the green blocked leader and waits for its own admission before a pinned merge", () => {
  const waiting = { ...ready, mergeState: "BLOCKED", grant: undefined, missingGate: true };
  const writes = [];
  const attempt = (job, leader = ready, nextDev = dev) => {
    let fresh = false;
    return run(land(waiting), {
      read: () => fresh ? { dev: nextDev, prs: [leader] } : { dev, prs: [waiting] },
      dispatch: (request) => { assert.deepEqual(request, { number: 2, head: ready.head, dev }); return { workflow_run_id: 123 }; },
      workflow: id => { assert.equal(id, 123); fresh = true; return job; },
      verify: () => proof, wait() {},
      merge: (...args) => { writes.push(args); return merged; }, commit: () => commit,
    });
  };
  for (const fields of [{ id: 456 }, { head_sha: ready.head }, { conclusion: "failure" }, { head_branch: "main" }]) {
    assert.throws(() => attempt({ ...workflow, ...fields }));
  }
  assert.throws(() => attempt(workflow, { ...ready, grant: "wrong" }));
  assert.throws(() => attempt(workflow, ready, proof.tree));
  assert.throws(() => attempt(workflow, { ...ready, unresolved: true }));
  assert.throws(() => run(land(ready), { read: () => ({ dev, prs: [{ ...ready, grant: undefined }] }) }), /missing Dev queue/);
  assert.deepEqual(writes, []);
  assert.match(attempt(workflow), /Merged #2/);
  assert.deepEqual(writes, [[2, ready.head]]);
});

test("admission requires all real CI contexts even if GitHub reports a missing required check", () => {
  const { api, rollup, checks } = admissionFixture();
  for (const state of ["SUCCESS", "EXPECTED", "PENDING"]) {
    rollup.state = state;
    assert.match(run([], api), /#1 +admit/);
  }
  checks.push({ context: "unrelated", state: "PENDING" });
  assert.doesNotMatch(run([], api), /#1 +admit/);
  checks.pop();
  checks.push({ context: "Dev queue", state: "SUCCESS" });
  assert.doesNotMatch(run([], api), /#1 +admit/);
});

test("a second agent cannot jump ahead or reuse a prior grant for another dev base", () => {
  const target = { ...ready, grant: undefined, mergeState: "BLOCKED", missingGate: true };
  const older = { ...target, number: 1, head: pr(1).head };
  let grants = 0;
  const api = { read: () => ({ dev, prs: [target, older] }), grant: () => grants++ };
  assert.throws(() => run(["--admit", "2", ready.head, dev], api, dispatch), /Not the next/);
  assert.equal(grants, 0);
  assert.throws(() => run(land(ready), {
    read: () => ({ dev: proof.tree, prs: [ready] }), workflow: workflowStatus,
  }), /Unexpected Dev queue/);
});

test("dispatch targets the trusted workflow on dev with the reviewed and base SHA", () => {
  const api = github((...args) => {
    assert.deepEqual(args, ["--method", "POST", "repos/bigduu/Bamboo-agent/actions/workflows/dev-queue.yml/dispatches",
      "-H", "X-GitHub-Api-Version: 2026-03-10", "-f", "ref=dev", "-f", "inputs[number]=2",
      "-f", `inputs[head]=${ready.head}`, "-f", `inputs[dev]=${dev}`]);
    return JSON.stringify({ workflow_run_id: 123 });
  });
  assert.equal(api.dispatch({ number: 2, dev, head: ready.head }).workflow_run_id, 123);
});

test("the first grant holds its turn while GitHub updates the merge status", () => {
  const granted = { ...ready, mergeState: "BLOCKED" };
  const other = pr(1, { mergeState: "BLOCKED", grant: undefined, missingGate: true });
  const state = { dev, prs: [other, granted] };
  assert.equal(selectQueue(state).front.number, 2);
  assert.throws(() => run(["--admit", "1", other.head, dev], { read: () => state }, dispatch), /Not the next/);
});

test("interrupted dispatch and changed CI never produce a second request or a merge", () => {
  const writes = [];
  const api = {
    workflow: workflowStatus, wait() {},
    dispatch() { writes.push("dispatch"); throw new Error("EOF"); },
    merge() { writes.push("merge"); },
  };
  const blocked = { ...ready, mergeState: "BLOCKED", grant: undefined, missingGate: true };
  assert.throws(() => run(land(ready), { ...api, read: () => ({ dev, prs: [blocked] }) }), /EOF/);
  for (const change of [{ attempt: 2 }, { runId: 78 }]) {
    assert.throws(() => run(land(ready), {
      ...api, read: () => ({ dev, prs: [ready] }), verify: () => ({ ...proof, ...change }),
    }), /grant differs/);
  }
  assert.deepEqual(writes, ["dispatch"]);
});

test("only the reviewed dev workflow can issue the required check in this repository", () => {
  const { readFileSync, readdirSync } = require("node:fs");
  const dir = ".github/workflows/";
  const file = "dev-queue.yml";
  const writer = readFileSync(dir + file, "utf8");
  assert.match(writer, /on:\n  workflow_dispatch:/);
  assert.match(writer, /github.ref == 'refs\/heads\/dev'/);
  assert.match(writer, /github.ref_protected && github.sha == inputs.dev/);
  assert.match(writer, /ref: \$\{\{ github.sha \}\}\n          persist-credentials: false/);
  assert.deepEqual(writer.match(/[-a-z]+: write/g), ["checks: write"]);
  assert.doesNotMatch(writer, /pull_request_target|secrets\.|continue-on-error/);
  for (const name of readdirSync(dir).filter(name => name !== file && /\.ya?ml$/.test(name))) {
    assert.doesNotMatch(readFileSync(dir + name, "utf8"), /checks:\s*write|permissions:\s*write-all|name:\s*["']?Dev queue\s*["']?$/m, name);
  }
});

test("the dev ruleset requires a merge PR and all four strict Actions checks without bypass actors", () => {
  const policy = require("../.github/dev-queue.ruleset.json");
  assert.equal(policy.target, "branch");
  assert.equal(policy.enforcement, "active");
  assert.deepEqual(policy.bypass_actors, []);
  assert.deepEqual(policy.conditions, { ref_name: { include: ["refs/heads/dev"], exclude: [] } });
  const rule = type => policy.rules.find(rule => rule.type === type).parameters;
  assert.deepEqual(rule("pull_request").allowed_merge_methods, ["merge"]);
  assert.equal(rule("pull_request").required_review_thread_resolution, true);
  assert.equal(rule("required_status_checks").strict_required_status_checks_policy, true);
  assert.deepEqual(rule("required_status_checks").required_status_checks,
    ["Test", "E2E Tests", "Feature Unit and E2E", "Dev queue"].map(context => ({ context, integration_id: 15368 })));
});
