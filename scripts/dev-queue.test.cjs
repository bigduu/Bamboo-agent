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

test("five agents cannot refresh past a pending review even when GitHub returns a different order", () => {
  const members = [1, 2, 3, 4, 5].map(number => pr(number, { grant: undefined }));
  const updates = [];
  const api = {
    read: () => ({ dev, prs: [...members].reverse() }),
    update: number => updates.push(number),
  };
  run(sync(members[0]), api);
  members[0] = { ...members[0], ...validating, syncedAt: Date.now(), labels: [], head: "e".repeat(40) };
  for (const member of members.slice(1)) assert.throws(() => run(sync(member), api), /not next to sync/);
  assert.deepEqual(updates, [1]);
  members[0].draft = true;
  for (const member of members.slice(2)) assert.throws(() => run(sync(member), api), /not next to sync/);
  run(sync(members[1]), api);
  assert.deepEqual(updates, [1, 2]);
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
  return { node, commit, api, writes, nodes: pullRequests.nodes };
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
  const waiting = pr(1, { mergeState: "BLOCKED", syncedAt: Date.now(), grant: undefined });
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

test("retrying a failed sync cannot reclaim the turn after another PR synced to the same dev", () => {
  const { node, commit, api, writes, nodes } = refreshedQueue();
  const retry = admissionFixture().node;
  retry.number = 3;
  retry.headRefName = pr(3).branch;
  retry.headRefOid = retry.headRef.target.oid = retry.commits.nodes[0].commit.oid = pr(3).head;
  retry.createdAt = "2026-12-24T09:00:00Z";
  const earlier = retry.commits.nodes[0].commit;
  earlier.parents = commit.parents;
  earlier.committedDate = new Date(Date.now() - 35 * 60_000).toISOString();
  const rollup = earlier.statusCheckRollup;
  rollup.state = "FAILURE";
  const front = () => selectQueue(api.read()).front.number;
  nodes.unshift(retry);
  assert.equal(front(), 1);
  for (const state of ["PENDING", "SUCCESS"]) {
    rollup.state = state;
    rollup.contexts.nodes[0].status = state === "PENDING" ? "IN_PROGRESS" : "COMPLETED";
    assert.equal(front(), 1);
    node.labels.nodes = [{ name: "review:agent" }];
    assert.equal(front(), 1);
    nodes.reverse();
    assert.equal(front(), 1);
    assert.throws(() => run(["--admit", "3", pr(3).head, dev], api, dispatch), /Not the next dev admission/);
  }
  assert.deepEqual(writes, []);
  commit.statusCheckRollup.state = "FAILURE";
  assert.equal(front(), 3);
  commit.statusCheckRollup.state = "PENDING";
  earlier.committedDate = commit.committedDate;
  assert.equal(front(), 3);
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
    verify: (candidate, options) => { assert.equal(options.actions, false); calls.push(candidate); return proof; },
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

function batchFixture() {
  const { response, pullRequests } = graphQL();
  const members = [1, 2, 3, 4, 5].map(n => pr(n));
  const head = "7".repeat(40);
  const writes = [];
  const data = { "actions/workflows/ci.yml": { id: 9 } };
  const nodes = pullRequests.nodes = [];
  const add = (number, branch, sha, message = "") => {
    const { node, checks } = admissionFixture();
    node.number = number;
    node.headRefName = branch;
    node.headRefOid = node.headRef.target.oid = node.commits.nodes[0].commit.oid = sha;
    node.commits.nodes[0].commit.message = message;
    checks.forEach((check, i) => check.id = number + "-" + i);
    nodes.push(node);
    return node;
  };
  function put(sha, hash, files) {
    data["git/commits/" + sha] = { sha, tree: { sha: hash } };
    data["git/trees/" + hash + "?recursive=1"] = { sha: hash, truncated: false, tree: files };
  }
  const unchanged = { path: "src/main.rs", sha: "0".repeat(40), type: "blob", mode: "100644" };
  const older = "8".repeat(40);
  put(dev, "d".repeat(40), [unchanged]);
  put(older, "e".repeat(40), [unchanged]);
  const files = [], runs = [];
  for (const member of members) {
    const node = add(member.number, member.branch, member.head);
    node.mergeStateStatus = "BEHIND";
    const entry = { ...unchanged, path: "src/pr" + node.number + ".rs", sha: member.head };
    files.push(entry);
    put(member.head, String(node.number).repeat(40), [unchanged, entry]);
    data["compare/" + dev + "..." + member.head + "?per_page=1"] = {
      base_commit: { sha: dev }, merge_base_commit: { sha: older }, status: "diverged",
    };
    const repository = { full_name: member.repo };
    const ci = { id: 100 + node.number, run_attempt: 1, workflow_id: 9,
      repository, head_repository: repository, head_branch: member.branch, head_sha: member.head,
      event: "pull_request", path: ".github/workflows/ci.yml", conclusion: "success", status: "completed",
      pull_requests: [{ number: member.number }] };
    runs.push(ci);
    data["actions/runs/" + ci.id + "/jobs?filter=latest&per_page=100"] = {
      total_count: 4, jobs: admissionFixture().checks.map(c => ({ name: c.name, status: "completed", conclusion: "success" })),
    };
    data["actions/workflows/ci.yml/runs?event=pull_request&head_sha=" + member.head + "&per_page=100"] =
      { total_count: 1, workflow_runs: [ci] };
  }
  const api = github(() => JSON.stringify(response));
  api.get = route => {
    if (route.startsWith("pulls?")) return [];
    if (route.startsWith("git/matching-refs/")) return writes.filter(w => w.ref);
    assert.ok(data[route], route);
    return data[route];
  };
  api.commit = id => api.get("git/commits/" + id);
  api.post = (route, body) => {
    writes.push({ route, ...body });
    if (route === "git/trees") {
      assert.deepEqual(body.tree, files);
      put(head, proof.tree, [unchanged, ...structuredClone(body.tree)]);
      return { sha: proof.tree };
    }
    if (route === "git/commits") {
      assert.deepEqual(body.parents, [dev, ...members.map(m => m.head)]);
      return Object.assign(api.commit(head), { message: body.message, parents: body.parents.map(sha => ({ sha })) });
    }
    if (route === "git/refs") {
      writes.at(-1).object = { sha: head };
      return writes.at(-1);
    }
    assert.equal(route, "pulls");
    add(6, body.head, head, api.commit(head).message);
    return { number: 6, head: { sha: head }, base: { ref: "dev", sha: dev } };
  };
  api.verify = () => proof;
  api.grant = (sha, key) => {
    writes.push({ route: "grant", sha });
    return { head_sha: sha, name: "Dev queue", app: { id: 15368 }, conclusion: "success", external_id: key };
  };
  api.workflow = workflowStatus;
  api.merge = (number, sha) => {
    writes.push({ route: "merge", number, sha });
    data["git/commits/" + merged.sha] = { ...commit, parents: [{ sha: dev }, { sha: head }] };
    return merged;
  };
  const batch = ["--batch", ...members.map(m => m.number + ":" + m.head)];
  const admit = ["--admit", "6", head, dev];
  return { api, data, members, batch, admit, head, nodes, files, runs, writes, response };
}

test("five reviewed stale PRs open one recoverable batch, hold the queue and land a single tested merge", () => {
  const { batch, admit, head, api, writes, nodes } = batchFixture();
  assert.match(run(batch, api), /Opened batch #6/);
  assert.match(run(batch, api), /Existing batch #6/);
  const integration = nodes[5];
  integration.labels.nodes = [];
  assert.match(run([], api), /#6 +hold/);
  assert.throws(() => run(sync(pr(1)), api), /not next to sync/);
  assert.throws(() => run(admit, api, dispatch), /Not the next/);
  integration.labels.nodes = [{ name: "review:agent" }];
  assert.match(run(admit, api, dispatch), /Admitted #6/);
  integration.mergeStateStatus = "CLEAN";
  integration.commits.nodes[0].commit.statusCheckRollup.contexts.nodes.push({
    name: "Dev queue", status: "COMPLETED", conclusion: "SUCCESS", checkSuite: { app: { databaseId: 15368 } },
    externalId: `dev-queue/6/${dev}/123/77/1`,
  });
  nodes[2].labels.nodes = [];
  assert.throws(() => run(["--land", "6", head], api), /cannot land/);
  nodes[2].labels.nodes = [{ name: "review:agent" }];
  assert.match(run(["--land", "6", head], api), /Merged #6/);
  assert.deepEqual(writes.map(w => w.route), ["git/trees", "git/commits", "git/refs", "pulls", "grant", "merge"]);
  assert.equal(writes.at(-1).sha, head);
});

test("invalid membership, ordering, CI, paths or stale base writes no branch", () => {
  for (const change of [
    x => x.batch.splice(1, 2, x.batch[2], x.batch[1]),
    x => x.batch.splice(2), x => x.batch.push(x.batch[1]),
    x => x.files[0].path = ".github/workflows/ci.yml",
    x => x.files[0].path = "scripts/ci-change-scope.cjs",
    x => x.files[0].path = "src",
    x => x.batch[1] = x.batch[2], x => x.batch[3] += "a",
    x => x.nodes[1].isDraft = true, x => x.nodes[1].reviewThreads.nodes.push({ isResolved: false }),
    x => x.nodes[1].commits.nodes[0].commit.statusCheckRollup.contexts.nodes[0].conclusion = "SKIPPED",
    x => x.runs[2].head_sha = dev, x => x.runs[3].conclusion = "failure",
    x => x.data["actions/runs/101/jobs?filter=latest&per_page=100"].jobs[0].conclusion = "skipped",
    x => x.files[2].path = x.files[1].path, x => x.files[0].mode = "120000",
    x => x.data["git/trees/" + "1".repeat(40) + "?recursive=1"].tree.shift(),
    x => x.data["git/trees/" + "2".repeat(40) + "?recursive=1"].truncated = true,
    x => x.data["git/trees/" + dev + "?recursive=1"].tree.push(x.files[4]),
  ]) {
    const x = batchFixture();
    change(x);
    assert.throws(() => run(x.batch, x.api));
    assert.deepEqual(x.writes, []);
  }
});

test("admission rejects changed heads, runs, CI, manifest, tree and parents before granting a batch", () => {
  for (const change of [
    x => x.nodes[0].labels.nodes = [], x => x.nodes[3].headRefOid = dev,
    x => x.nodes[2].commits.nodes[0].commit.statusCheckRollup.contexts.nodes[1].id = "changed",
    x => x.runs[3].run_attempt++, x => x.api.commit(x.head).parents.reverse(),
    x => x.api.commit(x.head).message += "changed",
    x => x.data["git/trees/" + proof.tree + "?recursive=1"].tree[2].mode = "100755",
    x => x.data["git/trees/" + proof.tree + "?recursive=1"].tree.pop(),
    x => x.api.verify = () => ({ ...proof, documentationOnly: true }),
    x => x.response.data.repository.dev.target.oid = x.head,
    x => x.nodes[5].commits.nodes[0].commit.statusCheckRollup.state = "FAILURE",
  ]) {
    const x = batchFixture();
    run(x.batch, x.api);
    change(x);
    assert.throws(() => run(x.admit, x.api, dispatch));
    assert.equal(x.writes.length, 4);
  }
});

test("lost branch response resumes without a second ref and withdrawing releases all members", () => {
  const { batch, api, nodes, writes } = batchFixture();
  const post = api.post;
  api.post = (route, body) => {
    const result = post(route, body);
    if (route === "git/refs") throw new Error("EOF");
    return result;
  };
  assert.throws(() => run(batch, api), /EOF/);
  assert.match(run(batch, api), /Opened batch #6/);
  assert.deepEqual(writes.map(w => w.route), ["git/trees", "git/commits", "git/refs", "pulls"]);
  nodes[5].isDraft = true;
  assert.match(run([], api), /#1 +sync/);
});

test("late arrivals cannot preempt a batch of older green PRs", () => {
  const { batch, api, nodes, admit } = batchFixture();
  run(batch, api);
  const newer = admissionFixture().node;
  newer.number = 8;
  newer.headRefName = pr(8).branch;
  newer.headRefOid = newer.headRef.target.oid = newer.commits.nodes[0].commit.oid = pr(8).head;
  newer.createdAt = "2026-12-25T10:05:00Z";
  nodes.push(newer);
  assert.match(run([], api), /#6 +admit/);
  assert.match(run(batch, api), /Existing batch #6/);
  assert.match(run(admit, api, dispatch), /Admitted #6/);
});

test("a failed batch frees the queue for a smaller group and never grants itself", () => {
  const { batch, api, nodes, writes, admit } = batchFixture();
  run(batch, api);
  nodes[5].commits.nodes[0].commit.statusCheckRollup.state = "FAILURE";
  assert.match(run([], api), /#1 +sync/);
  assert.ok(run([], api).includes(batch.slice(0, 4).join(" ")));
  assert.throws(() => run(admit, api, dispatch), /Not the next/);
  assert.equal(writes.length, 4);
});

test("a parked integration cannot keep the queue when its review has expired", () => {
  const { batch, api, nodes } = batchFixture();
  run(batch, api);
  nodes[5].labels.nodes = [];
  nodes[5].commits.nodes[0].commit.committedDate = new Date(Date.now() - 31 * 60_000).toISOString();
  assert.match(run([], api), /#1 +sync/);
});

test("an existing batch retains the same five heads when a member's sync reservation expires", () => {
  const { batch, api, nodes, admit, writes } = batchFixture();
  for (const node of nodes) node.mergeStateStatus = "BLOCKED";
  const refreshed = nodes[0].commits.nodes[0].commit;
  nodes[0].createdAt = "2026-12-24T10:01:00Z";
  refreshed.committedDate = new Date().toISOString();
  refreshed.parents = { nodes: [{ oid: "f".repeat(40) }, { oid: dev }] };
  run(batch, api);
  nodes[5].createdAt = "2026-12-24T10:02:00Z";
  refreshed.committedDate = new Date(Date.now() - 31 * 60_000).toISOString();
  assert.match(run([], api), /#6 +admit/);
  assert.match(run(batch, api), /Existing batch #6/);
  assert.match(run(admit, api, dispatch), /Admitted #6/);
  assert.equal(writes.length, 5);
});

test("the sixth candidate cannot evict a frozen member on expiry, but an existing grant wins", () => {
  const { batch, api, nodes, admit } = batchFixture();
  for (const node of nodes) node.mergeStateStatus = "BLOCKED";
  nodes[0].createdAt = "2026-12-24T10:01:00Z";
  const refreshed = nodes[0].commits.nodes[0].commit;
  refreshed.parents = { nodes: [{ oid: "f".repeat(40) }, { oid: dev }] };
  refreshed.committedDate = new Date().toISOString();
  const { node: extra, checks } = admissionFixture();
  extra.number = 8;
  extra.headRefName = pr(8).branch;
  extra.headRefOid = extra.headRef.target.oid = extra.commits.nodes[0].commit.oid = pr(8).head;
  extra.createdAt = "2026-12-24T10:00:30Z";
  checks.forEach((check, i) => check.id = "8-" + i);
  nodes.push(extra);
  run(batch, api);
  nodes.at(-1).createdAt = "2026-12-24T10:02:00Z";
  const snapshot = api.read();
  const member = snapshot.prs.find(row => row.number === 1);
  assert.equal(selectQueue(snapshot).front.number, 6);
  member.syncedAt = undefined;
  assert.equal(selectQueue(snapshot).front.number, 6);
  refreshed.committedDate = new Date(Date.now() - 31 * 60_000).toISOString();
  assert.match(run(batch, api), /Existing batch #6/);
  assert.match(run(admit, api, dispatch), /Admitted #6/);
  checks.push({ name: "Dev queue", status: "COMPLETED", conclusion: "SUCCESS",
    checkSuite: { app: { databaseId: 15368 } }, externalId: `dev-queue/8/${dev}/123/77/1` });
  assert.equal(selectQueue(api.read()).front.number, 8);
  assert.throws(() => run(admit, api, dispatch), /Not the next/);
});

test("a reviewed sync keeps its turn through runner congestion past the review deadline", () => {
  const { node, commit, api, writes } = refreshedQueue();
  node.labels.nodes = [{ name: "review:agent" }];
  commit.committedDate = new Date(Date.now() - 69 * 60_000).toISOString();
  const green = pr(2, { createdAt: "2026-12-24T09:50:00Z", mergeState: "BLOCKED", missingGate: true, grant: undefined });
  const state = () => ({ dev, prs: [green, api.read().prs[0]] });
  assert.equal(selectQueue(state()).front.number, 1);
  assert.throws(() => run(["--admit", "2", green.head, dev], { read: state }, dispatch), /Not the next/);
  commit.statusCheckRollup = admissionFixture().rollup;
  assert.equal(selectQueue(state()).front.number, 1);
  assert.equal(selectQueue(state()).front.action, "admit");
  node.labels.nodes = [{ name: "review:needed" }];
  assert.equal(selectQueue(state()).front.number, 2);
  node.labels.nodes = [{ name: "review:agent" }];
  commit.parents.nodes[1].oid = "c".repeat(40);
  assert.equal(selectQueue(state()).front.number, 2);
  assert.deepEqual(writes, []);
});

require("./dev-merge-file.test.cjs");

function automatedQueue() {
  const x = batchFixture();
  const { api, nodes, members } = x;
  const admission = { ...dispatch, BAMBOO_QUEUE_CLIENT_ID: "client" };
  const registering = { ...admission, GITHUB_ACTOR: "operator",
    GITHUB_WORKFLOW_REF: dispatch.GITHUB_WORKFLOW_REF.replace("dev-queue", "dev-request") };
  const scheduler = { ...admission, GITHUB_EVENT_NAME: "workflow_run", BAMBOO_QUEUE_TOKEN: "app",
    GITHUB_WORKFLOW_REF: dispatch.GITHUB_WORKFLOW_REF.replace("dev-queue", "dev-schedule") };
  const times = age => new Date(Date.now() - age * 60_000).toISOString();
  const requests = members.map(({ number, head }) => ({
    ...workflow, id: number + 100, path: ".github/workflows/dev-request.yml", actor: { type: "User", login: "operator" },
    repository: { full_name: pr(1).repo }, head_repository: { full_name: pr(1).repo },
    display_title: "Request dev PR " + number + " at " + head, created_at: times(5),
  }));
  const admissions = [];
  const current = data => ({ total_count: data.length, workflow_runs: data });
  const { get, post, grant } = api;
  api.get = route => {
    if (route.startsWith("actions/workflows/dev-request.yml/runs?")) return current(requests);
    if (route.startsWith("actions/workflows/dev-queue.yml/runs?")) return current(admissions);
    if (route === "collaborators/operator/permission") return { permission: "write" };
    return get(route);
  };
  api.post = (route, payload) => {
    const result = post(route, payload);
    if (route === "pulls") {
      const batch = nodes.at(-1);
      batch.createdAt = times(0);
      batch.author = { __typename: "Bot", login: "bamboo-dev-queue-bigduu[bot]" };
      batch.labels.nodes = [];
    }
    return result;
  };
  api.serverEnabled = () => true;
  api.wait = () => {};
  api.grant = (sha, key) => {
    const node = nodes.find(n => n.headRefOid === sha);
    const result = grant(sha, key);
    node.mergeStateStatus = "CLEAN";
    node.commits.nodes[0].commit.statusCheckRollup.contexts.nodes.push({
      name: "Dev queue", status: "COMPLETED", conclusion: "SUCCESS", checkSuite: { app: { databaseId: 15368 } },
      externalId: key, completedAt: times(0),
    });
    return result;
  };
  api.dispatch = req => {
    run(["--admit", String(req.number), req.head, req.dev], api, admission);
    return { workflow_run_id: 123 };
  };
  return { ...x, times, requests, admissions, registering, scheduler, admission, wake: () => run(["--schedule"], api, scheduler) };
}

test("land only submits a reviewed head and registration on protected dev checks the writer even before CI", () => {
  const { api, registering, nodes, requests } = automatedQueue();
  const existing = requests.splice(0);
  nodes[0].commits.nodes[0].commit.statusCheckRollup = { state: "PENDING" };
  api.enqueue = (number, head) => {
    assert.equal(number, 1);
    assert.equal(head, pr(1).head);
    return { workflow_run_id: 654 };
  };
  api.wait = () => assert.fail("client polled");
  assert.match(run(land(pr(1)), api), /Submitted #1.*654/);
  requests.push(...existing);
  api.enqueue = () => assert.fail("duplicate submission");
  assert.match(run(land(pr(1)), api), /Already registered/);
  const register = ["--register", "1", pr(1).head];
  assert.match(run(register, api, registering), /Registered #1/);
  assert.throws(() => run(register, { ...api, get: () => ({ permission: "read" }) }, registering), /Write permission/);
  for (const field of ["GITHUB_RUN_ATTEMPT", "GITHUB_WORKFLOW_REF", "GITHUB_SHA", "GITHUB_REF", "GITHUB_REF_PROTECTED"]) {
    assert.throws(() => run(register, api, { ...registering, [field]: "wrong" }));
  }
  nodes[0].labels.nodes = [];
  assert.throws(() => run(register, api, registering));
  assert.throws(() => run(land(pr(1)), api));
});

test("five concurrent requests survive separate wakes and one app integration passes exact dev admission", () => {
  const x = automatedQueue();
  const { api, requests, writes, nodes, times } = x;
  const recent = times(0);
  for (const request of requests) request.created_at = recent;
  const later = requests.splice(1);
  let delays = 0;
  api.wait = seconds => {
    assert.ok(seconds > 0 && seconds <= 90);
    if (!delays++) requests.push(...later);
  };
  assert.match(x.wake(), /Opened batch #6/);
  assert.equal(delays, 1);
  assert.deepEqual(writes[1].parents, [dev, ...x.members.map(m => m.head)]);
  const checks = nodes[5].commits.nodes[0].commit.statusCheckRollup;
  checks.state = "PENDING";
  checks.contexts.nodes[0].status = "IN_PROGRESS";
  assert.match(x.wake(), /Validating integration/);
  checks.state = "SUCCESS";
  checks.contexts.nodes[0].status = "COMPLETED";
  const proofs = [];
  api.verify = (candidate, options) => {
    proofs.push([candidate.admission === true, options.actions]);
    return proof;
  };
  assert.match(x.wake(), /Merged #6/);
  assert.deepEqual(proofs, [[true, true], [false, true]]);
  assert.deepEqual(writes.map(w => w.route), ["git/trees", "git/commits", "git/refs", "pulls", "grant", "merge"]);
  assert.equal(writes.at(-1).sha, x.head);
});

test("a single behind member gets a deterministic tested refresh without mutating its reviewed branch", () => {
  const x = automatedQueue();
  for (const group of [x.requests, x.members, x.files, x.nodes]) group.splice(1);
  assert.match(x.wake(), /Opened batch #6/);
  assert.deepEqual(x.writes[1].parents, [dev, pr(1).head]);
  assert.match(x.wake(), /Merged #6/);
});

test("labels, foreign or failed request runs and stale heads cannot grant queue authority", () => {
  for (const change of [
    x => x.requests.splice(0),
    x => x.requests[0].event = "push",
    x => x.requests[0].head_branch = "feature",
    x => x.requests[0].conclusion = "failure",
    x => x.requests[0].run_attempt = 2,
    x => x.requests[0].created_at = x.times(24 * 60 + 1),
    x => x.requests[0].path = ".github/workflows/fake.yml",
    x => x.requests[0].display_title += " ",
    x => x.requests[0].actor.type = "Bot",
    x => x.requests[0].repository.full_name = "fork/Bamboo-agent",
    x => x.nodes[0].labels.nodes = [],
    x => x.nodes[0].reviewThreads.nodes.push({ isResolved: false }),
  ]) {
    const x = automatedQueue();
    x.requests.splice(1);
    change(x);
    assert.match(x.wake(), /No authorized/);
    assert.deepEqual(x.writes, []);
  }
});

test("a changed member, unverified integration or changed CI attempt invalidates admission on the server", () => {
  for (const change of [
    x => x.requests.pop(), x => x.nodes[2].labels.nodes = [],
    x => x.nodes[5].author.login = "someone-else",
    x => x.nodes[5].reviewThreads.nodes.push({ isResolved: false }),
    x => x.nodes[5].labels.nodes.push({ name: "review:needed" }),
    x => x.runs[2].run_attempt++,
    x => x.api.commit(x.head).parents.pop(),
    x => x.data["git/trees/" + proof.tree + "?recursive=1"].tree.pop(),
  ]) {
    const x = automatedQueue();
    x.wake();
    change(x);
    assert.throws(() => run(x.admit, x.api, x.admission));
    assert.equal(x.writes.length, 4);
  }
});

test("an unrequested leader, slow CI, stale grant and failed admission give way to the next green request", () => {
  const { api, requests, admissions, nodes, times, writes, wake } = automatedQueue();
  nodes.forEach(node => node.mergeStateStatus = "BLOCKED");
  requests.shift();
  nodes[1].commits.nodes[0].commit.statusCheckRollup = { state: "PENDING" };
  nodes[2].mergeStateStatus = "CLEAN";
  nodes[2].commits.nodes[0].commit.statusCheckRollup.contexts.nodes.push({
    name: "Dev queue", status: "COMPLETED", conclusion: "SUCCESS", checkSuite: { app: { databaseId: 15368 } },
    externalId: "dev-queue/3/" + dev + "/123/77/1", completedAt: times(11),
  });
  admissions.push({ ...requests[2], path: ".github/workflows/dev-queue.yml", conclusion: "failure",
    display_title: "Admit PR 4 at " + pr(4).head, created_at: times(1) });
  api.commit = () => ({ ...commit, parents: [{ sha: dev }, { sha: pr(5).head }] });
  assert.match(wake(), /Merged #5/);
  assert.deepEqual(writes.map(w => w.route), ["grant", "merge"]);
});

test("a server integration with stalled CI releases its reservation without being admitted", () => {
  const x = automatedQueue();
  x.wake();
  x.nodes[5].createdAt = x.times(31);
  x.nodes[5].commits.nodes[0].commit.statusCheckRollup = { state: "PENDING" };
  assert.match(run([], x.api), /#1 +skip +already testing/);
  assert.match(x.wake(), /No authorized work ready/);
  assert.throws(() => run(x.admit, x.api, x.admission), /Not the next/);
  assert.equal(x.writes.length, 4);
});

test("only the dedicated protected dev scheduler can access the app and no PR source can execute there", () => {
  const { readFileSync } = require("node:fs");
  const yaml = readFileSync(".github/workflows/dev-schedule.yml", "utf8");
  assert.match(yaml, /environment:\n +name: bamboo-dev-queue\n +deployment: false/);
  assert.match(yaml, /ref: \$\{\{ github.sha \}\}\n +persist-credentials: false/);
  assert.match(yaml, /actions\/create-github-app-token@[0-9a-f]{40}/);
  assert.doesNotMatch(yaml, /pull_request_target|github\.event\.workflow_run\.head_sha|checks: write/);
  for (const field of ["GITHUB_REPOSITORY", "GITHUB_SHA", "GITHUB_REF", "GITHUB_REF_PROTECTED",
    "GITHUB_RUN_ATTEMPT", "GITHUB_EVENT_NAME", "GITHUB_WORKFLOW_REF", "BAMBOO_QUEUE_TOKEN"]) {
    const x = automatedQueue();
    x.scheduler[field] = "";
    assert.throws(x.wake);
    assert.deepEqual(x.writes, []);
  }
});

test("failed and stalled single refreshes never reserve the next green PR", () => {
  for (const state of ["FAILURE", "PENDING"]) {
    const x = automatedQueue();
    const later = x.requests.splice(1);
    x.files.splice(1);
    x.members.splice(1);
    x.wake();
    x.nodes[5].createdAt = x.times(31);
    x.nodes[5].commits.nodes[0].commit.statusCheckRollup = { state };
    x.requests.push(...later);
    assert.match(run([], x.api), /#2 +sync/);
    assert.match(run([], x.api), state === "PENDING" ? /#1 +skip +already testing/ : /#1 +skip +review a fresh dev sync/);
    assert.throws(() => run(x.admit, x.api, x.admission));
  }
});

const cases = require("node:path").join(__dirname, "dev-queue-cases");
for (const file of require("node:fs").readdirSync(cases).sort()) {
  if (file.endsWith(".cjs")) require("./dev-queue-cases/" + file)({ automatedQueue, run, dev });
}
