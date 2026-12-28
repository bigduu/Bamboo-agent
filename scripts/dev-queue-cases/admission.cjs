"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, run, dev }) => {
  test("a queued admission holds its own batch and never tests a subset again", () => {
    const x = automatedQueue();
    x.wake();
    const queued = { ...x.requests[0], id: 987, path: ".github/workflows/dev-queue.yml",
      status: "queued", conclusion: null, created_at: x.times(4), display_title: "Admit PR 6 at " + x.head };
    x.admissions.push(queued);
    assert.match(x.wake(), /Validating integration #6/);
    queued.created_at = x.times(12);
    assert.match(x.wake(), /No authorized work/);
    assert.equal(x.writes.length, 4);
    x.admissions.length = 0;
    assert.match(x.wake(), /Merged #6/);
  });

  test("ambiguous CI for one current head cannot hold other full acceptances", () => {
    const x = automatedQueue();
    x.nodes.forEach(node => node.mergeStateStatus = "BLOCKED");
    const page = x.data["actions/workflows/ci.yml/runs?event=pull_request&head_sha=" + x.members[1].head + "&per_page=100"];
    page.workflow_runs.push({ ...page.workflow_runs[0], id: 900 });
    page.total_count++;
    x.members.splice(1, 1);
    x.files.splice(1, 1);
    assert.match(x.wake(), /Opened batch #6/);
    assert.deepEqual(x.writes[1].parents, [dev, ...x.members.map(m => m.head)]);
    assert.match(x.wake(), /Merged #6/);
  });

  test("an obsolete grant allows a fresh sync only for a still reviewed behind head", () => {
    const x = automatedQueue();
    const first = x.nodes[0];
    x.requests.splice(1);
    first.mergeStateStatus = "BLOCKED";
    run(["--admit", "1", first.headRefOid, dev], x.api, x.admission);
    first.mergeStateStatus = "BEHIND";
    first.commits.nodes[0].commit.statusCheckRollup.contexts.nodes.at(-1).externalId =
      "dev-queue/1/" + "e".repeat(40) + "/123/77/1";
    const sync = ["--sync", "1", first.headRefOid];
    const updates = [];
    x.api.update = (...args) => updates.push(args);
    assert.match(run(sync, x.api), /Requested a fresh sync/);
    first.labels.nodes = [];
    assert.throws(() => run(sync, x.api));
    assert.deepEqual(updates, [[1, first.headRefOid]]);
    assert.deepEqual(x.writes.map(w => w.route), ["grant"]);
  });
  test("a second registration cannot displace the active batch or duplicate CI", () => {
    const x = automatedQueue();
    x.wake();
    x.requests.unshift({ ...x.requests[4], id: 109, created_at: x.times(1) });
    x.nodes[5].commits.nodes[0].commit.statusCheckRollup = { state: "PENDING" };
    assert.match(x.wake(), /Validating integration #6/);
    assert.equal(x.writes.length, 4);
  });

  test("late completion of an earlier request keeps the live integration pin", () => {
    const x = automatedQueue();
    const earlier = { ...x.requests[4], id: 99, created_at: x.times(6), status: "queued", conclusion: null };
    x.requests.unshift(earlier);
    x.wake();
    x.nodes[5].commits.nodes[0].commit.statusCheckRollup = { state: "PENDING" };
    Object.assign(earlier, { status: "completed", conclusion: "success" });
    assert.match(x.wake(), /Validating integration #6/);
    assert.equal(x.writes.length, 4);
  });

  test("a new request after a failed admission restores eligibility for the same reviewed head", () => {
    const x = automatedQueue();
    x.requests.splice(1);
    x.admissions.push({ ...x.requests[0], id: 123, path: ".github/workflows/dev-queue.yml",
      created_at: x.times(2), conclusion: "failure", display_title: "Admit PR 1 at " + x.nodes[0].headRefOid });
    assert.match(x.wake(), /No authorized work/);
    x.requests.push({ ...x.requests[0], id: 201, created_at: x.times(1) });
    assert.match(run([], x.api), /#1 +sync/);
    assert.deepEqual(x.writes, []);
  });

  test("an interrupted valid grant can recover after losing priority without a second admission", () => {
    const x = automatedQueue();
    x.requests.splice(1);
    const first = x.nodes[0];
    first.mergeStateStatus = "BLOCKED";
    run(["--admit", "1", first.headRefOid, dev], x.api, x.admission);
    first.commits.nodes[0].commit.statusCheckRollup.contexts.nodes.at(-1).completedAt = x.times(11);
    const commit = x.api.commit;
    x.api.commit = sha => ({ ...commit(sha), parents: [{ sha: dev }, { sha: first.headRefOid }] });
    assert.match(x.wake(), /Merged #1/);
    assert.deepEqual(x.writes.map(w => w.route), ["grant", "merge"]);
  });

  test("an earlier dev grant never lands a member but its unchanged CI can enter a fresh integration", () => {
    const x = automatedQueue();
    const first = x.nodes[0];
    const old = "e".repeat(40);
    const gate = {
      name: "Dev queue", status: "COMPLETED", conclusion: "SUCCESS", completedAt: x.times(1),
      checkSuite: { app: { databaseId: 15368 } },
      externalId: "dev-queue/1/" + old + "/123/" + x.runs[0].id + "/1",
    };
    first.commits.nodes[0].commit.statusCheckRollup.contexts.nodes.push(gate);
    assert.throws(() => run(["--admit", "1", first.headRefOid, dev], x.api, x.admission));
    assert.match(x.wake(), /Opened batch #6/);
    assert.deepEqual(x.writes[1].parents, [dev, ...x.members.map(m => m.head)]);
    gate.externalId = gate.externalId.replace(/1$/, "2");
    assert.throws(() => run(x.admit, x.api, x.admission));
    gate.externalId = gate.externalId.replace(/2$/, "1");
    assert.match(x.wake(), /Merged #6/);
    assert.deepEqual(x.writes.filter(w => w.route === "merge" || w.route === "grant").map(w => w.sha), [x.head, x.head]);
  });
};
