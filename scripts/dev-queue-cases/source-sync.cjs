"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");

module.exports = ({ automatedQueue, run }) => {
  function fixture() {
    const x = automatedQueue();
    x.requests.splice(0);
    const { number, head, branch, repo } = x.members[0];
    const eventBase = "1".repeat(40);
    const tested = "2".repeat(40);
    const node = x.nodes[0];
    const rollup = node.commits.nodes[0].commit.statusCheckRollup;
    rollup.state = "FAILURE";
    const checks = rollup.contexts.nodes;
    checks.forEach((check, i) => {
      check.conclusion = "FAILURE";
      check.detailsUrl = "https://github.com/" + repo + "/actions/runs/41/job/" + (70 + i);
    });
    const base = { ref: "dev", sha: eventBase };
    const repository = { full_name: repo };
    const ci = x.data["actions/runs/41"] = {
      id: 41, run_attempt: 1, workflow_id: 9, event: "pull_request", path: ".github/workflows/ci.yml",
      head_sha: head, head_branch: branch, status: "completed", conclusion: "failure",
      repository, head_repository: repository, pull_requests: [{ number, base, head: { sha: head, ref: branch } }],
    };
    const job = x.data["actions/jobs/70"] = {
      id: 70, run_id: 41, run_attempt: 1, name: "Validation Source", head_sha: head, status: "completed",
      conclusion: "failure", steps: [{ name: "Check source documentation admission", conclusion: "failure" }],
    };
    const merge = x.data["git/commits/" + tested] = { sha: tested, parents: [{ sha: "3".repeat(40) }, { sha: head }] };
    x.api.log = id => {
      assert.equal(id, 70);
      return "Event source: " + tested + "; full validation: false\n  PR_HEAD_SHA: " + head +
        "\n  PR_BASE_SHA: " + eventBase + "\ncheck_source_documentation.py: error: Cannot inspect the candidate Git tree (Git exit 128).";
    };
    x.api.update = (...args) => x.writes.push(args);
    return { ...x, number, head, ci, job, merge, checks, base, node, sync: ["--sync", String(number), head] };
  }

  test("a failed source can only request an explicit fresh sync, never registration or admission", () => {
    const x = fixture();
    assert.match(run([], x.api), /#1 +skip +checks failed.*--sync/);
    assert.throws(() => run(["--land", "1", x.head], x.api), /reviewed/);
    assert.match(x.wake(), /No authorized work/);
    assert.deepEqual(x.writes, []);
    assert.match(run(x.sync, x.api), /Review and submit the new head/);
    assert.deepEqual(x.writes, [[1, x.head]]);
    x.node.headRefOid = x.node.headRef.target.oid = x.node.commits.nodes[0].commit.oid = "9".repeat(40);
    assert.throws(() => run(x.sync, x.api));
    assert.deepEqual(x.writes, [[1, x.head]]);
  });

  test("accepts the explicit shallow source diagnostic and never retries a lost sync reply", () => {
    const x = fixture();
    const log = x.api.log;
    x.api.log = id => log(id).replace("Cannot inspect the candidate Git tree (Git exit 128).", "Stale PR event base.");
    x.api.update = () => { x.writes.push("sync"); throw new Error("EOF"); };
    assert.throws(() => run(x.sync, x.api), /EOF/);
    assert.deepEqual(x.writes, ["sync"]);
  });

  test("source recovery rejects ordinary failures and stale or incomplete evidence", () => {
    for (const change of [
      x => x.node.isDraft = true,
      x => x.node.labels.nodes.push({ name: "review:needed" }),
      x => x.node.reviewThreads.nodes.push({ isResolved: false }),
      x => x.node.mergeStateStatus = "BLOCKED",
      x => x.node.mergeable = "CONFLICTING",
      x => x.checks[0].checkSuite.app.databaseId = 7,
      x => x.checks.push({ ...x.checks[0] }),
      x => x.checks.push({ ...x.checks[0], name: "Lint" }),
      x => x.checks[1].status = "IN_PROGRESS",
      x => x.ci.path = "other",
      x => x.ci.pull_requests[0].number = 2,
      x => x.ci.head_sha = x.base.sha,
      x => x.ci.run_attempt++,
      x => { delete x.job.run_attempt; delete x.ci.run_attempt; },
      x => x.job.steps[0].name = "Classify the tested changes",
      x => x.merge.parents[0].sha = x.base.sha,
      x => x.merge.parents[1].sha = x.base.sha,
      x => x.merge.parents.push({ sha: x.head }),
      x => x.api.log = () => "",
      x => { const log = x.api.log; x.api.log = id => log(id).split("check_source")[0]; },
      x => { const log = x.api.log; x.api.log = id => log(id) + "\n" + log(id); },
      x => { const log = x.api.log; x.api.log = id => { x.node.isDraft = true; return log(id); }; },
    ]) {
      const x = fixture();
      change(x);
      assert.throws(() => run(x.sync, x.api), String(change));
      assert.deepEqual(x.writes, []);
    }
  });
};
