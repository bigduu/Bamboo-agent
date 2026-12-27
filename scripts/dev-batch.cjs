"use strict";

const assert = require("node:assert/strict");
const { isDeepStrictEqual } = require("node:util");
const { createHash } = require("node:crypto");
const { FEATURE_CHECKS } = require("./release-source.cjs");

const repo = "bigduu/Bamboo-agent";
const prefix = "bamboo/batch/";
const title = "Bamboo dev batch v1\n\n";
const sha = /^[0-9a-f]{40}$/;
const positive = n => Number.isSafeInteger(n) && n > 0;
const digest = data => createHash("sha256").update(JSON.stringify(data)).digest("hex");
const branchFor = batch => prefix + digest(batch);
const separate = new Set([
  ".github/dev-queue.ruleset.json", "scripts/ci-change-scope.cjs", "scripts/run-feature-tests.cjs",
  "scripts/dev-queue.cjs", "scripts/dev-schedule.cjs", "scripts/dev-merge-file.cjs", "scripts/dev-batch.cjs", "scripts/dev-source.cjs", "scripts/release-source.cjs",
]);

function parse(branch, message) {
  if (!branch?.startsWith(prefix) && !message?.startsWith(title)) return;
  if (!message?.startsWith(title)) return null;
  let batch;
  try {
    batch = JSON.parse(message.slice(title.length));
  } catch {
    return null;
  }
  if (branch !== branchFor(batch) || message.trimEnd() !== title + JSON.stringify(batch)) return null;
  const { dev, members, requests } = batch ?? {};
  if (typeof dev !== "string" || !sha.test(dev) || !Array.isArray(members) ||
      members.length < (requests ? 1 : 2) || members.length > 5) return null;
  if (requests !== undefined && (!Array.isArray(requests) || requests.length !== members.length ||
      !requests.every(positive) || new Set(requests).size !== members.length)) return null;
  const numbers = new Set(), heads = new Set([dev]);
  for (const m of members) {
    if (!positive(m?.number) || typeof m.head !== "string" || !sha.test(m.head) ||
        !positive(m.runId) || !positive(m.attempt) || typeof m.checks !== "string" ||
        !/^[a-f0-9]{64}$/.test(m.checks) || heads.has(m.head) || numbers.has(m.number)) return null;
    heads.add(m.head);
    numbers.add(m.number);
  }
  return batch;
}

function matches(dev, rows, batch, reserved = false) {
  return batch.dev === dev && batch.members.every(({ number, head, checks }, i) => {
    const row = reserved ? rows.find(p => p.number === number) : rows[i];
    return row?.number === number && row.head === head && row.fullChecks &&
      (row.missingGate || (row.integrationOnly && row.action === "sync" && row.requestId)) &&
      (!batch.requests || row.requestId === batch.requests[i]) &&
      (!checks || row.fullChecks === checks) && ["admit", "sync"].includes(row.action);
  });
}

function prioritize(dev, rows) {
  const ordinary = rows.filter(row => row.batch === undefined);
  const batches = rows.filter(row => row.batch !== undefined);
  const granted = ordinary.some(r => r.action === "ready" || r.action === "granted");
  for (const row of batches) {
    const entrants = ordinary.filter(r => r.createdAt <= row.createdAt);
    if (granted || !row.batch || !matches(dev, entrants, row.batch, true) || row.action === "sync" ||
        (row.reason === "awaiting review" && row.reviewExpired)) {
      row.action = "skip";
      row.reason = "invalid or stale batch, close it and rebuild from current heads";
    } else if (row.reason === "awaiting review") {
      row.action = "hold";
      row.reason = "waiting for independent batch review";
    }
  }
  const active = batches.find(row => row.action !== "skip");
  return active ? [active, ...rows.filter(r => r !== active)] : [...ordinary, ...batches];
}

function sourceCommit(read, head, branch, dev, tree) {
  const commit = read("git/commits/" + head);
  const batch = parse(branch, commit.message);
  assert.equal(commit.sha, head);
  assert.ok(batch && batch.dev === dev, "Mismatched batch identity");
  if (tree !== undefined) assert.equal(commit.tree.sha, tree, "Batch differs from tested tree");
  assert.deepEqual(commit.parents.map(p => p.sha), [dev, ...batch.members.map(m => m.head)]);
  return batch;
}

function memberRuns(read, rows, members) {
  const workflow = read("actions/workflows/ci.yml");
  return members.map(({ number, head }) => {
    const row = rows.find(r => r.number === number);
    assert.ok(row && row.head === head, "Recheck batch member #" + number);
    const page = read("actions/workflows/ci.yml/runs?event=pull_request&head_sha=" + head + "&per_page=100");
    assert.equal(page.total_count, page.workflow_runs.length);
    const runs = page.workflow_runs.filter(run => run.head_branch === row.branch &&
      run.pull_requests.some(pr => pr.number === number));
    assert.equal(runs.length, 1, "Expected one CI run for #" + number);
    const [run] = runs;
    assert.ok(positive(run.id) && positive(run.run_attempt) && positive(workflow.id) && run.workflow_id === workflow.id &&
      run.repository.full_name === repo && run.head_repository.full_name === repo && run.head_sha === head &&
      run.path === ".github/workflows/ci.yml" && run.event === "pull_request" && run.status === "completed" &&
      run.conclusion === "success", "Missing successful PR CI for #" + number);
    const jobs = read("actions/runs/" + run.id + "/jobs?filter=latest&per_page=100");
    assert.equal(jobs.total_count, jobs.jobs.length, "Incomplete batch member jobs");
    for (const name of FEATURE_CHECKS) {
      const found = jobs.jobs.filter(job => job.name === name);
      assert.ok(found.length === 1 && found[0].status === "completed" && found[0].conclusion === "success",
        "Expected successful " + name + " on #" + number);
    }
    return { number, head, checks: row.fullChecks, runId: run.id, attempt: run.run_attempt };
  });
}

function union(read, { dev, members }, scheduled = false) {
  const trees = new Map();
  function files(head) {
    if (trees.has(head)) return trees.get(head);
    const commit = read("git/commits/" + head);
    assert.equal(commit.sha, head);
    assert.match(commit.tree.sha, sha);
    const result = read("git/trees/" + commit.tree.sha + "?recursive=1");
    assert.equal(result.sha, commit.tree.sha);
    assert.equal(result.truncated, false, "Incomplete batch input tree");
    const entries = new Map();
    for (const file of result.tree) {
      if (file.type === "tree") continue;
      assert.ok(!entries.has(file.path));
      entries.set(file.path, { path: file.path, mode: file.mode, type: file.type, sha: file.sha });
    }
    trees.set(head, entries);
    return entries;
  }

  const expected = new Map(files(dev));
  const changes = [], owned = new Set();
  for (const { head } of members) {
    const comparison = read("compare/" + dev + "..." + head + "?per_page=1");
    assert.equal(comparison.base_commit.sha, dev);
    assert.ok(["ahead", "diverged"].includes(comparison.status));
    const base = comparison.merge_base_commit.sha;
    assert.match(base, sha);
    const before = files(base), after = files(head);
    const count = changes.length;
    for (const path of before.keys()) {
      assert.ok(after.has(path), "Land deletions and renames individually");
    }
    for (const [path, file] of after) {
      const old = before.get(path);
      if (old?.sha === file.sha && old.mode === file.mode) continue;
      assert.ok(!path.startsWith(".github/workflows/") && !separate.has(path),
        "Land CI and queue control changes individually: " + path);
      assert.ok(file.type === "blob" && ["100644", "100755"].includes(file.mode) &&
        (!old || ["100644", "100755"].includes(old.mode)) &&
        !/(^|\/)\.\.?($|\/)|(^|\/)\.git(\/|$)|[\\\0-\x1f]/i.test(path),
      "Unsupported batch path " + path);
      assert.match(file.sha, sha);
      assert.ok(!owned.has(path), "Multiple batch members edit " + path);
      owned.add(path);
      const current = expected.get(path);
      if (isDeepStrictEqual(current, old)) {
        expected.set(path, file);
        changes.push(file);
      } else {
        assert.ok(scheduled && old && current, "Overlapping dev and batch edits to " + path);
        const merged = require("./dev-merge-file.cjs").reconcileFile(read, old, current, file);
        expected.set(path, { ...file, sha: merged.sha });
        changes.push({ path, type: file.type, mode: file.mode, content: merged.content });
      }
    }
    assert.ok(changes.length > count, "A batch member contributed no changes");
  }
  for (const { path } of changes) {
    const parts = path.split("/");
    while (parts.pop() && parts.length) {
      assert.ok(!expected.has(parts.join("/")), "File and directory overlap at " + path);
    }
  }
  return { changes, check: id => assert.ok(isDeepStrictEqual(files(id), expected),
    "Integration tree differs from the reviewed file contents or modes") };
}

function verify(read, row, proof, rows) {
  assert.ok(!proof.documentationOnly, "A batch requires full acceptance");
  const batch = sourceCommit(read, row.head, row.branch, row.batch.dev, proof.tree);
  assert.deepEqual(batch, row.batch);
  union(read, batch, !!batch.requests).check(row.head);
  assert.deepEqual(memberRuns(read, rows, batch.members), batch.members, "Member CI changed");
}

function availableRefresh(read, dev, row, prs, members) {
  const branch = branchFor({ dev, members, requests: [row.requestId] });
  const existing = read("pulls?state=all&head=" + encodeURIComponent("bigduu:" + branch));
  return !existing.length || prs.some(r => r.branch === branch && r.batch?.requests);
}

function create(selectors, api, selectQueue, automatic = false) {
  assert.ok(selectors.length >= (automatic ? 1 : 2) && selectors.length <= 5, "A batch needs two to five PRs");
  const requested = selectors.map(value => {
    const fields = /^([1-9]\d*):([a-f0-9]{40})$/.exec(value);
    assert.ok(fields && positive(Number(fields[1])), "Expected PR_NUMBER:FULL_SHA");
    return { number: Number(fields[1]), head: fields[2] };
  });
  assert.equal(new Set(requested.map(m => m.number)).size, requested.length, "Duplicate batch member");
  assert.equal(new Set(requested.map(m => m.head)).size, requested.length, "Duplicate batch head");
  const state = api.read();
  const { dev } = state;
  const { rows, front } = selectQueue(state);
  if (front?.batch) {
    assert.deepEqual(requested, front.batch.members.map(({ number, head }) => ({ number, head })),
      "Another batch holds the queue");
  } else {
    assert.ok(matches(dev, rows, { dev, members: requested }), "Expected the first reviewed green PRs in queue order");
  }
  const batch = { dev, members: memberRuns(api.get, rows, requested) };
  if (requested.length === 1) assert.equal(front.action, "sync");
  if (automatic) {
    batch.requests = requested.map(m => rows.find(r => r.number === m.number).requestId);
    assert.ok(batch.requests.every(positive), "Missing queue request");
  }
  const branch = branchFor(batch);
  if (front?.batch) {
    assert.equal(front.branch, branch, "Batch CI changed, inspect the existing integration");
    return "Existing batch #" + front.number + " at " + front.head;
  }
  const { changes, check } = union(api.get, batch, automatic);
  const pulls = api.get("pulls?state=all&head=" + encodeURIComponent("bigduu:" + branch));
  if (automatic && pulls.length) return null;
  assert.equal(pulls.length, 0, "Inspect the existing batch before retrying");
  const ref = "refs/heads/" + branch;
  const refs = api.get("git/matching-refs/heads/" + branch).filter(r => r.ref === ref);
  assert.ok(refs.length <= 1);
  let head = refs[0]?.object.sha;
  if (!head) {
    const tree = api.post("git/trees", { base_tree: api.commit(dev).tree.sha, tree: changes });
    assert.match(tree.sha, sha);
    const commit = api.post("git/commits", { tree: tree.sha, parents: [dev, ...requested.map(m => m.head)],
      message: title + JSON.stringify(batch) });
    head = commit.sha;
  }
  assert.match(head, sha);
  assert.deepEqual(sourceCommit(api.get, head, branch, dev), batch);
  check(head);
  const fresh = api.read();
  assert.ok(matches(fresh.dev, selectQueue(fresh).rows, batch), "Queue changed during batch preparation");
  if (!refs.length) {
    const created = api.post("git/refs", { ref, sha: head });
    assert.ok(created.ref === ref && created.object.sha === head, "Inspect the batch ref before retrying");
  }
  const names = requested.map(m => "#" + m.number).join(", ");
  const pr = api.post("pulls", { head: branch, base: "dev", title: "ci(dev): validate " + names + " together",
    body: "## Why\nRun one full acceptance for the reviewed changes.\n\n## Scope\nBase " + dev + "\n" +
      batch.members.map(m => "- #" + m.number + " at " + m.head + " (CI " + m.runId + ", attempt " + m.attempt + ")").join("\n") +
      "\n\n## Verification\n" + (automatic
        ? "The dev queue verifies the exact union of reviewed changes and requires full integration CI."
        : "Review the combined diff and require full PR CI before landing through the dev queue.") });
  assert.ok(positive(pr.number) && pr.head.sha === head && pr.base.sha === dev && pr.base.ref === "dev");
  return "Opened batch #" + pr.number + " at " + head + " for " + names +
    (automatic ? ". Waiting for full CI." : ". Review before using --land.");
}

module.exports = { prefix, digest, parse, prioritize, create, verify, sourceCommit, union, availableRefresh, memberRuns };
