#!/usr/bin/env node
"use strict";

const { execFileSync } = require("node:child_process");

const repo = "bigduu/Bamboo-agent";
const sha = /^[a-f0-9]{40}$/;
const usage = "Usage: node scripts/dev-queue.cjs [--sync PR HEAD_SHA]";
const query = `query {
  repository(owner: "bigduu", name: "Bamboo-agent") {
    dev: ref(qualifiedName: "refs/heads/dev") { target { oid } }
    pullRequests(states: OPEN, baseRefName: "dev", first: 100) {
      pageInfo { hasNextPage }
      nodes {
        number state createdAt baseRefName headRef { target { oid } } headRefName headRefOid
        headRepository { nameWithOwner }
        isDraft reviewDecision mergeable mergeStateStatus
        latestOpinionatedReviews(first: 100) { pageInfo { hasNextPage } nodes { state } }
        labels(first: 100) { pageInfo { hasNextPage } nodes { name } }
        commits(last: 1) { nodes { commit { oid statusCheckRollup { state } } } }
      }
    }
  }
}`;

function complete(connection) {
  if (connection?.pageInfo?.hasNextPage !== false || !Array.isArray(connection.nodes)) {
    throw new Error("Incomplete GitHub queue, labels or reviews. No branch updated.");
  }
  return connection.nodes;
}

function snapshot(response) {
  if (response.errors?.length) throw new Error("GitHub returned partial data.");
  const { dev, pullRequests } = response.data.repository;
  const prs = complete(pullRequests).map((pr) => {
    const commit = pr.commits.nodes[0]?.commit;
    const head = pr.headRefOid;
    const owner = pr.headRepository?.nameWithOwner;
    if (owner === repo && (pr.headRef?.target.oid !== head || commit?.oid !== head)) {
      throw new Error(`Stale head for #${pr.number}. Read the queue again.`);
    }
    const changes = complete(pr.latestOpinionatedReviews).some((r) => r.state === "CHANGES_REQUESTED");
    return {
      number: pr.number, createdAt: pr.createdAt, state: pr.state, base: pr.baseRefName,
      repo: owner, branch: pr.headRefName, head, draft: pr.isDraft,
      labels: complete(pr.labels).map((label) => label.name.toLowerCase()),
      review: changes ? "CHANGES_REQUESTED" : pr.reviewDecision,
      mergeable: pr.mergeable, mergeState: pr.mergeStateStatus,
      checks: commit?.statusCheckRollup?.state,
    };
  });
  return { dev: dev.target.oid, prs };
}

function gh(...args) {
  return execFileSync("gh", ["api", "--hostname", "github.com", ...args], {
    encoding: "utf8", timeout: 30000,
  });
}

function github(request = gh) {
  return {
    read: () => snapshot(JSON.parse(request("graphql", "-f", `query=${query}`))),
    update: (number, head) => request("--method", "PUT", `repos/${repo}/pulls/${number}/update-branch`,
      "-f", `expected_head_sha=${head}`),
  };
}

function classify(pr) {
  const skip = (reason) => ({ action: "skip", reason });
  if (pr.state !== "OPEN" || pr.base !== "dev" || pr.repo !== repo || pr.draft !== false) {
    return skip("requires an open, same-repo, non-draft dev PR");
  }
  if (!pr.branch || ["main", "dev"].includes(pr.branch) || /^(bamboo\/)?release\//.test(pr.branch)) {
    return skip("requires a feature branch");
  }
  if (pr.labels.includes("review:changes") || pr.review === "CHANGES_REQUESTED") {
    return skip("changes requested");
  }
  if (pr.labels.includes("review:needed") || !pr.labels.includes("review:agent") ||
      ![null, "APPROVED"].includes(pr.review)) return skip("awaiting review");
  if (pr.mergeable === "CONFLICTING" || pr.mergeState === "DIRTY") return skip("conflicts");
  if (["FAILURE", "ERROR"].includes(pr.checks)) return skip("checks failed");

  if (pr.mergeable !== "MERGEABLE" || !["SUCCESS", "PENDING"].includes(pr.checks) ||
      !["CLEAN", "BLOCKED", "UNSTABLE", "BEHIND"].includes(pr.mergeState)) {
    return { action: "hold", reason: "waiting for GitHub to resolve merge or check status" };
  }
  if (pr.mergeState === "BEHIND") return { action: "sync", reason: "behind dev" };
  if (pr.checks === "PENDING") return { action: "validating", reason: "checks running" };
  if (pr.mergeState === "CLEAN") return { action: "ready", reason: "clean, checks passed" };
  return skip(`merge state ${pr.mergeState}`);
}

function selectQueue({ dev, prs }) {
  if (!sha.test(dev)) throw new Error("Missing or invalid dev SHA.");
  const priority = ["ready", "validating", "hold", "sync", "skip"];
  const rows = prs.map((pr) => {
    if (!Number.isSafeInteger(pr.number) || pr.number < 1 || !sha.test(pr.head) ||
        !Number.isFinite(Date.parse(pr.createdAt))) throw new Error("Invalid PR identity.");
    return { ...pr, ...classify(pr) };
  }).sort((a, b) => priority.indexOf(a.action) - priority.indexOf(b.action) ||
    Date.parse(a.createdAt) - Date.parse(b.createdAt) || a.number - b.number);
  const first = rows[0];
  return { front: first && first.action !== "skip" ? first : null, rows };
}

function status({ front, rows }, dev) {
  const lines = [`${repo} dev ${dev}`];
  if (!front) lines.push("No eligible PRs.");
  for (const row of rows) {
    const turn = row === front ? row.action : row.action === "skip" ? "skip" : `wait for #${front.number}`;
    lines.push(`#${row.number}  ${turn}  ${row.reason}  ${row.head}`);
  }
  return lines.join("\n");
}

function run(argv, api = github()) {
  const [flag, number, head] = argv;
  if (argv.length === 1 && flag === "--help") return usage;
  if (argv.length && (argv.length !== 3 || flag !== "--sync" || !/^[1-9]\d*$/.test(number) ||
      !Number.isSafeInteger(Number(number)) || !sha.test(head))) throw new Error(usage);

  const initial = api.read();
  const queue = selectQueue(initial);
  if (!argv.length) return status(queue, initial.dev);
  const matches = (pr) => pr?.action === "sync" && pr.number === Number(number) && pr.head === head;
  if (!matches(queue.front)) {
    throw new Error(`#${number} at ${head} is not next to sync.\n${status(queue, initial.dev)}`);
  }
  const fresh = api.read();
  const { front } = selectQueue(fresh);
  if (initial.dev !== fresh.dev || !matches(front) || front.branch !== queue.front.branch) {
    throw new Error("Queue, dev or PR changed. Read the queue again.");
  }
  api.update(front.number, head);
  return `Requested a dev update for #${number} at ${head}. Recheck its new head and CI.`;
}

module.exports = { selectQueue, run, github };

if (require.main === module) {
  try {
    console.log(run(process.argv.slice(2)));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
