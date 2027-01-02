#!/usr/bin/env node
"use strict";

const { execFileSync } = require("node:child_process");
const { FEATURE_CHECKS, githubRead, featureLog } = require("./release-source.cjs");
const batches = require("./dev-batch.cjs");
const scheduler = require("./dev-schedule.cjs");
const repo = "bigduu/Bamboo-agent";
const sha = /^[a-f0-9]{40}$/;
const reviewHoldMs = 30 * 60 * 1000;
const usage = "Usage: node scripts/dev-queue.cjs [--sync PR HEAD_SHA | --land PR HEAD_SHA | --batch PR:HEAD_SHA PR:HEAD_SHA ...]";
const query = `query {
  repository(owner: "bigduu", name: "Bamboo-agent") {
    dev: ref(qualifiedName: "refs/heads/dev") { target { oid } }
    pullRequests(states: OPEN, baseRefName: "dev", first: 100) {
      pageInfo { hasNextPage }
      nodes {
        number state createdAt baseRefName headRef { target { oid } } headRefName headRefOid
        headRepository { nameWithOwner }
        author { __typename login }
        isDraft reviewDecision mergeable mergeStateStatus
        reviewThreads(first: 100) { pageInfo { hasNextPage } nodes { isResolved } }
        latestOpinionatedReviews(first: 100) { pageInfo { hasNextPage } nodes { state } }
        labels(first: 100) { pageInfo { hasNextPage } nodes { name } }
        commits(last: 1) { nodes { commit {
          oid message committedDate parents(first: 3) { nodes { oid } }
          statusCheckRollup {
            state
            contexts(first: 100) {
              pageInfo { hasNextPage }
              nodes {
                ... on CheckRun { id name detailsUrl status conclusion completedAt externalId checkSuite { app { databaseId } } }
                ... on StatusContext { context state }
              }
            }
          }
        } } }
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

// Failed sources never become eligible. A writer can ask for a new head only
// when the original CI run failed before testing its stale merge snapshot.
const sourceSync = "checks failed; verify stale Validation Source with --sync";

function sourceFailure(checks) {
  const failed = checks.filter(c => c.conclusion === "FAILURE");
  if (failed.length !== FEATURE_CHECKS.length || checks.some(c => c.context ? c.state !== "SUCCESS" :
    c.status !== "COMPLETED" || !["SUCCESS", "NEUTRAL", "SKIPPED", "FAILURE"].includes(c.conclusion))) return {};
  const url = failed.find(c => c.name === "Validation Source")?.detailsUrl;
  const match = /^https:\/\/github\.com\/bigduu\/Bamboo-agent\/actions\/runs\/([1-9]\d*)\/job\/([1-9]\d*)$/.exec(url);
  if (!match || !FEATURE_CHECKS.every(name => {
    const jobs = checks.filter(c => c.name === name || c.context === name);
    return jobs.length === 1 && jobs[0].conclusion === "FAILURE" && jobs[0].checkSuite?.app?.databaseId === 15368 &&
      jobs[0].detailsUrl?.startsWith(url.slice(0, url.lastIndexOf("/") + 1));
  })) return {};
  return { failedSource: { run: Number(match[1]), job: Number(match[2]) } };
}

function verifySourceSync(api, row, dev) {
  const { run, job } = row.failedSource;
  const reject = () => { throw new Error("Cannot confirm a stale PR event base. No branch updated."); };
  if (![run, job].every(Number.isSafeInteger)) reject();
  const ci = api.get("actions/runs/" + run);
  const source = api.get("actions/jobs/" + job);
  const member = ci.pull_requests?.length === 1 && ci.pull_requests[0];
  if (ci.id !== run || !Number.isSafeInteger(ci.run_attempt) || ci.run_attempt < 1 ||
      !Number.isSafeInteger(ci.workflow_id) || ci.workflow_id < 1 ||
      ci.path !== ".github/workflows/ci.yml" || ci.event !== "pull_request" ||
      ci.repository?.full_name !== repo || ci.head_repository?.full_name !== repo ||
      ci.head_branch !== row.branch || ci.workflow_id !== api.get("actions/workflows/ci.yml").id ||
      member?.number !== row.number || member.head?.sha !== row.head || member.head.ref !== row.branch ||
      member.base?.ref !== "dev" || !sha.test(member.base.sha) ||
      source.id !== job || source.run_id !== run || source.name !== "Validation Source" ||
      ![ci, source].every(r => r.status === "completed" && r.conclusion === "failure" &&
        r.head_sha === row.head && r.run_attempt === ci.run_attempt) ||
      !source.steps?.some(s => s.name === "Check source documentation admission" && s.conclusion === "failure")) reject();

  const log = api.log(job);
  const unique = pattern => {
    const hits = [...log.matchAll(pattern)];
    if (hits.length !== 1) reject();
    return hits[0][1];
  };
  const tested = unique(/Event source: ([0-9a-f]{40}); full validation: false/g);
  const base = unique(/ PR_BASE_SHA: ([0-9a-f]{40})\s*$/gm);
  if (base !== member.base.sha || unique(/ PR_HEAD_SHA: ([0-9a-f]{40})\s*$/gm) !== row.head ||
      !/check_source_documentation\.py: error: (?:Stale PR event base\.|Cannot inspect the candidate Git tree \(Git exit 128\)\.)/.test(log)) reject();
  const merge = api.get("git/commits/" + tested);
  if (merge.sha !== tested || merge.parents?.length !== 2 || !sha.test(merge.parents[0].sha) ||
      merge.parents[0].sha === base || merge.parents[1].sha !== row.head) reject();

  // Recheck reviews and the current failure after fetching the evidence. The
  // update itself uses expected_head_sha and never registers the resulting head.
  const fresh = api.read();
  const current = fresh.prs.find(p => p.number === row.number);
  if (fresh.dev !== dev || current?.head !== row.head || current.branch !== row.branch ||
      classify(current).reason !== sourceSync || current.failedSource.run !== run || current.failedSource.job !== job) reject();
}

function queueCheck(rollup) {
  const contexts = rollup?.contexts;
  if (contexts?.pageInfo?.hasNextPage !== false || !Array.isArray(contexts.nodes)) return {};
  const checks = contexts.nodes;
  const completed = checks.every(c => c.context ? c.state === "SUCCESS" :
    c.status === "COMPLETED" && ["SUCCESS", "NEUTRAL", "SKIPPED"].includes(c.conclusion));
  if (!completed) return sourceFailure(checks);
  const result = name => {
    const matches = checks.filter(c => c.name === name || c.context === name);
    if (matches.length === 1 && matches[0].checkSuite?.app?.databaseId === 15368) return matches[0];
  };
  for (const name of FEATURE_CHECKS) {
    const outcome = result(name)?.conclusion;
    if (name === "Feature Unit and E2E" && outcome === "SKIPPED" && result("Quick Checks")?.conclusion === "SUCCESS") continue;
    if (outcome !== "SUCCESS") return {};
  }
  const gate = result("Dev queue");
  const full = FEATURE_CHECKS.map(result);
  const fullChecks = full.every(c => c.id && c.conclusion === "SUCCESS") ? batches.digest(full.map(c => c.id)) : undefined;
  if (gate?.conclusion === "SUCCESS") return { grant: gate.externalId, grantedAt: Date.parse(gate.completedAt), fullChecks };
  return { fullChecks, greenAt: Math.max(...full.map(c => Date.parse(c.completedAt))),
    missingGate: !checks.some(c => c.name === "Dev queue" || c.context === "Dev queue") };
}

function snapshot(response) {
  if (response.errors?.length) throw new Error("GitHub returned partial data.");
  const { dev, pullRequests } = response.data.repository;
  const now = Date.now();
  const prs = complete(pullRequests).map((pr) => {
    const commit = pr.commits.nodes[0]?.commit;
    const head = pr.headRefOid;
    const owner = pr.headRepository?.nameWithOwner;
    if (owner === repo && (pr.headRef?.target.oid !== head || commit?.oid !== head)) {
      throw new Error(`Stale head for #${pr.number}. Read the queue again.`);
    }
    const parents = commit?.parents?.nodes;
    const committedAt = Date.parse(commit?.committedDate);
    const age = now - committedAt;
    const changes = complete(pr.latestOpinionatedReviews).some((r) => r.state === "CHANGES_REQUESTED");
    return {
      number: pr.number, createdAt: pr.createdAt, state: pr.state, base: pr.baseRefName,
      repo: owner, branch: pr.headRefName, head, draft: pr.isDraft, author: pr.author,
      batch: batches.parse(pr.headRefName, commit?.message),
      reviewExpired: age >= reviewHoldMs,
      syncedAt: parents?.length === 2 && parents[1].oid === dev.target.oid && age >= 0 ? committedAt : undefined,
      labels: complete(pr.labels).map((label) => label.name.toLowerCase()),
      unresolved: pr.reviewThreads?.pageInfo?.hasNextPage !== false ||
        !pr.reviewThreads.nodes?.every((thread) => thread.isResolved === true),
      review: changes ? "CHANGES_REQUESTED" : pr.reviewDecision,
      mergeable: pr.mergeable, mergeState: pr.mergeStateStatus,
      checks: commit?.statusCheckRollup?.state,
      ...queueCheck(commit?.statusCheckRollup),
    };
  });
  return { dev: dev.target.oid, prs };
}

function callGitHub(env, ...args) {
  const input = typeof args.at(-1) === "object" ? JSON.stringify(args.pop()) : undefined;
  return execFileSync("gh", ["api", "--hostname", "github.com", ...args], {
    input, env, encoding: "utf8", timeout: 30000, maxBuffer: 8 * 1024 * 1024,
  });
}

function gh(...args) {
  return callGitHub(process.env, ...args);
}

function github(request = gh, write = request) {
  return {
    serverEnabled: request === gh ? () => {
      const page = githubRead("actions/variables?per_page=100");
      if (page.total_count !== page.variables.length) throw new Error("Incomplete server configuration");
      return page.variables.some(v => v.name === "BAMBOO_QUEUE_CLIENT_ID" && v.value);
    } : undefined,
    enqueue: (number, head) => JSON.parse(request("--method", "POST",
      `repos/${repo}/actions/workflows/dev-request.yml/dispatches`, "-H", "X-GitHub-Api-Version: 2026-03-10",
      "-f", "ref=dev", "-f", `inputs[number]=${number}`, "-f", `inputs[head]=${head}`)),
    read: () => snapshot(JSON.parse(request("graphql", "-f", `query=${query}`))),
    wait: (seconds, message) => {
      console.error(message);
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, seconds * 1000);
    },
    log: request === gh ? featureLog : id => request(`repos/${repo}/actions/jobs/${id}/logs`),
    verify: (candidate, options) => require("./dev-source.cjs").verifyCandidate(candidate, options),
    get: request === gh ? githubRead : route => JSON.parse(request(`repos/${repo}/${route}`)),
    post: (route, payload) => JSON.parse(write("--method", "POST", `repos/${repo}/${route}`, "--input", "-", payload)),
    dispatch: ({ number, head, dev }) => JSON.parse(request("--method", "POST",
      `repos/${repo}/actions/workflows/dev-queue.yml/dispatches`, "-H", "X-GitHub-Api-Version: 2026-03-10",
      "-f", "ref=dev", "-f", `inputs[number]=${number}`, "-f", `inputs[head]=${head}`, "-f", `inputs[dev]=${dev}`)),
    workflow: id => JSON.parse(request(`repos/${repo}/actions/runs/${id}`)),
    grant: (head, externalId, run) => JSON.parse(request("--method", "POST",
      `repos/${repo}/check-runs`, "-f", "name=Dev queue", "-f", `head_sha=${head}`,
      "-f", "status=completed", "-f", "conclusion=success", "-f", `external_id=${externalId}`,
      "-f", `details_url=https://github.com/${repo}/actions/runs/${run}`)),
    merge: (number, head) => JSON.parse(write("--method", "PUT", `repos/${repo}/pulls/${number}/merge`,
      "-f", "merge_method=merge", "-f", `sha=${head}`)),
    close: number => JSON.parse(write("--method", "PATCH", `repos/${repo}/pulls/${number}`, "-f", "state=closed")),
    commit: (id) => JSON.parse(request(`repos/${repo}/git/commits/${id}`)),
    update: (number, head) => request("--method", "PUT", `repos/${repo}/pulls/${number}/update-branch`,
      "-f", `expected_head_sha=${head}`),
  };
}

function classify(pr, generated = false) {
  const skip = (reason) => ({ action: "skip", reason });
  if (pr.state !== "OPEN" || pr.base !== "dev" || pr.repo !== repo || pr.draft !== false) {
    return skip("requires an open, same-repo, non-draft dev PR");
  }
  if (!pr.branch || ["main", "dev"].includes(pr.branch) || /^(bamboo\/)?release\//.test(pr.branch)) {
    return skip("requires a feature branch");
  }
  if (pr.unresolved) return skip("unresolved or incomplete review threads");
  if (pr.labels.includes("review:changes") || pr.review === "CHANGES_REQUESTED") {
    return skip("changes requested");
  }
  if (pr.mergeable === "CONFLICTING" || pr.mergeState === "DIRTY") return skip("conflicts");
  if (["FAILURE", "ERROR"].includes(pr.checks)) {
    if (pr.checks === "FAILURE" && pr.failedSource && pr.batch === undefined && pr.mergeable === "MERGEABLE" &&
        pr.mergeState === "BEHIND" && pr.labels.includes("review:agent") && !pr.labels.includes("review:needed") &&
        [null, "APPROVED"].includes(pr.review)) return skip(sourceSync);
    return skip("checks failed");
  }
  if (pr.labels.includes("review:needed") || (!generated && !pr.labels.includes("review:agent")) ||
      ![null, "APPROVED"].includes(pr.review)) {
    if (pr.syncedAt !== undefined && !pr.reviewExpired && !pr.grant) {
      return { action: "hold", reason: "awaiting review after dev sync" };
    }
    return skip("awaiting review");
  }

  if (pr.mergeable === "MERGEABLE" && pr.mergeState === "BLOCKED" && pr.missingGate &&
      ["SUCCESS", "PENDING", "EXPECTED"].includes(pr.checks)) {
    return { action: "admit", reason: "waiting for Dev queue" };
  }
  if (pr.mergeable !== "MERGEABLE" || !["SUCCESS", "PENDING"].includes(pr.checks) ||
      !["CLEAN", "BLOCKED", "UNSTABLE", "BEHIND"].includes(pr.mergeState)) {
    return { action: "hold", reason: "waiting for GitHub to resolve merge or check status" };
  }
  if (pr.mergeState === "BEHIND") return { action: "sync", reason: "behind dev" };
  if (pr.mergeState === "BLOCKED" && pr.grant) return { action: "granted", reason: "waiting for merge status" };
  if (pr.checks === "PENDING") return { action: "validating", reason: "checks running" };
  if (pr.mergeState === "CLEAN") {
    if (!pr.grant) return skip("missing Dev queue grant");
    return { action: "ready", reason: "clean, checks passed" };
  }
  return skip(`merge state ${pr.mergeState}`);
}

function selectQueue({ dev, prs, server }) {
  if (!sha.test(dev)) throw new Error("Missing or invalid dev SHA.");
  const priority = ["ready", "granted", "reserved", "admit", "validating", "hold", "sync", "skip"];
  const tier = pr => {
    const validating = pr.action === "validating" || pr.action === "admit";
    const held = pr.action === "hold" && !pr.reviewExpired;
    return pr.syncedAt !== undefined && (held || validating) ? "reserved" : pr.action;
  };
  const sorted = prs.map((pr) => {
    if (!Number.isSafeInteger(pr.number) || pr.number < 1 || !sha.test(pr.head) ||
        !Number.isFinite(Date.parse(pr.createdAt))) throw new Error("Invalid PR identity.");
    return { ...pr, ...classify(pr, server && scheduler.generated(pr)) };
  }).sort((a, b) => priority.indexOf(tier(a)) - priority.indexOf(tier(b)) ||
    (tier(a) === "reserved" ? b.syncedAt - a.syncedAt : 0) ||
    Date.parse(a.createdAt) - Date.parse(b.createdAt) || a.number - b.number);
  const rows = server ? scheduler.order(dev, sorted, server) : batches.prioritize(dev, sorted);
  const first = rows[0];
  return { front: first && first.action !== "skip" ? first : null, rows };
}

function status({ front, rows }, dev) {
  const lines = [`${repo} dev ${dev}`];
  if (!front) lines.push("No eligible PRs.");
  for (const row of rows) {
    const turn = row === front ? row.action : row.action === "skip" ? "skip" : `wait for #${front.number}`;
    lines.push(`#${row.number}  ${turn}  ${row.reason}  ${row.head}`);
    if (row.batch && row.reason === "checks failed" && row.batch.requests) {
      lines.push("  The server will try a smaller eligible group.");
    } else if (row.batch && row.reason === "checks failed") {
      const pins = row.batch.members.map(m => m.number + ":" + m.head);
      const first = pins.slice(0, Math.ceil(pins.length / 2));
      lines.push(first.length === 1
        ? "  Verify the failure and land each reviewed member separately."
        : "  After investigating the failure, try a smaller batch: --batch " + first.join(" "));
    }
  }
  return lines.join("\n");
}

// Bound local polling to 120 waits. Never follow a changed head or retry a write.
function land(number, head, api) {
  let branch;
  let interruptions = 0;
  for (let attempt = 0; ; attempt++) {
    let state;
    try {
      state = api.read();
      interruptions = 0;
    } catch (error) {
      if (attempt >= 120 || ++interruptions > 3 ||
          !/(?:EOF|connection reset by peer|TLS handshake timeout|Stale head for #)/i.test(error.message)) throw error;
      api.wait(2 ** interruptions, `Rechecking interrupted queue read for #${number}.`);
      continue;
    }
    const { front, rows } = selectQueue(state);
    const pr = rows.find((row) => row.number === number);
    if (!pr) throw new Error(`#${number} is no longer open against dev. Check its result.`);
    if (pr.head !== head || (branch && pr.branch !== branch)) {
      throw new Error(`#${number} changed. Review ${pr.head} and rerun --land ${number} ${pr.head} if approved.`);
    }
    if (pr.action === "skip") throw new Error(`#${number} cannot land: ${pr.reason}.`);
    branch = pr.branch;
    if (pr === front && pr.action === "admit") return requestAdmission(api, state.dev, pr);
    if (pr === front && ["ready", "sync"].includes(pr.action)) {
      const result = applyTurn(api, state.dev, pr);
      if (pr.action === "sync") {
        throw new Error(`${result} Not merged. Review the new head before rerunning --land.`);
      }
      return result;
    }
    if (attempt === 120) throw new Error(`Timed out waiting for #${number}. Check the queue again.`);
    const reason = pr === front ? pr.reason : `waiting for #${front.number}`;
    const delay = Math.min(5 * 2 ** attempt, 60);
    api.wait(delay, `#${number} ${reason}. Rechecking in ${delay}s.`);
  }
}

function admissionRun(api, dev, id) {
  const job = api.workflow(id);
  if (job.id !== id || job.head_sha !== dev || job.event !== "workflow_dispatch" || job.run_attempt !== 1 ||
      job.path !== ".github/workflows/dev-queue.yml" || job.head_branch !== "dev") {
    throw new Error("Unexpected Dev queue run.");
  }
  if (job.status !== "completed") return false;
  if (job.conclusion !== "success") throw new Error(`Admission failed. Inspect run ${id}.`);
  return true;
}

function requestAdmission(api, dev, { number, head, branch }) {
  const { workflow_run_id: id } = api.dispatch({ number, head, dev });
  if (!Number.isSafeInteger(id) || id < 1) throw new Error("Dispatch unconfirmed. Inspect Dev queue before retrying.");
  for (let poll = 0; poll < (api.scheduled ? 36 : 120); poll++) {
    api.wait(5, `Waiting for Dev queue run ${id}.`);
    if (!admissionRun(api, dev, id)) continue;
    const fresh = api.read();
    const { front, rows } = selectQueue(fresh);
    const leader = rows.find(pr => pr.number === number);
    if (fresh.dev !== dev || leader?.head !== head || leader.branch !== branch) throw new Error("Queue changed during admission.");
    if (["hold", "validating", "granted"].includes(leader.action)) continue;
    if (leader !== front) throw new Error("Queue changed during admission.");
    if (leader.action === "ready") return applyTurn(api, dev, leader, id);
  }
  throw new Error(`Admission timed out. Inspect run ${id}.`);
}

function grantKey(number, dev, run, proof) {
  return `dev-queue/${number}/${dev}/${run}/${proof.runId}/${proof.attempt}`;
}

function admit(argv, api, env) {
  const [, number, head, dev] = argv;
  if (argv.length !== 4 || !/^[1-9]\d*$/.test(number) || !Number.isSafeInteger(Number(number)) ||
      !sha.test(head) || !sha.test(dev) || env.GITHUB_REPOSITORY !== repo ||
      env.GITHUB_EVENT_NAME !== "workflow_dispatch" || env.GITHUB_SHA !== dev || env.GITHUB_ACTIONS !== "true" ||
      env.GITHUB_REF !== "refs/heads/dev" || env.GITHUB_REF_PROTECTED !== "true" ||
      env.GITHUB_WORKFLOW_SHA !== dev || env.GITHUB_RUN_ATTEMPT !== "1" || !/^[1-9]\d*$/.test(env.GITHUB_RUN_ID) ||
      env.GITHUB_WORKFLOW_REF !== `${repo}/.github/workflows/dev-queue.yml@refs/heads/dev`) {
    throw new Error("Expected a dev queue dispatch from protected dev.");
  }
  const state = api.read();
  const { front } = selectQueue(state);
  if (state.dev !== dev || front?.number !== Number(number) || front.head !== head || front.action !== "admit") {
    throw new Error("Not the next dev admission.");
  }
  return applyTurn(api, dev, front, env.GITHUB_RUN_ID);
}

function applyTurn(api, dev, pr, runId) {
  const { number, head, action } = pr;
  if (action === "ready" && !runId) {
    runId = Number(pr.grant?.split("/")[3]);
    if (!Number.isSafeInteger(runId) || runId < 1 || !admissionRun(api, dev, runId)) {
      throw new Error("Missing Dev queue grant for this PR and dev.");
    }
  }
  const candidate = { number, head, dev };
  if (action === "admit") candidate.admission = true;
  const proof = action === "sync" ? null : api.verify(candidate, { actions: api.scheduled === true });
  if (action !== "sync" && (!sha.test(proof?.tree) || !sha.test(proof?.tested) ||
      !Number.isSafeInteger(proof?.runId) || proof.runId < 1 ||
      !Number.isSafeInteger(proof.attempt) || proof.attempt < 1)) throw new Error("Missing CI proof.");
  if (action === "ready" && pr.grant !== grantKey(number, dev, runId, proof)) {
    throw new Error("Dev queue grant differs from the reviewed PR, dev or CI attempt.");
  }
  if (pr.batch) {
    const { rows } = selectQueue(api.read());
    if (rows[0]?.head !== head || rows[0].action !== action) throw new Error("Batch changed during verification.");
    batches.verify(api.get, pr, proof, rows);
  }
  const fresh = api.read();
  const { front } = selectQueue(fresh);
  if (dev !== fresh.dev || front?.number !== number || front.head !== head ||
      front.branch !== pr.branch || front.action !== action || front.grant !== pr.grant) {
    throw new Error("Queue, dev or PR changed. Read the queue again.");
  }
  if (action === "admit") {
    const key = grantKey(number, dev, runId, proof);
    const check = api.grant(head, key, runId);
    if (check.head_sha !== head || check.app?.id !== 15368 || check.name !== "Dev queue" ||
        check.conclusion !== "success" || check.external_id !== key) throw new Error("Unconfirmed admission.");
    return `Admitted #${number} at ${head} on ${dev} with CI run ${proof.runId}.`;
  }
  if (action === "sync") {
    try {
      api.update(number, head);
    } catch (error) {
      throw new Error(`Update unconfirmed. Check #${number} before any retry. ${error.message}`);
    }
    return `Requested a dev update for #${number} at ${head}. Recheck its new head and CI.`;
  }

  // GitHub's merge API pins the head only. Check the actual parents and tested tree too.
  let result, commit;
  try {
    result = api.merge(number, head);
    if (result?.merged !== true || !sha.test(result.sha)) throw new Error("No merge receipt.");
    commit = api.commit(result.sha);
  } catch (error) {
    throw new Error(`Merge unconfirmed. Check #${number} before any retry. ${error.message}`);
  }
  if (commit.sha !== result.sha || commit.parents?.length !== 2 || commit.parents[0].sha !== dev ||
      commit.parents[1].sha !== head || commit.tree?.sha !== proof.tree) {
    throw new Error(`#${number} merged as ${result.sha} but differs from CI. Do not release this commit.`);
  }
  return `Merged #${number} as ${result.sha} with CI run ${proof.runId} on ${proof.tested}.`;
}

function run(argv, api = github(), env = process.env) {
  const [flag, number, head] = argv;
  if (argv.length === 1 && flag === "--help") return usage;
  if (flag === "--admit") {
    if (env.BAMBOO_QUEUE_CLIENT_ID) api = scheduler.authorized(api, env);
    return admit(argv, api, env);
  }
  if (argv.length === 1 && flag === "--schedule") {
    return scheduler.schedule(api, env, selectQueue, (server, dev, pr) =>
      pr.action === "admit" ? requestAdmission(server, dev, pr) : applyTurn(server, dev, pr));
  }
  if (argv.length === 1 && flag === "--cleanup") return scheduler.cleanup(api, env);
  if (flag === "--batch") {
    if (api.serverEnabled?.()) throw new Error("Submit each reviewed head with --land for server batching");
    return batches.create(argv.slice(1), api, selectQueue);
  }
  if (argv.length && (argv.length !== 3 || !["--sync", "--register", "--land"].includes(flag) || !/^[1-9]\d*$/.test(number) ||
      !Number.isSafeInteger(Number(number)) || !sha.test(head))) throw new Error(usage);

  if (flag === "--register") return scheduler.register(api, env, Number(number), head, classify);
  if (api.serverEnabled?.()) {
    if (flag === "--land") return scheduler.submit(api, Number(number), head, classify);
    api = scheduler.authorized(api);
  }
  if (flag === "--land") return land(Number(number), head, api);
  const initial = api.read();
  const queue = selectQueue(initial);
  if (!argv.length) return status(queue, initial.dev);
  if (initial.server) {
    const row = queue.rows.find(p => p.number === Number(number) && p.head === head);
    if (row?.reason === sourceSync) verifySourceSync(api, row, initial.dev);
    else if (row?.reason !== scheduler.syncReason) throw new Error("The server integrates reviewed changes. Use --land instead.");
    api.update(row.number, head);
    return "Requested a fresh sync. Review and submit the new head separately.";
  }
  if (queue.front?.action !== "sync" || queue.front.number !== Number(number) || queue.front.head !== head) {
    throw new Error(`#${number} at ${head} is not next to sync.\n${status(queue, initial.dev)}`);
  }
  return applyTurn(api, initial.dev, queue.front);
}

module.exports = { selectQueue, run, github };

if (require.main === module) {
  try {
    const args = process.argv.slice(2);
    const { BAMBOO_QUEUE_TOKEN } = process.env;
    delete process.env.BAMBOO_QUEUE_TOKEN;
    const write = (...params) => callGitHub({ ...process.env, GH_TOKEN: BAMBOO_QUEUE_TOKEN }, ...params);
    const api = ["--schedule", "--cleanup"].includes(args[0]) ? github(gh, write) : github();
    console.log(run(args, api, { ...process.env, BAMBOO_QUEUE_TOKEN }));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
