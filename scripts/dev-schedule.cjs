"use strict";

const assert = require("node:assert/strict");
const batches = require("./dev-batch.cjs");

const repo = "bigduu/Bamboo-agent";
const minute = 60_000;
const lifetime = 24 * 60 * minute;
const syncReason = "review a fresh dev sync before submitting again";
const key = pr => pr.number + ":" + pr.head;
const queueBot = login => /^bamboo-dev-queue-bigduu(?:\[bot\])?$/.test(login);
const generated = pr => pr.batch?.requests && pr.author?.__typename === "Bot" && queueBot(pr.author.login);

function trusted(env, file, events) {
  assert.ok(env.BAMBOO_QUEUE_CLIENT_ID && env.GITHUB_ACTIONS === "true" &&
    env.GITHUB_REPOSITORY === repo && env.GITHUB_REF === "refs/heads/dev" &&
    env.GITHUB_REF_PROTECTED === "true" && env.GITHUB_RUN_ATTEMPT === "1" &&
    env.GITHUB_WORKFLOW_REF === repo + "/.github/workflows/" + file + "@refs/heads/dev" &&
    /^[0-9a-f]{40}$/.test(env.GITHUB_SHA) && env.GITHUB_WORKFLOW_SHA === env.GITHUB_SHA &&
    events.includes(env.GITHUB_EVENT_NAME), "Expected protected dev workflow " + file);
}

function reviewed(prs, number, head, classify) {
  const pr = prs.find(p => p.number === number);
  assert.ok(pr && pr.head === head && pr.batch === undefined && pr.labels.includes("review:agent") &&
    !pr.labels.includes("review:needed") && [null, "APPROVED"].includes(pr.review) &&
    classify(pr).action !== "skip", "Expected the exact reviewed dev PR");
  return pr;
}

function writer(get, login) {
  return typeof login === "string" && /^[a-z0-9-]{1,39}$/i.test(login) &&
    ["admin", "maintain", "write"].includes(get("collaborators/" + login + "/permission").permission);
}

function register(api, env, number, head, classify) {
  trusted(env, "dev-request.yml", ["workflow_dispatch"]);
  assert.ok(writer(api.get, env.GITHUB_ACTOR), "Write permission required");
  reviewed(api.read().prs, number, head, classify);
  return "Registered #" + number + " at " + head + " for one day.";
}

function submit(api, number, head, classify) {
  const { prs, server } = authorized(api).read();
  const pr = reviewed(prs, number, head, classify);
  if (pr.requestId && !server.failed.has(key(pr))) return "Already registered #" + number + " in run " + pr.requestId;
  const id = api.enqueue(number, head).workflow_run_id;
  assert.ok(Number.isSafeInteger(id) && id > 0, "Request unconfirmed. Check Request dev merge before retrying.");
  return "Submitted #" + number + " at " + head + ". Not merged. https://github.com/" + repo + "/actions/runs/" + id;
}

function history(read, workflow, since) {
  const path = "actions/workflows/" + workflow;
  const filter = "?branch=dev&event=workflow_dispatch&created=%3E%3D" + new Date(since).toISOString().slice(0, 19) + "Z";
  const rows = [];
  for (let page = 1; page <= 10; page++) {
    const data = read(path + "/runs" + filter + "&per_page=100&page=" + page);
    rows.push(...data.workflow_runs);
    if (rows.length === data.total_count && new Set(rows.map(r => r.id)).size === rows.length) {
      return rows.filter(r => r.repository?.full_name === repo && r.head_repository?.full_name === repo &&
        r.path === ".github/workflows/" + workflow && r.event === "workflow_dispatch" &&
        r.head_branch === "dev" && r.run_attempt === 1 && Date.parse(r.created_at) >= since);
    }
    assert.equal(data.workflow_runs.length, 100, "Incomplete dev queue history");
  }
  throw new Error("Too many queue events for one day");
}

function reachedDev(read, head, dev) {
  if (head === dev) return true;
  const diff = read("compare/" + head + "..." + dev + "?per_page=1");
  return diff.status === "ahead" && diff.base_commit.sha === head && diff.merge_base_commit.sha === head;
}

function requestsFor(read, dev, prs, now) {
  const live = new Map(prs.filter(p => p.batch === undefined).map(p => [key(p), Date.parse(p.createdAt)]));
  const writers = new Map();
  const requests = new Map();
  if (!live.size) return requests;
  for (const run of history(read, "dev-request.yml", now - lifetime)) {
    const fields = /^Request dev PR ([1-9]\d*) at ([0-9a-f]{40})$/.exec(run.display_title);
    if (!fields || run.actor?.type !== "User" || run.status !== "completed" || run.conclusion !== "success") continue;
    const pin = fields[1] + ":" + fields[2];
    const at = Date.parse(run.created_at);
    if (!(live.get(pin) <= at && at <= now) || !/^[0-9a-f]{40}$/.test(run.head_sha) ||
        !Number.isSafeInteger(run.id) || run.id <= 0 || !run.actor.login) continue;
    if (!writers.has(run.actor.login)) writers.set(run.actor.login, writer(read, run.actor.login));
    if (!writers.get(run.actor.login)) continue;
    if (!reachedDev(read, run.head_sha, dev)) continue;
    if (!requests.has(pin)) requests.set(pin, []);
    requests.get(pin).push({ at, id: run.id });
  }
  return requests;
}

function compatible(read, dev, members) {
  try {
    batches.union(read, { dev, members }, true);
    return true;
  } catch (error) {
    if (!(error instanceof assert.AssertionError)) throw error;
    return false;
  }
}

function sameAcceptance(pr, dev, member) {
  if (!pr.grant) return pr.missingGate;
  const prior = /^dev-queue\/([1-9]\d*)\/([a-f0-9]{40})\/[1-9]\d*\/([1-9]\d*)\/([1-9]\d*)$/.exec(pr.grant);
  return prior && prior[1] === String(pr.number) && prior[2] !== dev &&
    prior[3] === String(member.runId) && prior[4] === String(member.attempt);
}

function authorized(api, env = {}) {
  const objects = new Map();
  const preflight = new Map();
  function get(route) {
    if (objects.has(route)) return objects.get(route);
    let value;
    try { value = api.get(route); }
    catch (cause) { throw new Error("Cannot verify " + route, { cause }); }
    if (/^(git\/(commits|trees|blobs)\/|compare\/)/.test(route)) objects.set(route, value);
    return value;
  }
  const read = () => {
    const { dev, prs } = api.read();
    if (env.GITHUB_SHA) assert.equal(dev, env.GITHUB_SHA, "Protected dev moved");
    const now = Date.now();
    const registrations = requestsFor(get, dev, prs, now);
    const requests = new Map(), failed = new Map(), pending = new Map(), incompatible = new Map();
    if (registrations.size) {
      for (const run of history(get, "dev-queue.yml", now - lifetime)) {
        const fields = /^Admit PR ([1-9]\d*) at ([0-9a-f]{40})$/.exec(run.display_title);
        if (!fields || run.head_sha !== dev || run.conclusion === "success") continue;
        const pin = fields[1] + ":" + fields[2];
        if (run.status !== "completed") {
          if (String(run.id) !== env.GITHUB_RUN_ID) pending.set(pin, now - Date.parse(run.created_at));
        } else failed.set(pin, Math.max(failed.get(pin) || 0, Date.parse(run.created_at)));
      }
      const pinned = new Map();
      for (const pr of prs.filter(generated).sort((a, b) => b.number - a.number)) {
        if (pr.batch.dev !== dev) continue;
        pr.batch.members.forEach((m, i) => pinned.set(key(m), pr.batch.requests[i]));
      }
      for (const [pin, entries] of registrations) {
        const valid = entries.filter(r => r.at > (failed.get(pin) || 0));
        const first = valid.find(r => r.id === pinned.get(pin)) ?? valid.sort((a, b) => a.at - b.at || a.id - b.id)[0];
        if (!first) continue;
        requests.set(pin, first);
        failed.delete(pin);
      }
      for (const pr of prs) {
        pr.requestId = requests.get(key(pr))?.id;
        const behind = pr.mergeState === "BEHIND";
        if (!pr.requestId || !(pr.missingGate || (behind && pr.grant)) || !(behind || pr.mergeState === "BLOCKED")) continue;
        if (!pr.fullChecks) {
          if (behind) incompatible.set(key(pr), syncReason);
          continue;
        }
        const id = JSON.stringify([dev, key(pr), pr.branch, pr.requestId, pr.fullChecks, pr.grant, behind]);
        if (!preflight.has(id)) {
          try {
            const members = batches.memberRuns(get, [pr], [pr]);
            preflight.set(id, !behind || (sameAcceptance(pr, dev, members[0]) &&
              compatible(get, dev, [pr]) && batches.availableRefresh(get, dev, pr, prs, members)));
          } catch (error) {
            if (!(error instanceof assert.AssertionError)) throw error;
            preflight.set(id, false);
          }
        }
        if (!preflight.get(id)) incompatible.set(key(pr), behind ? syncReason : "ambiguous or incomplete member CI");
        else if (behind && pr.grant) pr.integrationOnly = true;
      }
    }
    return { dev, prs, server: { now, requests, failed, pending, incompatible } };
  };
  return { ...api, get, read, scheduled: true };
}

function order(dev, rows, { now, requests, failed, pending, incompatible }) {
  const overdue = new Set();
  for (const row of rows) {
    const pin = key(row);
    const skip = reason => Object.assign(row, { action: "skip", reason });
    if (row.action === "skip") {
      if (row.batch && row.reason === "awaiting review") skip("integration review blocked");
      continue;
    }
    if (row.batch !== undefined) {
      if (!generated(row)) skip("unrecognized integration");
      else if (row.labels.includes("review:needed")) skip("integration review blocked");
      else if ((["hold", "validating"].includes(row.action) && now - Date.parse(row.createdAt) >= 30 * minute) ||
          (row.action === "admit" && pending.get(pin) >= 10 * minute)) {
        skip("integration exceeded its reservation");
        if (row.batch.dev === dev && row.batch.members.every((m, i) => requests.get(key(m))?.id === row.batch.requests[i])) {
          for (const m of row.batch.members) overdue.add(key(m));
        }
      }
    } else if (!requests.has(pin)) skip("no current request for this head");
    else if (row.action === "sync" && row.grant) {
      if (!row.integrationOnly) skip(syncReason);
      continue;
    } else if (row.action === "hold" || row.action === "validating" || (row.action === "sync" && !row.missingGate)) {
      skip("waiting for review or checks without a reservation");
    } else if (incompatible.has(pin)) skip(incompatible.get(pin));
    if (failed.has(pin)) skip("previous admission failed");
    if (pending.has(pin) && row.action === "admit") {
      row.action = row.batch ? "hold" : "skip";
      row.reason = "admission already dispatched";
    }
    if (row.grant && row.action !== "skip") {
      const age = now - row.grantedAt;
      if (!row.grant.startsWith("dev-queue/" + row.number + "/" + dev + "/") || !Number.isFinite(age) ||
          !(row.action === "ready" || (row.action === "granted" && age < 2 * minute))) skip("stale or incomplete grant");
      else if (age >= 10 * minute) row.action = "recover";
    }
  }
  for (const row of rows.filter(r => r.batch && r.action === "recover")) {
    const members = new Set(row.batch.members.map(key));
    if (rows.some(r => r.batch === undefined && !members.has(key(r)) && !["skip", "recover"].includes(r.action))) {
      Object.assign(row, { action: "skip", reason: "grant lost priority" });
      for (const pin of members) overdue.add(pin);
    }
  }
  for (const row of rows) {
    if (overdue.has(key(row)) && row.action !== "skip") {
      Object.assign(row, { action: "skip", reason: "already testing in an overdue integration" });
    }
  }
  for (const batch of rows.filter(r => generated(r) && r.batch.members.length === 1 && r.batch.dev === dev && r.action === "skip")) {
    const [member] = batch.batch.members;
    const row = rows.find(r => key(r) === key(member) && r.fullChecks === member.checks && r.action === "sync");
    if (row) Object.assign(row, { action: "skip", reason: syncReason });
  }
  const priority = r => ({ ready: 0, granted: 1, recover: 3, skip: 4 })[r.action] ?? 2;
  rows.sort((a, b) => priority(a) - priority(b) ||
    (requests.get(key(a))?.at || 0) - (requests.get(key(b))?.at || 0) || a.number - b.number);
  const ordered = batches.prioritize(dev, rows);
  for (const row of ordered) if (row.action === "recover") row.action = "ready";
  return ordered;
}

function trustedScheduler(env) {
  trusted(env, "dev-schedule.yml", ["workflow_run", "schedule", "workflow_dispatch"]);
  assert.ok(env.BAMBOO_QUEUE_TOKEN, "Missing queue application token");
}

function isQueueIntegration(pr) {
  return Number.isSafeInteger(pr.number) && pr.number > 0 && pr.state === "open" && pr.draft === false &&
    pr.user?.type === "Bot" && queueBot(pr.user.login) && pr.base?.repo?.full_name === repo &&
    pr.base.ref === "dev" && pr.head?.repo?.full_name === repo && /^[0-9a-f]{40}$/.test(pr.head.sha) &&
    pr.head.ref?.startsWith(batches.prefix);
}

function deliveredMembers(read, { head }, dev) {
  const source = read("commits/" + head.sha + "?per_page=1");
  if (source.sha !== head.sha || source.author?.type !== "Bot" || !queueBot(source.author.login) ||
      source.commit?.verification?.verified !== true) return;
  const batch = batches.parse(head.ref, source.commit.message);
  if (!batch?.requests || batch.dev === dev) return;
  const parents = [batch.dev, ...batch.members.map(m => m.head)];
  if (source.parents?.length !== parents.length || !parents.every((sha, i) => source.parents[i].sha === sha)) return;
  if (batch.members.every(m => reachedDev(read, m.head, dev))) return batch.members;
}

function cleanup(api, env) {
  trustedScheduler(env);
  // The admission snapshot refuses partial results. Page separately and finish listing before closing anything.
  const seen = new Set(), candidates = [];
  for (let page = 1; ; page++) {
    const rows = api.get("pulls?state=open&base=dev&sort=created&direction=asc&per_page=100&page=" + page);
    assert.ok(Array.isArray(rows) && rows.length <= 100, "Invalid cleanup page");
    for (const row of rows) {
      assert.ok(!seen.has(row.number), "Overlapping cleanup pages");
      seen.add(row.number);
      if (isQueueIntegration(row)) candidates.push(row);
    }
    if (rows.length < 100) break;
  }
  const results = [];
  for (const pr of candidates) {
    const { number } = pr;
    try {
      const members = deliveredMembers(api.get, pr, env.GITHUB_SHA);
      if (!members) continue;
      // A PR's base.sha can still name the commit at creation. Read the live branch instead.
      const tip = api.get("git/ref/heads/dev");
      if (tip.ref !== "refs/heads/dev" || tip.object?.type !== "commit" || tip.object.sha !== env.GITHUB_SHA) break;
      const fresh = api.get("pulls/" + number);
      if (!isQueueIntegration(fresh) || fresh.merged !== false || fresh.number !== number ||
          fresh.head.ref !== pr.head.ref || fresh.head.sha !== pr.head.sha) continue;
      const closed = api.close(number);
      assert.ok(closed.number === number && closed.state === "closed" && closed.merged === false &&
        closed.head.sha === pr.head.sha, "Unexpected close receipt");
      results.push("Closed #" + number + " on " + env.GITHUB_SHA + " for " +
        members.map(m => "https://github.com/" + repo + "/pull/" + m.number).join(", "));
    } catch {
      results.push("::warning::Cleanup unconfirmed for #" + number + ". Recheck on the next schedule.");
    }
  }
  return results.join("\n") || "No delivered batches to close.";
}

function schedule(raw, env, select, finish) {
  trustedScheduler(env);
  const api = authorized(raw, env);
  for (let round = 0; round < 2; round++) {
    const state = api.read();
    const { front, rows } = select(state);
    if (!front) return "No authorized work ready.";
    if (front.action === "ready") return finish(api, state.dev, front);
    if (front.action === "granted") return "Waiting for merge status on #" + front.number;
    if (front.batch && front.action !== "admit") return "Validating integration #" + front.number;
    if (!front.batch && front.fullChecks) {
      const group = [];
      for (const row of rows) {
        if (group.length === 5 || !row.fullChecks || !["admit", "sync"].includes(row.action)) break;
        group.push(row);
      }
      const since = Math.max(state.server.requests.get(key(front)).at, front.greenAt || 0);
      const delay = Math.ceil((since + 90_000 - state.server.now) / 1000);
      if (!round && group.length < 5 && delay > 0) {
        api.wait(Math.min(delay, 90), "Collecting compatible requests.");
        continue;
      }
      while (group.length >= (front.action === "sync" ? 1 : 2)) {
        if (compatible(api.get, state.dev, group)) {
          const opened = batches.create(group.map(key), api, select, true);
          if (opened) return opened;
          group.length = Math.floor(group.length / 2);
          continue;
        }
        group.pop();
      }
    }
    if (front.action === "admit") return finish(api, state.dev, front);
    return "No safe integration, review a fresh sync of #" + front.number;
  }
}

module.exports = { register, submit, schedule, cleanup, generated, authorized, order, syncReason };
