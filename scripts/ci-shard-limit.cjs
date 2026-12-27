"use strict";

function shardLimit(runs, current, repository, now = Date.now()) {
  if (!Array.isArray(runs) || !Number.isSafeInteger(current) || current <= 0 || !repository) {
    throw new Error("Missing CI run metadata");
  }
  const active = new Set([current]);
  for (const run of runs) {
    if (run.event !== "pull_request" || run.repository?.full_name !== repository ||
        !["queued", "in_progress"].includes(run.status)) continue;
    const age = now - Date.parse(run.created_at);
    if (!(age >= 0 && age <= 120_000)) continue;
    for (const pr of run.pull_requests) {
      if (pr.base?.ref === "dev" && pr.state !== "closed" && Number.isSafeInteger(pr.number) && pr.number > 0) {
        active.add(pr.number);
      }
    }
  }
  if (active.size === 1) return 19;
  if (active.size === 2) return 14;
  if (active.size <= 4) return 12;
  return 9;
}

if (require.main === module) {
  const { workflow_runs } = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
  console.log(shardLimit(workflow_runs, Number(process.env.PR_NUMBER), process.env.GITHUB_REPOSITORY));
}

module.exports = { shardLimit };
