#!/usr/bin/env node
"use strict";

const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");

const dependencyGraphPaths = [
  ":(glob)**/Cargo.toml",
  ":(glob)**/Cargo.lock",
  ":(glob)**/.cargo/config",
  ":(glob)**/.cargo/config.toml",
  ":(glob)**/rust-toolchain",
  ":(glob)**/rust-toolchain.toml",
  ".github/workflows/ci.yml",
  "scripts/ci-change-scope.cjs",
  "scripts/check-msrv.py",
];

const targetedPaths = {
  "jiandu-registry": [
    "Cargo.lock",
    "crates/infra/bamboo-memory/**",
    "crates/app/bamboo-server/src/app_state/ticket_application*",
    "crates/app/bamboo-server/src/app_state/ticket_application/**",
    "crates/app/bamboo-server/tests/native_work_memory_source.rs",
  ],
  "root-birth-lint": [
    "crates/infra/bamboo-storage/src/v2.rs",
    "crates/infra/bamboo-storage/src/v2/full_save/**",
    "crates/infra/bamboo-storage/src/v2/default_actor_context.rs",
    "crates/infra/bamboo-storage/src/v2/host_session_scope.rs",
    "crates/infra/bamboo-storage/src/v2/host_root_create.rs",
    "crates/infra/bamboo-storage/src/v2/supervisor*.rs",
    "crates/infra/bamboo-storage/src/v2/root_birth_tests.rs",
  ],
  "planner-lint": [
    "crates/app/bamboo-server/src/app_state/tools.rs",
    "crates/engine/bamboo-engine/src/session_app/child_session/planner_artifact.rs",
    "crates/engine/bamboo-engine/src/session_app/child_session/result_projection.rs",
    "crates/engine/bamboo-engine/src/session_app/child_completion_coordinator.rs",
    "crates/engine/bamboo-engine/src/session_app/child_completion_coordinator/**",
    "crates/engine/bamboo-engine/src/runtime/runner/loop_execution/pipeline.rs",
    "crates/engine/bamboo-engine/src/runtime/runner/loop_execution/pipeline/**",
    "crates/infra/bamboo-memory/src/plan_store.rs",
    "tests/required_child_context_packet.rs",
  ],
  "observer-lint": [
    "crates/core/bamboo-domain/src/session/supervisor_management.rs",
    "crates/core/bamboo-domain/src/storage.rs",
    "crates/infra/bamboo-storage/src/v2.rs",
    "crates/infra/bamboo-storage/src/v2/full_save/**",
    "crates/infra/bamboo-storage/src/v2/supervisor*.rs",
    "crates/infra/bamboo-storage/src/v2/child_wait_control_plane.rs",
    "crates/engine/bamboo-engine/src/external_agents/**",
    "crates/engine/bamboo-engine/src/runtime/runner/loop_execution/pipeline.rs",
    "crates/engine/bamboo-engine/src/runtime/runner/loop_execution/pipeline/**",
    "crates/app/bamboo-server/src/app_state/supervisor_observer*.rs",
    "crates/app/bamboo-server/src/tools/child_session_adapter.rs",
    "crates/app/bamboo-server-tools/src/session_inspector/scoped_context.rs",
    "crates/core/bamboo-domain/src/observer_subscription.rs",
    "crates/infra/bamboo-storage/src/context_view.rs",
    "crates/infra/bamboo-storage/src/session_inbox*.rs",
    "crates/infra/bamboo-storage/src/v2/observer_subscriptions.rs",
    "crates/infra/bamboo-storage/src/v2/supervisor_management.rs",
    "crates/app/bamboo-server-tools/src/session_inspector/**",
    "crates/app/bamboo-server/src/app_state/observer_subscription*.rs",
    "crates/app/bamboo-server/src/app_state/observer_fault_tests.rs",
    "crates/app/bamboo-server/src/app_state/builder.rs",
    "crates/app/bamboo-server/src/app_state/builder/**",
    "crates/app/bamboo-server/src/app_state/mod.rs",
    "crates/app/bamboo-server/src/app_state/wake_reconciler.rs",
    "crates/engine/bamboo-engine/src/runtime/runner/state_bridge.rs",
  ],
  "release-cargo-isolation": [
    "scripts/release-cargo-sandbox*",
    "scripts/release-cargo-upload*",
    ".github/workflows/publish-crate.yml",
  ],
};

function documentationOnly(files) {
  return files.length > 0 && files.every((file) =>
    /^[^/]+\.md$/u.test(file) || /^docs\/(?:[^/]+\/)*[^/]+\.md$/u.test(file));
}

function testedPaths(base, merge) {
  assert.match(base, /^[0-9a-f]{40}$/u);
  assert.match(merge, /^[0-9a-f]{40}$/u);
  const parents = execFileSync("git", ["show", "-s", "--format=%P", merge], { encoding: "utf8" }).trim().split(" ");
  assert.equal(parents.length, 2, "Expected the pull request merge snapshot");
  assert.equal(parents[0], base, "Pull request base differs from the tested merge");
  return changedPaths(base, merge);
}

function classify(base, merge) {
  return documentationOnly(testedPaths(base, merge));
}

// Only ordinary Rust sources are independent of the archived admission fixtures.
// New directories, mixed changes and snapshots without a PR diff get every replay.
function releaseReplay(files) {
  const source = /^(?:crates\/(?:app|core|engine|infra)\/[\w-]+\/)?(?:src|tests)\/(?:[\w-]+\/)*[\w-]+\.rs$/u;
  return files.length > 0 && files.every(file => source.test(file)) ? "rust-source-only" : "full";
}

function changedPaths(base, merge, paths = []) {
  const args = ["diff", "--name-only", "--no-renames", "-z", base, merge, "--", ...paths];
  return execFileSync("git", args, { encoding: "utf8" }).split("\0").filter(Boolean);
}

function targetedChecks(base, merge) {
  const all = base === undefined;
  const shared = [".github/workflows/ci.yml", "scripts/ci-change-scope.cjs"];
  const selected = Object.keys(targetedPaths).filter(name => all ||
    changedPaths(base, merge, [...shared, ...targetedPaths[name].map(path => ":(glob)" + path)]).length > 0);
  return { targetedTests: selected, observerE2E: selected.includes("observer-lint") };
}

function printSelectedChecks(base, merge, files = []) {
  console.log("release_replay=" + releaseReplay(files));
  const scope = targetedChecks(base, merge);
  const cargoPreflight = base === undefined || changedPaths(base, merge, dependencyGraphPaths).length > 0;
  console.log("targeted_tests=" + JSON.stringify(scope.targetedTests));
  console.log("observer_e2e=" + scope.observerE2E);
  console.log("cargo_preflight=" + cargoPreflight);
}

module.exports = { documentationOnly, classify };
if (require.main === module) {
  try {
    const [base, merge, output] = process.argv.slice(2);
    if (base === "--manual") {
      printSelectedChecks();
    } else {
      const files = testedPaths(base, merge);
      const docsOnly = documentationOnly(files);
      if (output === "--github-output") {
        console.log("docs_only=" + docsOnly);
        printSelectedChecks(base, merge, files);
      } else {
        console.log(docsOnly);
      }
    }
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
