"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { createHash } = require("node:crypto");
const test = require("node:test");
const { ACTOR_TOOLCHAIN, TLS, FRONTEND, TICKET, recipes, childEnvironment, fileIdentity,
  selectedCases, assertRuntime, cargoArguments, observeArtifacts, assertActorCounts, runNativeOwner } = require("./native-test-owner.cjs");

const actorSource = fs.readFileSync(path.join(__dirname, "actor-windows-native.ps1"), "utf8");
const actorScopes = [...actorSource.matchAll(/Assert-TestList '([^']+)' '([^']+)' @\(([\s\S]*?)\) '[^']+'/gu)].map(match => ({
  package: match[1], filter: match[2], names: [...match[3].matchAll(/'([^']+)'/gu)].map(name => match[2] + name[1]),
}));
const digest = file => createHash("sha256").update(fs.readFileSync(file)).digest("hex");

// These fixture names come from the actual checked-out Rust sources. The real
// native owner separately lists and hashes the Cargo-built test executable.
function tokioTests(relative) {
  const source = fs.readFileSync(path.join(__dirname, "..", relative), "utf8");
  return [...source.matchAll(/#\[tokio::test(?:\([^\]]*\))?\]\s*(?:#\[[^\n]+\]\s*)*async\s+fn\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*\(/gu)].map(match => match[1]);
}
const llmTlsSource = "crates/infra/bamboo-llm/src/retry/tls_terminal_tests.rs";
const llmContinuousSource = "crates/infra/bamboo-llm/src/retry/continuous_tests.rs";
const engineSource = "crates/engine/bamboo-engine/src/runtime/runner/round_lifecycle/stream_execution/tests.rs";
const llmBodyName = "request_body_error_after_prefix_is_not_replayed";
const engineNames = ["body_error_with_overflow_words_must_not_be_recovered_as_model_overflow",
  "synthetic_provider_api_overflow_stays_recoverable", "unmanaged_response_body_error_after_headers_is_terminal"];
const enginePrefix = "runtime::runner::round_lifecycle::stream_execution::tests::";
const macosKeychainCase = "master_key::macos_keychain_probe::native_macos_keychain_probe";

// These native scopes use direct #[cfg(unix)] / #[cfg(windows)] guards.
// The platform's compiled list and runtime receipts remain authoritative.
function nativeTests(relative, platform) {
  const source = fs.readFileSync(path.join(__dirname, "..", relative), "utf8");
  const os = platform === "win32" ? "windows" : "unix";
  return [...source.matchAll(/^(?:\s*#\[cfg\((unix|windows)\)\]\s*)?\s*#\[(?:\w+::)?test(?:\([^\]]*\))?\]\s*(?:async\s+)?fn\s+(\w+)\s*\(/gmu)]
    .filter(match => !match[1] || match[1] === os).map(match => match[2]);
}

function cases(recipe, platform) {
  if (recipe.id === "skills-default") return ["source_tests", "read_tests"].flatMap(module =>
    nativeTests("crates/infra/bamboo-skills/src/progressive/" + module + ".rs", platform)
      .map(name => "progressive::" + module + "::" + name));
  if (recipe.id === "skill-tool-default") return nativeTests("crates/app/bamboo-server-tools/src/skill_runtime/catalog_tests.rs", platform)
    .map(name => "skill_runtime::catalog_tests::" + name);
  if (recipe.id === "macos-keychain") return [macosKeychainCase];
  if (recipe.id === "project-shell") return tokioTests("crates/engine/bamboo-tools/tests/project_shell.rs");
  if (recipe.id === "project-shell-host") return tokioTests("tests/project_shell_server.rs");
  if (recipe.id === "root-default-lease") return tokioTests("crates/engine/bamboo-engine/tests/root_parent_outcome_writer.rs")
    .filter(name => recipe.filters.includes(name));
  if (recipe.id === "llm-retry-native") return [
    ...tokioTests(llmTlsSource).map(name => "retry::tls_terminal_tests::" + name),
    ...tokioTests(llmContinuousSource).filter(name => name === llmBodyName).map(name => "retry::continuous_tests::" + name),
  ];
  if (recipe.id === "engine-retry-native") return tokioTests(engineSource).filter(name => engineNames.includes(name)).map(name => enginePrefix + name);
  if (recipe.id === "server-default") return [
    ...Array.from({ length: 7 }, (_, index) => TLS + "fixture_" + index),
    ...Array.from({ length: 7 }, (_, index) => FRONTEND + "fixture_" + index),
  ];
  const required = recipe.unwind ? [TLS + "macos_test_link_keeps_dwarf_backtraces"]
    : recipe.recorder ? ["native_recorder_lifecycle_is_bounded_and_generation_safe", "boot_reconcile_restarts_the_installed_native_recorder"]
      : recipe.id === "ticket-default" ? [TICKET] : [];
  return [...required, ...Array.from({ length: recipe.count - required.length }, (_, index) => (recipe.filters[0] || FRONTEND) + "fixture_" + index)];
}

// Catch additions in these Windows-enabled Rust suites on ordinary PRs.
// Native acceptance still requires the compiled --list and execution receipts.
test("Actor selectors include the Rust tests in each Windows scope", () => {
  const processes = "crates/engine/bamboo-tools/src/local_task_resources/windows/tests.rs";
  const sources = [
    "crates/infra/bamboo-storage/src/v2/actor_snapshot_windows_tests.rs",
    "crates/app/bamboo-server/src/handlers/agent/actor_snapshot.rs",
    "crates/infra/bamboo-storage/src/v2/actor_directory.rs",
    processes, processes,
  ];
  assert.equal(actorScopes.length, sources.length);
  for (const [index, { filter, names }] of actorScopes.entries()) {
    const module = filter.slice(0, filter.lastIndexOf("::") + 2);
    const tests = nativeTests(sources[index], "win32").map(name => module + name).filter(name => name.startsWith(filter));
    assert.deepEqual([...names].sort(), tests.sort(), filter);
  }
});

test("fixed native owners retain separate default, Actor API-only and macOS dev profiles", () => {
  assert.deepEqual(actorScopes.map(scope => scope.names.length), [9, 5, 23, 5, 5]);
  assert.equal(actorScopes.flatMap(scope => scope.names).length, 47);
  assert.equal(recipes("win32")[0].toolchain, ACTOR_TOOLCHAIN);
  assert.equal(recipes("win32")[0].frontend, "api-only");
  assert.equal(recipes("darwin")[0].profile, "dev");
  for (const platform of ["win32", "darwin"]) for (const recipe of recipes(platform).filter(recipe => !recipe.actor)) {
    const args = cargoArguments(recipe);
    assert.equal(args.filter(arg => arg === "-p").length, 1);
    assert.ok(!args.includes("--workspace"));
    assert.equal(args.includes("--all-features"), Boolean(recipe.unwind));
    assert.equal(recipe.frontend, "embedded");
  }
  assert.throws(() => recipes("linux"));
});

test("retry native owners select every real source witness and keep distinct default contexts", () => {
  const retrySource = fs.readFileSync(path.join(__dirname, "../crates/infra/bamboo-llm/src/retry.rs"), "utf8");
  assert.match(retrySource, /#\[path = "retry\/tls_terminal_tests\.rs"\]\s*mod tls_terminal_tests;/u);
  assert.match(retrySource, /#\[path = "retry\/continuous_tests\.rs"\]\s*mod continuous_tests;/u);
  const engineModules = [
    ["../crates/engine/bamboo-engine/src/lib.rs", /pub mod runtime;/u],
    ["../crates/engine/bamboo-engine/src/runtime/mod.rs", /pub mod runner;/u],
    ["../crates/engine/bamboo-engine/src/runtime/runner.rs", /pub\(crate\) mod round_lifecycle;/u],
    ["../crates/engine/bamboo-engine/src/runtime/runner/round_lifecycle.rs", /mod stream_execution;/u],
    ["../crates/engine/bamboo-engine/src/runtime/runner/round_lifecycle/stream_execution.rs", /#\[cfg\(test\)\]\s*mod tests;/u],
  ];
  for (const [file, declaration] of engineModules) assert.match(fs.readFileSync(path.join(__dirname, file), "utf8"), declaration);
  for (const platform of ["win32", "darwin"]) {
    for (const [id, owner, expected] of [["llm-retry-native", "bamboo-llm", 13], ["engine-retry-native", "bamboo-engine", 3]]) {
      const recipe = recipes(platform).find(item => item.id === id);
      assert.ok(recipe); assert.equal(recipe.package, owner); assert.deepEqual(recipe.targets, ["--lib"]);
      assert.equal(recipe.toolchain, "stable"); assert.equal(recipe.profile, "test"); assert.equal(recipe.frontend, "embedded");
      const names = cases(recipe, platform);
      assert.equal(names.length, expected); assert.equal(new Set(names).size, expected);
      assert.deepEqual([...recipe.requiredCases].sort(), [...names].sort());
      const list = [...names, names[0] + "_extra", "unselected::other"].map(name => name + ": test").join("\n");
      assert.deepEqual(selectedCases(list, recipe), [...names].sort());
      const args = cargoArguments(recipe), separator = args.indexOf("--");
      assert.deepEqual(args.slice(separator + 1, separator + 1 + recipe.filters.length), recipe.filters);
      assert.ok(args.includes("--exact"));
      const log = `test result: ok. ${expected} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s`;
      assertRuntime(log, names, recipe);
      for (let index = 0; index < names.length; index++) {
        const substituted = names.map((name, i) => i === index ? name + "_substituted" : name);
        assert.throws(() => assertRuntime(log, substituted, recipe), /Native required case set changed/);
      }
    }
  }
});

test("Skills platform witnesses cannot be replaced at equal counts", () => {
  for (const platform of ["win32", "darwin"]) {
    for (const id of ["skills-default", "skill-tool-default"]) {
      const recipe = recipes(platform).find(item => item.id === id);
      const names = cases(recipe, platform);
      const log = "test result: ok. " + names.length + " passed; 0 failed; 0 ignored;";
      assertRuntime(log, names, recipe);
      const expected = platform === "win32" ? (id === "skills-default" ? 3 : 1) : (id === "skills-default" ? 2 : 0);
      assert.equal(recipe.mandatoryCases.length, expected);
      for (const required of recipe.mandatoryCases) {
        const substituted = names.map(name => name === required ? "unrelated::" + name : name);
        assert.throws(() => assertRuntime(log, substituted, recipe), /Native case is missing/);
      }
    }
  }
});

test("the native owner runs the ignored Keychain case only on macOS", () => {
  assert.ok(!recipes("win32").some(recipe => recipe.id === "macos-keychain"));
  const recipe = recipes("darwin").find(item => item.id === "macos-keychain");
  assert.equal(recipe.package, "bamboo-config");
  assert.deepEqual(recipe.targets, ["--lib"]);
  assert.deepEqual(selectedCases(`${macosKeychainCase}: test\n${macosKeychainCase}_extra: test`, recipe), [macosKeychainCase]);
  assert.deepEqual(cargoArguments(recipe).slice(-6),
    [macosKeychainCase, "--include-ignored", "--exact", "--nocapture", "--test-threads=1", "--color=never"]);
});

test("native owners execute the exact ignored default Root lease witness", () => {
  const name = "surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache";
  for (const platform of ["win32", "darwin"]) {
    const recipe = recipes(platform).find(item => item.id === "root-default-lease");
    assert.ok(recipe, "the ordinary fast path must not silently drop the real TTL witness");
    assert.equal(recipe.package, "bamboo-engine");
    assert.deepEqual(recipe.targets, ["--test", "root_parent_outcome_writer"]);
    assert.equal(recipe.includeIgnored, true);
    assert.equal(recipe.exact, true);
    assert.deepEqual(recipe.requiredCases, [name]);
    assert.equal(recipe.count, 1);
    const args = cargoArguments(recipe);
    assert.ok(args.includes("--include-ignored") && args.includes("--exact"));
    assert.deepEqual(selectedCases(`${name}: test\n${name}_unrelated: test`, recipe), [name]);
    assertRuntime("test result: ok. 1 passed; 0 failed; 0 ignored;", [name], recipe);
    assert.throws(() => assertRuntime("test result: ok. 0 passed; 0 failed; 1 ignored;", [name], recipe));
  }
});

test("Root expiry migration retains all seven integration names and adds one test-only fast owner", () => {
  const integration = "crates/engine/bamboo-engine/tests/root_parent_outcome_writer.rs";
  const slow = "surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache";
  assert.deepEqual(tokioTests(integration).sort(), [
    "host_parent_outcome_borrows_actual_root_capability_without_finishing_provider_owner",
    slow,
    "idle_parent_control_commits_and_finishes_while_unbound_runtime_cannot_mint",
    "weak_host_route_rebinds_activated_parent_deadline_cas_without_keeping_host_alive",
    "root_input_ack_recovery_preserves_a_later_owned_prompt_checkpoint",
    "ordinary_root_defers_over_budget_child_outcomes_at_the_provider_boundary",
    "ordinary_root_admits_an_older_outcome_that_exceeds_the_current_batch_on_its_own",
  ].sort());
  const source = fs.readFileSync(path.join(__dirname, "..", integration), "utf8");
  assert.match(source, /#\[ignore = "[^"]+"\]\s*async fn surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache/u);
  assert.match(source, /assert_stale_runtime_is_fenced\(Fixture::new\(\)\.await, Duration::from_secs\(60\)\)/u);
  const fast = "crates/engine/bamboo-engine/src/session_repository_parent_outcome_lease_tests.rs";
  assert.deepEqual(tokioTests(fast), [slow]);
  assert.match(fs.readFileSync(path.join(__dirname, "..", fast), "utf8"), /with_root_lease_override\(lease\)/u);
  const repository = fs.readFileSync(path.join(__dirname, "../crates/engine/bamboo-engine/src/session_repository.rs"), "utf8");
  assert.match(repository, /#\[cfg\(test\)\]\s*#\[path = "session_repository_parent_outcome_lease_tests.rs"\]\s*mod parent_outcome_lease_tests;/u);
  assert.match(repository, /unwrap_or_else\(\|\| std::time::Duration::from_secs\(60\)\)/u);
  assert.match(fs.readFileSync(path.join(__dirname, "../.github/workflows/ci.yml"), "utf8"), /run: node scripts\/native-test-owner\.cjs/u);
});

test("native subprocesses receive their selected context without credentials or workflow write channels", () => {
  const input = { PATH: "fixture", RUSTUP_HOME: "rustup", CARGO_HOME: "cargo", GITHUB_SHA: "a".repeat(40),
    GH_TOKEN: "private", CARGO_REGISTRY_TOKEN: "private", OPENAI_API_KEY: "private", BAMBOO_RELEASE_SIGNING_KEY: "private",
    ANTHROPIC_KEY: "private", SSH_AUTH_SOCK: "private", PROVIDER_COOKIE: "private",
    TUNNEL_URL: "private", HTTPS_PROXY: "private", GITHUB_OUTPUT: "private", GITHUB_ENV: "private", GITHUB_STEP_SUMMARY: "private",
    BAMBOO_FRONTEND_BUILD_MODE: "api-only" };
  const result = childEnvironment(input, "owned", recipes("win32")[1]);
  assert.equal(result.CARGO_TARGET_DIR, "owned"); assert.equal(result.RUSTUP_TOOLCHAIN, "stable");
  assert.ok(!Object.keys(result).some(key => /TOKEN|KEY|AUTH|COOKIE|TUNNEL|PROXY/u.test(key)));
  assert.ok(!("GITHUB_OUTPUT" in result) && !("GITHUB_ENV" in result) && !("BAMBOO_FRONTEND_BUILD_MODE" in result));
  assert.equal(childEnvironment(input, "owned", recipes("win32")[0]).BAMBOO_FRONTEND_BUILD_MODE, "api-only");
  assert.equal(input.GH_TOKEN, "private", "Do not mutate the host environment");
});

test("actual named selection and runtime counts reject zero, missing, ignored and substituted native witnesses", () => {
  for (const platform of ["win32", "darwin"]) for (const recipe of recipes(platform).filter(recipe => !recipe.actor)) {
    const names = cases(recipe, platform), log = `test result: ok. ${names.length} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s`;
    const list = [...names, "unselected::other"].map(name => name + ": test").join("\r\n") + "\r\n";
    if (recipe.filters.length) assert.deepEqual(selectedCases(list, recipe), [...names].sort());
    assertRuntime(log, names, recipe);
    assert.throws(() => assertRuntime("", names, recipe));
    assert.throws(() => assertRuntime(log.replace("0 ignored", "1 ignored"), names, recipe));
    assert.throws(() => assertRuntime(log.replace("0 failed", "1 failed"), names, recipe));
    assert.throws(() => assertRuntime(log, names.slice(1), recipe));
    if (recipe.recorder) assert.throws(() => assertRuntime(log, names.map(name => name === names[0] ? "other::substituted" : name), recipe));
  }
});

test("compatible repeated Cargo units require real freshness while different features/profile/frontend/toolchains remain distinct", () => {
  const unit = { package_id: "server", target: { name: "bamboo_server", kind: ["lib"] }, features: [],
    profile: { test: true, opt_level: "0" }, filenames: ["owned/server.exe"], fresh: false };
  const seen = new Map(), context = { id: "first", toolchain: "stable", rustc: "rustc 1.99", frontend: "embedded" };
  observeArtifacts([unit], context, seen, "server");
  assert.throws(() => observeArtifacts([unit], context, seen, "server"), /compiled again/);
  assert.equal(observeArtifacts([{ ...unit, fresh: true }], { ...context, id: "next" }, seen, "server")[0].reusedFrom, "first");
  observeArtifacts([{ ...unit, features: ["test-utils"] }], context, seen, "server");
  observeArtifacts([{ ...unit, profile: { test: true, opt_level: "z" } }], context, seen, "server");
  observeArtifacts([unit], { ...context, frontend: "api-only" }, seen, "server");
  observeArtifacts([unit], { ...context, toolchain: ACTOR_TOOLCHAIN }, seen, "server");
  assert.throws(() => observeArtifacts([{ ...unit, fresh: undefined }], context, seen, "server"), /freshness/);
});

test("Actor runtime requires original scope receipts rather than a green compile wrapper", () => {
  const manifest = { scopes: actorScopes };
  const text = actorScopes.map(scope => `${scope.filter} : ${scope.names.length} passed; zero failed/ignored`).join("\n");
  assertActorCounts(text, manifest);
  assert.throws(() => assertActorCounts("", manifest));
  assert.throws(() => assertActorCounts(text.replace("9 passed", "8 passed"), manifest));
});

function fixture(t, platform, fault) {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-native-fixture-")));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const temporary = path.join(root, "temporary"); fs.mkdirSync(temporary);
  const target = path.join(root, "target/native-feature");
  const revision = "a".repeat(40), tree = "b".repeat(40), calls = [], lists = new Map(), counted = new Set();
  const names = [...new Set([...recipes(platform).map(recipe => recipe.package).filter(Boolean), "bamboo-storage", "bamboo-tools", "bamboo-server"])];
  const packages = names.map(name => {
    const directory = path.join(root, "crates", name); fs.mkdirSync(directory, { recursive: true });
    const manifest = path.join(directory, "Cargo.toml"); fs.writeFileSync(manifest, "fixture");
    return { name, id: "path+file://" + directory + "#0.0.0", manifest_path: manifest, features: {} };
  });
  function artifact(owner, name, kind, profile, names, label) {
    const executable = path.join(target, label + "-" + name + (platform === "win32" ? ".exe" : ""));
    fs.mkdirSync(path.dirname(executable), { recursive: true }); fs.writeFileSync(executable, label + name);
    lists.set(executable, names.map(name => name + ": test").join("\n"));
    return { reason: "compiler-artifact", package_id: owner.id, manifest_path: owner.manifest_path,
      target: { name, kind: [kind] }, features: [], profile, executable, filenames: [executable], fresh: false };
  }
  function dependency() {
    const unit = { reason: "compiler-artifact", package_id: "registry+common", target: { name: "common", kind: ["lib"] }, features: [],
      profile: { test: false, opt_level: "0" }, filenames: [path.join(target, "common.rlib")], fresh: counted.has("common") };
    counted.add("common"); return unit;
  }
  const execute = (program, args, options) => {
    calls.push({ program, args, env: options.env, cwd: options.cwd, timeout: options.timeout });
    let stdout = "";
    if (program === "git") stdout = args[0] === "rev-parse" ? (args[1] === "HEAD" ? revision : tree) : fault === "dirty" ? " M source" : "";
    else if (program === "rustc") stdout = "rustc 1.99.0\nhost: " + (platform === "win32" ? "x86_64-pc-windows-msvc" : "aarch64-apple-darwin");
    else if (program === "cargo" && args[0] === "-V") stdout = "cargo 1.99.0";
    else if (program === "cargo" && args[0] === "metadata") stdout = JSON.stringify({ packages });
    else if (program === "pwsh") {
      const evidence = args[args.indexOf("-Evidence") + 1];
      if (args.includes("-RecordHost")) fs.mkdirSync(evidence, { recursive: true });
      if (args.includes("-CompileAcceptance")) {
        const records = {};
        for (const name of ["bamboo-storage", "bamboo-server", "bamboo-tools"]) {
          const owner = packages.find(owner => owner.name === name);
          const unit = artifact(owner, name.replaceAll("-", "_"), "lib", { test: true, opt_level: "0" }, [], "actor");
          records[name] = { package: name, snapshot: unit.executable, sha256: digest(unit.executable).toUpperCase(), features: fault === "storage-leak" && name === "bamboo-storage" ? ["test-utils"] : [], profile: unit.profile };
          fs.writeFileSync(path.join(evidence, "compile-" + name + ".jsonl"), [dependency(), unit].map(unit => JSON.stringify(unit)).join("\n"));
        }
        fs.writeFileSync(path.join(evidence, "verified-binaries.json"), JSON.stringify({ schemaVersion: 1, workspace: root, targetRoot: target,
          revision, tree, packages: records, scopes: actorScopes }));
      }
      if (args.includes("-ExecuteAcceptance") && fault !== "actor-runtime") fs.writeFileSync(path.join(evidence, "verified-counts.txt"), actorScopes.map(scope => `${scope.filter} : ${scope.names.length} passed; zero failed/ignored`).join("\n"));
    } else if (program === "bash" && args[0] === "scripts/build-macos-shell-policy.sh") {
      fs.mkdirSync(args[1], { recursive: true });
      fs.writeFileSync(path.join(args[1], "bamboo-shell-policy"), "fixture-policy");
    } else if (program === "cargo" && args[0] === "build") {
      const owner = packages.find(owner => owner.name === args[args.indexOf("-p") + 1]);
      assert.equal(owner.name, "bamboo-tool-event-recorder-example");
      assert.deepEqual(args.slice(-2), ["--bin", "tool-event-recorder"]);
      if (fault !== "recorder-binary") stdout = JSON.stringify(
        artifact(owner, "tool-event-recorder", "bin", { test: false, opt_level: "0" }, [], "recorder-default"));
    } else if (program === "cargo") {
      const recipe = recipes(platform).find(recipe => recipe.package === args[args.indexOf("-p") + 1]
        && Boolean(recipe.unwind) === args.includes("--profile")
        && recipe.targets.every(target => args.includes(target)));
      const owner = packages.find(owner => owner.name === recipe.package), selected = cases(recipe, platform);
      const profile = { test: true, opt_level: recipe.unwind ? "z" : "0" };
      const units = [dependency()];
      if (recipe.id === "server-default") {
        units.push(artifact(owner, "bamboo_server", "lib", profile, selected.slice(0, 7), recipe.id));
        units.push(artifact(owner, "frontend_build_contract", "test", profile, selected.slice(7), recipe.id));
      } else units.push(artifact(owner, recipe.targets.includes("--test")
        ? recipe.targets[recipe.targets.indexOf("--test") + 1] : recipe.package.replaceAll("-", "_"),
        recipe.targets.includes("--test") || recipe.recorder ? "test" : "lib", profile, selected, recipe.id));
      if (recipe.recorder) {
        assert.match(options.env.BAMBOO_TEST_RECORDER_SHA256, /^[0-9a-f]{64}$/u);
        assert.equal(owner.name, "bamboo-server");
      }
      if (fault === "recompile" && recipe.id === "skills-default") units[0].fresh = false;
      stdout = units.map(unit => JSON.stringify(unit)).join("\n") + `\ntest result: ok. ${selected.length} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n`;
      if (fault === "zero-summary" && recipe.recorder) stdout = stdout.replace(/test result:[^\n]+/u, "");
      if (fault === "unwind-warning" && recipe.unwind) stdout += "__eh_frame section too large\n";
    } else if (lists.has(program)) stdout = lists.get(program);
    else throw Error("Unexpected fixture command: " + program);
    return { status: 0, stdout, stderr: "" };
  };
  return { root, target, temporary, revision, tree, calls, execute };
}

for (const [platform, expected] of [["win32", 174], ["darwin", 136]]) test(`fixed ${platform} owner proves ${expected} named cases in one target with real freshness bindings`, t => {
  const f = fixture(t, platform);
  const result = runNativeOwner({ root: f.root, platform, execute: f.execute, environment: { RUNNER_TEMP: f.temporary, GITHUB_SHA: f.revision,
    GITHUB_TOKEN: "private", BAMBOO_RELEASE_SIGNING_KEY: "private", HTTP_PROXY: "private" } });
  assert.equal(result.status, 0);
  assert.equal(result.contexts.reduce((total, context) => total + context.cases.length, 0), expected);
  const lifecycle = result.contexts.find(context => context.recorder);
  assert.equal(lifecycle.cases.length, 2);
  assert.equal(result.contexts.find(context => context.id === "recorder-protocol").cases.length, 2);
  assert.equal(f.calls.find(call => call.args.includes("tool_event_lifecycle")).env.BAMBOO_TEST_RECORDER_SHA256,
    lifecycle.recorderBinary.sha256);
  assert.ok(f.calls.every(call => call.env.CARGO_TARGET_DIR === f.target));
  assert.ok(f.calls.every(call => !Object.keys(call.env).some(key => /TOKEN|SIGNING_KEY|PROXY/u.test(key))));
  assert.ok(result.contexts.some(context => context.units.some(unit => unit.reusedFrom && unit.fresh)));
  assert.equal(new Set(f.calls.filter(call => call.program === "cargo" && call.args[0] === "test").map(call => call.args.join(" "))).size,
    f.calls.filter(call => call.program === "cargo" && call.args[0] === "test").length, "Do not invoke the same native Cargo recipe twice");
  assert.equal(JSON.parse(fs.readFileSync(path.join(result.directory, "native-owner.json"))).status, 0);
  const rows = fs.readFileSync(path.join(result.directory, "contexts.jsonl"), "utf8").trim().split("\n").map(JSON.parse);
  assert.deepEqual(rows, result.contexts.map(({ id, status, source, cases }) => ({ id, status, source, cases })));
  if (platform === "win32") {
    assert.equal(result.commands.find(command => command.label === "server-default-run").timeoutMs, 50 * 60 * 1000);
    for (const [action, minutes] of [["-CompileAcceptance", 35], ["-ExecuteAcceptance", 5]]) {
      assert.equal(f.calls.find(call => call.args.includes(action)).timeout, minutes * 60 * 1000, "Keep Actor cold compilation separate from execution");
    }
    assert.equal(f.calls.find(call => call.args.includes("scripts/actor-windows-native.test.ps1")).timeout, 60 * 1000);
  } else {
    const budget = id => result.commands.find(command => command.label === id + "-run").timeoutMs;
    assert.equal(budget("macos-unwind"), 150 * 60 * 1000);
    assert.equal(budget("frontend-default"), 75 * 60 * 1000);
    assert.equal(budget("project-shell-host"), 75 * 60 * 1000);
    for (const id of ["macos-keychain", "skills-default", "recorder-default", "project-shell"]) {
      assert.equal(budget(id), 50 * 60 * 1000);
    }
  }
});

for (const timedOut of [true, false]) test("Actor compile evidence distinguishes " + (timedOut ? "timeout" : "nonzero exit"), t => {
  const f = fixture(t, "win32");
  const execute = (program, args, options) => {
    if (!args.includes("-CompileAcceptance")) return f.execute(program, args, options);
    const directory = path.dirname(args[args.indexOf("-Evidence") + 1]);
    const start = JSON.parse(fs.readFileSync(path.join(directory, "commands.jsonl"), "utf8").trim().split("\n").at(-1));
    assert.equal(start.label, "actor-CompileAcceptance");
    assert.equal(start.phase, "start");
    assert.equal(start.timeoutMs, options.timeout);
    return { status: timedOut ? null : 23, stdout: "partial compiler output",
      error: timedOut ? Object.assign(new Error("private"), { code: "ETIMEDOUT" }) : undefined };
  };
  const result = runNativeOwner({ root: f.root, platform: "win32", execute, environment: { RUNNER_TEMP: f.temporary } });
  assert.equal(result.status, 1);
  assert.match(result.contexts[0].error, timedOut ? /timed out/ : /failed/);
  const events = fs.readFileSync(path.join(result.directory, "commands.jsonl"), "utf8").trim().split("\n").map(JSON.parse);
  const compile = events.filter(event => event.label === "actor-CompileAcceptance");
  assert.deepEqual(compile.map(event => event.phase), ["start", "finish"]);
  assert.equal(compile[1].timedOut, timedOut);
  assert.equal(compile[1].status, timedOut ? 1 : 23);
  assert.ok(compile[1].elapsedMs >= 0);
  assert.ok(!JSON.stringify(events).includes("private"));
  assert.ok(!events.some(event => event.label === "actor-ExecuteAcceptance"));
  assert.equal(fs.readFileSync(path.join(result.directory, "actor-CompileAcceptance.log"), "utf8"), "partial compiler output");
  assert.ok(result.contexts.slice(1).every(context => context.status === 0));
});

for (const fault of ["actor-runtime", "storage-leak", "recorder-binary", "zero-summary", "recompile"]) test("native owner fails closed on " + fault, t => {
  const f = fixture(t, "win32", fault);
  const summary = path.join(f.temporary, "summary.md");
  const result = runNativeOwner({ root: f.root, platform: "win32", execute: f.execute,
    environment: { RUNNER_TEMP: f.temporary, GITHUB_STEP_SUMMARY: summary } });
  assert.equal(result.status, 1);
  assert.ok(result.contexts.some(context => context.status === 0), "Preserve independent native outcomes after a selected failure");
  assert.ok(result.contexts.some(context => context.error));
  const manifest = JSON.parse(fs.readFileSync(path.join(result.directory, "native-owner.json"), "utf8"));
  const rows = fs.readFileSync(path.join(result.directory, "contexts.jsonl"), "utf8").trim().split("\n").map(JSON.parse);
  assert.deepEqual(rows, manifest.contexts.map(({ id, status, source, cases = [] }) => ({ id, status, source, cases })));
  for (const row of rows) if (row.status) assert.deepEqual(row.cases, []);
  const passed = rows.reduce((count, row) => count + row.cases.length, 0);
  assert.ok(fs.readFileSync(summary, "utf8").includes("): " + passed + " named cases; status=1;"));
});

test("macOS timeout leaves a failed receipt before the next command and no fabricated passes", t => {
  const f = fixture(t, "darwin");
  let directory;
  let checked = false;
  const execute = (program, args, options) => {
    if (args[0] === "test" && args.includes("--profile")) {
      directory = path.join(f.temporary, fs.readdirSync(f.temporary).find(name => name.startsWith("bamboo-native-owner-")));
      assert.equal(options.timeout, 150 * 60 * 1000);
      return { status: null, stdout: "partial", error: Object.assign(new Error("private"), { code: "ETIMEDOUT" }) };
    }
    if (directory && !checked) {
      const row = JSON.parse(fs.readFileSync(path.join(directory, "contexts.jsonl"), "utf8"));
      assert.equal(row.id, "macos-unwind");
      assert.equal(row.status, 1);
      assert.deepEqual(row.cases, []);
      assert.ok(!fs.existsSync(path.join(directory, "native-owner.json")));
      checked = true;
    }
    return f.execute(program, args, options);
  };
  const result = runNativeOwner({ root: f.root, platform: "darwin", execute, environment: { RUNNER_TEMP: f.temporary } });
  assert.ok(checked);
  assert.equal(result.status, 1);
  assert.match(result.contexts[0].error, /timed out/);
  assert.ok(result.contexts.slice(1).every(context => context.status === 0));
});

test("macOS unwind diagnostics fail acceptance even when Cargo returns zero", t => {
  const f = fixture(t, "darwin", "unwind-warning");
  const result = runNativeOwner({ root: f.root, platform: "darwin", execute: f.execute, environment: { RUNNER_TEMP: f.temporary } });
  assert.equal(result.status, 1);
  assert.match(result.contexts.find(context => context.id === "macos-unwind").error, /oversized unwind/);
  assert.ok(result.contexts.slice(1).every(context => context.status === 0));
});

test("native source and executable guards reject dirty source and escaped/tampered files", t => {
  const f = fixture(t, "win32", "dirty");
  assert.throws(() => runNativeOwner({ root: f.root, platform: "win32", execute: f.execute, environment: { RUNNER_TEMP: f.temporary } }), /dirty/);
  assert.ok(!f.calls.some(call => call.program === "cargo"));
  const file = path.join(f.root, "outside.exe"); fs.writeFileSync(file, "outside");
  assert.throws(() => fileIdentity(file, f.target), /escaped/);
});
