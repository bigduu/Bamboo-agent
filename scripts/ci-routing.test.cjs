"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { execFileSync, spawnSync } = require("node:child_process");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");
const read = file => fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n");
const ci = read(".github/workflows/ci.yml");
function job(source, id) {
  const marker = `\n  ${id}:\n`;
  const start = source.indexOf(marker); assert.notEqual(start, -1, `missing ${id}`);
  const tail = source.slice(start + marker.length), next = tail.search(/\n  [a-z][a-z0-9-]*:\n/);
  return next < 0 ? tail : tail.slice(0, next);
}
function script(step) {
  const match = step.match(/        run: \|\n([\s\S]*?)(?=\n      - |$)/);
  assert.ok(match);
  return match[1].split("\n").map(line => line.replace(/^          /, "")).join("\n");
}
const featureJobs = ["quick-checks", "feature-shards", "native-feature-tests", "arm64-feature", "browser-runtime-tests", "observer-e2e", "targeted-tests", "native-budget", "msrv", "lint", "docs", "security", "deny"];
function assertRouting(source) {
  const header = source.split("\njobs:\n")[0];
  assert.match(header, /pull_request:\n    branches: \[ dev, main \]/);
  assert.doesNotMatch(header, /^  push:/m);
  assert.match(job(source, "validation-source"), /if: github.event_name != 'pull_request' \|\| github.base_ref == 'dev'/);
  for (const id of featureJobs) {
    const block = job(source, id);
    assert.match(block, /^    needs: validation-source$/m);
    assert.match(block, /^    if: needs.validation-source.outputs.feature == 'true'/m);
    assert.doesNotMatch(block.split("    steps:")[0], /\b(?:always|cancelled|failure)\s*\(/u);
    if (!["quick-checks", "native-feature-tests", "native-budget"].includes(id)) assert.match(block, /needs.validation-source.outputs.docs_only == 'false'/);
    assert.doesNotMatch(block, /continue-on-error:/);
  }
  assert.deepEqual([...source.matchAll(/^  ([a-z][a-z0-9-]*):$/gm)].map(row => row[1]).sort(),
    ["validation-source", "promotion-source", "test", "e2e-test", "feature-tests", ...featureJobs].sort());
  assert.match(job(source, "promotion-source"), /if: github.event_name == 'pull_request' && github.base_ref == 'main'/);
  assert.doesNotMatch(job(source, "promotion-source"), /actions\/checkout|cargo |node |contents: write/);
  for (const id of ["test", "e2e-test"]) {
    const block = job(source, id);
    assert.match(block, /if: always\(\) && !cancelled\(\) && \(github.event_name == 'workflow_dispatch' \|\| \(github.event_name == 'pull_request' && github.base_ref == 'dev'\)\)/);
    assert.doesNotMatch(block.split('    steps:')[0], /outputs\.feature/, 'a failed source gate must fail the real summary instead of skipping it');
    assert.doesNotMatch(block, /uses:|cargo |node |continue-on-error:/);
    const needs = block.match(/^    needs: \[([^\]]+)\]$/m)?.[1].split(", ");
    assert.ok(needs?.includes("feature-shards"));
    assert.ok(needs.includes("arm64-feature"));
    assert.ok(!needs.includes("feature-tests"), `${id} can report results without a second summary round`);
    assert.match(block, /SHARDS_RESULT: \$\{\{ needs\.feature-shards\.result \}\}/);
    assert.match(block, /ARM64_RESULT: \$\{\{ needs\.arm64-feature\.result \}\}/);
  }
  assert.equal((source.match(/run: cargo fmt --all -- --check/g) || []).length, 1);
  assert.equal((source.match(/run: node scripts\/run-feature-tests.cjs/g) || []).length, 1);
  assert.equal((source.match(/run: node scripts\/native-test-owner.cjs/g) || []).length, 1);
  assert.match(job(source, "native-feature-tests"), /github.event_name == 'workflow_dispatch'/);
  assert.match(job(source, "native-feature-tests"), /os: \[windows-2025, macos-26-intel\]/);
  const shards = job(source, "feature-shards");
  assert.match(shards, /fail-fast: false\n      matrix:\n        shard:/);
  const order = [...shards.matchAll(/^          - ([a-z0-9-]+)$/gm)].map(match => match[1]);
  assert.deepEqual([...order].sort(), [...require("./run-feature-tests.cjs").FEATURE_SHARDS].sort());
  assert.deepEqual(order.slice(0, 4), ["server-other", "agent-tests-1", "server-app-state", "agent-tests-0"]);
  assert.ok(shards.includes("max-parallel: ${{ fromJSON(needs.validation-source.outputs.shard_parallelism || '19') }}"));
  for (const id of ["test", "feature-tests", "e2e-test"]) {
    assert.match(job(source, id), /^    runs-on: ubuntu-slim$/m);
  }
  assert.match(shards, /BAMBOO_FEATURE_SHARD: \$\{\{ matrix.shard \}\}/);
  const aggregate = job(source, "feature-tests");
  assert.match(aggregate, /needs: \[validation-source, feature-shards, arm64-feature\]/);
  assert.match(aggregate, /test "\$SHARDS_RESULT" = success/);
  assert.match(aggregate, /test "\$ARM64_RESULT" = success/);
  const arm64 = job(source, "arm64-feature");
  assert.match(arm64, /- os: ubuntu-22\.04-arm\n +target: aarch64-unknown-linux-gnu/);
  assert.match(arm64, /- os: windows-11-arm\n +target: aarch64-pc-windows-msvc/);
  assert.match(arm64, /architecture: arm64/);
  assert.match(arm64, /test "\$RUNNER_ARCH" = ARM64/);
  assert.match(arm64, /assert.equal\(nativeTarget\(\), target/);
  assert.match(arm64, /args=\(test --locked --target "\$BAMBOO_TEST_TARGET" --test frontend_packaging\)/);
  assert.match(arm64, /cargo "\$\{args\[@\]\}" -- --exact/);
  assert.match(arm64, /if \[\[ "\$\{RUNNER_OS:-\}" == Windows \]\]; then\n[\s\S]*?rust-lld\.exe/);
  assert.match(arm64, /args\+=\(--config "target\.\$BAMBOO_TEST_TARGET\.linker='\$linker'"\)/);
  assert.match(arm64, /grep -Fx "test \$case_name \.\.\. ok"/);
  assert.match(arm64, /binaryArchitecture\(path.join/);
  const arm64Evidence = arm64.split("      - name: Preserve failed ARM64 frontend evidence\n")[1];
  assert.match(arm64Evidence, /^        if: failure\(\)\n        uses: actions\/upload-artifact@v7\n/m);
  assert.match(arm64Evidence, /name: arm64-embedded-frontend-\$\{\{ matrix.target \}\}-\$\{\{ github.run_id \}\}-\$\{\{ github.run_attempt \}\}/);
  assert.match(arm64Evidence, /path: \$\{\{ runner.temp \}\}\/bamboo-arm64-frontend.log/);
  assert.match(job(source, "msrv"), /cargo check --locked --workspace --all-targets --all-features/);
  assert.match(job(source, "lint"), /cargo clippy --all-features --/);
  assert.match(job(source, "security"), /cargo audit --deny warnings/);
  assert.match(job(source, "deny"), /command: check/);
  const browser = job(source, "browser-runtime-tests");
  assert.match(browser, /name: Browser Runtime Unit and E2E \(\$\{\{ matrix.shard \}\}\)/);
  assert.match(browser, /strategy:\n      fail-fast: false\n      matrix:\n        shard: \[host, profile, shared, other\]/);
  assert.match(browser, /- name: Install the locked runtime without package scripts\n        run: \|\n          npm ci --prefix browser-runtime --ignore-scripts\n          node -e .*playwright-core\/package\.json/);
  assert.match(browser, /- name: Install only the matching headless shell\n        if: matrix\.shard != 'other'/);
  assert.match(browser, /cli.js install --with-deps chromium-headless-shell/);
  assert.match(browser, /fs\.readdirSync\('browser-runtime'\)\.filter\(file => file\.endsWith\('\.test\.cjs'\)\)/);
  assert.match(browser, /spawnSync\(process.execPath, \['--test', '--test-reporter=tap', '--test-concurrency=1', \.\.\.files\]/);
  assert.match(browser, /for \(const name of \['fail', 'cancelled', 'skipped', 'todo'\]\)/);
  assert.match(browser, /BROWSER_RUNTIME_SHARD: \$\{\{ matrix.shard \}\}/);
  assert.match(browser, /name: browser-runtime-\$\{\{ matrix.shard \}\}-\$\{\{ github.run_id \}\}-\$\{\{ github.run_attempt \}\}/);
  assert.ok(job(source, "test").includes('test "${!key}" = success'));
  assert.match(job(source, "e2e-test"), /test "\$BROWSER_RESULT" = success/);
  assert.doesNotMatch(source, /outputs.full == 'true'|cargo build[^\n]*--release/);
}
test("feature CI owns tests and quality once; main has only read-only promotion", () => {
  assertRouting(ci);
  for (const [before, after] of [
    ["  workflow_dispatch:", "  push:\n    branches: [main]\n  workflow_dispatch:"],
    ["needs.validation-source.outputs.feature == 'true'", "always()"],
    ["run: node scripts/run-feature-tests.cjs", "run: cargo test"],
    ["          - agent-tests-0\n", ""],
    ["          - packages-1\n", "          - packages-0\n"],
    ["          - server-other\n", "          - server-other\n          - server-other\n"],
    ["shard: [host, profile, shared, other]", "shard: [host, profile, shared]"],
    ["if: matrix.shard != 'other'", "if: matrix.shard == 'other'"],
    ["run: cargo fmt --all -- --check", "run: true"],
  ]) assert.throws(() => assertRouting(ci.replace(before, after)));
});

test("concurrent dev PRs share runners without limiting solo CI", t => {
  const source = job(ci, "validation-source");
  assert.ok(source.includes("shard_parallelism: ${{ steps.runners.outputs.limit }}"));
  const step = source.split("      - name: Share feature runners across concurrent PRs\n")[1];
  assert.match(step, /if: github.event_name == 'pull_request' && steps.scope.outputs.docs_only == 'false'/);
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-runners-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const output = path.join(directory, "output");
  const repository = "owner/repo";
  const run = number => ({
    event: "pull_request", repository: { full_name: repository }, status: "in_progress",
    created_at: new Date().toISOString(), pull_requests: [{ number, base: { ref: "dev" } }],
  });
  const check = (runs, expected, status = 0) => {
    fs.writeFileSync(output, "");
    const result = spawnSync("bash", ["-c", [
      'timeout() { test "$1" = 5s && test "$2" = gh && test "$3" = api || return 99; cat; return "$STATUS"; }',
      script(step),
    ].join("\n")], {
      encoding: "utf8", input: JSON.stringify({ workflow_runs: runs }),
      env: { ...process.env, PR_NUMBER: "1", GITHUB_REPOSITORY: repository, GITHUB_OUTPUT: output, STATUS: String(status) },
    });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(fs.readFileSync(output, "utf8"), "limit=" + expected + "\n");
  };
  check([run(1), run(1), { ...run(2), status: "completed" }, { ...run(3), created_at: "2020-01-01T00:00:00Z" }], 19);
  check([{ ...run(2), status: "queued" }], 14);
  check([run(1), run(2), run(3)], 12);
  check([run(1), run(2), run(3), run(4)], 12);
  check([run(1), run(2), run(3), run(4), run(5)], 9);
  check([run(2)], 19, 1);
  check(null, 19);
});

test("ARM64 frontend failure retains both output streams and fails the job", t => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-arm64-frontend-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const step = job(ci, "arm64-feature").split("      - name: Run the real Bamboo embedded frontend on ARM64\n")[1];
  const fakeCargo = [
    "cargo() {",
    "  printf '%s\\n' 'frontend test output'",
    "  printf '%s\\n' 'bounded Host failure evidence' >&2",
    "  return 17",
    "}",
  ].join("\n");
  const result = spawnSync("bash", ["-c", `${fakeCargo}\n${script(step)}`], {
    encoding: "utf8",
    env: { ...process.env, RUNNER_OS: "Linux", RUNNER_TEMP: directory, BAMBOO_TEST_TARGET: "aarch64-unknown-linux-gnu" },
  });
  assert.equal(result.status, 17, result.stderr);
  assert.equal(fs.readFileSync(path.join(directory, "bamboo-arm64-frontend.log"), "utf8"),
    "frontend test output\nbounded Host failure evidence\n");
});

test("Windows ARM64 passes the bundled linker only to the native frontend test", t => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-arm64-linker-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const target = "aarch64-pc-windows-msvc";
  const linker = path.join(directory, "lib", "rustlib", target, "bin", "rust-lld.exe");
  fs.mkdirSync(path.dirname(linker), { recursive: true });
  fs.writeFileSync(linker, "#!/bin/bash\nprintf '%s\\n' \"$@\"\n", { mode: 0o755 });
  const step = job(ci, "arm64-feature").split("      - name: Run the real Bamboo embedded frontend on ARM64\n")[1];
  const fixture = [
    "rustc() { printf '%s\\n' \"$RUNNER_TEMP\"; }",
    "cygpath() { printf '%s\\n' \"$2\"; }",
    "cargo() { printf '%s\\n' \"$@\"; return 17; }",
  ].join("\n");
  const result = spawnSync("bash", ["-c", `${fixture}\n${script(step)}`], {
    encoding: "utf8",
    env: { ...process.env, RUNNER_OS: "Windows", RUNNER_TEMP: directory, BAMBOO_TEST_TARGET: target },
  });
  assert.equal(result.status, 17, result.stderr);
  assert.match(result.stdout, /-flavor\nlink\n--version\n/);
  assert.deepEqual(fs.readFileSync(path.join(directory, "bamboo-arm64-frontend.log"), "utf8").trim().split("\n"),
    ["test", "--locked", "--target", target, "--test", "frontend_packaging",
      "--config", `target.${target}.linker='${linker}'`, "--", "--exact", "real_bamboo_binary_serves_the_required_embedded_frontend"]);
});

test("Linux project shell verification reuses the two required feature jobs", () => {
  const shards = job(ci, "feature-shards");
  const amd64 = shards.split("      - name: Verify native Linux x86_64 project shell\n")[1];
  assert.match(amd64, /^        if: matrix\.shard == 'agent-tests-3' && needs\.validation-source\.outputs\.shell_sandbox == 'true'/);
  assert.ok(script(amd64).includes('"$CARGO_TARGET_DIR/debug/bamboo" "$RUNNER_TEMP"'));
  const arm64 = job(ci, "arm64-feature").split("      - name: Verify native Linux ARM64 project shell\n")[1];
  assert.match(arm64, /^        if: runner\.os == 'Linux' && needs\.validation-source\.outputs\.shell_sandbox == 'true'/);
  assert.ok(script(arm64).includes('"$CARGO_TARGET_DIR/$BAMBOO_TEST_TARGET/debug/bamboo"'));
});

test("a single shell dispatch or process owner change selects Linux sandbox verification", t => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-shell-routing-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const git = (...args) => execFileSync("git", args, { cwd: directory, encoding: "utf8" }).trim();
  const output = path.join(directory, "result.env");
  const scope = job(ci, "validation-source").split("      - name: Classify the tested changes\n")[1];
  git("init", "-q");
  git("config", "user.name", "Fixture");
  git("config", "user.email", "fixture@example.invalid");
  fs.mkdirSync(path.join(directory, "scripts"));
  fs.copyFileSync("scripts/ci-change-scope.cjs", path.join(directory, "scripts/ci-change-scope.cjs"));
  git("add", "scripts/ci-change-scope.cjs");
  git("commit", "-qm", "base");
  const base = git("rev-parse", "HEAD");
  const changedFiles = [
    "crates/engine/bamboo-engine/src/runtime/runner/tool_execution.rs",
    "crates/engine/bamboo-tools/src/executor.rs",
    "crates/engine/bamboo-tools/src/local_task_resources.rs",
    "crates/engine/bamboo-tools/src/local_task_resources/initial.rs",
    "crates/engine/bamboo-tools/src/tools/project_shell.rs",
    "crates/engine/bamboo-tools/src/tools/exec_command.rs",
    "crates/engine/bamboo-tools/src/tools/write_stdin.rs",
    "crates/engine/bamboo-tools/src/tools/read.rs",
  ];
  for (const changed of changedFiles) {
    git("checkout", "-q", "--detach", base);
    const file = path.join(directory, changed);
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, changed);
    git("add", changed);
    git("commit", "-qm", "feature");
    const merge = git("commit-tree", "HEAD^{tree}", "-p", base, "-p", "HEAD", "-m", "merge");
    fs.writeFileSync(output, "");
    const result = spawnSync("bash", ["-c", script(scope)], {
      cwd: directory, encoding: "utf8",
      env: { ...process.env, GITHUB_EVENT_NAME: "pull_request", GITHUB_SHA: merge, BASE_SHA: base, GITHUB_OUTPUT: output },
    });
    assert.equal(result.status, 0, result.stderr);
    assert.ok(fs.readFileSync(output, "utf8").includes(`shell_sandbox=${!changed.endsWith("/read.rs")}\n`), changed);
  }
  for (const warm of [false, true]) {
    fs.writeFileSync(output, "");
    const result = spawnSync("bash", ["-c", script(scope)], {
      cwd: directory, encoding: "utf8",
      env: { ...process.env, GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_OUTPUT: output,
        NATIVE_DIAGNOSTICS: "false", WARM_FEATURE_CACHES: String(warm) },
    });
    assert.equal(result.status, 0, result.stderr);
    const scopeOutputs = fs.readFileSync(output, "utf8");
    assert.match(scopeOutputs, /^docs_only=false$/m);
    assert.match(scopeOutputs, /^observer_e2e=true$/m);
    assert.match(scopeOutputs, new RegExp(`^shell_sandbox=${warm}$`, "m"));
  }
});

test("browser matrix executes a complete disjoint file selection and preserves child isolation", () => {
  const inventory = fs.readdirSync("browser-runtime").filter(file => file.endsWith(".test.cjs")).sort();
  const run = (shard, { source = ci, files = inventory, status = 0, installedBrowsers = () => [] } = {}) => {
    const block = job(source, "browser-runtime-tests");
    const match = block.match(/node <<'NODE' \| tee[^\n]*\n([\s\S]*?)\n          NODE/);
    assert.ok(match, "missing actual runtime selector");
    const calls = [];
    let exit;
    const fakeRequire = name => {
      if (name === "node:fs") return {
        existsSync(directory) {
          assert.equal(directory, "/synthetic/browser");
          return true;
        },
        readdirSync(directory) {
          if (directory === "browser-runtime") return [...files];
          assert.equal(directory, "/synthetic/browser");
          return installedBrowsers(calls.length > 0);
        },
      };
      if (name === "node:child_process") return { spawnSync(executable, args, options) {
        calls.push({ executable, args, options }); return { status };
      } };
      return require(name);
    };
    const environment = { PATH: "synthetic-path", PLAYWRIGHT_BROWSERS_PATH: "/synthetic/browser", BROWSER_RUNTIME_SHARD: shard,
      GITHUB_SHA: "a".repeat(40), GITHUB_TOKEN: "denied", ACTIONS_RUNTIME_TOKEN: "denied", GITHUB_OUTPUT: "/denied/output" };
    new Function("require", "process", "console", match[1])(fakeRequire,
      { execPath: process.execPath, env: environment, exit(code) { exit = code; } }, { log() {} });
    return { calls, exit };
  };
  const selected = [];
  for (const shard of ["host", "profile", "shared", "other"]) {
    const result = run(shard);
    assert.equal(result.exit, 0); assert.equal(result.calls.length, 1);
    const { executable, args, options } = result.calls[0];
    assert.equal(executable, process.execPath);
    assert.deepEqual(args.slice(0, 3), ["--test", "--test-reporter=tap", "--test-concurrency=1"]);
    assert.ok(args.length > 3); selected.push(...args.slice(3));
    assert.equal(options.cwd, "browser-runtime"); assert.equal(options.stdio, "inherit");
    assert.deepEqual(Object.keys(options.env).sort(), ["GITHUB_SHA", "PATH", "PLAYWRIGHT_BROWSERS_PATH"]);
    if (shard !== "other") assert.deepEqual(args.slice(3), [{ host: "host.test.cjs", profile: "profile.test.cjs", shared: "shared-host.test.cjs" }[shard]]);
  }
  assert.deepEqual(selected.sort(), inventory); assert.equal(new Set(selected).size, selected.length);
  assert.equal(run("host", { status: 17 }).exit, 17, "runtime failure must fail its shard");
  assert.throws(() => run("other", { installedBrowsers: () => ["chromium-headless-shell"] }), /requires an empty Playwright browser path/);
  assert.throws(() => run("other", { installedBrowsers: ran => ran ? ["chromium-headless-shell"] : [] }), /requires an empty Playwright browser path/);
  assert.throws(() => run("unknown"), /Unknown runtime shard/);
  assert.throws(() => run("host", { files: inventory.filter(file => file !== "profile.test.cjs") }), /cover every file exactly once/);
  assert.throws(() => run("host", { files: [...inventory, inventory[0]] }), /Duplicate runtime file/);
  assert.throws(() => run("host", { files: ["host.test.cjs", "profile.test.cjs", "shared-host.test.cjs"] }), /Empty runtime shard/);
  assert.throws(() => run("host", { source: ci.replace("shared: [browserFiles[2]]", "shared: [browserFiles[0]]") }), /cover every file exactly once/);
});

test("feature source controller preserves the official log and rejects main or release execution", t => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-ci-routing-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const shell = script(job(ci, "validation-source")), sha = "a".repeat(40);
  const run = (overrides = {}) => {
    const output = path.join(directory, "output"); fs.writeFileSync(output, "");
    const result = spawnSync("bash", ["-c", shell], { encoding: "utf8", env: { ...process.env,
      GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_SHA: sha, EXPECTED_SNAPSHOT_SHA: sha,
      GITHUB_REF: "refs/heads/dev", GITHUB_BASE_REF: "", GITHUB_OUTPUT: output,
      WINDOWS_TICKET_PROBE: "none", NATIVE_DIAGNOSTICS: "false", ...overrides } });
    return { ...result, output: fs.readFileSync(output, "utf8") };
  };
  for (const overrides of [{}, { GITHUB_EVENT_NAME: "pull_request", GITHUB_BASE_REF: "dev" },
    { WINDOWS_TICKET_PROBE: "rust-graph", NATIVE_DIAGNOSTICS: "true" }]) {
    const result = run(overrides); assert.equal(result.status, 0, result.stderr);
    assert.equal(result.output, "full=false\nfeature=true\n");
    assert.equal(result.stdout, `Event source: ${sha}; full validation: false\n`);
  }
  for (const overrides of [
    { EXPECTED_SNAPSHOT_SHA: "" }, { EXPECTED_SNAPSHOT_SHA: "dev" }, { EXPECTED_SNAPSHOT_SHA: "b".repeat(40) },
    { EXPECTED_SNAPSHOT_SHA: "A".repeat(40) }, { EXPECTED_SNAPSHOT_SHA: `${sha}\nfeature=true` },
    { EXPECTED_SNAPSHOT_SHA: "$(touch injected)" }, { GITHUB_SHA: "" },
    { GITHUB_REF: "refs/heads/main" }, { GITHUB_REF: "refs/heads/release/" + sha },
    { WINDOWS_TICKET_PROBE: "rust-graph" },
    { GITHUB_EVENT_NAME: "push" }, { GITHUB_EVENT_NAME: "pull_request", GITHUB_BASE_REF: "main" },
    { GITHUB_EVENT_NAME: "pull_request", GITHUB_BASE_REF: "integration/batch" },
    { GITHUB_EVENT_NAME: "pull_request_target" }, { GITHUB_EVENT_NAME: "unknown" },
  ]) { const result = run(overrides); assert.notEqual(result.status, 0); assert.equal(result.output, ""); }
});

test("documentation routing uses the actual merge and never skips embedded Markdown", t => {
  const { documentationOnly } = require("./ci-change-scope.cjs");
  assert.equal(documentationOnly(["README.md", "docs/nested/guide.md"]), true);
  for (const files of [[], ["crates/infra/builtin/explorer.md"], ["docs/guide.md", "src/main.rs"], [".github/workflows/ci.yml"], ["docs/tool.sh"]]) {
    assert.equal(documentationOnly(files), false);
  }
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-ci-scope-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const git = (...args) => {
    const result = spawnSync("git", args, { cwd: directory, encoding: "utf8" });
    assert.equal(result.status, 0, result.stderr); return result.stdout.trim();
  };
  git("init", "-q", "-b", "main");
  git("config", "user.name", "CI fixture"); git("config", "user.email", "ci@example.invalid");
  fs.writeFileSync(path.join(directory, "README.md"), "base\n");
  fs.writeFileSync(path.join(directory, "source.rs"), "source\n");
  fs.mkdirSync(path.join(directory, "docs"));
  git("add", "."); git("commit", "-qm", "base"); const base = git("rev-parse", "HEAD");
  git("checkout", "-qb", "docs-only"); fs.writeFileSync(path.join(directory, "README.md"), "docs\n");
  git("commit", "-qam", "docs"); git("checkout", "-q", "main"); git("merge", "--no-ff", "-qm", "docs merge", "docs-only");
  const firstMerge = git("rev-parse", "HEAD");
  const classify = (before, after, ...flags) => spawnSync(process.execPath, [path.resolve("scripts/ci-change-scope.cjs"), before, after, ...flags], { cwd: directory, encoding: "utf8" });
  assert.equal(classify(base, firstMerge).stdout.trim(), "true");
  git("checkout", "-qb", "renamed-source"); git("mv", "source.rs", "docs/source.md");
  git("commit", "-qm", "rename source"); git("checkout", "-q", "main"); git("merge", "--no-ff", "-qm", "rename merge", "renamed-source");
  const secondMerge = git("rev-parse", "HEAD");
  assert.equal(classify(firstMerge, secondMerge).stdout.trim(), "false");
  assert.notEqual(classify(base, secondMerge).status, 0);
  assert.equal(classify(base, firstMerge, "--github-output").stdout.trim(),
    "docs_only=true\nrelease_replay=full\ntargeted_tests=[]\nobserver_e2e=false\ncargo_preflight=false");

  const cases = [
    ["src/lib.rs", [], false, "rust-source-only"],
    ["tests/chat.rs", [], false, "rust-source-only"],
    ["scripts/tests/fixtures/main-authority-ci-v6.yml", [], false],
    ["scripts/tests/main-authority-bootstrap-fixture.cjs", [], false],
    ["scripts/main-release-admission.py", [], false],
    [".github/workflows/publish-crate.yml", ["release-cargo-isolation"], false],
    ["unknown/file.rs", [], false],
    ["Cargo.lock", ["jiandu-registry"], true],
    ["Cargo.toml", [], true],
    ["crates/infra/bamboo-storage/Cargo.toml", [], true],
    [".cargo/config", [], true],
    [".cargo/config.toml", [], true],
    ["rust-toolchain.toml", [], true],
    ["scripts/check-msrv.py", [], true],
    ["crates/infra/bamboo-storage/src/v2/host_root_create.rs", ["root-birth-lint"], false, "rust-source-only"],
    ["crates/infra/bamboo-storage/src/v2/full_save/publication.rs", ["root-birth-lint", "observer-lint"], false, "rust-source-only"],
    ["crates/engine/bamboo-engine/src/session_app/child_session/planner_artifact.rs", ["planner-lint"], false, "rust-source-only"],
    ["crates/engine/bamboo-engine/src/session_app/child_completion_coordinator/conditions.rs", ["planner-lint"], false, "rust-source-only"],
    ["crates/engine/bamboo-engine/src/runtime/runner/loop_execution/pipeline/run/admission.rs", ["planner-lint", "observer-lint"], false, "rust-source-only"],
    ["crates/app/bamboo-server/src/app_state/builder/services.rs", ["observer-lint"], false, "rust-source-only"],
    ["crates/core/bamboo-domain/src/observer_subscription.rs", ["observer-lint"], false, "rust-source-only"],
    ["scripts/release-cargo-upload.cjs", ["release-cargo-isolation"], false],
    [".github/workflows/ci.yml", ["jiandu-registry", "root-birth-lint", "planner-lint", "observer-lint", "release-cargo-isolation"], true],
  ];
  for (const [index, [file, checks, cargoPreflight, replay = "full"]] of cases.entries()) {
    const branch = "scope-" + index;
    const before = git("rev-parse", "HEAD");
    git("checkout", "-qb", branch);
    const changed = path.join(directory, file);
    fs.mkdirSync(path.dirname(changed), { recursive: true });
    fs.writeFileSync(changed, "fixture\n");
    git("add", file); git("commit", "-qm", branch);
    git("checkout", "-q", "main"); git("merge", "--no-ff", "-qm", branch, branch);
    const result = classify(before, git("rev-parse", "HEAD"), "--github-output");
    assert.equal(result.status, 0, result.stderr);
    assert.deepEqual(result.stdout.trim().split("\n"), [
      "docs_only=false", "release_replay=" + replay, "targeted_tests=" + JSON.stringify(checks),
      "observer_e2e=" + checks.includes("observer-lint"), "cargo_preflight=" + cargoPreflight,
    ], file);
  }

  // Moving an input into src/ must include the deletion at its original path.
  const beforeRename = git("rev-parse", "HEAD");
  git("checkout", "-qb", "move-fixture");
  git("mv", "scripts/tests/fixtures/main-authority-ci-v6.yml", "src/renamed.rs");
  git("commit", "-qm", "move fixture");
  git("checkout", "-q", "main");
  git("merge", "--no-ff", "-qm", "move fixture", "move-fixture");
  const mixed = classify(beforeRename, git("rev-parse", "HEAD"), "--github-output");
  assert.equal(mixed.status, 0, mixed.stderr);
  assert.match(mixed.stdout, /^release_replay=full$/m);

  const baseOfBatch = git("rev-parse", "HEAD");
  git("checkout", "-qb", "combined-scope");
  for (const file of [
    "Cargo.lock",
    "crates/infra/bamboo-storage/src/v2/host_root_create.rs",
    "crates/engine/bamboo-engine/src/session_app/child_session/planner_artifact.rs",
    "crates/core/bamboo-domain/src/observer_subscription.rs",
    "scripts/release-cargo-upload.cjs",
  ]) fs.appendFileSync(path.join(directory, file), "batch change\n");
  git("commit", "-qam", "combine five independent changes");
  git("checkout", "-q", "main");
  git("merge", "--no-ff", "-qm", "batch", "combined-scope");
  const batch = classify(baseOfBatch, git("rev-parse", "HEAD"), "--github-output");
  assert.equal(batch.status, 0, batch.stderr);
  const outputs = Object.fromEntries(batch.stdout.trim().split("\n").map(line => line.split("=")));
  assert.equal(outputs.docs_only, "false");
  assert.equal(outputs.release_replay, "full");
  assert.equal(outputs.cargo_preflight, "true");
  assert.equal(outputs.observer_e2e, "true");
  assert.deepEqual(JSON.parse(outputs.targeted_tests).sort(), [
    "jiandu-registry", "observer-lint", "planner-lint", "release-cargo-isolation", "root-birth-lint",
  ]);

  const manual = classify("--manual");
  assert.equal(manual.status, 0, manual.stderr);
  assert.match(manual.stdout, /^cargo_preflight=true$/m);
  assert.match(manual.stdout, /^release_replay=full$/m);
});

test("Quick Checks skip only historical replay for a confirmed source-only Dev PR", () => {
  const quick = job(ci, "quick-checks");
  const step = quick.split("      - name: Test fast workflow and release policies\n")[1].split("\n      - ")[0];
  assert.ok(job(ci, "validation-source").includes("release_replay: ${{ steps.scope.outputs.release_replay }}"));
  assert.ok(step.includes("RELEASE_REPLAY: ${{ needs.validation-source.outputs.release_replay }}"));
  assert.match(step, /if: needs.validation-source.outputs.docs_only == 'false'/);
  const command = script(step);
  for (const [event, scope, replay] of [
    ["pull_request", "rust-source-only", false],
    ["pull_request", "full", true],
    ["pull_request", "", true],
    ["pull_request", "unknown", true],
    ["workflow_dispatch", "rust-source-only", true],
  ]) {
    const result = spawnSync("bash", ["-c", 'node() { printf "%s\\n" "$@"; }\n' + command], {
      encoding: "utf8", env: { ...process.env, GITHUB_EVENT_NAME: event, GITHUB_BASE_REF: "dev", RELEASE_REPLAY: scope },
    });
    assert.equal(result.status, 0, result.stderr);
    const [reason, flag, ...suites] = result.stdout.trim().split("\n");
    assert.match(reason, replay ? /Running all historical/ : /Skipping historical.*only Rust sources/);
    assert.equal(flag, "--test");
    for (const file of ["ci-policy", "ci-routing", "crate-release", "sidecar-release", "dev-queue", "dev-source"]) {
      assert.ok(suites.includes("scripts/" + file + ".test.cjs"));
    }
    assert.equal(suites.includes("scripts/crate-release-replay.test.cjs"), replay);
  }
});

test("protected release controller always replays after authentication and before the frozen checkout", () => {
  const publisher = job(read(".github/workflows/publish-crate.yml"), "automatic");
  const replay = "      - name: Replay historical release admission on the protected controller\n" +
    "        run: node --test scripts/crate-release-replay.test.cjs\n";
  const verify = publisher.indexOf('bamboo-release-controller/scripts/release-source.cjs"');
  const checkout = publisher.indexOf('ref: ${{ steps.source.outputs.revision }}');
  assert.ok(verify > 0 && verify < publisher.indexOf(replay));
  assert.ok(publisher.indexOf(replay) < checkout && checkout < publisher.indexOf('crate-release.cjs" plan'));
  assert.doesNotMatch(publisher, /continue-on-error:/);
});

test("Validation Source preflights only relevant or unknown Cargo graphs and reports failures", t => {
  const validation = job(ci, "validation-source");
  assert.match(validation, /- name: Install Rust 1\.97 for dependency preflight\n        if: steps\.scope\.outputs\.cargo_preflight != 'false'\n        uses: dtolnay\/rust-toolchain@stable\n        with:\n          toolchain: 1\.97\.0/u);
  const step = validation.split("\n      - name: Preflight the locked Cargo dependency graph\n")[1];
  assert.match(step, /CARGO_PREFLIGHT: \$\{\{ steps\.scope\.outputs\.cargo_preflight \}\}/u);
  assert.doesNotMatch(step, /continue-on-error|\bif:/u);

  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bamboo-ci-graph-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  fs.writeFileSync(path.join(directory, "cargo"), [
    "#!/usr/bin/env bash",
    'test "$*" = "metadata --locked --all-features --format-version 1" || exit 73',
    'if [[ "$CARGO_FIXTURE_STATUS" == 101 ]]; then',
    "  echo 'error: failed to select a version for a fixture dependency' >&2",
    "fi",
    'exit "$CARGO_FIXTURE_STATUS"',
  ].join("\n") + "\n", { mode: 0o755 });
  const run = (scope, cargoStatus) => spawnSync("bash", ["-c", script(step)], {
    env: {
      ...process.env, PATH: directory + path.delimiter + process.env.PATH,
      CARGO_PREFLIGHT: scope, CARGO_FIXTURE_STATUS: String(cargoStatus),
    },
    encoding: "utf8",
  });
  const unrelated = run("false", 101);
  assert.equal(unrelated.status, 0, unrelated.stderr);
  assert.match(unrelated.stdout, /Cargo dependency inputs are unchanged/u);
  const resolved = run("true", 0);
  assert.equal(resolved.status, 0, resolved.stderr);
  assert.match(resolved.stdout, /Resolved the locked workspace dependency graph/u);
  for (const scope of ["true", ""]) {
    const rejected = run(scope, 101);
    assert.equal(rejected.status, 1);
    assert.match(rejected.stderr, /dependency graph rejected, exit 101/u);
  }
});

test("required feature summaries reject every unsuccessful selected owner", () => {
  const defaults = { SOURCE_RESULT: "success", FEATURE_VALIDATION: "true", DOCS_ONLY: "false", NATIVE_REQUESTED: "false", GITHUB_EVENT_NAME: "pull_request", GITHUB_BASE_REF: "dev" };
  const fields = ["QUICK_RESULT", "SHARDS_RESULT", "ARM64_RESULT", "NATIVE_RESULT", "BROWSER_RESULT", "LINT_RESULT", "MSRV_RESULT", "DOCS_RESULT", "SECURITY_RESULT", "DENY_RESULT"];
  for (const field of fields) defaults[field] = "success";
  Object.assign(defaults, {
    NATIVE_RESULT: "skipped", TARGETED_TESTS: "[]", TARGETED_RESULT: "skipped",
    OBSERVER_REQUESTED: "false", OBSERVER_RESULT: "skipped",
    BUDGET_REQUESTED: "false", BUDGET_RESULT: "skipped",
  });
  const run = (id, overrides = {}) => spawnSync("bash", ["-c", script(job(ci, id))], { encoding: "utf8", env: { ...process.env, ...defaults, ...overrides } });
  assert.equal(run("test").status, 0);
  assert.equal(run("test", { GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_BASE_REF: "" }).status, 0);
  assert.equal(run("test", { GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_BASE_REF: "", NATIVE_REQUESTED: "true", NATIVE_RESULT: "success" }).status, 0);
  assert.notEqual(run("test", { GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_BASE_REF: "", NATIVE_REQUESTED: "true" }).status, 0);
  for (const field of ["SOURCE_RESULT", ...fields.filter(field => field !== "NATIVE_RESULT")]) for (const value of ["failure", "cancelled", "skipped", "", "unknown"]) {
    assert.notEqual(run("test", { [field]: value }).status, 0, `${field}:${value}`);
  }
  for (const value of ["failure", "cancelled", "success", "", "unknown"]) assert.notEqual(run("test", { NATIVE_RESULT: value }).status, 0);
  const documentation = Object.fromEntries(fields.filter(field => field !== "QUICK_RESULT").map(field => [field, "skipped"]));
  assert.equal(run("test", { ...documentation, DOCS_ONLY: "true" }).status, 0);
  assert.equal(run("e2e-test", { ...documentation, DOCS_ONLY: "true" }).status, 0);
  for (const id of ["test", "e2e-test"]) {
    for (const field of ["SHARDS_RESULT", "ARM64_RESULT"]) {
      assert.notEqual(run(id, { ...documentation, DOCS_ONLY: "true", [field]: "failure" }).status, 0);
    }
  }
  assert.notEqual(run("test", { ...documentation, DOCS_ONLY: "true", GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_BASE_REF: "" }).status, 0);
  for (const overrides of [{ FEATURE_VALIDATION: "false" }, { GITHUB_BASE_REF: "main" }, { GITHUB_EVENT_NAME: "push" }]) assert.notEqual(run("test", overrides).status, 0);
  assert.equal(run("e2e-test").status, 0);
  assert.equal(run("feature-tests").status, 0);
  for (const field of ["SOURCE_RESULT", "SHARDS_RESULT", "ARM64_RESULT"]) {
    for (const value of ["failure", "cancelled", "skipped", "", "unknown"]) {
      assert.notEqual(run("feature-tests", { [field]: value }).status, 0, `${field}:${value}`);
      assert.notEqual(run("e2e-test", { [field]: value }).status, 0, `${field}:${value}`);
    }
  }
  for (const value of ["failure", "cancelled", "skipped", "", "unknown"]) assert.notEqual(run("e2e-test", { BROWSER_RESULT: value }).status, 0);
  const scopes = [
    ["test", "TARGETED_TESTS", '["jiandu-registry"]', "TARGETED_RESULT", {}],
    ["e2e-test", "OBSERVER_REQUESTED", "true", "OBSERVER_RESULT", {}],
    ["e2e-test", "BUDGET_REQUESTED", "true", "BUDGET_RESULT", { GITHUB_EVENT_NAME: "workflow_dispatch", GITHUB_BASE_REF: "" }],
  ];
  for (const [id, selection, selected, result, env] of scopes) {
    assert.equal(run(id, { ...env, [selection]: selected, [result]: "success" }).status, 0, selection);
    assert.notEqual(run(id, { ...env, [result]: "success" }).status, 0, selection);
    for (const value of ["failure", "cancelled", "skipped", "", "unknown"]) {
      assert.notEqual(run(id, { ...env, [selection]: selected, [result]: value }).status, 0, selection + ":" + value);
    }
  }
  for (const value of ["failure", "cancelled", "success", "", "unknown"]) assert.notEqual(run("e2e-test", { NATIVE_RESULT: value }).status, 0);
});

test("the existing CI Test owns the Cargo isolation, ENOSPC, and source package checks", () => {
  const targeted = job(ci, "targeted-tests");
  assert.match(targeted, /runs-on: ubuntu-24.04/);
  assert.match(targeted, /BAMBOO_CARGO_INTEGRATION: "1"/);
  assert.match(targeted, /BAMBOO_CARGO_DISK_INTEGRATION: "1"/);
  assert.match(targeted, /cargo package --allow-dirty --locked -p bamboo-domain/);
  assert.doesNotMatch(targeted, /secrets\.|node --test[^\n]*(?:release-frontend-policy|lotus-next-artifact)/);
});

test("manual macOS diagnostics use the 14 GB Intel runner and its native toolchain", () => {
  const native = job(ci, "native-feature-tests");
  assert.match(native, /os: \[windows-2025, macos-26-intel\]/);
  assert.ok(native.includes("runs-on: ${{ matrix.os }}"));
  assert.match(native, /if: runner\.os == 'macOS'\n +shell: bash\n +run: \|\n +set -euo pipefail\n +test "\$RUNNER_ARCH" = X64/);
  assert.match(native, /rustc -vV \| grep -Fx 'host: x86_64-apple-darwin'/);
  assert.match(native, /sysctl hw\.memsize hw\.ncpu/);
  assert.match(native, /df -h "\$GITHUB_WORKSPACE"/);
  assert.ok(native.indexOf('sysctl hw.memsize') < native.indexOf('run: node scripts/native-test-owner.cjs'));
});

test("Windows Ticket and Project cases run in the existing native Windows CI job", () => {
  const native = job(ci, "native-feature-tests");
  assert.ok(native.includes("timeout-minutes: ${{ matrix.os == 'macos-26-intel' && 350 || 110 }}"));
  assert.match(native, /name: Require the committed native inputs\n[\s\S]*test "\$\(git rev-parse HEAD\)" = "\$GITHUB_SHA"/);
  assert.match(native, /name: Verify native CI source stayed clean\n        if: always\(\)/);
  assert.match(native, /run: cargo test --locked -p bamboo-tickets --lib workspace_files::physical::tests::unsupported_platform_file_operations_fail_closed_without_mutation -- --exact/);
  assert.match(native, /test "\$RUNNER_ARCH" = X64/);
  assert.match(native, /host: x86_64-pc-windows-msvc/);
  assert.match(native, /cargo test --locked -p bamboo-projects --lib read_only::windows::tests::/);
  assert.match(native, /grep -Fxc "test read_only::windows::tests::\$name \.\.\. ok"/);
  const choices = [
    "none", "directory-flush", "writer-lock", "publication", "publication-process-exit",
    "scope-identity", "rust-writer", "rust-immutable", "rust-head", "rust-graph", "rust-graph-process-exit",
  ];
  const input = ci.split("      windows_ticket_probe:\n")[1].split("\n  pull_request:")[0];
  assert.match(input, /type: choice\n        default: none/);
  assert.deepEqual([...input.matchAll(/^          - ([\w-]+)$/gm)].map(match => match[1]), choices);
  assert.match(native, /if: runner\.os == 'Windows' && inputs\.windows_ticket_probe != 'none'/);
  assert.match(native, /run: \.\/scripts\/run-windows-ticket-directory-flush-probe\.ps1 -ProbeCase \$env:PROBE_CASE/);
  assert.doesNotMatch(job(ci, "native-budget"), /windows_ticket_probe|read_only::windows/);
});

const pythonBody = (body, delimiter) => body.split(`<<'${delimiter}'\n`)[1].split(`\n${delimiter}`)[0];

test("main deploys only the retained accepted feature site and never recompiles missing docs", () => {
  const docs = read(".github/workflows/docs.yml"), producer = job(ci, "docs");
  assert.doesNotMatch(docs, /cargo |rust-toolchain|rust-cache|pull_request:|upload-pages-artifact|continue-on-error/);
  assert.match(producer, /cargo doc --no-deps --all-features --document-private-items/);
  assert.match(producer, /name: documentation-\$\{\{ github.run_id \}\}-\$\{\{ github.run_attempt \}\}/);
  assert.match(producer, /python3 -B scripts\/docs_site\.py[\s\S]+path: target\/pages\n +if-no-files-found: error/);
  assert.match(docs, /push:\n    branches: \[main\]/);
  assert.match(docs, /permissions:\n      contents: read\n      actions: read\n      pull-requests: read\n      pages: write/);
  assert.match(docs, /pages: write\n      id-token: write\n    environment:\n      name: github-pages/);
  assert.match(docs, /docs_deploy\.py stage[\s\S]+uses: actions\/upload-artifact@[a-f0-9]{40}[\s\S]+accepted-docs\/artifact\.tar[\s\S]+docs_deploy\.py recheck\n      - uses: actions\/deploy-pages@[a-f0-9]{40}/);
  assert.equal((docs.match(/(?:artifact_)?name: github-pages-\$\{\{ github.run_id \}\}-\$\{\{ github.run_attempt \}\}/g) || []).length, 2);
  const result = spawnSync("python3", ["-B", "scripts/test_docs_deploy.py"], { encoding: "utf8" });
  assert.equal(result.status, 0, result.error?.message || result.stderr);
});

test("main promotion requires an unchanged cut and the complete frozen release contract", () => {
  const body = pythonBody(script(job(ci, "promotion-source")), "PYTHON"), sha = "a".repeat(40), dev = "b".repeat(40);
  const base = "c".repeat(40), merge = "d".repeat(40), tree = "e".repeat(40);
  const release = { id: 4, tag_name: "v2026.10.28", target_commitish: sha, draft: false, prerelease: false, published_at: "2026-10-28T00:00:00Z",
    assets: ["bamboo-aarch64-apple-darwin", "bamboo-x86_64-unknown-linux-gnu", "bamboo-x86_64-pc-windows-msvc.exe", "bamboo-sidecars-v2.json", "bamboo-executables-provenance-v2.json", "release-provenance.json"].map(name => ({ name, state: "uploaded", size: 1 })) };
  const policy = version => {
    const bytes = Buffer.from("// BAMBOO_SHARED_EXECUTABLES_V" + version + "\n");
    return { type: "file", encoding: "base64", size: bytes.length, content: bytes.toString("base64") };
  };
  const policyRoute = "contents/scripts/sidecar-release.cjs?ref=" + sha;
  const routes = { [policyRoute]: policy(2), [`branches/release%2F${sha}`]: { name: "release/" + sha, commit: { sha } }, "branches/dev": { name: "dev", protected: true, commit: { sha: dev } },
    "branches/main": { name: "main", commit: { sha: base } },
    [`git/commits/${merge}`]: { sha: merge, parents: [{ sha: base }, { sha }], tree: { sha: tree } },
    [`git/commits/${sha}`]: { sha, tree: { sha: tree } },
    [`compare/${sha}...${sha}`]: { status: "identical", base_commit: { sha }, merge_base_commit: { sha } },
    [`compare/${sha}...${dev}`]: { status: "ahead", base_commit: { sha }, merge_base_commit: { sha } },
    "releases?per_page=100": [release], "releases/4": release, "git/ref/tags/v2026.10.28": { object: { type: "commit", sha } } };
  const run = (model = routes, override = {}) => spawnSync("python3", ["-c", "import io,json,sys,urllib.request\npayload=json.load(sys.stdin)\nclass Opener:\n def open(self,request,timeout):\n  route=request.full_url.split('/',6)[6]\n  value=payload['routes'][route]\n  if route.startswith('branches/') and isinstance(value,list): value=value.pop(0)\n  return io.StringIO(json.dumps(value))\nurllib.request.build_opener=lambda *args: Opener()\nexec(compile(payload['body'],'<actual-promotion-workflow>','exec'))"], { encoding: "utf8", input: JSON.stringify({ body, routes: model }), env: { ...process.env, GITHUB_REPOSITORY: "bigduu/Bamboo-agent", GITHUB_SHA: merge, BASE_SHA: base, HEAD_REPOSITORY: "bigduu/Bamboo-agent", GH_TOKEN: "inert-fixture", HEAD_REF: "release/" + sha, HEAD_SHA: sha, ...override } });
  assert.equal(run().status, 0);
  const expanded = structuredClone(routes);
  expanded[policyRoute] = policy(3);
  assert.notEqual(run(expanded).status, 0, "A v2 asset set must not admit a v3 cut");
  expanded["releases/4"].assets = expanded["releases/4"].assets.map(asset => ({ ...asset, name: asset.name.replace(/-v2\.json$/, "-v3.json") }));
  for (const name of ["bamboo-aarch64-unknown-linux-gnu", "bamboo-aarch64-pc-windows-msvc.exe", "bamboo-browser-host-v1.tar.gz"]) {
    expanded["releases/4"].assets.push({ name, state: "uploaded", size: 1 });
  }
  assert.equal(run(expanded).status, 0);
  for (const asset of expanded["releases/4"].assets) {
    const missing = structuredClone(expanded);
    missing["releases/4"].assets = missing["releases/4"].assets.filter(value => value.name !== asset.name);
    assert.match(run(missing).stderr, /Completed release asset is missing/);
  }
  assert.match(run({ ...routes, [policyRoute]: policy(4) }).stderr, /Unknown frozen executable contract/);
  assert.notEqual(run(routes, { HEAD_SHA: dev }).status, 0);
  for (const mutate of [model => { model["releases/4"].draft = true; }, model => { model["releases/4"].assets.pop(); },
    model => { model["git/ref/tags/v2026.10.28"].object.sha = dev; }, model => { model["branches/dev"].protected = false; }]) {
    const model = structuredClone(routes); mutate(model); assert.notEqual(run(model).status, 0);
  }
  for (const [name, mutate, reason] of [
    ["main content survives the merge", m => { m[`git/commits/${merge}`].tree.sha = dev; }, /merge tree differs/],
    ["wrong base parent", m => { m[`git/commits/${merge}`].parents[0].sha = dev; }, /merge parents/],
    ["wrong release parent", m => { m[`git/commits/${merge}`].parents[1].sha = dev; }, /merge parents/],
    ["reversed parents", m => { m[`git/commits/${merge}`].parents.reverse(); }, /merge parents/],
    ["missing parent", m => { m[`git/commits/${merge}`].parents.pop(); }, /merge parents/],
    ["foreign merge response", m => { m[`git/commits/${merge}`].sha = dev; }, /commit identity/],
    ["foreign cut response", m => { m[`git/commits/${sha}`].sha = dev; }, /commit identity/],
    ["main already moved", m => { m["branches/main"].commit.sha = dev; }, /main no longer matches/],
    ["main moves during proof", m => { m["branches/main"] = [m["branches/main"], { name: "main", commit: { sha: dev } }]; }, /main changed during/],
    ["release moves during proof", m => { m[`branches/release%2F${sha}`] = [m[`branches/release%2F${sha}`], { name: "release/" + sha, commit: { sha: dev } }]; }, /Release branch changed/],
  ]) {
    const model = structuredClone(routes); mutate(model); const result = run(model);
    assert.notEqual(result.status, 0, name); assert.match(result.stderr, reason, name);
  }
  for (const override of [{ BASE_SHA: "" }, { GITHUB_SHA: "" }]) assert.notEqual(run(routes, override).status, 0);
});

test("native executable transport retries the same files only after a failed upload", () => {
  const native = job(read(".github/workflows/publish-crate.yml"), "executables");
  const steps = native.split("\n      - ").slice(1);
  const transport = steps.find(step => step.startsWith("name: Transport this platform's verified executable"));
  const retry = steps.find(step => step.startsWith("name: Retry transport of the verified executable"));
  assert.ok(transport && retry, "Require the first upload and its retry");
  assert.equal(steps.indexOf(retry), steps.indexOf(transport) + 1);
  assert.match(transport, /\n        id: native_transport\n        continue-on-error: true/);
  assert.match(transport, /\n        with: &verified-native-output\n          name: bamboo-executable-\$\{\{ matrix\.target \}\}-attempt-\$\{\{ github\.run_attempt \}\}/);
  assert.match(transport, /\n          path: \$\{\{ runner\.temp \}\}\/bamboo-executable-output\/\*/);
  assert.match(transport, /\n          overwrite: false/);
  const action = step => step.match(/\n        uses: (actions\/upload-artifact@[a-f0-9]{40}) /)?.[1];
  assert.equal(steps.filter(action).length, 2);
  assert.ok(action(transport));
  assert.equal(action(retry), action(transport));
  assert.match(retry, /\n        if: steps\.native_transport\.outcome == 'failure'\n/);
  assert.match(retry, /\n        with: \*verified-native-output/);
  assert.doesNotMatch(retry, /continue-on-error:|\n        run:/);
});

test("Docker receives the completed publisher's matching run and attempt", () => {
  const publisher = read(".github/workflows/publish-crate.yml");
  const docker = read(".github/workflows/docker-publish.yml");
  const verifier = read("scripts/docker-release.py");
  assert.match(publisher, /name: bamboo-completed-release-\$\{\{ github\.run_id \}\}-\$\{\{ github\.run_attempt \}\}/);
  assert.match(verifier, /name = f'bamboo-completed-release-\{run_id\}-\{attempt\}'/);
  assert.doesNotMatch(job(docker, "release"), /actions\/download-artifact/);
  assert.match(docker.split("\njobs:\n")[0], /workflow_run:\n    workflows: \[Publish Crate\]\n    types: \[completed\]\n    branches: \[dev\]/);
  assert.doesNotMatch(docker.split("\njobs:\n")[0], /^  push:/m);
  assert.match(docker, /contents\/scripts\/docker-release\.py\?ref=\$\{GITHUB_WORKFLOW_SHA\}/);
  assert.match(verifier, /executable\['digest'\] == 'sha256:' \+ entry\['sha256'\]/);
  assert.doesNotMatch(read("docker/Dockerfile.published"), /\b(?:cargo|rustc|vite) (?:build|run|install)\b/i);
});

test("Docker dependency planning follows the locked registry DuckDB dependency", () => {
  const source = read("docker/Dockerfile");
  const lock = read("Cargo.lock");
  assert.match(lock, /\[\[package\]\]\nname = "libduckdb-sys"\nversion = "[^"]+"\nsource = "registry\+/);
  assert.doesNotMatch(lock, /\[\[patch\.unused\]\]\nname = "libduckdb-sys"/);
  assert.doesNotMatch(read("Cargo.toml"), /third_party\/libduckdb-sys/);
  assert.doesNotMatch(source, /third_party\/libduckdb-sys/);
});

test("automatic Docker releases restore cache without attempting a read-only export", () => {
  const docker = read(".github/workflows/docker-publish.yml");
  assert.match(docker, /cache-from: type=gha,scope=\$\{\{ matrix\.platform \}\}/);
  const matches = [...docker.matchAll(/^\s+cache-to: \$\{\{ (.+) \}\}$/gm)];
  assert.equal(matches.length, 1, "Require one event-scoped cache export");
  const select = event_name => runInNewContext(matches[0][1], {
    github: { event_name }, matrix: { platform: "linux/amd64" },
    format: (value, platform) => value.replace("{0}", platform),
  });
  assert.equal(select("workflow_run"), "");
  assert.equal(select("workflow_dispatch"), "type=gha,mode=max,scope=linux/amd64,ignore-error=true");
});

test("Bamboo Review accepts PR comment requests and manual dispatches only", () => {
  const workflow = read(".github/workflows/bamboo-review.yml");
  const triggers = workflow.split("\non:\n")[1].split("\npermissions:")[0];
  assert.deepEqual([...triggers.matchAll(/^  (\w+):/gm)].map(m => m[1]).sort(), ["issue_comment", "workflow_dispatch"]);
  assert.match(triggers, /issue_comment:\n +types: \[created\]/);
  const review = job(workflow, "review");
  const gate = review.match(/if: >-\n +\$\{\{ ([\s\S]*?) \}\}/)[1];
  const request = { body: "@bamboo review", user: { login: "alice" } };
  const pr = { number: 42, pull_request: {} };
  function route(event_name, issue = {}, comment = request, inputs = {}) {
    const evaluate = expr => runInNewContext(expr, {
      github: { event_name, event: { issue, comment } }, inputs, contains: (body, text) => body.includes(text),
    });
    if (!evaluate(gate)) return null;
    const value = pattern => evaluate(review.match(pattern)[1]);
    return [value(/pr: \$\{\{ (.+) \}\}/), value(/group: bamboo-review-\$\{\{ (.+) \}\}/), value(/requester: \$\{\{ (.+) \}\}/)];
  }
  assert.deepEqual(route("issue_comment", pr), [42, 42, "alice"]);
  assert.deepEqual(route("workflow_dispatch", {}, {}, { pr: 73 }), [73, 73, ""]);
  assert.equal(route("issue_comment", { number: 42 }), null);
  assert.equal(route("issue_comment", pr, { body: "Looks good" }), null);
});

test("runner sharing expires stale PRs and ignores unrelated workflow activity", () => {
  const { shardLimit } = require("./ci-shard-limit.cjs");
  const now = Date.parse("2026-09-01T00:00:00Z");
  const repo = "owner/project";
  const active = {
    repository: { full_name: repo }, event: "pull_request", status: "queued",
    created_at: new Date(now - 120_000).toISOString(),
    pull_requests: [{ number: 2, base: { ref: "dev" } }],
  };
  const noise = [
    { ...active, created_at: new Date(now - 120_001).toISOString() },
    { ...active, created_at: new Date(now + 1).toISOString() },
    { ...active, event: "workflow_dispatch" },
    { ...active, repository: { full_name: "another/project" } },
    { ...active, pull_requests: [{ number: 3, base: { ref: "main" } }] },
    { ...active, pull_requests: [{ number: 4, state: "closed", base: { ref: "dev" } }] },
  ];
  assert.equal(shardLimit(noise, 1, repo, now), 19);
  assert.equal(shardLimit([...noise, active, active], 1, repo, now), 14);
});
