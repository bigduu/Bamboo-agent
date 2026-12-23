const assert = require("node:assert/strict")
const { createHash } = require("node:crypto")
const { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } = require("node:fs")
const { spawnSync } = require("node:child_process")
const os = require("node:os")
const path = require("node:path")
const { test } = require("node:test")
const { runInNewContext } = require("node:vm")

const historical = require("./tests/main-authority-bootstrap-fixture.cjs").legacyData()
const legacyTest = (name, fn) => test(`historical: ${name}`, t => fn(t, historical.ci, id => job(id, historical.ci), historical.contributingRelease))

const workflow = readFileSync(".github/workflows/ci.yml", "utf8")
const contributing = readFileSync("CONTRIBUTING.md", "utf8")
const frozenCacheWriteHeader = [
  "  BAMBOO_RELEASE_CACHE_WRITE_ALLOWED: >-",
  "    ${{ !(",
  "      startsWith(github.ref, 'refs/heads/bamboo/release/da348-') ||",
  "      github.ref == 'refs/heads/release/da348a63f1d019a22df547c78575c500b6b1294e' ||",
  "      startsWith(github.head_ref, 'bamboo/release/da348-') ||",
  "      github.head_ref == 'release/da348a63f1d019a22df547c78575c500b6b1294e' ||",
  "      (github.event_name == 'push' && github.ref == 'refs/heads/main' &&",
  "       (github.event.before == 'dbafb74522794012fc8f0a61e761817b3913989a' ||",
  "        contains(github.event.head_commit.message, 'release/da348a63f1d019a22df547c78575c500b6b1294e')))",
  "    ) }}",
]
const cacheSaveIf = (predicate) =>
  `save-if: \${{ (${predicate}) && env.BAMBOO_RELEASE_CACHE_WRITE_ALLOWED == 'true' }}`

function cacheSaveExpression(step) {
  const conditions = [...step.matchAll(/^          save-if: (false|\$\{\{ (.*) \}\})$/gmu)]
  assert.equal(conditions.length, 1, "each cache action must have one explicit save predicate")
  return conditions[0][2] ?? conditions[0][1]
}

const job = (id, source = workflow) => {
  const marker = `\n  ${id}:\n`
  const start = source.indexOf(marker)
  assert.notEqual(start, -1, `missing CI job: ${id}`)

  const contentStart = start + marker.length
  const nextJob = source.slice(contentStart).search(/\n  [a-z][a-z0-9-]*:\n/u)
  return nextJob === -1
    ? source.slice(contentStart)
    : source.slice(contentStart, contentStart + nextJob)
}

const comprehensiveOnly =
  "if: needs.validation-source.outputs.full == 'true'"

function assertCargoFailureCollection(source) {
  const commands = [...source.matchAll(/(?:run: )?cargo test --locked([^\n]*)/gu)]
    .map((match) => match[1].trim().split(/\s+/u))
    .filter((args) => !args.includes("--no-run"))
  assert.ok(commands.length > 0, "runtime Cargo commands are present")
  for (const args of commands) {
    const separator = args.indexOf("--")
    const cargoArgs = separator < 0 ? args : args.slice(0, separator)
    assert.ok(cargoArgs.includes("--no-fail-fast"), "collect failures across test executables")
  }
  assert.doesNotMatch(source, /continue-on-error:\s*true|\|\|\s*(?:true|exit 0)/u)
}

legacyTest("runtime Cargo gates collect failures without masking their nonzero exit", (_, workflow, job, contributing) => {
  const macHelper = readFileSync("scripts/run-macos-server-lib-tests.sh", "utf8")
  for (const source of [workflow, macHelper]) {
    assertCargoFailureCollection(source)
    for (const match of source.matchAll(/cargo test --locked[^\n]*/gu)) {
      if (match[0].includes("--no-run")) continue
      const mutation = source.slice(0, match.index) +
        source.slice(match.index).replace(" --no-fail-fast", "")
      assert.throws(() => assertCargoFailureCollection(mutation))
    }
    for (const suffix of [" || true", " || exit 0"]) {
      assert.throws(() => assertCargoFailureCollection(`${source}\ntrue${suffix}\n`))
    }
  }
  // The macOS wrapper still propagates Cargo's recorded nonzero exit; the
  // existing executable wrapper fixture also verifies its exit-23 path.
  assert.match(macHelper, /cargo_status=\$\{pipeline_status\[0\]\}/u)
  assert.match(macHelper, /^exit "\$cargo_status"$/mu)
})

legacyTest("platform matrices retain results after another platform fails", (_, workflow, job, contributing) => {
  for (const id of ["tls-fixture-test", "tool-event-recorder-e2e", "build"]) {
    const source = job(id)
    assert.match(source, /^    strategy:\n      fail-fast: false\n/mu)
    assert.doesNotMatch(source, /continue-on-error:/u)
  }
})

test("standard release optimizes for size with LTO disabled and rejects profile overrides", () => {
  const manifest = readFileSync("Cargo.toml", "utf8")
  const profile = manifest.match(/^\[profile\.release\]\n([\s\S]*?)(?=^\[|$(?![\s\S]))/mu)?.[1]
  assert.ok(profile)
  assert.match(profile, /^opt-level = "s"$/mu)
  assert.match(profile, /^lto = "off"$/mu)
  const config = readFileSync(".cargo/config.toml", "utf8")
  assert.doesNotMatch(config, /^\[profile\.release(?:\.|\])|CARGO_PROFILE_RELEASE_|(?:^|\s)lto\s*=/mu)
  for (const source of [workflow, readFileSync(".github/workflows/publish-crate.yml", "utf8")]) {
    assert.doesNotMatch(source, /CARGO_PROFILE_RELEASE_|CARGO_ENCODED_RUSTFLAGS|(?:^|\s)RUSTFLAGS:/mu)
  }
  const builder = readFileSync("scripts/sidecar-build.cjs", "utf8")
  assert.ok(builder.includes("const args = ['build', '--locked', '--release', '--verbose', '--bin', 'bamboo', '--target', target,"))
  const { buildEnvironment } = require("./sidecar-build.cjs")
  for (const value of ["true", "false", "thin", "fat", "off"]) {
    assert.throws(() => buildEnvironment({ CARGO_PROFILE_RELEASE_LTO: value }, "/own/target"))
  }
  assert.throws(() => buildEnvironment({ CARGO_PROFILE_RELEASE_OPT_LEVEL: "3" }, "/own/target"))
  for (const overrides of [{ RUSTFLAGS: "-C lto=fat" }, { CARGO_ENCODED_RUSTFLAGS: "-Clto=thin" }]) {
    assert.throws(() => buildEnvironment(overrides, "/own/target"))
  }
})

test("development builds optimize the full link while ordinary tests stay unoptimized", () => {
  const config = readFileSync(".cargo/config.toml", "utf8")
  const sections = config.split(/(?=^\[profile\.)/mu)
  const dev = sections.find(section => section.startsWith("[profile.dev]"))
  const ordinary = sections.find(section => section.startsWith("[profile.test]"))
  assert.match(dev, /^opt-level = "z"$/mu)
  assert.match(dev, /^debug = "line-tables-only"$/mu)
  assert.match(ordinary, /^opt-level = 0$/mu)
  // Package-level opt-level takes precedence over the inherited profile.
  for (const section of sections) {
    if (/^\[profile\.(?:dev|test)\.package\.(?:"\*"|bamboo-server)\]/u.test(section)) {
      assert.doesNotMatch(section, /^opt-level\s*=/mu)
    }
  }
})

test("macOS link guard preserves Cargo failures and rejects lost or oversized diagnostics", {
  skip: process.platform === "win32" && "the macOS helper requires a POSIX shell",
}, () => {
  const directory = mkdtempSync(path.join(os.tmpdir(), "bamboo-macos-link-guard-"))
  const helper = path.resolve(__dirname, "run-macos-server-lib-tests.sh")
  const expectedArgs = [
    "test", "--locked", "--no-fail-fast", "--profile", "dev", "-p", "bamboo-server",
    "--all-features", "--lib", "server::tls::tests", "--", "--nocapture",
  ]
  const stub = (name, body) => writeFileSync(path.join(directory, name), `#!/bin/bash\n${body}\n`, { mode: 0o755 })
  stub("uname", 'printf "%s\\n" Darwin')
  stub("cargo", [
    'printf "%s\\n" "$@" > "$FIXTURE_ARGS"',
    'printf "%s\\n" "test result: ok. 8 passed; 0 failed"',
    'if [[ "$FIXTURE_WARNING" == 1 ]]; then',
    '  echo "ld: __eh_frame section too large (max 16MB) to encode dwarf unwind offsets in compact unwind table" >&2',
    "fi",
    'exit "$FIXTURE_CARGO_STATUS"',
  ].join("\n"))
  const run = (overrides = {}) => spawnSync("bash", [helper], {
    encoding: "utf8",
    env: {
      PATH: `${directory}${path.delimiter}${process.env.PATH}`,
      TMPDIR: directory,
      FIXTURE_ARGS: path.join(directory, "cargo-args"),
      FIXTURE_WARNING: "0",
      FIXTURE_CARGO_STATUS: "0",
      ...overrides,
    },
  })
  try {
    const success = run()
    assert.equal(success.status, 0, success.stderr)
    assert.deepEqual(readFileSync(path.join(directory, "cargo-args"), "utf8").trim().split("\n"), expectedArgs)
    assert.match(success.stdout, /8 passed; 0 failed/u)

    const warning = run({ FIXTURE_WARNING: "1" })
    assert.equal(warning.status, 1)
    assert.match(warning.stderr, /emitted the oversized __eh_frame warning/u)

    const cargoFailure = run({ FIXTURE_CARGO_STATUS: "23" })
    assert.equal(cargoFailure.status, 23, cargoFailure.stderr)

    stub("tee", "cat >/dev/null\nexit 13")
    const captureFailure = run()
    assert.equal(captureFailure.status, 1)
    assert.match(captureFailure.stderr, /failed to capture.*linker diagnostics/u)
    rmSync(path.join(directory, "tee"))

    stub("grep", "exit 2")
    const inspectFailure = run()
    assert.equal(inspectFailure.status, 1)
    assert.match(inspectFailure.stderr, /failed to inspect.*linker diagnostics/u)
  } finally {
    rmSync(directory, { recursive: true, force: true })
  }
})

legacyTest("main-push validation remains reachable by the existing automatic publisher", (_, workflow, job, contributing) => {
  assert.match(workflow, /^  push:\n    branches: \[ main \]$/mu)
  assert.match(workflow, /pull_request:\n\s+branches: \[ dev, main \]/u)

  const testJob = job("test")
  assert.match(testJob, /name: Test\n/u)
  assert.match(testJob, /runs-on: ubuntu-latest\n/u)
  assert.ok(testJob.includes("    timeout-minutes: ${{ github.event_name == 'pull_request' && github.base_ref == 'dev' && 45 || 75 }}"))
  assert.doesNotMatch(testJob, /cargo build/u)
  assert.match(testJob, /test "\$FEATURE_RESULT" = success/u)
  assert.match(testJob, /test "\$CRATE_RESULT" = success/u)
  assert.match(testJob, /test "\$SSH_RESULT" = success/u)
  assert.doesNotMatch(testJob, /run: cargo test/u)
  assert.match(
    testJob,
    /- name: Test CI workflow policy\n        if: needs\.validation-source\.outputs\.full == 'true'\n        run: node --test scripts\/ci-policy\.test\.cjs scripts\/crate-release\.test\.cjs scripts\/ci-routing\.test\.cjs scripts\/sidecar-release\.test\.cjs scripts\/test-groups\.test\.cjs scripts\/run-feature-tests\.test\.cjs scripts\/native-test-owner\.test\.cjs\n/u,
  )
  assert.match(
    testJob,
    /- name: Check formatting\n        if: needs\.validation-source\.outputs\.full == 'true'\n        run: cargo fmt --all -- --check\n/u,
  )
  assert.ok(testJob.includes("node-version: '24'"))
  assert.ok(testJob.indexOf("- name: Setup Node.js") < testJob.indexOf("- name: Test CI workflow policy"))

  for (const name of [
    "Test frontend artifact and release policies",
    "Stage frontend package",
    "Verify published server crate owns the frontend package",
  ]) {
    assert.ok(
      testJob.includes(`name: ${name}\n        ${comprehensiveOnly}`),
      `${name} must be comprehensive-only`,
    )
  }

  assert.doesNotMatch(testJob, /run: cargo test --locked --no-fail-fast --all-features/u)
  assert.match(job("test-crates"), /run: cargo test --locked --no-fail-fast -p "\$TEST_CRATE"\n/u)
  assert.match(job("test-ssh"), /run: bash scripts\/run-russh-live\.sh/u)

  assert.match(
    contributing,
    /feature PR into `dev` runs required `Test`/u,
  )
  assert.match(contributing, /Before merge, owners must run affected tests locally and add or update coverage/u)
  assert.match(contributing, /for changed behavior, recording exact source, commands and results/u)
})

function crateMatrix(source) {
  const list = source.match(/      matrix:\n        crate:\n((?:          - [a-z0-9-]+\n)+)/u)
  assert.ok(list, "native crate matrix is present")
  return [...list[1].matchAll(/          - ([a-z0-9-]+)/gu)].map((match) => match[1])
}

const serverBlocks = ["browser", "chat", "execute", "settings", "app-state", "handlers", "other", "integration"]
const serverFilters = ["browser::", "handlers::agent::chat::", "handlers::agent::execute::", "handlers::settings::", "app_state::", "handlers::"]

function serverMatrix(source) {
  return [...source.matchAll(/^          - crate: ([a-z0-9-]+)\n            server_block: ([a-z-]+)$/gmu)]
    .map((match) => ({ crate: match[1], block: match[2] }))
}

legacyTest("legacy release matrices retain their original crate and server coverage", (_, workflow, job, contributing) => {
  // These fixtures capture the crate matrix before the grouped feature driver.
  // The current workspace is checked independently by the feature-shard test.
  const packages = [
    "bamboo-a2a", "bamboo-agent", "bamboo-agent-core", "bamboo-broker",
    "bamboo-client-core", "bamboo-compression", "bamboo-config", "bamboo-domain",
    "bamboo-engine", "bamboo-hooks", "bamboo-infrastructure", "bamboo-llm",
    "bamboo-mcp", "bamboo-memory", "bamboo-metrics", "bamboo-notification",
    "bamboo-orchestration", "bamboo-permission", "bamboo-plugin", "bamboo-plugin-protocol",
    "bamboo-projects", "bamboo-sdk", "bamboo-server-tools", "bamboo-skills",
    "bamboo-storage", "bamboo-subagent", "bamboo-tickets", "bamboo-tools", "bamboo-tui",
  ]
  for (const id of ["test-crates", "e2e-crates"]) {
    const source = job(id)
    assert.deepEqual(crateMatrix(source).sort(), packages)
    assert.deepEqual(serverMatrix(source), serverBlocks.map((block) => ({ crate: "bamboo-server", block })))
    assert.ok(source.includes("${{ matrix.server_block && format('/{0}', matrix.server_block) || '' }}"))
    assert.match(source, /fail-fast: false/u)
    assert.match(source, /timeout-minutes: 75/u)
    assert.ok(source.includes('TEST_CRATE: ${{ matrix.crate }}'))
    assert.ok(source.includes('SERVER_TEST_BLOCK: ${{ matrix.server_block }}'))
    assert.match(source, /if: matrix\.crate != 'bamboo-server'\n        run: cargo test/u)
    assert.match(source, /if: matrix\.crate == 'bamboo-server'\n        shell: bash/u)
    assert.ok(source.includes("${{ matrix.server_block && format('-{0}', matrix.server_block) || '' }}"))
    assert.ok(source.includes(comprehensiveOnly))
    assert.doesNotMatch(source, /max-parallel:|continue-on-error:|command: (build|run)|npm ci|--test-threads=1/u)
  }
  assert.match(job("test-crates"), /run: cargo test --locked --no-fail-fast -p "\$TEST_CRATE"\n/u)
  assert.match(job("e2e-crates"), /run: cargo test --locked --no-fail-fast -p "\$TEST_CRATE" --all-features --lib --tests\n/u)
  assert.doesNotMatch(workflow, /test-build:|e2e-build:|test-blocks:|test-doctests:|grouped-tests|ci-artifacts|plan-id:/u)
  assert.match(workflow, /^permissions:\n  contents: read\n/mu)
  assert.match(job("main-release-admission"), /^    permissions:\n      contents: read\n      actions: read\n/mu)
})

test("feature shards preserve default configurations and complete explicit additive case ownership", () => {
  const { selectedPackages, sourceFeatureHash, FEATURE_SOURCE_SHA256, FEATURE_CONTEXTS, cargoArguments, integrationTargets } = require('./run-feature-tests.cjs')
  const result = spawnSync('cargo', ['metadata', '--locked', '--format-version', '1', '--no-deps'], { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 })
  assert.equal(result.status, 0, result.stderr)
  const metadata = JSON.parse(result.stdout), packages = selectedPackages(metadata)
  const expected = metadata.packages.filter(item => metadata.workspace_default_members.includes(item.id) || item.name === 'bamboo-tool-event-recorder-example')
  assert.deepEqual(packages.map(item => item.name).sort(), expected.map(item => item.name).sort())
  assert.ok(!packages.some(item => item.name === 'bamboo-analytics'))
  const kinds = packages.flatMap(item => item.targets.filter(target => target.test).map(target => ({ id: `${item.id}/${target.name}/${target.kind}`, kind: target.kind })))
  const unit = kinds.filter(target => target.kind.some(kind => ['lib', 'bin'].includes(kind))).map(target => target.id)
  const e2e = kinds.filter(target => target.kind.includes('test')).map(target => target.id)
  assert.ok(unit.length > 0 && e2e.length > 0)
  assert.deepEqual(unit.filter(id => e2e.includes(id)), [])
  for (const owner of packages) {
    const args = cargoArguments(owner)
    assert.equal(args.filter(arg => arg === '-p').length, 1)
    assert.equal(args[args.indexOf('-p') + 1], owner.name)
    assert.ok(!args.some(arg => ['--all-features','--features','--lib','--bins','--test','--tests','--doc','--all-targets'].includes(arg)))
  }
  assert.equal(sourceFeatureHash(packages, require('node:fs').realpathSync('.')), FEATURE_SOURCE_SHA256,
    'New feature-sensitive source requires a reviewed ownership update')
  assert.equal(FEATURE_CONTEXTS.flatMap(context => context.targets.flatMap(target => target.added)).length, 22)
  assert.deepEqual(FEATURE_CONTEXTS.map(context => [context.package, context.features]), [
    ['bamboo-infrastructure', ['otel-otlp', 'test-utils']], ['bamboo-tickets', ['test-utils']],
    ['bamboo-agent', ['ticket-runtime-fixtures']],
    ['bamboo-litellm-llms-types', ['schema']]])
  const server = packages.find(owner => owner.name === "bamboo-server")
  const envCacheOwners = ["server-tests-0", "server-tests-1"]
    .filter(shard => integrationTargets(server, shard).includes("env_cache_isolation"))
  assert.equal(envCacheOwners.length, 1)
  assert.ok(server.dependencies.some(dep =>
    dep.name === "bamboo-config" && dep.kind === "dev" && dep.features.includes("test-utils")))
  for (const context of FEATURE_CONTEXTS) {
    assert.ok(packages.some(owner => owner.name === context.package))
    assert.ok(!cargoArguments({ name: context.package }, context, true).includes('--all-features'))
  }
  assert.match(job('feature-shards'), /target\/feature-tests/u)
  assert.match(job('feature-shards'), /run: node scripts\/run-feature-tests.cjs/u)
})

test("feature shards bound debug artifacts and record capacity without changing release profiles", () => {
  const feature = job("feature-shards")
  assert.match(feature, /^    timeout-minutes: 90$/mu)
  for (const profile of ["DEV", "TEST"]) {
    const setting = `CARGO_PROFILE_${profile}_DEBUG: "0"`
    for (const owner of [feature, job("arm64-feature"), job("observer-e2e")]) assert.ok(owner.includes(setting))
    assert.equal(workflow.split(setting).length - 1, 3, "debug overrides belong to feature test jobs")
  }
  assert.match(workflow, /^  CARGO_INCREMENTAL: "0"$/mu)
  assert.match(feature, /rustc -vV\n            cargo -V/u)
  assert.match(feature, /df -Pk "\$GITHUB_WORKSPACE" "\$RUNNER_TEMP"/u)
  assert.match(feature, /- name: Record final feature disk usage\n        if: always\(\)/u)
  assert.match(feature, /du -sk "\$CARGO_TARGET_DIR"/u)
  assert.match(feature, /\$\{\{ runner.temp \}\}\/bamboo-feature-profile.log/u)
  assert.doesNotMatch(feature, /cargo (?:build|check|clean|test)|--release|CARGO_PROFILE_RELEASE_|rm -[a-z]*r/u)
  assert.doesNotMatch(readFileSync(".github/workflows/publish-crate.yml", "utf8"), /CARGO_PROFILE_(?:DEV|TEST)_DEBUG/u)
})

legacyTest("required Test performs only result admission for feature PRs without an unused checkout, toolchain or cache", (_, workflow, job, contributing) => {
  const assertOwnership = (source) => {
    const steps = source.split(/\n      - /u).slice(1)
    assert.ok(steps.length > 1)
    assert.match(steps[0], /^name: Require validation admission\n/u)
    for (const step of steps.slice(1)) {
      assert.match(step, /^        if: (?:(?:always|failure)\(\) && )?needs\.validation-source\.outputs\.full == 'true'$/mu)
    }
  }
  const aggregate = job("test")
  assertOwnership(aggregate)
  for (const name of ["Install Rust", "Record the full validation toolchain", "Rust cache"]) {
    assert.throws(() => assertOwnership(aggregate.replace(`name: ${name}\n        if: needs.validation-source.outputs.full == 'true'`,
      `name: ${name}\n        if: github.event_name != 'push'`)))
  }
})

test("serial Root birth selectors reuse canonical storage compilation and preserve strict lint ownership", () => {
  const { SERIAL_STORAGE_FAMILIES, SERIAL_STORAGE_FILTERS, SERIAL_STORAGE_SELECTORS, ROOT_BIRTH_CASES, cargoArguments } = require("./run-feature-tests.cjs")
  assert.deepEqual(SERIAL_STORAGE_FAMILIES, ["v2::root_birth_tests::", "v2::host_root_create::tests::",
    "v2::supervisor_management_tests::", "v2::supervisor_management_lifetime_tests::", "v2::supervisor_proof_tests::",
    "v2::supervisor_management::observer_lock_order_tests::",
    "v2::supervisor_management::current_user::observed_history_guard_tests::"])
  assert.deepEqual(SERIAL_STORAGE_FILTERS, ["root_birth_tests", "host_root_create::tests", "supervisor_management", "supervisor_proof"])
  const source = readFileSync("crates/infra/bamboo-storage/src/v2/root_birth_tests.rs", "utf8")
  assert.deepEqual([...source.matchAll(/async fn (root_birth_[a-z_]+)\(/gu)].map(match => match[1]).sort(), [...ROOT_BIRTH_CASES].sort())
  const args = cargoArguments({ name: "bamboo-storage" })
  assert.deepEqual(args.slice(args.indexOf("--") + 1), SERIAL_STORAGE_SELECTORS.flatMap(prefix => ["--skip", prefix]))
  const lint = ciStep(job("targeted-tests"), "Check affected production library under the original strict policy")
  assert.doesNotMatch(lint, /cargo test/u)
  assert.match(lint, /cargo clippy --locked --all-features --lib -p bamboo-storage -- -D warnings/u)
  assert.ok(lint.includes("if: matrix.check == 'root-birth-lint'"))
})

const OBSERVER_FAULT_HOST_CASES = [
  "fault_cap_from_actual_publication_failure_notifies_idle_parent_once",
  "fault_preserves_live_work_wait_and_original_user_input",
  "fault_parent_inbox_before_checkpoint_reopens_and_never_replays_provider",
  "fault_missing_source_can_report_but_revoked_registration_cannot",
  "fault_delivery_failure_is_bounded_durable_and_preserves_original_payload",
]

const OBSERVER_SHARED_SERDE_CASE = "session::supervisor_management::tests::supervisor_management_public_serde_is_legacy_compatible_and_children_drop_state"
function ciStep(source, name) {
  const marker = `      - name: ${name}\n`, start = source.indexOf(marker)
  assert.notEqual(start, -1, `Missing CI step ${name}`)
  const end = source.indexOf("\n      - ", start + marker.length)
  return source.slice(start, end === -1 ? undefined : end).trimEnd()
}
function assertObserverRuntime(source) {
  const observer = job("observer-e2e", source)
  assert.match(observer, /needs\.validation-source\.outputs\.observer_e2e == 'true'/u)
  assert.match(observer, /CARGO_BUILD_JOBS: '2'/u)
  assert.match(observer, /BAMBOO_FRONTEND_BUILD_MODE: api-only/u)
  assert.match(observer, /ref: \$\{\{ github\.sha \}\}/u)
  assert.match(observer, /test "\$actual" = "\$EXPECTED_SOURCE_SHA"/u)
  assert.match(observer, /timeout-minutes: 180/u)
  assert.doesNotMatch(observer, /cargo clippy/u)
  const management = ciStep(observer, "Run real management, proof, lock-order and native Host cases")
  const subscriptions = ciStep(observer, "Run exact canonical state and seven real subscription Host cases")
  assert.ok(observer.indexOf(management) < observer.indexOf(subscriptions))
  assert.ok(management.includes("assert '" + OBSERVER_SHARED_SERDE_CASE + "' in results['domain']"))
  assert.ok(subscriptions.includes("--skip " + OBSERVER_SHARED_SERDE_CASE))
  assert.equal((observer.match(/--skip /gu) ?? []).length, 1)
  for (const name of OBSERVER_FAULT_HOST_CASES) assert.ok(subscriptions.includes(name), name)
  assert.equal(createHash("sha256").update(management).digest("hex"), "f79637bf017c4769de15b7f1b762a84d7a38da0426571c6b5e7592b59738529c")
  assert.equal(createHash("sha256").update(subscriptions).digest("hex"), "7360ed2aed7d7417decd7e75e2029df258b130a7ae6a560d632cebcebe675fa5")
}

test("CI runs both original Observer configurations and executes shared serde once", () => {
  assertObserverRuntime(workflow)
  const step = ciStep(job("observer-e2e"), "Run exact canonical state and seven real subscription Host cases")
  for (const [before, after] of [
    ["--skip " + OBSERVER_SHARED_SERDE_CASE, "--skip supervisor_management"],
    ["        if: success()", "        if: always()"],
    ["-p bamboo-domain -p bamboo-engine -p bamboo-server --lib", "-p bamboo-engine -p bamboo-server --lib"],
    ["assert len(window) == 7", "assert len(window) >= 0"],
  ]) {
    assert.ok(step.includes(before), before)
    assert.throws(() => assertObserverRuntime(workflow.replace(step, step.replace(before, after))))
  }
})

test("CI owns the scoped Observer API-only Clippy check once", () => {
  const tests = job("targeted-tests")
  const lint = ciStep(tests, "Run the shared five-library API-only Clippy policy")
  assert.match(tests, /CARGO_BUILD_JOBS:.*\(matrix\.check == 'planner-lint' \|\| matrix\.check == 'observer-lint'\) && '2' \|\| '1'/u)
  assert.match(tests, /BAMBOO_FRONTEND_BUILD_MODE:.*matrix\.check == 'observer-lint'.*'api-only'/u)
  assert.match(tests, /ref: \$\{\{ github\.sha \}\}/u)
  assert.match(tests, /shared-key:.*'observer-lint'\) && 'bamboo-ci-api-only-check'/u)
  assert.match(lint, /if: matrix\.check == 'observer-lint'/u)
  assert.match(lint, /cargo clippy --locked --all-features --lib -p bamboo-domain -p bamboo-storage \\\n\s+-p bamboo-engine -p bamboo-server-tools -p bamboo-server/u)
  assert.match(lint, /policy=\(-D warnings/u)
  assert.equal(workflow.split("Run the shared five-library API-only Clippy policy").length, 2)
})

function assertLinuxTestOwnership(definitions) {
  const shellFixture = "scripts/project-shell-sandbox/verify-linux-feature.sh"
  const registered = {
    "ci.yml": {
      "feature-shards": "Canonical test shards and the change-scoped x86_64 shell sandbox case",
      "arm64-feature": "Native embedded frontend and the change-scoped Linux ARM64 shell sandbox case",
      "quick-checks": "Small synthetic workflow/controller policy fixtures",
      "targeted-tests": "Scoped source, lint and synthetic release isolation checks",
      "observer-e2e": "Both joint API-only Observer contexts",
      "native-budget": "Manually selected API-only Native Work budget checks",
      test: "Pinned legacy release policy fixtures; feature mode is admission only",
      "test-crates": "Pinned legacy release Unit acceptance until source cutover",
      "e2e-crates": "Pinned legacy release E2E acceptance until source cutover",
      "test-ssh": "Pinned legacy release live SSH fixture until source cutover",
      build: "Pinned legacy release native-platform tests until source cutover",
      "tool-event-recorder-e2e": "Pinned legacy recorder coverage; feature runs in its owned native matrix",
    },
  }
  for (const [file, source] of Object.entries(definitions)) {
    if (!/^  pull_request:\s*$/mu.test(source)) continue
    const jobs = source.slice(source.indexOf("\njobs:\n") + 7)
      .split(/(?=^  [a-z][a-z0-9-]*:\n)/mu).filter(Boolean)
    for (const block of jobs) {
      if (!/ubuntu|linux\//iu.test(block)) continue
      const id = block.match(/^  ([a-z][a-z0-9-]*):/u)?.[1]
      const scripts = [...block.matchAll(/(?:node(?: --test)?|bash|python3?) (scripts\/[a-zA-Z0-9_./-]+\.(?:cjs|mjs|js|py|sh))/gu)]
        .map(match => match[1]).filter(name => existsSync(name)).map(name => readFileSync(name, "utf8"))
      const code = [block, ...scripts].join("\n")
      if (!/\bcargo(?: \+[^\s]+)? test\b/u.test(code) &&
          !(/["']cargo["']/u.test(code) && /["']test["']/u.test(code))) continue
      assert.ok(registered[file]?.[id], `Ordinary Linux Rust tests must join the canonical feature executor: ${file}:${id}; consolidate targets or review an explicit scoped exception`)
      if (file === "ci.yml" && ["test-crates", "e2e-crates", "test-ssh"].includes(id)) {
        assert.match(block, /^    if: needs.validation-source.outputs.full == 'true'$/mu)
      }
      if (file === "ci.yml" && id === "build") {
        assert.match(block, /^    if: >-\n      needs.validation-source.outputs.full == 'true' &&\n/mu)
        assert.doesNotMatch(block, /outputs\.feature|base_ref == 'dev'/u)
      }
      if (file === "ci.yml" && id === "feature-shards") {
        assert.equal([...block.matchAll(/run: node scripts\/run-feature-tests\.cjs$/gmu)].length, 1)
        assert.doesNotMatch(block, /cargo test/u)
        const paths = [...block.matchAll(/\bscripts\/[a-zA-Z0-9_./-]+\.(?:cjs|mjs|js|py|sh)/gu)].map(match => match[0])
        const secretServiceFixture = "scripts/run-linux-secret-service-tests.sh"
        assert.ok(paths.every(name => ["scripts/run-feature-tests.cjs", "scripts/frontend-package.cjs", "scripts/install-jiandu-test-plugin.py", shellFixture, secretServiceFixture].includes(name)))
        const nativeKeys = block.split("      - name: Verify the Linux configuration key on GNOME Keyring and KDE Wallet\n")[1]?.split("\n      - ")[0]
        assert.ok(nativeKeys)
        assert.match(nativeKeys, /if: matrix\.shard == 'packages-4'/u)
        assert.match(block, /uses: actions\/checkout@v7\n        with:\n          fetch-depth: 2/u)
        assert.ok(nativeKeys.includes('test "$(git rev-parse "${GITHUB_SHA}^1")" = "$BASE_SHA"'))
        assert.ok(nativeKeys.includes('changed="$(git diff --name-only "$BASE_SHA" "$GITHUB_SHA" --'))
        assert.match(nativeKeys, /default-bamboo-config\.log/u)
        assert.match(nativeKeys, /compiledExecutable\(log, owner, process\.env\.CARGO_TARGET_DIR, "bamboo_config", "lib"\)/u)
        assert.ok(nativeKeys.includes(secretServiceFixture))
      }
      if (file === "ci.yml" && ["feature-shards", "arm64-feature"].includes(id)) {
        const arch = id === "feature-shards" ? "x86_64" : "ARM64"
        const shellStep = block.split(`      - name: Verify native Linux ${arch} project shell\n`)[1]?.split("\n      - ")[0]
        assert.ok(shellStep?.includes("needs.validation-source.outputs.shell_sandbox == 'true'"))
        assert.ok(shellStep.includes(shellFixture))
        assert.equal(block.split(shellFixture).length, 2)
      }
      if (file === "ci.yml" && id === "tool-event-recorder-e2e") {
        assert.match(block, /^    if: needs.validation-source.outputs.full == 'true'$/mu)
      }
    }
  }
  const shell = readFileSync(shellFixture, "utf8")
  assert.match(shell, /-p bamboo-tools --test project_shell -- --ignored --exact/u)
  assert.match(shell, /grep -Fx "test \$case_name \.\.\. ok"/u)
  assert.match(shell, /python3 scripts\/project-shell-sandbox\/verify-server\.py "\$binary"/u)
}

test("all agents share canonical feature tests instead of adding ordinary Linux PR producers", () => {
  const directory = ".github/workflows"
  const definitions = Object.fromEntries(readdirSync(directory).filter(file => /\.ya?ml$/u.test(file))
    .map(file => [file, readFileSync(path.join(directory, file), "utf8")]))
  assertLinuxTestOwnership(definitions)
  const duplicate = "name: New delegated planner acceptance\non:\n  pull_request:\n    branches: [dev]\njobs:\n  planner:\n    runs-on: ubuntu-latest\n    steps:\n      - run: cargo test --locked -p bamboo-agent --test required_child_context_packet\n"
  assert.throws(() => assertLinuxTestOwnership({ ...definitions, "unregistered-planner-acceptance.yml": duplicate }), /must join the canonical feature executor/u)
  const unregistered = workflow + "\n  extra-linux-tests:\n    runs-on: ubuntu-latest\n    steps:\n      - run: cargo test --locked -p bamboo-server --lib\n"
  assert.throws(() => assertLinuxTestOwnership({ ...definitions, "ci.yml": unregistered }), /must join the canonical feature executor/u)

})

function serverCommand(id) {
  const name = id === "test-crates" ? "Test server block" : "Run E2E server block"
  const step = job(id, historical.ci).split(`      - name: ${name}\n`)[1]?.split(/\n      - /u)[0]
  const command = step?.match(/        run: \|\n([\s\S]*)/u)?.[1].replace(/^          /gmu, "")
  assert.ok(command)
  return command
}

function serverCargoFixture(t) {
  const directory = mkdtempSync(path.join(os.tmpdir(), "bamboo-server-cargo-"))
  t.after(() => rmSync(directory, { recursive: true, force: true }))
  const calls = path.join(directory, "calls")
  writeFileSync(path.join(directory, "cargo"), `#!/usr/bin/env node
const fs = require('node:fs')
const args = process.argv.slice(2)
fs.appendFileSync(process.env.CARGO_CALLS, JSON.stringify(args) + '\\n')
const kind = args.includes('--doc') ? 'docs' : args[0] === 'build' ? 'examples' : args.includes('--lib') ? 'library' : 'integration'
process.exit(process.env.TEST_FAIL_KIND === kind ? 17 : 0)
`, { mode: 0o755 })
  return (id, block, failure = "") => {
    writeFileSync(calls, "")
    const result = spawnSync("bash", ["-e", "-o", "pipefail", "-c", serverCommand(id)], {
      encoding: "utf8", env: { ...process.env, PATH: `${directory}:${process.env.PATH}`,
        SERVER_TEST_BLOCK: block, CARGO_CALLS: calls, TEST_FAIL_KIND: failure },
    })
    return { ...result, calls: readFileSync(calls, "utf8").trim().split("\n").filter(Boolean).map(JSON.parse) }
  }
}

legacyTest("server library commands partition every nested namespace by its first matching filter", (t, workflow, job, contributing) => {
  const run = serverCargoFixture(t)
  const names = ["future::unclassified::tests::case", ...serverFilters.map((filter) => `future::${filter}tests::case`)]
  for (const first of serverFilters) for (const second of serverFilters) {
    names.push(`future::${first}nested::${second}tests::case`)
  }
  for (const id of ["test-crates", "e2e-crates"]) {
    const predicates = serverBlocks.slice(0, -1).map((block, index) => {
      const result = run(id, block)
      assert.equal(result.status, 0, result.stderr)
      assert.equal(result.calls.length, 1)
      const args = result.calls[0]
      const separator = args.indexOf("--")
      assert.ok(separator > 0)
      assert.deepEqual(args.slice(0, 5), ["test", "--locked", "--no-fail-fast", "-p", "bamboo-server"])
      assert.equal(args.includes("--all-features"), id === "e2e-crates")
      const include = index < serverFilters.length ? serverFilters[index] : undefined
      assert.deepEqual(args.slice(args.indexOf("--lib") + 1, separator), include ? [include] : [])
      assert.deepEqual(args.slice(separator + 1), serverFilters.slice(0, index).flatMap((filter) => ["--skip", filter]))
      return (name) => (!include || name.includes(include)) && serverFilters.slice(0, index).every((filter) => !name.includes(filter))
    })
    for (const name of names) assert.equal(predicates.filter((predicate) => predicate(name)).length, 1, name)
    assert.equal(run(id, "browser", "library").status, 17)
    const unknown = run(id, "unknown")
    assert.notEqual(unknown.status, 0)
    assert.deepEqual(unknown.calls, [])
  }
})

legacyTest("server Cargo target layout keeps the unfiltered integration tail complete", (t, workflow, job, contributing) => {
  const root = "crates/app/bamboo-server"
  const python = ["python3", "python3.12", "python3.14"].find((candidate) => spawnSync(candidate, ["-c", "import tomllib"]).status === 0)
  assert.ok(python, "Cargo target policy requires Python with tomllib")
  const parsed = spawnSync(python, ["-c", "import json,tomllib; print(json.dumps(tomllib.load(open('crates/app/bamboo-server/Cargo.toml','rb'))))"], { encoding: "utf8" })
  assert.equal(parsed.status, 0, parsed.stderr)
  const manifest = JSON.parse(parsed.stdout)
  assert.notEqual(manifest.package.autotests, false)
  assert.notEqual(manifest.package.autolib, false)
  assert.notEqual(manifest.package.autoexamples, false)
  assert.deepEqual(manifest.lib ?? {}, {})
  assert.deepEqual(manifest.bin ?? [], [])
  assert.deepEqual(manifest.example ?? [], [])
  assert.deepEqual(manifest.bench ?? [], [])
  assert.deepEqual(manifest.test ?? [], [])
  assert.deepEqual(manifest.features.default ?? [], [])
  assert.ok(manifest.features["test-utils"])
  assert.equal(existsSync(path.join(root, "src/main.rs")), false)
  assert.equal(existsSync(path.join(root, "src/bin")), false)
  const entries = readdirSync(path.join(root, "tests"), { withFileTypes: true })
  for (const entry of entries.filter((entry) => entry.isDirectory())) {
    assert.equal(existsSync(path.join(root, "tests", entry.name, "main.rs")), false, "directory targets need an explicit selector review")
  }
  const targets = entries.filter((entry) => entry.isFile() && entry.name.endsWith(".rs")).map((entry) => entry.name.slice(0, -3)).sort()
  assert.ok(targets.includes("env_cache_isolation"))
  const run = serverCargoFixture(t)
  const unit = run("test-crates", "integration")
  assert.equal(unit.status, 0, unit.stderr)
  assert.equal(unit.calls.length, 3)
  const base = ["test", "--locked", "--no-fail-fast", "-p", "bamboo-server"]
  assert.deepEqual(unit.calls[0], [...base, ...targets.filter((name) => name !== "env_cache_isolation").flatMap((name) => ["--test", name])])
  assert.deepEqual(unit.calls[1], ["build", "--locked", "-p", "bamboo-server", "--examples", "--profile", "test"])
  assert.deepEqual(unit.calls[2], [...base, "--doc"])
  const e2e = run("e2e-crates", "integration")
  assert.equal(e2e.status, 0, e2e.stderr)
  assert.deepEqual(e2e.calls, [[...base, "--all-features", "--test", "*"]])
  for (const failure of ["integration", "examples", "docs"]) {
    const failed = run("test-crates", "integration", failure)
    assert.equal(failed.status, 17)
    assert.equal(failed.calls.length, 3, "a failure must not skip the other default target kinds")
  }
  assert.equal(run("e2e-crates", "integration", "integration").status, 17)
})

legacyTest("native summaries reject failed, cancelled, skipped and missing crate results", (_, workflow, job, contributing) => {
  for (const [id, stepName, variables] of [
    ["test", "Require all crate tests and the SSH fixture", ["CRATE_RESULT", "E2E_RESULT", "SSH_RESULT"]],
    ["e2e-test", "Require all E2E crate tests", ["CRATE_RESULT", "SSH_RESULT"]],
  ]) {
    const step = job(id).split(`      - name: ${stepName}\n`)[1]?.split(/\n      - /u)[0]
    assert.ok(step)
    const command = step.match(/        run: \|\n([\s\S]*)/u)?.[1].replace(/^          /gmu, "")
      ?? step.match(/        run: ([^\n]+)/u)?.[1]
    assert.ok(command)
    const results = Object.fromEntries(variables.map((name) => [name, "success"]))
    const run = (overrides = {}) => spawnSync("bash", ["-e", "-o", "pipefail", "-c", command], {
      env: { ...process.env, SOURCE_RESULT: "success", FULL_VALIDATION: "true", FEATURE_VALIDATION: "false",
        LINT_RESULT: "success", MSRV_RESULT: "success", SECURITY_RESULT: "success", DENY_RESULT: "success", DOCS_RESULT: "success",
        ...results, ...overrides }, encoding: "utf8",
    })
    assert.equal(run().status, 0)
    for (const variable of variables) {
      for (const result of ["failure", "cancelled", "skipped", "", "unknown"]) {
        assert.notEqual(run({ [variable]: result }).status, 0, `${id}: ${variable}=${result}`)
      }
    }
  }
})

legacyTest("promotion retains required checks without repeating platform coverage", (_, workflow, job, contributing) => {
  assert.match(job("promotion-source"), /name: Promotion Source\n/u)
  assert.match(job("lint"), /name: Lint\n/u)

  const e2e = job("e2e-test")
  assert.match(e2e, /name: E2E Tests\n/u)
  assert.match(e2e, /test "\$CRATE_RESULT" = success/u)
  assert.match(job("e2e-crates"), /--all-features --lib --tests/u)
  assert.doesNotMatch(e2e, /cargo test/u)
  assert.doesNotMatch(workflow, /cargo test --test e2e_tests --all-features/u)

  const tls = job("tls-fixture-test")
  assert.match(tls, /os: \[macos-latest, windows-latest\]/u)
  assert.match(tls, /if: runner\.os == 'macOS'\n        run: scripts\/run-macos-server-lib-tests\.sh/u)
  assert.match(tls, /if: runner\.os == 'Windows'\n        run: cargo test --locked --no-fail-fast -p bamboo-server --lib server::tls::tests/u)

  const build = job("build")
  assert.match(build, /name: Platform Tests \(\$\{\{ matrix\.os \}\}\)\n/u)
  assert.match(build, /os: \[ubuntu-latest, macos-latest, windows-latest\]/u)
  assert.doesNotMatch(workflow, /cargo build[^\n]*--release/u)
  const sourceStep = build.indexOf("- name: Verify portable Skill source publication")
  const selectedStep = build.indexOf("- name: Verify portable selected Skill source")
  const readToolStep = build.indexOf("- name: Verify portable Skill read Tool")
  const frontendStep = build.indexOf("- name: Verify portable frontend package contract")
  assert.ok(sourceStep >= 0 && selectedStep > sourceStep && frontendStep > selectedStep)
  assert.match(build, /run: cargo test --locked --no-fail-fast -p bamboo-skills progressive::source_tests -- --test-threads=1\n/u)
  assert.match(build, /run: cargo test --locked --no-fail-fast -p bamboo-skills progressive::read_tests -- --test-threads=1\n/u)
  assert.equal((workflow.match(/progressive::read_tests/gu) || []).length, 1)
  assert.ok(readToolStep > selectedStep && readToolStep < frontendStep)
  assert.match(build, /run: cargo test --locked --no-fail-fast -p bamboo-server-tools skill_runtime::catalog_tests -- --test-threads=1\n/u)
  assert.equal((workflow.match(/skill_runtime::catalog_tests/gu) || []).length, 1)
  assert.doesNotMatch(job("test"), /Verify portable Skill read Tool/u)

  assert.match(
    build,
    /- name: Test frontend artifact and release policies\n        if: runner\.os != 'Linux'\n        run: node --test scripts\/lotus-next-artifact.test.cjs scripts\/release-frontend-policy.test.cjs\n/u,
  )
  assert.match(
    build,
    /- name: Verify portable frontend package contract\n        if: runner\.os != 'Linux'\n        run: cargo test --locked --no-fail-fast -p bamboo-server --test frontend_build_contract\n/u,
  )
})

legacyTest("all-feature E2E crates retain the workspace stack and required summary", (_, workflow, job, contributing) => {
  assert.match(workflow, /^  RUST_MIN_STACK: "8388608"$/mu)
  assert.match(job("e2e-crates"), /--all-features --lib --tests/u)
  assert.match(job("e2e-test"), /needs: \[validation-source, feature-tests, native-feature-tests, browser-runtime-tests, lint, msrv, security, deny, docs, feature-codeql, frontend-inventory, e2e-crates, test-ssh\]/u)
  assert.match(job("e2e-test"), /always\(\) && !cancelled\(\)/u)
})

test("feature images keep the pinned deny action and live SSH build", () => {
  const deny = job("deny")
  assert.match(deny, /repository: EmbarkStudios\/cargo-deny-action\n +ref: bb119f768ea239e765aeaef5769558d4f21213aa /u)
  assert.match(deny, /path: \.ci\/cargo-deny[\s\S]+bash scripts\/ci-base-image.sh[\s\S]+uses: \.\/\.ci\/cargo-deny\n +with:\n +command: check/u)
  assert.doesNotMatch(deny, /continue-on-error|uses: EmbarkStudios/u)
  const runner = readFileSync("scripts/run-russh-live.sh", "utf8")
  assert.match(runner, /ci-base-image\.sh.+\n.*docker build --pull .+--file ".+\/Dockerfile" "\$\{fixture_dir\}"/u)
})

test("feature images change only the registry of an available digest-pinned base", {
  skip: process.platform === "win32" && "the Docker runner requires a POSIX shell",
}, t => {
  const dir = mkdtempSync(path.join(os.tmpdir(), "bamboo-ci-image-"))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const file = path.join(dir, "Dockerfile")
  writeFileSync(path.join(dir, "docker"), [
    "#!/bin/sh",
    'echo "$*" >> "$LOG"',
    'echo "docker output"',
    'if [ "$AVAILABLE" = "cached" ]; then test "$1" = image || test "$1" = buildx; else test "$1" = "$AVAILABLE"; fi',
  ].join("\n"), { mode: 0o755 })
  const log = path.join(dir, "calls")
  function prepare(source, available) {
    writeFileSync(file, source)
    writeFileSync(log, "")
    const result = spawnSync("bash", ["scripts/ci-base-image.sh", file], {
      encoding: "utf8",
      env: { ...process.env, PATH: dir + path.delimiter + process.env.PATH, AVAILABLE: available, LOG: log },
    })
    assert.equal(readFileSync(file, "utf8"), source)
    return result
  }

  for (const base of [
    readFileSync("crates/app/bamboo-broker/tests/fixtures/russh/Dockerfile", "utf8").split("\n")[0],
    "FROM rust:1.85.0-alpine3.20@sha256:f0cef6c65992995b1c7816cb667de95799852e3fbed9d06f95855cbc512a0fd0",
  ]) {
    const mirror = base.replace("FROM ", "mirror.gcr.io/library/")
    const rest = "\nRUN echo 'FROM alpine:latest'\n"
    for (const available of ["pull", "cached", "image", "none"]) {
      const result = prepare(base + rest, available)
      assert.equal(result.status, 0, result.stderr)
      assert.equal(result.stdout, (["pull", "cached"].includes(available) ? "FROM " + mirror : base) + rest)
      assert.equal(readFileSync(log, "utf8"), "pull --quiet " + mirror + "\n" +
        (available === "pull" ? "" : "image inspect " + mirror + "\n") +
        (["cached", "image"].includes(available) ? "buildx imagetools inspect --raw " + mirror + "\n" : ""))
    }
  }
  for (const invalid of ["FROM rust:latest", "FROM alpine:3@sha256:1234", "FROM other/image:1@sha256:" + "a".repeat(64)]) {
    const result = prepare(invalid + "\n", "pull")
    assert.notEqual(result.status, 0)
    assert.equal(result.stdout, "")
    assert.equal(readFileSync(log, "utf8"), "")
  }
})

test("the required Security Audit uses a fresh installer and still denies warnings", () => {
  const audit = job("security")
  assert.match(audit, /^    name: Security Audit$/mu)
  assert.match(audit, /^    runs-on: ubuntu-latest$/mu)
  assert.doesNotMatch(audit, /uses: .*cache|continue-on-error:/u)
  assert.match(audit, /run: bash scripts\/install-cargo-audit\.sh\n\n      - name: Run security audit\n/u)
  assert.match(audit, /^        run: cargo audit --deny warnings$/mu)
  assert.match(job("test"), /SECURITY_RESULT: \$\{\{ needs\.security\.result \}\}/u)
  assert.match(job("test"), /for key in [^\n]* SECURITY_RESULT [^\n]*; do\n +test "\$\{!key\}" = success/u)
})

test("cargo-audit installer verifies the archive and exports only a working pinned tool", {
  skip: process.platform === "win32" && "the audit installer requires a POSIX shell",
}, () => {
  const temporary = mkdtempSync(path.join(os.tmpdir(), "bamboo-audit-installer-"))
  try {
    const production = readFileSync("scripts/install-cargo-audit.sh", "utf8")
    const version = production.match(/^readonly version=(\d+\.\d+\.\d+)$/mu)[1]
    const digest = production.match(/^readonly archive_sha256=([0-9a-f]{64})$/mu)[1]
    const asset = `cargo-audit-x86_64-unknown-linux-musl-v${version}`
    const fixture = path.join(temporary, asset)
    const bin = path.join(temporary, "bin")
    mkdirSync(fixture)
    mkdirSync(bin)
    const shellCommand = (file, commands) => {
      writeFileSync(file, `#!/bin/bash\nset -euo pipefail\n${commands}\n`, { mode: 0o700 })
    }

    shellCommand(path.join(fixture, "cargo-audit"), [
      'test "$*" = "--version"',
      'echo prebuilt >> "$AUDIT_TEST_TRACE"',
      'echo "cargo-audit $AUDIT_TEST_PREBUILT_VERSION"',
    ].join("\n"))
    const archive = path.join(temporary, `${asset}.tgz`)
    const packed = spawnSync("tar", ["-czf", archive, "-C", temporary, asset], { encoding: "utf8" })
    assert.equal(packed.status, 0, packed.stderr)
    const fixtureDigest = createHash("sha256").update(readFileSync(archive)).digest("hex")
    const installer = path.join(temporary, "install.sh")

    shellCommand(path.join(bin, "uname"), 'echo "$AUDIT_TEST_PLATFORM"')
    shellCommand(path.join(bin, "curl"), [
      'echo download >> "$AUDIT_TEST_TRACE"',
      'if [[ "$AUDIT_TEST_DOWNLOAD" == missing ]]; then exit 22; fi',
      'while [[ "$1" != --output ]]; do shift; done',
      'cp "$AUDIT_TEST_ARCHIVE" "$2"',
    ].join("\n"))
    shellCommand(path.join(bin, "cargo"), [
      'echo source >> "$AUDIT_TEST_TRACE"',
      `test "$*" = "install cargo-audit --version ${version} --locked --root $CARGO_HOME"`,
      'if [[ "$AUDIT_TEST_SOURCE" == failed ]]; then exit 42; fi',
      'mkdir -p "$CARGO_HOME/bin"',
      "cat > \"$CARGO_HOME/bin/cargo-audit\" <<'AUDITOR'",
      "#!/bin/bash",
      'test "$*" = "--version" || exit 1',
      'echo source-version >> "$AUDIT_TEST_TRACE"',
      'echo "cargo-audit $AUDIT_TEST_SOURCE_VERSION"',
      "AUDITOR",
      'chmod +x "$CARGO_HOME/bin/cargo-audit"',
    ].join("\n"))

    const cases = [
      { name: "verified", trace: "download\nprebuilt\n" },
      { name: "bad digest", pin: digest, trace: "download\nsource\nsource-version\n" },
      { name: "wrong version", prebuilt: "0.0.0", trace: "download\nprebuilt\nsource\nsource-version\n" },
      { name: "unavailable", download: "missing", trace: "download\nsource\nsource-version\n" },
      { name: "unsupported", platform: "Linux aarch64", trace: "source\nsource-version\n" },
      { name: "source failed", download: "missing", source: "failed", status: 42, trace: "download\nsource\n" },
      { name: "wrong source version", download: "missing", sourceVersion: "0.0.0", status: 1, trace: "download\nsource\nsource-version\n" },
    ]
    for (const fixtureCase of cases) {
      const trace = path.join(temporary, "trace")
      const githubEnv = path.join(temporary, "github-env")
      writeFileSync(trace, "")
      writeFileSync(githubEnv, "")
      // Exercise the real checksum and tar commands against a local archive.
      writeFileSync(installer, production.replace(digest, fixtureCase.pin ?? fixtureDigest))
      const run = spawnSync("bash", [installer], {
        env: {
          ...process.env,
          PATH: `${bin}${path.delimiter}${process.env.PATH}`,
          RUNNER_TEMP: temporary,
          GITHUB_ENV: githubEnv,
          AUDIT_TEST_TRACE: trace,
          AUDIT_TEST_PLATFORM: fixtureCase.platform ?? "Linux x86_64",
          AUDIT_TEST_ARCHIVE: archive,
          AUDIT_TEST_DOWNLOAD: fixtureCase.download ?? "available",
          AUDIT_TEST_SOURCE: fixtureCase.source ?? "successful",
          AUDIT_TEST_PREBUILT_VERSION: fixtureCase.prebuilt ?? version,
          AUDIT_TEST_SOURCE_VERSION: fixtureCase.sourceVersion ?? version,
        },
        encoding: "utf8",
      })
      assert.equal(run.status, fixtureCase.status ?? 0, `${fixtureCase.name}\n${run.stdout}\n${run.stderr}`)
      assert.equal(readFileSync(trace, "utf8"), fixtureCase.trace, fixtureCase.name)
      const exported = readFileSync(githubEnv, "utf8")
      if (fixtureCase.status) {
        assert.equal(exported, "", fixtureCase.name)
      } else {
        const home = exported.match(/^CARGO_HOME=(.+)\n$/u)?.[1]
        assert.ok(home && path.dirname(home) === temporary, fixtureCase.name)
        assert.ok(existsSync(path.join(home, "bin", "cargo-audit")), fixtureCase.name)
      }
    }
  } finally {
    rmSync(temporary, { recursive: true, force: true })
  }
})

legacyTest("ordinary PR caches remain reusable and frozen validation restores without saving", (_, workflow, job, contributing) => {
  assert.ok(job("test").includes(cacheSaveIf(
    "github.event_name == 'push' || (github.event_name == 'pull_request' && github.base_ref == 'dev')",
  )))
  for (const id of [
    "msrv",
    "tls-fixture-test",
    "tool-event-recorder-e2e",
    "e2e-crates",
    "test-crates",
    "test-ssh",
    "lint",
    "docs",
    "security",
  ]) {
    assert.ok(
      job(id).includes(cacheSaveIf("github.event_name == 'push' && github.ref == 'refs/heads/main'")),
      `${id} must restore but not write PR-scoped caches`,
    )
  }
  assert.match(job("build"), /save-if: .*github\.base_ref == 'main'/u)
  assert.doesNotMatch(workflow, /cache-on-failure: true/u)
})

legacyTest("legacy release jobs retain explicit full-validation selection", (_, workflow, job, contributing) => {
  for (const id of [
    "msrv",
    "tls-fixture-test",
    "tool-event-recorder-e2e",
    "e2e-test",
    "lint",
    "docs",
    "security",
    "deny",
  ]) {
    assert.ok(job(id).includes("needs.validation-source.outputs.full == 'true'"), `${id} must be comprehensive-only`)
  }
})

legacyTest("main promotion and manual native platform test policy stays intact", (_, workflow, job, contributing) => {
  const promotion = job("promotion-source")
  assert.match(promotion, /github\.base_ref == 'main'/u)
  assert.match(promotion, /HEAD_REF.*github\.head_ref/u)

  const build = job("build")
  assert.match(build, /github\.event_name == 'workflow_dispatch'/u)
  assert.match(build, /github\.base_ref == 'main'/u)
  assert.match(build, /startsWith\(github\.head_ref, 'release\/'\)/u)
  assert.match(build, /os: \[ubuntu-latest, macos-latest, windows-latest\]/u)
})

test("Bamboo workflows are CI and publication entrypoints", () => {
  const expected = [
    "bamboo-review.yml",
    "ci.yml",
    "docker-publish.yml",
    "docs.yml",
    "publish-crate.yml",
    "publish-desktop-browser.yml",
    "publish-executable-downloads.yml",
    "publish-npm.yml",
    "publish-plugins.yml",
    "recover-crate-2026-12-15.yml",
    "recover-crate-2026-12-20.yml",
    "recover-crate-2026-12-22.yml",
    "recover-crate-2026-12-23.yml",
    "recover-crate-2026-12-24.yml",
    "recover-crate-2026-12-25.yml",
    "recover-crate-2026-12-26.yml",
    "recover-crate-2026-12-27.yml",
    "recover-crate-2026-12-29.yml",
    "recover-crate-2026-12-30.yml",
    "recover-crate-2026-12-31.yml",
    "recover-crate-2026-12-32.yml",
    "recover-crate-2026-12-33.yml",
  ]
  const actual = readdirSync(".github/workflows").filter(file => /\.ya?ml$/u.test(file)).sort()
  assert.deepEqual(actual, expected)
})

const promotionScript = () => {
  const block = job("promotion-source", historical.ci).match(/        run: \|\n([\s\S]*)$/u)
  assert.ok(block, "source proof must stay inline before any checkout")
  return block[1].split("\n").map((line) => line.replace(/^          /u, "")).join("\n")
}

legacyTest("frozen promotion bootstrap is read-only and leaves merge-tree validation intact", (_, workflow, job, contributing) => {
  const promotion = job("promotion-source")
  assert.match(promotion, /permissions:\n      contents: read\n/u)
  assert.equal((promotion.match(/^      - /gmu) || []).length, 1)
  assert.doesNotMatch(promotion, /uses:|environment:|continue-on-error:|contents: write|pull_request_target/u)
  for (const binding of [
    "GH_TOKEN: ${{ github.token }}",
    "HEAD_REF: ${{ github.head_ref }}",
    "HEAD_SHA: ${{ github.event.pull_request.head.sha }}",
    "HEAD_REPOSITORY: ${{ github.event.pull_request.head.repo.full_name }}",
  ]) assert.ok(promotion.includes(binding), `missing event binding: ${binding}`)
  const bootstrap = promotionScript()
  assert.doesNotMatch(bootstrap.replace(/^#.*$/gmu, ""), /\$\{\{|subprocess|eval\(|exec\(|checkout|https?:\/\/(?!api\.github\.com\/)/u)
  assert.match(bootstrap, /class NoRedirect\(urllib\.request\.HTTPRedirectHandler\):/u)
  assert.match(bootstrap, /urllib\.request\.build_opener\(NoRedirect\(\)\)/u)
  assert.match(bootstrap, /opener\.open\(request, timeout=30\)/u)
  // No source checkout is pinned over the PR's synthetic merge result.
  for (const id of ["test", "test-crates", "e2e-crates", "test-ssh", "lint", "build"]) {
    assert.match(job(id), /- uses: actions\/checkout@v7\n(?:        if: github.event_name != 'push'\n)?/u)
  }
  for (const context of ["Promotion Source", "Test", "Lint", "E2E Tests", "Platform Tests (${{ matrix.os }})"]) {
    assert.ok(workflow.includes(`name: ${context}\n`), `retain required context: ${context}`)
  }
  assert.match(contributing, /dev → release\/<40-character-cut-SHA> → main/u)
  assert.match(contributing, /freshly read its actual current HEAD immediately before/u)
  assert.match(contributing, /UTC timestamp, full lowercase\n   40-character SHA, tree SHA, fresh branch-read receipt/u)
  assert.match(contributing, /Static CI cannot prove the historical timing/u)
  assert.doesNotMatch(contributing, /it need not be\s+the current tip/u)
  assert.match(contributing, /do not squash or rebase/u)
  assert.match(contributing, /original fix head `F` within the recorded release scope/u)
  assert.match(contributing, /integration head `U` containing both\n   `F` and the current protected `dev` head/u)
  assert.match(contributing, /exact `F` → `U` → accepted-`dev` ancestry/u)
  assert.match(contributing, /Bind both receipts to their respective\n   SHA\/tree/u)
  assert.match(contributing, /branch to the recorded original fix head `F`; never substitute `U`/u)
  assert.match(contributing, /dev merge result for recorded `F`\. Review must reject any other repair target/u)
  assert.match(contributing, /Pending or failing release-source or required integration checks block this/u)
  assert.match(contributing, /Only if existing branch rules cannot preserve exact\n   `F` ancestry, or the necessary repair cannot stay within the recorded scope/u)
  assert.match(contributing, /this gate alone cannot\n   authorize `U` as the release target/u)
  assert.match(contributing, /Release source and version tags are immutable/u)
  assert.match(contributing, /known pending frontend consumer awaits its immutable producer/u)
  assert.match(contributing, /Do not describe this known dependency as an unexpected fix/u)
  assert.match(contributing, /separate `F` release-source and `U` protected-dev integration procedure/u)
  assert.match(contributing, /independent Code and Security review and run affected local tests on that\n   exact `F`/u)
  assert.match(contributing, /Run the complete release suite and Linux\/macOS\/Windows matrix on the final\n   release PR before promotion/u)
  for (const source of [contributing, historical.gitflowLegacy]) {
    assert.match(source, /manual full CI on `F`[\s\S]*?optional diagnosis,[\s\S]*?not a second mandatory\s+full run/u)
  }
  assert.match(contributing, /This exception changes ordering only, not gates,\n   protection, publication authority or the `Promotion Source` contract/u)
})

test("source documentation admission verifies the PR merge before docs-only routing", () => {
  const validation = job("validation-source")
  const admission = validation.indexOf("- name: Check source documentation admission")
  const routing = validation.indexOf("- name: Classify the tested changes")
  assert.ok(admission >= 0 && routing > admission)
  const step = validation.slice(admission, routing)
  assert.match(step, /if: github\.event_name == 'pull_request'/u)
  assert.match(step, /python3 -B scripts\/test_check_source_documentation\.py/u)
  assert.match(step, /python3 -B scripts\/check_source_documentation\.py "\$PR_BASE_SHA" "\$GITHUB_SHA" --pr-head "\$PR_HEAD_SHA"/u)
})

test("frozen promotion proves exact ancestry, accepts dev advancement, and rejects missing or changed proof", () => {
  const directory = mkdtempSync(path.join(os.tmpdir(), "bamboo-frozen-promotion-"))
  const git = (...args) => {
    const result = spawnSync("git", args, { cwd: directory, encoding: "utf8" })
    assert.equal(result.status, 0, result.stderr)
    return result.stdout.trim()
  }
  let sequence = 0
  const commit = (label, file = `${++sequence}.txt`) => {
    writeFileSync(path.join(directory, file), `${label}\n`)
    git("add", ".")
    git("commit", "--quiet", "-m", label)
    return git("rev-parse", "HEAD")
  }
  try {
    git("init", "--quiet")
    git("config", "user.name", "ci-policy")
    git("config", "user.email", "ci-policy@example.invalid")
    commit("root")
    const cut = commit("accepted cut")
    git("switch", "--quiet", "-c", "dev")
    const featureFile = "unrelated-dev-feature.txt"
    const feature = commit("unrelated ongoing development", featureFile)
    git("branch", `release/${cut}`, cut)
    git("switch", "--quiet", "-c", "original-release-fix", cut)
    const fixFile = "bounded-release-fix.txt"
    const fix = commit("bounded release fix", fixFile)
    const pending = commit("not yet backmerged")
    const isAncestor = (source, target) => {
      const result = spawnSync("git", ["merge-base", "--is-ancestor", source, target], {
        cwd: directory, encoding: "utf8",
      })
      assert.ok([0, 1].includes(result.status), result.stderr)
      return result.status === 0
    }
    assert.equal(isAncestor(feature, fix), false, "original F is not up to date with dev D1")
    git("switch", "--quiet", "-c", "strict-dev-integration", feature)
    git("merge", "--quiet", "--no-ff", "-m", "integration U preserves dev D1 and original F", fix)
    const integration = git("rev-parse", "HEAD")
    assert.equal(isAncestor(feature, integration), true, "U contains current dev for strict checks")
    assert.equal(isAncestor(fix, integration), true, "U preserves exact original F ancestry")
    git("switch", "--quiet", "dev")
    // Model only the strict up-to-date ancestry prerequisite. This local merge
    // does not claim live protected admission or actual review/check receipts.
    assert.equal(isAncestor(git("rev-parse", "dev"), integration), true)
    git("merge", "--quiet", "--no-ff", "-m", "model normal admission of reviewed U", integration)
    const reviewed = git("rev-parse", "HEAD")
    const advanced = commit("later dev work")

    // Equal patches/trees do not substitute for the original F's ancestry.
    git("switch", "--quiet", "-c", "cherry-pick-counterexample", feature)
    git("cherry-pick", "--quiet", fix)
    const cherryPicked = git("rev-parse", "HEAD")
    git("switch", "--quiet", "-c", "squash-counterexample", feature)
    git("merge", "--quiet", "--squash", fix)
    git("commit", "--quiet", "-m", "squashed fix counterexample")
    const squashed = git("rev-parse", "HEAD")
    for (const replacement of [cherryPicked, squashed]) {
      assert.equal(isAncestor(fix, replacement), false)
      assert.equal(git("rev-parse", `${replacement}^{tree}`), git("rev-parse", `${integration}^{tree}`))
    }

    // This models the documented review contract, not a new production gate.
    // F's release-source receipt and U's integration receipt are separate.
    const sourceReceipt = { sha: fix, tree: git("rev-parse", `${fix}^{tree}`) }
    const integrationReceipt = { sha: integration, tree: git("rev-parse", `${integration}^{tree}`), acceptedDev: reviewed }
    const requireRecordedRepairTarget = (target) => {
      assert.equal(target, sourceReceipt.sha, "review must require the recorded original fix head F")
      assert.equal(git("rev-parse", `${target}^{tree}`), sourceReceipt.tree)
      assert.equal(git("rev-parse", `${integrationReceipt.sha}^{tree}`), integrationReceipt.tree)
      assert.equal(isAncestor(cut, target), true)
      assert.equal(isAncestor(feature, integrationReceipt.sha), true)
      assert.equal(isAncestor(target, integrationReceipt.sha), true)
      assert.equal(isAncestor(integrationReceipt.sha, integrationReceipt.acceptedDev), true)
    }
    requireRecordedRepairTarget(fix)
    for (const wrongTarget of [integration, reviewed, cherryPicked, squashed, pending]) {
      assert.throws(() => requireRecordedRepairTarget(wrongTarget), /recorded original fix head F/u)
    }
    git("switch", "--quiet", `release/${cut}`)
    git("merge", "--quiet", "--ff-only", fix)
    assert.equal(git("rev-parse", "HEAD"), fix, "release advances only to original F")
    assert.equal(isAncestor(feature, fix), false, "unrelated D1 stays outside the frozen release")
    assert.equal(git("ls-tree", "--name-only", fix).split("\n").includes(featureFile), false)
    assert.equal(git("ls-tree", "--name-only", integration).split("\n").includes(featureFile), true)
    assert.equal(isAncestor(fix, advanced), true, "later dev advancement retains accepted F")
    git("switch", "--quiet", "dev")

    const bootstrap = promotionScript().match(/^python3 - <<'PYTHON'\n([\s\S]*)\nPYTHON\s*$/u)?.[1]
    assert.ok(bootstrap, "extract the exact production Python bootstrap")
    writeFileSync(path.join(directory, "bootstrap.py"), bootstrap)
    // Execute the production bootstrap unchanged. Only the HTTPS transport is
    // replaced; comparison results come from this real temporary Git DAG.
    const fixtureProgram = String.raw`
import io
import json
import os
import re
import runpy
import subprocess
import urllib.error
import urllib.parse
import urllib.request

with open("fixture.json") as stream:
    fixture = json.load(stream)
counts = {"release": 0, "dev": 0, "compare": 0}

def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()

class FixtureOpener:
    def open(self, request, timeout):
        assert timeout == 30
        assert request.get_method() == "GET"
        assert request.get_header("Authorization") == "Bearer fixture-read-only"
        prefix = "https://api.github.com/repos/bigduu/Bamboo-agent/"
        assert request.full_url.startswith(prefix), request.full_url
        route = request.full_url.removeprefix(prefix)
        if fixture.get("apiFailure"):
            raise urllib.error.HTTPError(request.full_url, 403, "fixture denied", {}, None)
        if fixture.get("redirect"):
            raise urllib.error.HTTPError(request.full_url, 302, "fixture redirect", {"Location": "https://invalid.example/"}, None)
        if route.startswith("branches/"):
            name = urllib.parse.unquote(route.removeprefix("branches/"))
            key = "dev" if name == "dev" else "release"
            if key == "release":
                assert re.fullmatch(r"branches/release%2F[0-9a-f]{40}", route)
            index = counts[key]
            counts[key] += 1
            sha = fixture[key][min(index, len(fixture[key]) - 1)]
            data = {"name": name, "commit": {"sha": sha}, "protected": True}
            if key == "dev":
                protections = fixture.get("protected", [True, True])
                data["protected"] = protections[min(index, len(protections) - 1)]
            data.update(fixture.get(key + "Metadata", {}))
        else:
            match = re.fullmatch(r"compare/([0-9a-f]{40})\.\.\.([0-9a-f]{40})", route)
            assert match, route
            source, target = match.groups()
            counts["compare"] += 1
            merge_base = git("merge-base", source, target)
            status = "identical" if source == target else "ahead" if merge_base == source else "behind" if merge_base == target else "diverged"
            data = {"status": status, "base_commit": {"sha": source}, "merge_base_commit": {"sha": merge_base}}
            data.update(fixture.get("comparison", {}))
        return io.BytesIO(json.dumps(data).encode())

def build_opener(*handlers):
    assert len(handlers) == 1
    handler = handlers[0]
    assert isinstance(handler, urllib.request.HTTPRedirectHandler)
    assert type(handler) is not urllib.request.HTTPRedirectHandler
    assert handler.redirect_request(None, None, 302, "redirect", {}, "https://invalid.example/") is None
    return FixtureOpener()

urllib.request.build_opener = build_opener
runpy.run_path("bootstrap.py", run_name="__main__")
assert counts == fixture.get("counts", {"release": 2, "dev": 2, "compare": 2}), counts
`
    const run = ({ env = {}, ...fixture } = {}) => {
      writeFileSync(path.join(directory, "fixture.json"), JSON.stringify({
        release: [fix, fix], dev: [reviewed, reviewed], ...fixture,
      }))
      return spawnSync("python3", ["-c", fixtureProgram], {
        cwd: directory, encoding: "utf8", env: { ...process.env,
          GITHUB_REPOSITORY: "bigduu/Bamboo-agent", GH_TOKEN: "fixture-read-only",
          HEAD_REPOSITORY: "bigduu/Bamboo-agent", HEAD_REF: `release/${cut}`, HEAD_SHA: fix,
          ...env,
        },
      })
    }
    for (const [name, fixture] of [
      ["original F admitted through strict-compatible U excludes unrelated dev work", {}],
      ["original cut remains accepted after dev advances", { release: [cut, cut], env: { HEAD_SHA: cut } }],
      ["recorded early cut remains valid while a known consumer F awaits admission and dev progresses", { release: [cut, cut], dev: [feature, feature], env: { HEAD_SHA: cut } }],
      ["later dev tip", { dev: [advanced, advanced] }],
      ["API origin cannot be changed by environment", { env: { GITHUB_API_URL: "https://invalid.example" } }],
      ["dev advances between metadata reads", { dev: [reviewed, advanced], counts: { release: 2, dev: 2, compare: 3 } }],
      ["dev and release head may initially be identical", { dev: [fix, fix] }],
    ]) {
      const result = run(fixture)
      assert.equal(result.status, 0, `${name}: ${result.stderr}`)
      assert.match(result.stdout, /Accepted frozen release/u)
    }
    // U also passes the ancestry-only controller after admission. It remains
    // an invalid repair target under the separately required review contract;
    // never present this scope decision as an automatic controller guarantee.
    const integrationAsRelease = run({ release: [integration, integration], env: { HEAD_SHA: integration } })
    assert.equal(integrationAsRelease.status, 0, integrationAsRelease.stderr)
    assert.throws(() => requireRecordedRepairTarget(integration), /recorded original fix head F/u)

    for (const [name, fixture] of [
      ["original F not yet admitted through U", { dev: [feature, feature] }],
      ["cherry-picked equivalent lacks original F ancestry", { dev: [cherryPicked, cherryPicked] }],
      ["squashed equivalent lacks original F ancestry", { dev: [squashed, squashed] }],
      ["fork", { env: { HEAD_REPOSITORY: "someone/Bamboo-agent" } }],
      ["unexpected target repository", { env: { GITHUB_REPOSITORY: "someone/Bamboo-agent", HEAD_REPOSITORY: "someone/Bamboo-agent" } }],
      ["direct dev", { env: { HEAD_REF: "dev" } }],
      ["malformed cut", { env: { HEAD_REF: "release/latest" } }],
      ["short cut", { env: { HEAD_REF: `release/${cut.slice(0, 12)}` } }],
      ["uppercase cut", { env: { HEAD_REF: `release/${cut.toUpperCase()}` } }],
      ["wrong cut ancestor", { env: { HEAD_REF: `release/${feature}` } }],
      ["missing head", { env: { HEAD_SHA: "" } }],
      ["missing token", { env: { GH_TOKEN: "" } }],
      ["release head mismatches PR event", { release: [pending, pending] }],
      ["release moves during proof", { release: [fix, pending] }],
      ["unbackmerged release commit", { release: [pending, pending], env: { HEAD_SHA: pending } }],
      ["dev rewrites to history that excludes the release fix", { dev: [reviewed, feature], counts: { release: 2, dev: 2, compare: 3 } }],
      ["dev rewrites even though the release head remains an ancestor", { dev: [reviewed, pending], counts: { release: 2, dev: 2, compare: 3 } }],
      ["dev initially unprotected", { protected: [false, false] }],
      ["dev loses protection during proof", { protected: [true, false] }],
      ["truthy protection is insufficient", { protected: ["true", "true"] }],
      ["missing dev protection", { devMetadata: { protected: null } }],
      ["branch identity mismatch", { releaseMetadata: { name: "dev" } }],
      ["invalid branch SHA", { devMetadata: { commit: { sha: "dev" } } }],
      ["missing ancestry identity", { comparison: { merge_base_commit: {} } }],
      ["wrong base identity", { comparison: { base_commit: { sha: pending } } }],
      ["unproven ancestry status", { comparison: { status: "unknown" } }],
      ["API failure", { apiFailure: true }],
      ["API redirect", { redirect: true }],
    ]) {
      const result = run(fixture)
      assert.notEqual(result.status, 0, `reject ${name}: ${result.stdout}`)
      assert.doesNotMatch(result.stdout, /Accepted frozen release/u, name)
      assert.doesNotMatch(result.stderr, /fixture-read-only/u, "do not expose the credential on failure")
    }
  } finally {
    rmSync(directory, { recursive: true, force: true })
  }
})

test("this frozen batch cannot save cache on source, integration, promotion or main push", () => {
  const docs = readFileSync(".github/workflows/docs.yml", "utf8")
  assert.doesNotMatch(docs, /rust-cache|cargo doc/u)
  const header = frozenCacheWriteHeader.join("\n")
  const expression = frozenCacheWriteHeader.slice(1).join("\n").trim().slice(3, -2)
  const cutRef = "release/da348a63f1d019a22df547c78575c500b6b1294e"
  const anchor = "dbafb74522794012fc8f0a61e761817b3913989a"
  const context = ({ event = "workflow_dispatch", ref = "", head = "", base = "", before = "", message = "" }) => ({
    event_name: event, ref, head_ref: head, base_ref: base,
    event: { before, head_commit: { message } },
  })
  const cases = [
    ["original source", context({ ref: "refs/heads/bamboo/release/da348-cache-readonly" }), false],
    ["fixed release source", context({ ref: `refs/heads/${cutRef}` }), false],
    ["dev integration", context({ event: "pull_request", ref: "refs/pull/2037/merge", head: "bamboo/release/da348-main-ancestry", base: "dev" }), false],
    ["main promotion", context({ event: "pull_request", ref: "refs/pull/2036/merge", head: cutRef, base: "main" }), false],
    ["first promotion push", context({ event: "push", ref: "refs/heads/main", before: anchor }), false],
    ["identified later promotion push", context({ event: "push", ref: "refs/heads/main", before: "changed-base", message: `Merge pull request #2036 from bigduu/${cutRef}` }), false],
    ["batch backmerge", context({ event: "pull_request", head: "bamboo/release/da348-main-backmerge", base: "dev" }), false],
    ["case-insensitive branch function", context({ ref: "refs/heads/BAMBOO/RELEASE/DA348-SOURCE" }), false],
    ["other source", context({ ref: "refs/heads/bamboo/release/other-source" }), true],
    ["similar unrelated prefix", context({ ref: "refs/heads/bamboo/release/da348x-source" }), true],
    ["ordinary dev PR", context({ event: "pull_request", head: "feature/example", base: "dev" }), true],
    ["other release PR", context({ event: "pull_request", head: "release/another-cut", base: "main" }), true],
    ["later unrelated main push", context({ event: "push", ref: "refs/heads/main", before: "other-base", message: "ordinary merge" }), true],
  ]
  const evaluate = (value, github, allowed) => runInNewContext(value, {
    github, env: { BAMBOO_RELEASE_CACHE_WRITE_ALLOWED: String(allowed) },
    startsWith: (text, prefix) => String(text).toLowerCase().startsWith(prefix.toLowerCase()),
    contains: (text, part) => String(text).toLowerCase().includes(part.toLowerCase()),
  }, { timeout: 1000 })
  const actualHeader = workflow.match(/^  BAMBOO_RELEASE_CACHE_WRITE_ALLOWED: >-\n((?:    .*\n)+)/mu)
  const actualExpression = actualHeader ? actualHeader[1].trim().slice(3, -2) : "true"
  const steps = workflow.split(/\n      - /u).filter((step) => step.includes("uses: swatinem/rust-cache@v2"))
  assert.equal(steps.length, 9, "check every Cargo cache action")
  for (const step of steps) {
    const saveExpression = cacheSaveExpression(step)
    if (saveExpression === "false") continue
    for (const [name, github, expected] of cases) {
      const allowed = evaluate(actualExpression, github, true)
      if (!expected) assert.equal(evaluate(saveExpression, github, allowed), false, `${name} must not save cache`)
    }
    assert.ok(saveExpression.includes("env.BAMBOO_RELEASE_CACHE_WRITE_ALLOWED == 'true'"))
  }
  assert.equal(workflow.split(header).length, 2, "one shared batch predicate must govern each workflow")
  for (const [name, github, expected] of cases) assert.equal(evaluate(expression, github, true), expected, name)
  const publisher = readFileSync(".github/workflows/publish-crate.yml", "utf8")
  const nativePublisher = publisher.split('  executables:\n')[1].split('  publish-executables:\n')[0]
  assert.match(nativePublisher, /uses: Swatinem\/rust-cache@[0-9a-f]{40}/u)
  assert.match(nativePublisher, /cache-workspace-crates: false/u)
  assert.match(nativePublisher, /save-if: \$\{\{ steps\.cache_policy\.outputs\.save == 'true' \}\}/u)
  assert.doesNotMatch(publisher.replace(nativePublisher, ''), /(?:[Ss]watinem\/rust-cache|actions\/cache)@|\bcache-to:/u)
})

test("feature cache writes use trusted dev sources and one writer per critical graph", () => {
  const rule = workflow.match(/^  BAMBOO_FEATURE_CACHE_WRITE_ALLOWED: >-\n    \$\{\{ ([\s\S]+?) \}\}$/mu)[1]
  const repository = "owner/bamboo"
  const pullRequest = {
    event_name: "pull_request", base_ref: "dev", repository,
    event: { pull_request: { head: { repo: { full_name: repository } } } },
  }
  const dispatch = { event_name: "workflow_dispatch", ref: "refs/heads/dev" }
  const mayWrite = (github, warm_feature_caches = false) =>
    runInNewContext(rule, { github, inputs: { warm_feature_caches } })
  assert.equal(mayWrite(pullRequest), true)
  assert.equal(mayWrite({ ...pullRequest, base_ref: "main" }), false)
  assert.equal(mayWrite({ ...pullRequest, repository: "owner/upstream" }), false)
  assert.equal(mayWrite(dispatch), false)
  assert.equal(mayWrite(dispatch, true), true)
  assert.equal(mayWrite({ ...dispatch, ref: "refs/heads/other" }, true), false)
  assert.equal(mayWrite({ event_name: "push", ref: "refs/heads/dev" }, true), false)

  const env = { BAMBOO_RELEASE_CACHE_WRITE_ALLOWED: "true", BAMBOO_FEATURE_CACHE_WRITE_ALLOWED: "true" }
  const maySave = (id, context = {}) => runInNewContext(cacheSaveExpression(job(id)), { env, ...context })
  const { FEATURE_SHARDS } = require("./run-feature-tests.cjs")
  for (const shell of [false, true]) {
    const needs = { "validation-source": { outputs: { shell_sandbox: String(shell) } } }
    const rule = cacheSaveExpression(job("feature-shards")).replaceAll("needs.validation-source", 'needs["validation-source"]')
    const writers = FEATURE_SHARDS.filter(shard => runInNewContext(rule, { env, needs, matrix: { shard } }))
    assert.deepEqual(writers, ["agent-tests-0", ...(shell ? ["agent-tests-3"] : []), "server-settings", "packages-0"])
  }
  assert.equal(maySave("arm64-feature", { matrix: { target: "aarch64-pc-windows-msvc" } }), true)
  assert.equal(maySave("arm64-feature", { matrix: { target: "aarch64-unknown-linux-gnu" } }), false)
  assert.equal(maySave("msrv"), true)
  assert.equal(maySave("msrv", { env: { ...env, BAMBOO_FEATURE_CACHE_WRITE_ALLOWED: "false" } }), false)
  assert.equal(maySave("observer-e2e"), true)
  for (const check of ["planner-lint", "observer-lint", "root-birth-lint", "jiandu-registry", "release-cargo-isolation"]) {
    assert.equal(maySave("targeted-tests", { matrix: { check } }), check === "planner-lint", check)
  }
  for (const id of ["feature-shards", "arm64-feature", "msrv", "observer-e2e", "targeted-tests"]) {
    assert.match(job(id), /cache-workspace-crates: false/u)
  }
  for (const id of ["native-feature-tests", "native-budget", "lint", "docs"]) assert.equal(maySave(id), false, id)
})

const actorWindowsController = readFileSync("scripts/actor-windows-native.ps1", "utf8")
const actorWindowsControllerTests = readFileSync("scripts/actor-windows-native.test.ps1", "utf8")
const actorWindowsStep = (source, name) => {
  const marker = `      - name: ${name}\n`
  const start = source.indexOf(marker)
  assert.notEqual(start, -1, `missing native Windows step: ${name}`)
  const end = source.indexOf("\n      - ", start + marker.length)
  return source.slice(start, end === -1 ? undefined : end)
}

legacyTest("Supervisor driver self-tests cover dev, full validation and release platforms", (_, workflow, job, contributing) => {
  const name = "Test Supervisor driver and owned loopback process binding"
  const command = "node --test scripts/supervisor-native-acceptance.test.cjs"
  const step = (source) => {
    const block = actorWindowsStep(source, name)
    assert.equal(block.match(/^        run: (.+)$/mu)?.[1], command)
    assert.doesNotMatch(block, /continue-on-error:|\|\|\s*(?:true|exit 0)|--test-(?:name|skip)-pattern/u)
    return { block, condition: block.match(/^        if: (.+)$/mu)?.[1] ?? "true" }
  }
  const verify = (quick, full, platform) => {
    const fast = step(quick), comprehensive = step(full), native = step(platform)
    const quickIf = quick.match(/^    if: (.+)$/mu)?.[1]
    const platformIf = platform.match(/^    if: >-\n([\s\S]*?)(?=\n    [a-z])/mu)?.[1].trim().replace(/\s*\n\s*/gu, " ")
    assert.ok(quickIf && platformIf)
    const evaluate = (expression, github, full, os = "Linux") => runInNewContext(
      expression.replaceAll("needs.validation-source.outputs.full", "full"),
      { github, full, runner: { os }, startsWith: (value, prefix) => value.startsWith(prefix) },
    )
    for (const [event, base, head, fullValue, expected] of [
      ["pull_request", "dev", "feature/driver", "false", [true, false, false, false]],
      ["pull_request", "main", "release/" + "a".repeat(40), "true", [false, true, true, true]],
      ["workflow_dispatch", "", "", "true", [false, true, true, true]],
      ["push", "", "", "true", [false, true, false, false]],
    ]) {
      const github = { event_name: event, base_ref: base, head_ref: head, repository: "bigduu/Bamboo-agent",
        event: { pull_request: { head: { repo: { full_name: "bigduu/Bamboo-agent" } } } } }
      const matrix = evaluate(platformIf, github, fullValue)
      const actual = [
        evaluate(quickIf, github, fullValue) && evaluate(fast.condition, github, fullValue),
        evaluate(comprehensive.condition, github, fullValue),
        matrix && evaluate(native.condition, github, fullValue, "macOS"),
        matrix && evaluate(native.condition, github, fullValue, "Windows"),
      ]
      assert.deepEqual(actual, expected, event + ":" + base)
      assert.equal(evaluate(native.condition, github, fullValue, "Linux"), false,
        "the full Test job already runs the Linux suite")
    }
  }
  const quick = job("quick-checks"), full = job("test"), platform = job("build")
  verify(quick, full, platform)
  assert.throws(() => verify(quick, full.replace(name, "Removed driver coverage"), platform))
  const native = step(platform).block
  assert.throws(() => verify(quick, full, platform.replace(native,
    native.replace("runner.os != 'Linux'", "runner.os == 'Linux'"))))
  assert.throws(() => verify(quick, full.replace(command, "true"), platform))
})

test("feature Node suites keep full Quick coverage and only exact native behavior cases", () => {
  const scripts = ["supervisor-native-acceptance.test.cjs", "lotus-next-artifact.test.cjs", "release-frontend-policy.test.cjs"]
  const command = "node scripts/run-native-node-tests.cjs " + scripts.map(name => `scripts/${name}`).join(" ")
  const counts = (source) => scripts.map((name) => [...source.matchAll(/run: node --test ([^\n]+)/gu)]
    .reduce((count, [, args]) => count + args.split(/\s+/u).filter((arg) => arg === `scripts/${name}`).length, 0))
  const verify = (quick, native, linux) => {
    assert.deepEqual(counts(quick), [1, 1, 1], "Ubuntu Quick owns each portable suite once")
    assert.deepEqual(counts(native), [0, 0, 0], "native runners must not repeat the complete portable suites")
    assert.deepEqual(counts(linux), [0, 0, 0], "the Linux Cargo executor does not repeat Quick Node suites")
    assert.match(native, /if: needs\.validation-source\.outputs\.feature == 'true'/u)
    assert.match(native, /os: \[windows-2025, macos-26-intel\]/u)
    const step = actorWindowsStep(native, "Test native Supervisor and frontend behavior")
    assert.equal(step.match(/^        run: (.+)$/mu)?.[1], command)
    assert.doesNotMatch(step, /\bif:|continue-on-error:|\|\|/u)
    assert.ok(native.indexOf(step) < native.indexOf("Run fixed native ownership"), "Node failures cannot be hidden after Cargo")
  }
  const quick = job("quick-checks"), native = job("native-feature-tests"), linux = job("feature-shards")
  verify(quick, native, linux)
  for (const script of scripts) {
    assert.throws(() => verify(quick.replace(` scripts/${script}`, ""), native, linux))
    assert.throws(() => verify(quick, native.replace(` scripts/${script}`, ""), linux))
  }
  assert.throws(() => verify(quick, native, linux + "\nrun: node --test scripts/lotus-next-artifact.test.cjs"))
  assert.throws(() => verify(quick, native.replace("os: [windows-2025, macos-26-intel]", "os: [macos-26-intel]"), linux))
  assert.throws(() => verify(quick, native.replace(command, "node --test " + scripts.map(name => `scripts/${name}`).join(" ")), linux))
  assert.throws(() => verify(quick, native.replace("- name: Test native Supervisor and frontend behavior", "- name: Test native Supervisor and frontend behavior\n        continue-on-error: true"), linux))
})

const nativeNode = require("./run-native-node-tests.cjs")
const nativeTap = () => ["TAP version 13", ...nativeNode.CASES.map((name, index) => `ok ${index + 1} - ${name}`),
  "1..9", "# tests 9", "# pass 9", "# fail 0", "# cancelled 0", "# skipped 0", "# todo 0", ""].join("\n")

test("native Node TAP requires all nine actual successful case names and totals", () => {
  assert.equal(nativeNode.CASES.length, 9)
  assert.equal(new Set(nativeNode.CASES).size, 9)
  assert.doesNotThrow(() => nativeNode.verifyTap(nativeTap()))
  assert.doesNotThrow(() => nativeNode.verifyTap(nativeTap().replace(/\n/g, "\r\n")))
  for (const output of [
    "TAP version 13\n1..0\n# tests 0\n# pass 0\n# fail 0\n# cancelled 0\n# skipped 0\n# todo 0\n",
    nativeTap().replace(nativeNode.CASES[0], "renamed required native case"),
    nativeTap().replace(nativeNode.CASES[0], nativeNode.CASES[1]),
    nativeTap().replace("ok 1 - ", "not ok 1 - "),
    nativeTap().replace(nativeNode.CASES[0], nativeNode.CASES[0] + " # SKIP"),
    ...["tests", "pass", "fail", "cancelled", "skipped", "todo"].flatMap(field => [
      nativeTap().replace(new RegExp("# " + field + " [0-9]+\\n"), ""),
      nativeTap() + "# " + field + " 0\n",
      nativeTap().replace(new RegExp("# " + field + " [0-9]+"), "# " + field + " 1"),
    ]),
  ]) assert.throws(() => nativeNode.verifyTap(output))
})

test("native Node selection uses the real runner and preserves failures before reporting success", () => {
  const stdout = { write: () => {} }, stderr = { write: () => {} }
  const run = (result, files = nativeNode.FILES) => nativeNode.run(files, { stdout, stderr, spawn: (executable, args) => {
    assert.equal(executable, process.execPath)
    assert.deepEqual(args.slice(0, 2), ["--test", "--test-reporter=tap"])
    assert.deepEqual(args.slice(3), nativeNode.FILES)
    const pattern = new RegExp(args[2].replace("--test-name-pattern=", ""))
    for (const name of nativeNode.CASES) assert.ok(pattern.test(name))
    assert.equal(pattern.test("FRAMEWORK HTTP: an extra created Root cannot hide behind equal returned retry receipts"), false)
    assert.equal(pattern.test(nativeNode.CASES[0] + " extra"), false)
    return result
  } })
  assert.equal(run({ status: 0, stdout: nativeTap() }), 0)
  assert.equal(run({ status: 7, stdout: nativeTap() }), 7)
  assert.equal(run({ status: null, signal: "SIGTERM", stdout: nativeTap() }), 1)
  assert.equal(run({ status: null, error: new Error("native Node could not start") }), 1)
  assert.equal(run({ status: 0, stdout: "TAP version 13\n1..0\n" }), 1)
  assert.equal(run({ status: 0, stdout: nativeTap() }, nativeNode.FILES.slice(1)), 1)
})

test("native Windows Actor acceptance runs through manual CI", () => {
  const native = job("native-feature-tests")
  assert.match(native, /github.event_name == 'workflow_dispatch' && inputs.native_diagnostics/u)
  assert.match(native, /os: \[windows-2025, macos-26-intel\]/u)
  assert.match(native, /toolchain: 1\.99\.0-x86_64-pc-windows-msvc/u)
  assert.match(native, /run: node scripts\/native-test-owner\.cjs/u)
  assert.match(native, /Preserve native ownership evidence including failures\n        if: always\(\)/u)
})

const assertActorWindowsAcceptance = (controller = actorWindowsController) => {
  const compile = controller.split('function Compile-ActorNativeAcceptance(')[1].split('\nfunction ')[0]
  const runtime = controller.split('function Run-ActorNativeAcceptance(')[1].split('\nforeach ')[0]
  const groups = [...compile.matchAll(/Assert-TestList '([^']+)' '([^']+)' @\(([\s\S]*?)\n\s*\) '([^']+)'/gu)]
    .map(([, packageName, filter, body, log]) => ({
      package: packageName, filter,
      names: [...body.matchAll(/^\s*'([^']+)'\s*$/gmu)].map(([, name]) => name), log,
    }))
  // Pin the full selection, including separate v1 and v2 runtime budget coverage.
  assert.equal(createHash("sha256").update(JSON.stringify(groups)).digest("hex"),
    "cb70e4ab5f895d3083639c4fb35bcfc2d4b8300672ba578332d94913becfab7d")
  assert.deepEqual(groups.map(({ names }) => names.length), [9, 5, 23, 5, 5])
  const runs = [...runtime.matchAll(/Assert-TestRun '([^']+)' '([^']+)' ([0-9]+) '([^']+)'/gu)]
    .map(([, packageName, filter, count]) => ({ package: packageName, filter, count: Number(count) }))
  assert.deepEqual(runs, groups.map(({ package: packageName, filter, names }) => ({
    package: packageName, filter, count: names.length,
  })))
  assert.doesNotMatch(runtime, /(?:&\s*|run:\s*)cargo\b/iu)
  assert.match(compile, /Save-ActorNativeManifest \$nativeContext/u)
  assert.match(runtime, /Read-ActorNativeManifest \$evidence/u)
  assert.match(runtime, /Assert-ActorNativeRun \$nativeContext \$package \$filter \$expectedCount \$logName/u)
}

test("native Windows retains the exact 47-case selection", () => {
  assertActorWindowsAcceptance()
  assert.match(actorWindowsController, /RUNNER_OS -ne 'Windows'.*RUNNER_ARCH -ne 'X64'/u)
  assert.match(actorWindowsController, /mklink \/J/u)
  assert.match(actorWindowsController, /\$junction\.LinkType -ne 'Junction'/u)
  assert.match(actorWindowsController, /fsutil reparsepoint query/u)
  assert.match(actorWindowsController, /'host: x86_64-pc-windows-msvc'/u)
  assert.match(actorWindowsController, /'release: 1\.99\.0'/u)
  assert.throws(() => assertActorWindowsAcceptance(actorWindowsController.replace(
    "'background_scope_drain'", "'missing_original_case'")), "dropping or replacing a case must fail")
  assert.throws(() => assertActorWindowsAcceptance(actorWindowsController.replace(
    "$nativeContext = Read-ActorNativeManifest $evidence",
    "$nativeContext = Read-ActorNativeManifest $evidence\n          & cargo test --locked --no-fail-fast")),
  "runtime must not re-enter Cargo")
})

test("native Windows runs source-bound immutable artifacts and preserves process failures", () => {
  const functionBody = (name) => {
    const marker = `function ${name}(`
    const start = actorWindowsController.indexOf(marker)
    assert.notEqual(start, -1)
    const end = actorWindowsController.indexOf("\nfunction ", start + marker.length)
    return actorWindowsController.slice(start, end === -1 ? undefined : end)
  }
  const build = functionBody("Get-ActorNativeBinary")
  assert.match(build, /cargo test --locked -p \$Package --lib --no-run --message-format=json-render-diagnostics/u)
  assert.match(build, /\$Context\.packages\.ContainsKey\(\$Package\)/u)
  assert.match(build, /'build-finished'/u)
  assert.match(build, /\$units\.Count -ne 1/u)
  assert.match(build, /\[IO\.File\]::Copy\(\$executable, \$snapshot, \$false\)/u)
  for (const name of ["Invoke-ActorNativeProcess", "Assert-ActorNativeRun"]) {
    assert.doesNotMatch(functionBody(name), /&\s*cargo\b|cargo\s+test/iu)
  }
  const invoke = functionBody("Invoke-ActorNativeProcess")
  assert.ok(invoke.indexOf("Assert-ActorNativeArtifact") < invoke.indexOf("& $Invoker"))
  assert.match(invoke, /& \$Executable @NativeArguments/u)
  assert.match(invoke, /\$code = \$LASTEXITCODE/u)
  assert.match(invoke, /\[IO\.File\]::AppendAllText\(\$OutputPath,/u)
  assert.match(invoke, /\[IO\.FileMode\]::CreateNew/u)
  assert.doesNotMatch(invoke, /\$output = @\(& \$Executable/u)
  assert.ok(invoke.indexOf("AppendAllText($OutputPath") < invoke.indexOf("$code = $LASTEXITCODE"),
    "native output must be written while the executable runs")
  assert.ok(invoke.indexOf("AppendAllText($logPath") < invoke.indexOf("if ($result.ExitCode"),
    "injected failure output must be retained before rejecting its exit code")
  assert.match(invoke, /return @\(Get-Content -LiteralPath \$logPath\)/u)
  assert.match(invoke, /\$result\.ExitCode -isnot \[int\] -or \$result\.ExitCode -ne 0/u)
  assert.match(invoke, /Push-Location -LiteralPath \$Record\.workingDirectory/u)
  assert.match(invoke, /\$env:CARGO_MANIFEST_DIR = \$Record\.workingDirectory/u)
  assert.match(invoke, /finally \{\s*Pop-Location/u)
  const artifact = functionBody("Assert-ActorNativeArtifact")
  assert.match(artifact, /\$identity\.revision -cne \$Context\.revision/u)
  assert.match(artifact, /\$identity\.tree -cne \$Context\.tree/u)
  assert.match(artifact, /Get-FileHash -LiteralPath \$snapshot -Algorithm SHA256/u)
  assert.match(artifact, /FileAttributes\]::ReparsePoint/u)
  assert.match(functionBody("Get-ActorNativeIdentity"), /status --porcelain --untracked-files=all/u)
  assert.match(functionBody("Assert-ActorNativeRun"), /0 failed; 0 ignored/u)
  for (const failure of ["nonzero.*23", "counts did not prove", "no exit-code result",
    "selection differs", "Selected tests differ", "executable is missing, replaced or changed",
    "outside its owned directory", "source changed", "all five scopes and all 47 tests"]) {
    assert.ok(actorWindowsControllerTests.includes(`'${failure}'`), `missing controller failure fixture: ${failure}`)
  }
  for (const witness of ["Native failure output must be preserved before a nonzero exit is propagated",
    "partial output while still running", "Real native failure output lost stdout or stderr",
    "Timed-out native output must be retained before termination",
    "A timed-out controller was incorrectly reported as successful"]) {
    assert.ok(actorWindowsControllerTests.includes(witness), `missing output-retention regression: ${witness}`)
  }
})

test("actual source identity keeps unchanged Cargo fingerprints fresh", { timeout: 180000 }, (t) => {
  const { realpathSync } = require("node:fs")
  const directory = realpathSync(mkdtempSync(path.join(os.tmpdir(), "bamboo-source-watch-fixture-")))
  const evidence = realpathSync(mkdtempSync(path.join(process.env.RUNNER_TEMP || os.tmpdir(), "bamboo-source-watch-evidence-")))
  const modulePath = path.resolve("crates/infra/bamboo-skills/build/product_manual.rs")
  const moduleBytes = readFileSync(modulePath)
  const target = path.join(directory, "target")
  const repo = path.join(directory, "repo")
  const phases = [], commands = []
  let passed = false
  // Keep only compiler/runtime paths. Native children get neither host secrets
  // nor workflow write channels, user Git configuration, or Cargo overrides.
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
    /^(?:PATH|HOME|USERPROFILE|TMP|TEMP|TMPDIR|SYSTEMROOT|WINDIR|COMSPEC|PATHEXT|CARGO_HOME|RUSTUP_HOME|RUSTUP_TOOLCHAIN)$/i.test(key)))
  Object.assign(env, { CARGO_TARGET_DIR: target, CARGO_INCREMENTAL: "0", CARGO_PROFILE_DEV_DEBUG: "0",
    CARGO_TERM_COLOR: "never", CARGO_HTTP_TIMEOUT: "20", CARGO_NET_RETRY: "0",
    CARGO_LOG: "cargo::core::compiler::fingerprint=info,cargo::compiler::fingerprint=info",
    GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull })
  const lock = readFileSync("Cargo.lock", "utf8")
  const versions = [...lock.matchAll(/\[\[package\]\]\nname = "([^"]+)"\nversion = "([^"]+)"/g)]
  const dependencies = [["hex", "0.4."], ["serde_json", "1."], ["sha2", "0.11."]].map(([name, prefix]) => {
    const matches = versions.filter(row => row[1] === name && row[2].startsWith(prefix))
    assert.equal(matches.length, 1, "Use the existing module's locked build dependency: " + name)
    return `${name} = "=${matches[0][2]}"`
  }).join("\n")
  writeFileSync(path.join(evidence, "source-module.rs"), moduleBytes)
  function run(program, args, cwd, label) {
    const result = spawnSync(program, args, { cwd, env, encoding: "utf8", timeout: 60000, maxBuffer: 8 * 1024 * 1024 })
    commands.push({ program, args, cwd, label, status: result.status, error: result.error?.code })
    writeFileSync(path.join(evidence, label + ".stdout"), result.stdout || "")
    writeFileSync(path.join(evidence, label + ".stderr"), result.stderr || "")
    assert.equal(result.error, undefined, `${label}: ${result.error?.message}`)
    assert.equal(result.status, 0, `${label}: ${result.stderr}`)
    return (result.stdout || "").trim()
  }
  const git = (...args) => run("git", args, repo, "git-" + commands.length)
  function fixture(name, base = repo) {
    const manifest = path.join(base, "crates/infra", name)
    mkdirSync(path.join(manifest, "src"), { recursive: true })
    writeFileSync(path.join(manifest, "Cargo.toml"), `[package]\nname = "source-watch-${name}"\nversion = "0.0.0"\nedition = "2021"\n[workspace]\n[build-dependencies]\n${dependencies}\n`)
    writeFileSync(path.join(manifest, "src/lib.rs"), 'pub const COUNTER: &str = env!("SOURCE_WATCH_COUNTER");\npub const IDENTITY: &str = include_str!(concat!(env!("OUT_DIR"), "/identity.json"));\n')
    // Import the real module; source-module.rs above is evidence only. The
    // counter measures execution, unlike replayed build-script-executed JSON.
    writeFileSync(path.join(manifest, "build.rs"), `#[allow(dead_code)]\n#[path = ${JSON.stringify(modulePath)}]\nmod packaging;\nfn main() {\n  let root = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());\n  let out = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap());\n  let counter = out.join("counter.txt");\n  let count = std::fs::read_to_string(&counter).ok().map(|v| v.parse::<u32>().unwrap()).unwrap_or(0) + 1;\n  std::fs::write(&counter, count.to_string()).unwrap();\n  let identity = packaging::source_identity(&root);\n  std::fs::write(out.join("identity.json"), serde_json::to_vec(&identity).unwrap()).unwrap();\n  println!("cargo:rustc-env=SOURCE_WATCH_COUNTER={count}");\n}\n`)
    return manifest
  }
  const key = unit => JSON.stringify([unit.package_id, unit.target, unit.features, unit.profile, unit.filenames])
  const previous = new Map()
  function build(manifest, label, count, identity, fresh) {
    const args = ["build", "--locked", "--message-format=json-render-diagnostics"]
    const stdout = run("cargo", args, manifest, label)
    const messages = stdout.split("\n").filter(Boolean).map(line => JSON.parse(line))
    const units = messages.filter(row => row.reason === "compiler-artifact")
    const product = units.filter(row => row.target.name === "source_watch_" + path.basename(manifest))
    assert.equal(product.length, 1)
    assert.ok(units.every(row => !row.target.name.startsWith("bamboo_")), "The fixture must not compile the Bamboo graph")
    const output = messages.filter(row => row.reason === "build-script-executed" && row.package_id === product[0].package_id)
    assert.equal(output.length, 1)
    const out = output[0].out_dir
    const actual = JSON.parse(readFileSync(path.join(out, "identity.json"), "utf8"))
    const runs = Number(readFileSync(path.join(out, "counter.txt"), "utf8"))
    // Cargo 1.100 stores build-script stdout in run/stdout beside OUT_DIR.
    // Older Cargo stores the same output in the sibling file output.
    const stdoutFiles = ["../run/stdout", "../output"].map(relative => path.join(out, relative)).filter(existsSync)
    assert.equal(stdoutFiles.length, 1, label + ": expected one Cargo build-script stdout file beside " + out)
    const buildScriptStdout = readFileSync(stdoutFiles[0], "utf8")
    const stdoutCounters = [...buildScriptStdout.matchAll(/^cargo:rustc-env=SOURCE_WATCH_COUNTER=(\d+)\r?$/gm)]
    assert.deepEqual(stdoutCounters.map(match => Number(match[1])), [runs], label + ": Cargo stdout matches the invocation counter")
    const watches = [...buildScriptStdout.matchAll(/^cargo:rerun-if-changed=([^\r\n]+)$/gm)]
      .map(match => path.resolve(manifest, match[1]))
    const keys = units.map(key).sort()
    const record = { label, manifest, expectedRuns: count, runs, identity: actual,
      artifacts: units.length, fresh: units.filter(row => row.fresh).length, productFresh: product[0].fresh,
      stdoutFile: path.relative(out, stdoutFiles[0]), watches }
    phases.push(record)
    writeFileSync(path.join(evidence, label + ".json"), JSON.stringify(record, null, 2) + "\n")
    writeFileSync(path.join(evidence, label + ".counter.txt"), readFileSync(path.join(out, "counter.txt")))
    writeFileSync(path.join(evidence, label + ".identity.json"), readFileSync(path.join(out, "identity.json")))
    assert.equal(runs, count, `${label}: build-script invocation count; evidence=${evidence}`)
    assert.deepEqual(actual, identity, label + ": exact source identity")
    assert.equal(watches.length > 0, identity.identity_source !== "unknown", label + ": source watch presence")
    assert.ok(watches.every(file => existsSync(file) && file !== path.join(repo, ".git") && !file.startsWith(target)),
      "Only existing bounded source-identity inputs may be watched")
    if (fresh) {
      assert.deepEqual(keys, previous.get(manifest), "An unchanged build must retain the exact Cargo units")
      assert.ok(units.every(row => row.fresh), label + ": every unchanged unit must be fresh")
    } else assert.equal(product[0].fresh, false, label + ": the changed identity must rebuild its product")
    previous.set(manifest, keys)
  }
  try {
    mkdirSync(path.join(repo, "builtin_skills"), { recursive: true })
    const ordinary = fixture("ordinary")
    git("init", "-q", "-b", "work")
    git("config", "user.name", "Source Watch Fixture")
    git("config", "user.email", "source-watch@example.invalid")
    git("config", "commit.gpgsign", "false")
    git("add", ".")
    git("commit", "-qm", "fixture source")
    git("checkout", "--detach", "-q")
    assert.equal(existsSync(path.join(ordinary, ".cargo_vcs_info.json")), false)
    assert.equal(existsSync(path.join(repo, ".git/packed-refs")), false)
    run("cargo", ["generate-lockfile"], ordinary, "resolve-fixture")
    let revision = git("rev-parse", "HEAD")
    const checkout = sha => ({ revision: sha, status: "checkout_unverified", identity_source: "git" })
    build(ordinary, "git-detached-first", 1, checkout(revision), false)
    build(ordinary, "git-detached-unchanged", 1, checkout(revision), true)
    writeFileSync(path.join(repo, "unrelated.txt"), "index refresh is not source cleanliness proof\n")
    git("add", "unrelated.txt")
    build(ordinary, "git-index-only", 1, checkout(revision), true)
    git("commit", "--allow-empty", "-qm", "detached identity changed")
    revision = git("rev-parse", "HEAD")
    build(ordinary, "git-detached-changed", 2, checkout(revision), false)
    build(ordinary, "git-detached-stable", 2, checkout(revision), true)
    git("checkout", "-q", "work")
    revision = git("rev-parse", "HEAD")
    build(ordinary, "git-symbolic-first", 3, checkout(revision), false)
    build(ordinary, "git-symbolic-unchanged", 3, checkout(revision), true)
    git("commit", "--allow-empty", "-qm", "loose reference changed")
    revision = git("rev-parse", "HEAD")
    build(ordinary, "git-symbolic-changed", 4, checkout(revision), false)
    build(ordinary, "git-symbolic-stable", 4, checkout(revision), true)
    git("pack-refs", "--all", "--prune")
    assert.equal(existsSync(path.join(repo, ".git/refs/heads/work")), false)
    build(ordinary, "git-packed-first", 5, checkout(revision), false)
    build(ordinary, "git-packed-unchanged", 5, checkout(revision), true)
    git("commit", "--allow-empty", "-qm", "packed reference becomes loose")
    revision = git("rev-parse", "HEAD")
    assert.equal(existsSync(path.join(repo, ".git/refs/heads/work")), true)
    build(ordinary, "git-packed-to-loose", 6, checkout(revision), false)
    build(ordinary, "git-packed-to-loose-stable", 6, checkout(revision), true)

    const archive = fixture("archive")
    run("cargo", ["generate-lockfile", "--offline"], archive, "resolve-archive")
    const vcs = path.join(archive, ".cargo_vcs_info.json")
    const archived = (sha, dirty) => ({ revision: sha, status: "source_archive", dirty, identity_source: "cargo_vcs_info" })
    writeFileSync(vcs, JSON.stringify({ git: { sha1: "a".repeat(40), dirty: true } }))
    build(archive, "archive-first", 1, archived("a".repeat(40), true), false)
    build(archive, "archive-unchanged", 1, archived("a".repeat(40), true), true)
    writeFileSync(vcs, JSON.stringify({ git: { sha1: "b".repeat(40), dirty: false } }))
    build(archive, "archive-changed", 2, archived("b".repeat(40), false), false)
    build(archive, "archive-stable", 2, archived("b".repeat(40), false), true)
    const unknown = { revision: null, status: "unknown", identity_source: "invalid_cargo_vcs_info" }
    for (const [index, value] of ["{malformed", "{}", JSON.stringify({ git: { sha1: "latest" } })].entries()) {
      writeFileSync(vcs, value)
      build(archive, "archive-invalid-" + index, 3 + index, unknown, false)
      build(archive, "archive-invalid-stable-" + index, 3 + index, unknown, true)
    }
    const noSource = fixture("unknown", path.join(directory, "unknown-source"))
    run("cargo", ["generate-lockfile", "--offline"], noSource, "resolve-unknown")
    const absent = { revision: null, status: "unknown", identity_source: "unknown" }
    build(noSource, "unknown-first", 1, absent, false)
    build(noSource, "unknown-unchanged", 1, absent, true)
    passed = true
  } finally {
    writeFileSync(path.join(evidence, "result.json"), JSON.stringify({ passed,
      modulePath, moduleSha256: createHash("sha256").update(moduleBytes).digest("hex"),
      fixtureLockSha256: existsSync(path.join(repo, "crates/infra/ordinary/Cargo.lock"))
        ? createHash("sha256").update(readFileSync(path.join(repo, "crates/infra/ordinary/Cargo.lock"))).digest("hex") : null,
      phases, commands }, null, 2) + "\n")
    rmSync(directory, { recursive: true, force: true })
    t.diagnostic("Source-watch module/counter/fingerprint evidence: " + evidence)
  }
})

test("Retained Planner artifact cases have one serial owner and the separate API-only job only lints", () => {
  const { PLANNER_SERIAL, cargoArguments } = require("./run-feature-tests.cjs")
  assert.deepEqual(Object.keys(PLANNER_SERIAL), ["bamboo-engine"])
  assert.deepEqual(Object.values(PLANNER_SERIAL).map(recipe => recipe.names.length), [9])
  for (const [name, recipe] of Object.entries(PLANNER_SERIAL)) {
    assert.equal(new Set(recipe.names).size, recipe.names.length)
    assert.deepEqual(cargoArguments({ name }).slice(7), recipe.names.flatMap(name => ["--skip", name]))
  }
  const targeted = job("targeted-tests")
  const planner = ["Check affected production libraries under original CI lint policy",
    "Check affected native integration target under original CI lint policy"]
    .map(name => ciStep(targeted, name)).join("\n")
  assert.doesNotMatch(planner, /cargo test/u)
  assert.equal([...planner.matchAll(/cargo clippy/g)].length, 2)
  assert.match(targeted, /BAMBOO_FRONTEND_BUILD_MODE:.*matrix\.check == 'planner-lint'.*'api-only'/u)
})

// Keep new integrations in protocol profiles. Existing executor variants are
// a wire compatibility surface shared with older Worker binaries.
function checkExternalAgentBoundary(provision, router) {
  const wire = provision.match(/^pub enum ExecutorSpec \{([\s\S]*?)^\}/mu)
  assert.ok(wire, "could not locate the worker provisioning contract")
  const variants = [...wire[1].matchAll(/^    ([A-Z]\w*)\s*(?=[,({])/gmu)].map(m => m[1])
  const compatibility = new Set(["Echo", "BambooRuntime", "CliAdapter", "ClaudeCode", "Codex"])
  assert.ok(variants.length, "no executor variants found")
  for (const variant of variants) {
    assert.ok(compatibility.has(variant), `Use an external protocol profile for ${variant}`)
  }
  const source = router.split(/^#\[cfg\(test\)\]$/mu)[0].replace(/\/\/[^\n]*/gu, "")
  const nativeDefault = '!matches!(subagents.executor.as_deref(),None|Some("bamboo_runtime"))'
  const dispatch = source.replace(/\s+/gu, "").replace(nativeDefault, "")
  assert.doesNotMatch(dispatch, /ExecutorSpec::|\.executor\b/u,
    "The router delegates worker configuration to the compatibility mapper")
}

test("external agent routing keeps vendor dispatch out of the router", () => {
  const read = file => readFileSync(file, "utf8")
  const provision = read("crates/infra/bamboo-subagent/src/provision.rs")
  const router = read("crates/engine/bamboo-engine/src/external_agents/runtime.rs")
  checkExternalAgentBoundary(provision, router)
  const extended = provision.replace("pub enum ExecutorSpec {", "pub enum ExecutorSpec {\n    ExampleVendor { binary: String },")
  assert.throws(() => checkExternalAgentBoundary(extended, router), /ExampleVendor/u)
  for (const source of [
    "ExecutorSpec::ExampleVendor",
    "match profile.executor.as_deref() {}",
    "let executor = settings.executor.clone()",
    '!matches!(subagents.executor.as_deref(), None | Some("bamboo_runtime") | Some("example_vendor"))',
  ]) {
    assert.throws(() => checkExternalAgentBoundary(provision, source), /compatibility mapper/u)
  }
  checkExternalAgentBoundary(provision, "match profile.protocol { ExternalAgentProtocol::AcpStdio => run(profile) }")
})
