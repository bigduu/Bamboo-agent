# Feature Unit and E2E execution

Feature code PRs to dev use independently rerunnable Linux test shards, each
with its own target/feature-tests directory. The controller selects existing Cargo
default-members plus the recorder; analytics and unrelated example packages
stay outside acceptance.

Make CI policy and shard changes through a PR to dev. Main promotion admits
only a merge tree that matches the published release cut. Main-only edits
to these files can cause conflicts or change the admitted tree.

Ordinary packages belong to one shard. Agent and server are further split by
test target, and server library cases use disjoint namespace blocks. Library,
binary, integration and doctest cases each run once. Do not combine the selected packages into one Cargo command:
workspace feature unification can enable test utilities in production-default
dependencies. Unit/E2E are logical target groups, not separate build jobs.

The Tool Event Recorder protocol and schema tests run in `packages-0`. The
two native lifecycle cases run with the other Server integration targets in
`server-tests-0`. Run them locally with
`cargo test --locked -p bamboo-server --test tool_event_lifecycle`. The harness
builds the workspace example with Cargo once and checks every staged copy.
The macOS and Windows runners also compare it to their recorded binary digest.

The Unix Actor integration cases share three harnesses. Run a single module
with a test-name filter, for example
`cargo test --locked -p bamboo-agent --test actor_recovery child_owner_replacement::`.

| Shard | Harness | Cases |
| --- | --- | --- |
| agent-tests-1 | `actor_recovery` | Child owner replacement, Root writer, Root inbox |
| agent-tests-1 | `local_actor` | Zero-tool Actor, native tool ceiling, Supervisor inspection |
| agent-tests-2 | `actor_dispatch` | Compact facade, named profiles, remote broker activation |

The `agent-tests-3` shard runs the native Linux Shell probe when selected by
the PR's changes or an exact-`dev` seed dispatch.

Each case uses its own data and provider. Real lease waits overlap with
independent cases in the same harness. The recovery and dispatch fixtures
bound each Host to two HTTP workers so cases can share the runner. The Ticket fixture's startup-log
regression runs once in `ticket_runtime`. This harness reuses the same
fixture for nine synthetic Ticket modules and runs on `agent-tests-3`.

Each additive owner shares a shard with its relevant default catalog; serial
selections and the SSH fixture stay with their package. Dependencies may be compiled in more than one isolated runner; the
workflow does not run a separate workspace build or repeat a test selection.
Root and docs Markdown-only PRs run Quick Checks without product compilation.

Validation Source resolves the locked, all-feature Cargo graph on Rust 1.97
before starting feature jobs when dependency manifests, lockfiles, Cargo
resolver configuration, toolchain files, or the preflight itself change. An
exact-dev dispatch also runs the preflight. Cargo diagnostics distinguish
resolver rejection from registry or network failures. A failed preflight
blocks the feature jobs and fails each required summary. Successful feature
PRs still run the full MSRV audit and compile check.

When an additive Server context is needed, the browser shard owns it and
lists the full default Server library catalog from its compiled binary. The Settings shard
runs the server Child tool cases alongside its own cases. Cargo evidence
records elapsed milliseconds for each command so later adjustments can
distinguish compilation from test execution.

The default infrastructure context must compile and execute the telemetry
feature-unavailable regression. Tickets retain the direct production publication
branches. Standalone storage retains its own default dependency configuration.
Different configurations may require different compiled artifacts; their
compatible units share the owned target without cleanup/recompilation cycles.

Four feature configurations run 22 additional cases.

| Package | Explicit features | Additional cases |
| --- | --- | --- |
| Infrastructure | otel-otlp, test-utils | 5 OTLP, 1 shutdown, 1 sampling, 1 public test-API |
| Tickets | test-utils | 5 file publication/reconciliation fault cases |
| Agent | ticket-runtime-fixtures | 5 publication and command cases, 1 file reconciliation case |
| LiteLLM wire types | schema | 3 schema generation cases |

The four ACP isolation cases run in the default `headless_cli_config`
target on `agent-tests-1`. Agent's dev dependency enables the scoped Config
key fixture. The Config path and key tests run in `packages-4`.

The credential regression runs in the default `server-settings` library
shard. The env-cache regression runs in its own default Server integration
executable because it tests a process-global publisher. Server's dev dependency
on `bamboo-config` provides both tests with the scoped cache fixture.

Each owner first compiles its selected targets and compares their actual test
catalog with the independently tested default catalog. Added/removed names must
match the explicit map. Cargo then runs only the new names with exact filters;
all compiler units must report fresh reuse. Common ordinary cases do not run
again under another flag. The controller preserves package working directories,
Cargo-generated resources and executable environment while running these cases.

A pinned inventory covers feature declarations, required-feature targets and
full feature-sensitive source/module fingerprints, including macro additions. A new feature-gated case
outside the mapped targets also fails admission until its ownership is reviewed.
Update that inventory only after reviewing the default/additive case map.
Ordinary cases in existing ungated targets join default execution automatically.

Supervisor role/current-user cases remain ordinary tests in their existing
Domain, Engine, Server, Storage, Tickets and server-tools Cargo targets. They
join that default catalog. Original feature-head receipts, including
`447a1e13`, retain their original source and configuration.

The original serial storage selectors retain --test-threads=1, including their
matching session-merge regression. The Cargo invocation excludes those qualified
selectors, then the same standalone default storage executable runs them.
Its catalog and exact success log must match all five required families and
four Root birth regressions. The Root Birth workflow retains strict Clippy
analysis without another runtime producer.

Cargo's JSON compiler-artifact record identifies the default broker's exact
russh_live executable. The ignored Docker/SSH fixture uses it with exact/ignored
selection immediately in that context, without another Cargo compilation.

The Config owner in packages-4 reuses the default bamboo-config library
executable for the ignored Linux Secret Service fixture. Changes to the
master-key resolver, its dependencies or fixture run the named case against
both GNOME Keyring and KDE Wallet in private sessions. The job retains
header-only D-Bus traces alongside the test results.

The manual Native Feature owner runs the opt-in Keychain probe on macOS. The
local command requires the system C compiler and signer.

```sh
cargo test --locked -p bamboo-config --lib master_key::macos_keychain_probe::native_macos_keychain_probe -- --ignored --exact --nocapture
```

The probe creates a private file-based Keychain and calls a signed, one-request
child through inherited pipes. It checks exact directory and generation lookup,
reopen after restart, missing records, locked storage, and ACL denial. The child
reports only the result category. The diagnostic verifies the host's interaction
policy and the saved selection before and after the probe. Production macOS
source selection still fails closed at `MasterKeyResolver::open`.

Only this feature job sets dev/test debug info to 0; debug assertions, existing
optimization settings and CARGO_INCREMENTAL=0 remain. Formal release profiles
are unchanged. All context artifacts coexist. Evidence includes per-context
commands, features/profile/fresh receipts, toolchain, before/after disk and final
target size. Standard [Ubuntu runners](https://docs.github.com/en/actions/how-tos/write-workflows/choose-where-workflows-run/choose-the-runner-for-a-job)
advertise 14 GB SSD storage. A full cold hosted run must establish that the
suite fits; a tiny executor fixture or cache hit does not prove capacity.

The Windows ARM64 frontend check uses the bundled LLVM linker with the native
MSVC target. It verifies the CLI's PE architecture and launches the executable
to exercise the committed embedded frontend.

Ordinary Linux orchestration, scoped-context and recorder cases already belong
to these shards. All agents use the same ownership path. Policy rejects new
ordinary Linux PR Cargo-test producers, including tests hidden behind supported
repository wrappers. Native OS, containment boundaries, explicit manual
diagnostics and pinned legacy routes retain named scoped exceptions.

Manual CI with native diagnostics enabled runs macOS and Windows TLS and
recorder diagnostics, plus the 48-case Windows Actor acceptance.
The macOS TLS guard uses the optimized dev profile for compact-unwind checks.
The server lib-test alone reached 12.6 GiB of resident memory on Apple
Silicon. The manual suite uses the [standard 14 GB Intel macOS runner](https://docs.github.com/en/actions/reference/runners/github-hosted-runners)
and checks the native x86_64 compiler before building. The job logs memory,
CPU count and available workspace storage. Its results cover Intel macOS.
Run `node scripts/native-test-owner.cjs` on Apple Silicon for arm64 evidence.
Both use one target for the optimized dev and ordinary test profiles.
The [cold Intel run](https://github.com/bigduu/Bamboo-agent/actions/runs/50280031506/job/155084933122)
spent 48 minutes compiling dependencies before the dev server test binary.
The dev command reached its 80-minute deadline. The default frontend command
took another 49 minutes and the recorder took 27 minutes. To retain shared
Cargo outputs across profiles, the manual job runs serially for up to 350
minutes. Within that limit the dev server command gets 150 minutes and the
default frontend and Project Shell Host commands each get 75 minutes.
Other Cargo test commands keep their 50-minute limit.

Windows Actor compilation reached its former 20-minute limit while building
the server or tools (#4306). It now has 35 minutes within a 110-minute manual
job. Execution still has five minutes and uses only the verified executables.
The native artifact includes a commands.jsonl timeline. A start without a
finish indicates incomplete evidence. A finish records elapsed time, status,
signal and timeout detection. The contexts.jsonl file records each completed
selection and its source revision. Failed selections have no credited cases.
These partial records aid diagnosis after cancellation. Acceptance requires
the complete native-owner.json and a successful job.

Native consolidation needs one owner/target per OS and compatible configuration;
this slice does not establish ecosystem-wide zero duplicate compilation.

Test, E2E Tests and Feature Unit and E2E read the Linux shard and native ARM64
results directly. This lets GitHub schedule the three required summaries in
parallel as soon as each summary's owners finish. They reject failed, missing,
cancelled or skipped results for selected owners. Repair failures in the
feature branch before dev admission. Keep original attempt and source evidence
when rerunning a failed job.

Release-source publication cutover is separate from #2311. Frozen legacy release
matrices, main admission and historical recovery remain active until it lands.
See [CI and publication flow](../releases/ci-publication-flow.md) for those
activation boundaries. No new production dispatch is implied.

## Cargo dependency caches

Feature CI restores Cargo dependencies, then builds workspace crates from
the tested commit and runs every selected check. PRs only read these caches.
GitHub [scopes caches saved on a PR to its merge ref](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching#restrictions-for-accessing-a-cache).
Concurrent PRs can read their base branch's caches, but cannot share each
other's copies.

Only an explicit warm run on protected `dev` saves dependencies. After a
toolchain change or repeated misses on new PRs, check the shared keys.
If the relevant cache is missing, dispatch CI once from this repository.

```bash
gh api 'repos/{owner}/{repo}/actions/caches?ref=refs/heads/dev&per_page=100' \
  --jq '.actions_caches[] | [.id, .key, .size_in_bytes, .last_accessed_at] | @tsv'
sha=$(gh api 'repos/{owner}/{repo}/branches/dev' --jq .commit.sha)
gh workflow run ci.yml --ref dev -f snapshot_sha="$sha" -F warm_feature_caches=true
```

The dispatch validates that exact SHA and runs full feature CI, including
Linux Shell probes. Windows x64 and macOS diagnostics still require
`native_diagnostics`. Check the next PR's Rust cache steps for restores.
A cold PR still runs all selected checks, but its retry cannot use a new
PR-local cache.

Eight jobs can save CI dependency caches. Ticket and Server settings seed
Agent and Server. Observer tests read the Server cache. The Shell probe
keeps a separate Ubuntu 22.04 cache. All five package shards read the
dependencies saved by packages-4. Each ARM64 target and MSRV has its own
cache. Lint supplies Documentation and the targeted checks. The Cargo
isolation test never restores a cache. Documentation builds a fresh Rustdoc
site and packages `target/pages` with the current source receipt.

### Leave space for native release builds

Before a warm run writes anything, `scripts/ci-cache-budget.cjs` reads the
repository cache inventory and reserves 4 GiB of the 10 GiB budget for the
five native targets. It counts every other cache, including other branches
and older generations. It estimates each missing CI archive from compressed
sizes observed on hosted runners. The estimate does not enforce a GitHub
storage partition. Review it after a dependency or compiler change.

The warm run lists eligible writers in Validation Source. If the inventory
is incomplete, or a graph already has a cache, the affected jobs only
restore dependencies. Tests still run. After a toolchain change, check the
exact missed key in the job log. If a stale CI generation occupies that
slot, retire only its confirmed cache ID before warming again.

To restore missing release dependencies without publishing, run this
workflow on protected `dev`.

```bash
sha=$(gh api 'repos/{owner}/{repo}/branches/dev' --jq .commit.sha)
gh workflow run warm-executable-cache.yml --ref dev -f snapshot_sha="$sha"
```

Each native runner checks the release key and compiles only on a miss.
The warm run uses the committed frontend. The publisher still stamps the
version, rebuilds workspace crates with the sealed frontend, and verifies
each executable.
