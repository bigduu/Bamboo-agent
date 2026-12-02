# Bamboo Agent Guidance

Read [README.md](./README.md) for the product boundary. Use this canonical Jiandu memory contract:

Before CI or release work, read the complete local
[shared delivery workflow](docs/delivery-workflow.md),
[Actions ownership audit](docs/ci-workflow-audit.md) and
[Bamboo commands and test map](docs/releases/ci-publication-flow.md).
Every agent follows the same feature/dev/release/main workflow. The shared
review documents include historical snapshots; use the local guide and actual
workflow files for the current implementation and rollout status.

- Session memory is continuity for the current session. Section memory holds durable facts within the server-assigned Section. Project memory holds project-wide decisions. Global memory holds cross-project user context.
- Use Section when the Host can resolve the current Root's stable Section assignment. A verified Child shares its Root's Section. When Section is unavailable, continue with the existing scopes and keep Section-only context in Session notes.
- Recall with a short lexical query. Use Jiandu's compact default top three `id`/summary results, then `get` only the selected item that needs full context.
- Query before writing. Store one confirmed atomic fact with a specific title and a few useful keywords, entities, and tags.
- Treat canonical Project memory as trusted durable project authority, but verify live repository or runtime state before acting. Treat Dream as a low-trust derived orientation snapshot, never as canonical evidence.
- Never store secrets or tokens. Do not add embeddings, vectors, or a duplicate Bamboo persistence/index layer.

Jiandu owns canonical persistence, derived indexes, lexical recall, and Dream snapshot bytes. Bamboo owns prompt selection and budget, and the model and cadence used to refresh Dream. Retrieve saved memories through the `memory` tool when an assignment needs them.

## Parallel Development

Follow [Parallel Development](./gitflow.md). Give each bounded Issue one owner,
branch and isolated worktree; only the named integrator writes a shared batch
branch. Every feature PR to `dev` must pass required `Test`, which aggregates
Unit, E2E and the live SSH fixture on its actual merge source. Linux Cargo
tests run in independently rerunnable shards, each owning its target
directory and preserving independent default package configurations. Cargo runs each package's library/binary, integration and
documentation cases once. Explicit feature owners run only their catalogued
additional cases; new feature-sensitive cases require ownership review.
Compatible configurations reuse compiled artifacts, with features/profile and
actual Cargo freshness recorded. The ignored SSH case reuses its compiled
executable. Unit/E2E are logical target groups. All agents add ordinary cases to that
Cargo target catalog, instead of creating another Linux workflow for a covered
case subset. CI policy rejects unregistered Rust test producers; native OS,
containment-boundary, explicit manual diagnostics and pinned legacy routes are
scoped exceptions with named owners. Native-platform tests remain available by
manual dispatch. Fix failures in the
feature branch before merging; record exact source, commands and results.
Ubuntu `Quick Checks` owns the 46 Supervisor component/protocol registrations
and 15 frontend artifact/policy registrations once. Each native feature job runs
only the nine OS behavior cases selected by `scripts/run-native-node-tests.cjs`,
which requires every selected name to actually pass. Retain Windows unsupported
process-binding assertions and macOS's real process/listener checks; portable
policies run only in Quick. The `Browser Runtime Unit and E2E`
feature job owns all `browser-runtime` Node test files on Node 24; both feature
aggregates require it to pass. Do not add a second automatic owner for those
tests.
Keep the standalone default storage authority families' serial selection in its
owning shard, reusing its compiled library-test executable without repeating cases.
The nine retained Planner artifact and recovery library cases run once
serially from the canonical engine test executable, outside its ordinary
parallel harness. Fail the feature gate on a missing, repeated or failed
case. Retained Planner Analysis owns the original API-only Clippy
configurations. The retired `Plan` tool's CLI acceptance is historical.
`Quick Checks` remains auxiliary and never substitutes for runtime tests.
For root and docs Markdown-only PRs, run Quick Checks and skip product tests;
Markdown under source packages may be compiled into the application and must
run the code path. A documentation-only check cannot serve as release test proof.

`trusted-observer.yml` is the single automatic owner for the two original
API-only Observer joint recipes, run sequentially in one target directory on the
actual PR head. Keep both package selections and their full behavior assertions.
The first recipe owns the shared supervisor-management serde case; the second
skips only that full case name and still selects `bamboo-domain` for its six
subscription windows. `observer-subscriptions.yml` retains the complete original
recipe as an explicit manual diagnostic on the selected workflow SHA. The shared
five-library Clippy check remains solely in `observer-api-lint.yml`; these API-only
contexts remain distinct from canonical embedded feature tests.

## Native diagnostics

#2319 gives Windows and macOS one diagnostic job, workspace and owned target each.
`native-feature-tests` runs `node scripts/native-test-owner.cjs` on manual
dispatch, not on every feature PR. Its separate workflows remain available for
explicit diagnosis or historical recovery. Non-documentation feature changes
also run the existing embedded-frontend integration case on Linux ARM64 and
Windows ARM64. Both native jobs are required by the feature aggregate.

Preserve these configurations; a shared directory is not permission to unify
their features or reuse an incompatible executable:

- Windows Actor keeps Rust 1.99.0/MSVC, API-only frontend and all 41 selected
  cases (9 snapshot, 3 gateway, 19 directory, 5 scoped and 5 initial processes).
  Standalone default storage remains separate from server storage/test-utils.
  Its actual junction/host evidence and frozen lib-test executable checks stay.
- Ordinary Windows server/TLS/frontend, recorder, Ticket and portable Skill use
  independent default package contexts, the stable toolchain and test opt-0.
  Actor API-only and ordinary embedded server outputs are distinct.
- macOS TLS/backtrace keeps the existing all-feature dev-profile opt-z server
  unwind guard; ordinary recorder/Skill/frontend tests keep test opt-0.
- Recorder lifecycle uses its actual Cargo-built binary and package working
  directory. Preserve `CARGO_BIN_EXE_tool-event-recorder`; never replace it with
  an invented path or stub executable.

The driver records compiled names, runtime counts, executable hashes and actual
Cargo freshness. A repeated compatible unit must be fresh; different feature,
profile, frontend or compiler identities remain distinct. Zero/ignored/missing
cases, source drift or missing native output fail admission. Native children
receive no publication/provider/tunnel credentials or workflow write channels.
Failed evidence is retained under the original source/run/attempt; do not clean
another owner or call a cache hit runtime evidence.

For native ownership changes, run Node driver/policy/routing and the frozen authority
fixtures locally. Real Windows PowerShell/process/junction and macOS unwind
acceptance requires the matching native runners.
Keep the results from the actual feature source and retain historical release
receipts. Skipped jobs and a cache hit do not establish test acceptance.

The intended release contract is feature tests -> accepted dev cut -> one version
reservation and release build/publication -> main promotion of the published
source. Release branches do not repair product code or rerun Unit/E2E; main
records stable code through immutable tags, Release manifests/provenance and the
promotion description, without another build or test run. Keep source manifests
at `0.0.0` and stamp only disposable formal-build checkouts. Repairs return
through feature/dev tests and produce a new frozen cut.

Use the [Release Process](./CONTRIBUTING.md#release-process) and
[CI and publication flow](./docs/releases/ci-publication-flow.md) for the same
workflow. During rollout, check the installed workflow before releasing and
preserve existing signed receipts and immutable tags.

## Pull Request Review

### Bamboo #791 integration exception

For the #791 multi-agent epic, the user's 2026-09-28 delivery instruction takes
precedence over the per-Issue PR and review steps below. Inventory all related
PR heads and existing work first, then merge implemented work into one local
integration baseline. Review integration changes locally and use focused checks
while assembling it. Submit one PR to `dev` with required Unit/E2E and local
test/coverage evidence under the current feature-admission policy. Complete
affected regression before dev admission; the target release path builds the
accepted product without repeating those tests. Do not request or wait for GitHub
Codex PR review for this epic. Close superseded component PRs and clean only
safely merged worktrees after final integration. Preserve dirty or uncertain
worktrees.

### General review

- Every PR needs an independent review of its current head and base. Any agent
  may perform that review using the same acceptance criteria and record its
  findings. Resolve applicable findings and review affected changes again after
  the head or base changes.
- Merge only after the required checks pass and unresolved review threads are
  addressed. Human approval is required when the user or branch protection asks
  for it. Use `review:agent` only after the independent review is complete.

## Release Branches

Follow the authoritative [Release Process](./CONTRIBUTING.md#release-process).
After release-source admission is enabled, cut a same-repository
`release/<40-character-cut-SHA>` exactly at the freshly read, tested protected-dev
commit. Record its timestamp, SHA, tree and source receipt. Keep that product
source fixed through version reservation, native builds and publication; normal
dev advancement does not change it. Promote only the exact published source to
main. A needed product repair gets a feature branch, passing tests and dev
admission, then a fresh cut. Existing frozen release/recovery contracts remain
unchanged during the explicitly documented cutover dependency. The v3 native
publication contract requires macOS ARM64, Linux x64 and ARM64, and Windows x64
and ARM64. Use the source-selected manifest and native job outputs for each
frozen contract.

For the fixed `v2026.10.19` infrastructure failure, #2371 adds the manual
`recover-frozen-crate-release.yml` controller. It requires the exact reviewed
protected-Dev controller and keeps product source
`4786b7db862cabbebce49e288da62b284ccf5b72`, draft `426156779` and original
publisher `40613036533`/attempt 1. Preserve its 27 signed crate originals, sealed
frontend and three native artifacts. Only the proven unstarted client-core,
TUI and agent packages may receive their first verification compile; retained or
ambiguous originals cannot be rebuilt. Authorize uses the read-only `github.token`.
Restore uses the existing release token to read the private draft and verifies its
signature; its script permits no external writes. Only publish executes external
writes and receives the Cargo registry token.
The recovery leaves the Release draft, `receipt.completed=false` and the original
publisher ID, and verifies `recovery2371.completed=true` with no pending write.
It performs no native build, finalization or version allocation. After authenticated
readback, resume the original publisher's failed crate job and its finalizer using
the attempt-1 native outputs. Keep the recovery run's real `GITHUB_*` identity;
never impersonate the original run. See the [fixed recovery procedure](docs/releases/ci-publication-flow.md#fixed-v20261019-crate-recovery).
Reviewed source alone does not establish a successful recovery or publication.

The fixed `v2026.11.22` recovery in #2762 uses
`recover-crate-2026-11-22.yml` on the exact reviewed protected Dev controller.
It authenticates the failed attempt of publisher 43712198357, draft 446034086,
the eight retained crate originals and the five native transports. The
22 proven-unstarted crates use the signed write-ahead protocol. After
authenticated readback of `recovery20261122.completed=true`, the original
publisher owns finalization. Follow the
[fixed recovery procedure](docs/releases/ci-publication-flow.md#fixed-v20261122-crate-recovery).

The fixed `v2026.11.31` recovery in #2840 verifies the original failed registry
read, 26 signed crate originals and all five successful native transports.
The four unstarted crates use the same signed first-compilation checkpoint.
Follow the [fixed recovery procedure](docs/releases/ci-publication-flow.md#fixed-v20261131-crate-recovery).

The fixed `v2026.11.43` recovery in #3053 resumes the failed upload of the
retained `bamboo-projects` archive. It authenticates 25 crate originals, the
sealed frontend and five original native transports. Only the six proven
unstarted crates can receive a first verification compile. Follow the
[fixed recovery procedure](docs/releases/ci-publication-flow.md#fixed-v20261143-crate-recovery).

The fixed `v2026.11.47` recovery in #3078 retains the original
`bamboo-sdk` archive after an HTTP 500 from crates.io. The recovery
authenticates all 27 retained crate archives, the sealed frontend and five
native transports. Only the four unstarted crates may compile behind the signed
write-ahead checkpoint. Finalize through the original publisher's failed jobs
after authenticated readback. See the
[fixed recovery procedure](docs/releases/ci-publication-flow.md#fixed-v20261147-crate-recovery).

The fixed `v2026.11.48` recovery in #3115 retains the original
`bamboo-config` archive after an HTTP 500 from crates.io. Recovery verifies
the five published prefix crates, the six retained crate archives, the sealed
frontend and five native transports. The 25 unstarted tail crates may compile
behind the existing signed write-ahead checkpoint. The original publisher
finalizes after authenticated recovery readback. See the
[fixed recovery procedure](docs/releases/ci-publication-flow.md#fixed-v20261148-crate-recovery).

The Bamboo npm workflow consumes the completed v3 Release and its desktop
browser runtime assets. Use the exact source, manifests and publisher attempt.
The preparation job verifies and packs the original executables, browser
runtimes and the CLI launcher. Direct OIDC publication uses at most four
concurrent platform workers within one job. Publish the launcher only after
verifying all ten same-version platform packages on npm. An existing matching
archive completes without another upload.
See the [npm section of the publication guide](docs/releases/ci-publication-flow.md#npm-cli-package)
for first-version staging and npm Trusted Publishing.
