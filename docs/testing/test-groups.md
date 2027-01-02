# Local grouped Rust tests

This local controller reduces the scope of a retry and supplies the shared
routing/list/count checks for [CI test blocks](ci-test-blocks.md). CI subdivides
each crate and target independently with a ten-minute cap; local thematic groups
are not the CI matrix. Follow the current owner of a shared build window.

`scripts/test-groups.cjs` uses Node 18+ standard library and existing Cargo/libtest.
Its Cargo JSON, executable hash, `--list` and runtime count checks follow the
existing `scripts/actor-windows-native.ps1`. That script keeps its own exact
48-case Windows acceptance contract; a generic platform group does not replace it.
No nextest installation or paid service is required.

## Full default suite

Run `node scripts/test-full.cjs` from the repository root to execute the default
Cargo test selection with bounded parallelism. The command builds the tests
once. Fixtures with tight startup, interrupted-write or free-space
requirements run first in isolation. A serial queue runs the remaining Agent
targets and the Server integration targets that start their own subprocess
fixtures. The other Server integration targets run in a separate serial queue
after the Agent library's external command probes finish. The Server skills
proofs stay together so their shared test lock still limits their I/O. A combined
catalog checks the Server library partitions against the unfiltered binary. The
concurrent stage uses up
to three test processes by default. Set `BAMBOO_FULL_TEST_PROCESSES` to select
a different process count.

Each libtest invocation inherits the caller's environment and keeps the default
ignored-test behavior. Cargo runs the default doctests after the test binaries
finish. A new evidence directory holds per-process logs and a completion
summary. Pass a path as the first argument to choose that directory. The full
runner puts Ticket fixtures in the test temp directory. Cargo runs retain their
usual Ticket fixture log location. Use the same short `TMPDIR` path for both
runs when comparing timings.

The group commands below retain separate evidence for focused runs.

## Inputs and compile boundaries

Choose one explicit build profile per evidence directory. Compile once for that
profile, then run groups directly from its recorded executables. A group run,
list, summary or retry never invokes Cargo. Another profile needs its own compile
receipt, while Cargo can reuse compatible artifacts in the owner's target/cache.
Do not copy `target` or race another writer of that target.

| Profile | Existing input preserved | Limits |
| --- | --- | --- |
| `default` | `cargo test --locked --no-run`, default-members and default features | Includes Server `env_cache_isolation`. Doctest artifacts require a separate invocation. |
| `all-features` | `cargo test --locked --all-features --lib --tests --no-run` | Separate E2E feature selection, includes required `test-utils` targets |
| `storage-standalone` | `cargo test --locked -p bamboo-storage --lib --no-run` | Retains standalone features; server-unified `storage/test-utils` is different evidence |
| `macos-server-dev` | `cargo test --locked --profile dev -p bamboo-server --all-features --lib --no-run` | macOS only; rejects `__eh_frame section too large` in compilation diagnostics |
| `ssh-live` | `cargo test --locked -p bamboo-broker --test russh_live --no-run` | Original standalone real SSH input, separately selected in its owned Docker fixture |

The ordinary default-member set excludes analytics and tool-event-recorder.
Profiles never silently replace that set with `--workspace`. The compile step
compares emitted test artifacts against `cargo metadata --no-deps` targets,
records disabled required-feature targets, and fails on a missing, duplicate or
unexpected artifact. An artifact containing zero tests is explicitly reported,
for example when its platform `cfg` disables all its tests. An entirely empty
profile fails.

Each receipt binds the exact clean SHA/tree and checkout, build command, actual
Cargo artifact features/profile, toolchain bytes/version, Node version, host OS
and architecture, runtime flags, runner/config, Cargo configuration files in the
checkout's ancestors and Cargo home, and a digest of the environment.
Environment values are not written to the receipt. Changed inputs require a new
receipt. There is no cross-SHA or cross-platform equivalence claim, even when
trees match. Review comments without input changes do not invalidate evidence.

The receipt hashes **all emitted executables**, including application binaries
referenced by `CARGO_BIN_EXE_*`, and discovered runtime shared libraries. It runs
each test in its Cargo package directory, supplies the package/manifest and
build-script `OUT_DIR` context, and reconstructs Cargo's dynamic-library search
directories. Original absolute executable paths remain valid and are not moved.
It rejects changed/missing bytes. Existing host system libraries, services and
external tools still belong to the original environment; this is not a hermetic
archive or a release-installation test.

## Groups and selection

The first thematic groups are `config-credentials`, `llm-retry`,
`engine-compression`, `session-permissions`, and `frontend-resources`.
`restart-takeover`, `cross-process`, `browser`, and `platform` are independent
expensive groups. `other` retains every remaining test. The configuration uses
actual package/target identities, with namespace routing inside shared lib-test
binaries; it does not assume each topic has its own Cargo target.

More specific routes precede broad package routes. Equal-priority conflicting
routes fail. Every enumerated test must appear in exactly one group, and the
combined group set must equal the full inventory. `other` is visible in the
final summary and must pass for completeness. A selected unknown group, a
duplicate group or a group with zero matches fails before runtime. Groups that
cannot exist in the chosen profile/platform are listed as unavailable.

Full and ignored-only `--list` inventories freeze the actual test names. Before
a group runs, its command filters are listed again and compared with the exact
frozen name set. Pure namespaces are batched; a substring collision uses an exact
test selection. This avoids both giant argument lists and one process per test
for normal namespace groups.

Default ignored behavior is unchanged: ignored tests are inventoried, remain
skipped, and are counted separately. `--ignored only` runs only ignored tests;
`--ignored include` runs them alongside regular tests. Both need an explicit
invocation and have separate result identities. Some ignored cases are child
fixture entrypoints or require real credentials/services; only select them with
their existing prerequisites and fixture contract. An ignored count is never
reported as an executed/passed test.

### Root writer expiry ownership

The ordinary Engine unit test
`session_repository::parent_outcome_lease_tests::surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache`
uses the existing test-only five-second lease override. It still observes actual
durable directory expiry with two real repositories, retains the old task through
takeover, and checks stale Main/cache writes against the successor.

The integration case with the same final name in `root_parent_outcome_writer`
is the default **60-second** production-lease witness. It is inventoried but
ignored on the ordinary path. The fixed macOS and Windows native owner explicitly
runs it as `root-default-lease`, using `--include-ignored --exact`, its required
case name, count and executable/source receipts. Run it locally when changing
lease or fixture ownership:

```sh
cargo test --locked -p bamboo-engine --test root_parent_outcome_writer -- surviving_old_runtime_scope_cannot_borrow_successor_or_publish_main_and_cache --include-ignored --exact
```

The production TTL is unchanged. A shorter isolated test is not evidence of an
equivalent CI wall-clock saving; record compile, execution and runner timings
separately when comparing the ordinary and native paths.

## Commands

List configuration or run the lightweight controller tests now; neither compiles Rust:

```sh
node scripts/test-groups.cjs groups
node --test scripts/test-groups.test.cjs
```

After the Rust window is available, use an **owned, new** evidence directory
outside tracked source, or inside the owner's ignored `target` directory:

```sh
node scripts/test-groups.cjs compile --profile default --evidence /tmp/bamboo-default-EVIDENCE_ID
node scripts/test-groups.cjs --list --evidence /tmp/bamboo-default-EVIDENCE_ID --all
node scripts/test-groups.cjs run --evidence /tmp/bamboo-default-EVIDENCE_ID --group config-credentials
node scripts/test-groups.cjs run --evidence /tmp/bamboo-default-EVIDENCE_ID --group llm-retry
node scripts/test-groups.cjs retry-failed --evidence /tmp/bamboo-default-EVIDENCE_ID
node scripts/test-groups.cjs summary --evidence /tmp/bamboo-default-EVIDENCE_ID
```

`run --all` explicitly selects every available group, including expensive groups.
Multiple `--group NAME` options select affected groups. A successful scoped `run`
exits zero for its requested groups while its summary still names all unrun or
failed groups. `summary` exits nonzero until **all** available groups have valid
passing results for that profile and ignored mode. `--list` validates selections
without creating runtime passes.

`retry-failed` reruns only groups whose latest runtime result failed under the
same receipt/mode, keeping every previous attempt and valid passing result. It
does not turn missing groups green. No automatic retry hides a real failure.
After a source/lock/feature/environment change, compile a new receipt and run the
affected groups. This first version deliberately does not import unaffected
results from a different SHA; proving that equivalence is a separate follow-up.

## Evidence, exits and coverage

The controller locks its evidence directory against a second controller writer.
It never replaces a compile directory, group attempt, process log or result.
`artifacts.json` contains input identity, hashes and both test inventories.
`runs/NNNNNN/GROUP/` retains preflight/runtime stdout, stderr and `result.json`.
Each result includes its selection key, timeout, counts, controller exit, actual
child exits/signals and timings. `runs/NNNNNN/summary.json` records the combined
state using the latest result for every group. Earlier failures remain readable.

Every group has a cumulative timeout, including its preflight lists, and runs
serially with `--test-threads=1` and `RUST_MIN_STACK=8388608`. These are local
runner settings, not a CI concurrency or scheduling policy. Nonzero process
exit, missing/incorrect counts, unexpected ignored counts, signal, timeout or
changed artifacts fails the group even if stdout claims success. Other selected
groups continue after ordinary failures. Cancellation stops new groups, kills
only the controller's own child process tree and retains received output.
Existing fixture-retained paths remain in their original logs; the runner does
not collect arbitrary config/session stores or upload artifacts.

`completeWithinSelection` covers the chosen ignored mode; `coverage` names the
full inventory, selected count, omitted regular tests in ignored-only mode, and
tests without accounted results. Ignored-only success cannot set
`completeWithinProfile` while regular tests are omitted. `completeWithinProfile`
requires the whole inventoried profile under its explicit ignored semantics;
`fullAcceptance` is always false. The summary lists coverage outside this controller:
doctests from bare `cargo test`, excluded workspace members, other feature or
platform profiles, examples, lint, external Node suites, real SSH, browser UI
acceptance, the native Windows contract, and packaging/install/publication tests.
Retain those existing validation paths and all actual promotion checks. These
local receipts do not create or transfer a required GitHub status.

## V2 Actor checkpoint benchmark

Run the ignored storage benchmark separately in a fresh process on a local
filesystem. Use the same toolchain, release profile and sample count when
comparing revisions.

```sh
BAMBOO_CHECKPOINT_SAMPLES=20 cargo test --locked --release -p bamboo-storage --lib actor_checkpoint_cost -- --ignored --nocapture
```

The fixture opens a temporary store and starts real Root and Child activations.
Each row reports elapsed microseconds after one warmup. Root message text
sizes are 0, 10 and 35 MiB. The two larger cases add 1 MiB to the Child.
Full saves append a short reply, runtime saves preserve history and receipts
use fresh call IDs. The test checks publication and reads back history
through a second store. Compare median and P95 for each operation. This
single-tree workload does not measure whole-server CPU or writer contention.

Set `BAMBOO_DISABLE_ACTOR_PROOF_CACHE=1` for a control run. By default, a
writer can reuse validated control fields when a fresh read matches the
previous Main byte for byte. Retained Main and projection buffers share a
64 MiB process budget and are released with the last clone of each proof.
Busy or full caches fall back to complete validation. Snapshot publication
still decodes the full transcript. The switch leaves the Child Token cache
and ordinary control reader unchanged.

### Child Token publication under a Supervisor

```sh
cargo test --locked --release -p bamboo-storage --lib supervisor_child_token_cost -- --ignored --nocapture
```

The temporary store has a Supervisor with 12 MiB of messages, 330 KiB of
metadata and one active local Child. After warmup the test reports ten
publication times in microseconds. Each publication checks the live tree
before and after locking and once per sink. This measures storage work,
excluding model and UI latency.

On macOS, Linux and Windows a Child can reuse an unchanged, validated
Supervisor generation while Main and every referenced history log remain
under watch. The Supervisor projection must fit in 1 MiB of the existing
4 MiB shared cache. Unwatchable files, pending questions and oversized
projections use full reads. Set `BAMBOO_DISABLE_CHILD_TOKEN_CACHE=1` for a
full-read comparison. Durable Child checks use the separate writer proof
and always compare fresh content.

### Running Root checkpoint transaction

An ordinary Root can lose at most its latest recoverable tool round on
process failure. This requires the bound Root writer, noninteractive
permissions and an entire batch of native Read or Glob calls. Reject
shadowed tools, malformed arguments, tool hooks, native transcript items,
managed work and recovery modes. Mixed batches, commands and writes still
require a durable assistant intent before dispatch. A failed intent
checkpoint must prevent their execution.

The runner pairs recoverable calls and results in memory. For a complete
successful text-only suffix with unchanged ledger events it can start the
next model request while the existing writer commits the pair. This may
incur provider costs even if the write fails. Discard the reply on failure
or a conflicting merge. The transport may receive at most eight private
frames before confirmation. It stops at the first error or EOF. No event,
tool dispatch or retry registration may escape this boundary. On success
the stream handler receives the prefix in order, exactly once, then the
original stream. A slow request retains its live retry path. Changed inputs
and incomplete results use synchronous reconciliation. No detached save
survives cancellation.
Run `cargo test --locked -p bamboo-engine --lib -- observation_admission observation_handoff`.

Direct checkpoint returns and
callback-based saves must retain the same execution-local token budget,
manual compression request and project-scoped context. None of those
fields should be recovered from disk. Run
`cargo test --locked -p bamboo-server --lib execution_input_http_checked_queue_reaches_exact_ready_spawn_once`
to exercise a real skills_list and skills_read sequence. Test rejection with
`cargo test --locked -p bamboo-engine --lib activation_tool_call_checkpoint_failure`.

The running Root writer takes the lifecycle and Task read guards, then
the per-session writer. It loads the current Main, runtime, presentation
and committed history once for reconciliation. A registered execution can
reuse a validated Main generation across runtime-only saves, publication,
empty Inbox inspection and the next checkpoint. Child writers keep a
separate proof for the child and each ancestor within the host scope bound.
Every fence compares fresh Main bytes and verifies each committed physical
history prefix. Plain and framed JSONL share a single hydrated copy with
line-feed offsets under the existing 64 MiB writer budget. The append
cache can borrow that generation through a weak reference. A comparison
keeps its permit alive and checks the physical delimiters. An expired
reference requires fresh validation. Writers release the old transcript
after reconciliation, before encoding the next one. A resident handoff
without a sidecar keeps its previous Main for recovery. Each snapshot
reader decodes its own complete history. When a transcript cannot fit or
has quoted multiline rows, a smaller fields-only proof can still verify
the complete physical prefixes using the committed SHA-256 digests. A
snapshot skips that proof and verifies the streams while loading them.
A missing registration, busy proof or exhausted budget permits a full read.
The registration expires with execution renewal. Sidecars, metadata, actor
records, input and tool permissions are checked independently every time.
Uncommitted tails are invisible. The private candidate is adopted only
after publication.
Generation, ownership, lease, Task and publication checks remain live.
An error after admission cannot fall back to another writer.

Input claims, inherited waits, other authorities, intentional rewrites,
finalization and backends without the writer retain their own protocols.
A full snapshot write alone cannot adopt a newer Task.

Run `cargo test --locked -p bamboo-storage --lib -- running_checkpoint checkpoint_projection incremental_compaction`.
Park a peer before Main publication, queue a stale append and release the
peer. Verify both suffixes in order in the cache, return value and reopened
store. Exercise cancellation, ownership loss, Task adoption, equal-length
changes and uncommitted tails.

Incremental checkpoints queue only the placement, search revision and
logical Main manifest digest. The coalesced worker hydrates the referenced
history once a job is due. It skips a stale revision or a different Main
under an unchanged revision. Search and compaction then run concurrently.
The SQLite transaction rechecks the marker. Compaction also verifies the
manifest and checks the physical generation under its nonblocking writer.
A busy writer leaves a readable incremental log. Flushing waits for both
jobs. Live list placement and the confirmed execution cache remain synchronous.

Use identical CLI Read probes with bypass permissions. Expect one
incremental Main commit, one usage receipt and one `root_checkpoint_base`
per eligible turn. Measure both provider turnaround and continuous tool
throughput so overlapping a commit cannot hide a backlog.

### Live gauges and model receipts

Compare identical CLI probes against the same local model. Keep the call
IDs, command exit codes, file readbacks, model counters and event order in
the checks. A missing gauge under channel or registry pressure is allowed.
A missing usage receipt in a completed normal run is a failure.

- `TokenBudgetUpdated` is a display sample. Both forwarders use the same
  run ID, publication fence and registry snapshot boundary for replay and
  broadcast. This path should not acquire a session file lock. Reject a
  retired run even if a replacement reuses its ID.
- The pre-dispatch interval starts at stream completion. Count runtime lock
  acquisitions through the first tool start. For an isolated native read
  expect the receipt writer alone. A separate writer can still run there.
- Verify `mode=Observation` only on eligible read statistics. Expect
  `mode=Durable` for commands, mixed requests, final responses, retries,
  failures, stops and runs with usage hooks. Retain a confirmed intent
  before dispatching effects. Cut the process at the next request and at
  Write start. Refuse the prior Main commit or the Write intent and verify
  no file change. These checks cover process loss, not sudden power loss.

Run `cargo test --locked -p bamboo-engine --lib -- budget_gauge root_actor_event_forwarder_tests usage_reaches root_receipt_preserves`
and `cargo test --locked -p bamboo-storage --lib -- model_call_usage`.

### Request preparation and publication

An ordinary StateFirst round uses the archive trigger on active history
and fits the outgoing request after tool selection. Look for
`dispatch_fit` and check the provider footprint against the sent request.
When it exceeds the input limit, restore the ledger before refitting the
already transformed messages. Preserve the latest user message and intact
history when required. A checkpoint rebase forces fresh wire preparation.
Standalone estimates, retrieval evidence, summary fallback, special
advisories and retries retain their separate projection.

Run `cargo test --locked -p bamboo-engine --lib -- dispatch_fit_`.

A request draft owns the previous context ledger, native transcript and
update time until confirmation. Drop the future during preparation and
during a blocked write. Check that an incomplete merge, rejected checkpoint
or retry leaves the prior request intact. After a successful commit, keep
the committed version even if a same-ID message edit or changed provider
route invalidates the private response. A control change requires refitting.

Run `cargo test --locked -p bamboo-engine --lib -- request_draft:: observation_handoff`
and `cargo test --locked -p bamboo-storage --lib -- registered_root_ root_runtime_guard framed_proof_rechecks concurrent_large_proofs shared_snapshot_checks warm_child_proofs writer_proofs_verify empty_root_turn_checks`.
Inspect `main_generation_reused` with `snapshot=true` for full reads and
`snapshot=false` for field checks. `fields_only=true` identifies a digest
check under a compact proof. Corrupt an existing history prefix
without changing its size and require both views to fail.

### Handoff from a model response to tool execution

Run `cargo test --locked -p bamboo-engine --lib -- observation_admission observation_handoff sequential_tool_boundary concurrent_calls_share_authority cancel_interrupts_checkpointed_failure`.

Check three separate commitments in the same stream.

1. The previous Read or Glob call and its results must be committed before
   exposing the next model response. A failed commit discards private frames.
2. The current model call publishes its usage receipt. Receipt classification
   alone cannot grant permission to run or defer an intent.
3. A candidate native read refreshes authority before deciding whether to
   pair the intent with its results. Tighten Auto to Default during inference,
   then refuse the intent write. Expect an error and no ToolStart. For durable
   intents, read authority after the write, which can merge newer controls.
   Concurrent siblings share their first read. A subsequent dispatch window
   refreshes again after session changes.

Time the complete receipt-to-execution interval. The
`observation_intent_deferred` event now follows the first authority read.
Compare the same CLI streams, sibling counts, mixed calls and failure probes.
Keep initial startup, synchronized cross-version runs and separate concurrency
repeats distinct from the six primary scenarios.

### Streaming native Reads

The provider adapters own wire decoding. Feed both indexed and unindexed
fragments through Bamboo's tool call accumulator. A complete JSON object with
an existing identity is only a candidate. Keep receiving frames while the
ordinary Root checks live permission and reads regular files in its workspace.
An immediate response, a cancelled stream or a failed attempt must never wait
for this work. No private result grants a future Write or Edit.

Exercise split and interleaved Chat arguments, Responses item completion,
Anthropic input deltas and Gemini function calls. Delay the terminal event
after the last argument. Measure first private file work separately from the
normal ToolStart. Only count work that was adopted after the authority and
byte rechecks as useful early execution. Verify the next request contains
exactly one result per accepted call. Include a no-delay control.

Change arguments, add a mutating sibling, tighten permissions, interrupt the
stream and replace the file with different bytes at the same size and mtime.
Expect a fresh Read or rejection at dispatch. Observe no early read baseline,
tool events or side effects. Check intent-before-execution under write failure.

Run the default suites filtered by `streamed_read` in bamboo-agent-core and
bamboo-tools and `observation_admission` in bamboo-engine, alongside the
existing stream, provider, storage and tool scheduling tests.

### Optional Jiandu prompt recall

Use the CI-pinned Jiandu fixture for local memory tests. Set
`BAMBOO_TEST_JIANDU_PLUGIN` to the absolute path printed by
`python3 scripts/install-jiandu-test-plugin.py`. Run
`cargo test --locked -p bamboo-memory --lib -- memory_store::` and
`cargo test --locked -p bamboo-engine --lib -- prompt_context::`.

Check a cold client with a slow verified connection. Abandon a lookup
before the first dispatch and during a reply. Only one optional exchange
may occupy the store's pipe. A busy prompt skips recall, and an explicit
operation waits for the clean frame boundary. An abandoned lookup must
never send a new scope fallback or hand its answer to the next caller.
Reject stale installation authority and discard interrupted frames.
Re-read the query and scope on every turn, including after feedback.

For loopback Read trials, compare the same 20 measured turns per CLI.
Record `jiandu_connect`, `prompt_lessons` outcomes, and the broader
`provider_turn_boundary.context_us` separately. The 150 ms deadline is
shared across scopes and the lexical fallback. A busy turn omits optional
lessons. A connection or one dispatched read can finish after its waiter
leaves. The 60-second client limit includes authentication. The optional
wire exchange has its own three-second limit within that deadline.
Explicit calls can wait behind preparation, retain their normal timeout
and never detach from their caller. Include a separate
forced cold-start run since a normal CLI can already have a warm pipe.

### Bound Root input observation

Run `cargo test --locked -p bamboo-engine --lib overdue_root` to exercise
a paused Host whose next turn runs before its timer. Only the registered
execution can service its own heartbeat before reading a snapshot, checking
turn controls or admitting input. Observe one renewal across repeated reads
and one durable copy of a queued input. After another Host claims the Root,
the old reader, consumer and writer must all fail. Keep the physical fence
checks in place throughout each operation.

An already bound file Inbox can prove an empty queue at the running
Root's canonical directory without discovering an Actor by ID. Keep
lifecycle, Task, session and tree guards through the nonblocking Inbox
check. Validate canonical Main, runtime, incarnation, marker, generation
and current activation. A missing marker must fail without repair. An
empty observation grants no authority to claim input. Unknown bindings,
contention and nonempty queues require global Actor resolution, including
the duplicate-placement check, before admission.

Run `cargo test --locked -p bamboo-storage --lib -- root_input_observation duplicate_physical_actor_id durable_proofs running_checkpoint`.
Compare the same Read workload with and without 5,000 sibling directories.
Record `root_inbox_observation` and the actual overlap of measured windows.

For a continuing ordinary Root, use `provider_turn_boundary.single_read`
to verify that permission audit, model selection, admission cursor and
tool revision come from the same validated Main/Runtime pair as the empty
Inbox observation. Check each turn independently. Validate the lifetime,
tool proof and running lease under the same guards. Release the guards
before prompt I/O. Preserve the independent authority read at dispatch.
Startup, selected receipts, migration, pending assignments, busy queues
and control revision transitions require normal admission. A missing or
corrupt authority proof must stop prompt preparation.

Run `cargo test --locked -p bamboo-storage --lib -- empty_root_turn root_input_observation`
and `cargo test --locked -p bamboo-engine --lib -- state_bridge:: round_prelude::`.
Repeat the live model switch and HTTP permission tightening tests. Compare
tool completion to round start and request arrival against the same CLI
workload. Separate session lock, tree lock, placement and read times.
Blocking queue time is included in read time.

### Loopback CLI tool rounds

Use a trusted local CLI on Unix with Python 3.10 or newer. Each run has
its own temporary workspace, HOME and data directory. The local SSE server
sends 2,000 text deltas at a target of 1,000 per second in the standard
workload. The runner sets `BAMBOO_PLUGIN_OFFLINE=1` to skip plugin downloads.

```sh
cargo build --locked --bin bamboo
python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --require-parallel --require-empty-inbox
```

Repeat with `--wide` for 2 to 32 simultaneous Read requests, `--rounds 20`
for a longer history, or `--sessions 2 --consumer-ms 1` for two independent
CLI processes with slow event readers. Compare the reported binary digest,
platform and load alongside each run's Read P50 and P95. The standard
mixed batch updates a fixture between pairs of reads and checks its contents.

`provider_ms` measures the loopback request through the end of its stream.
`round_ms` measures the gap until the next request. The client timestamps
ToolStart, finish and ordered completion as it consumes stdout, so consumer
delay can shift those intervals or make `after_ms` negative. Use
`lifecycle_ms` for the Host's per-call durations and `finish_to_complete_ms`
for the client-observed delivery gap, both in request order.
`peak` counts overlapping begin-to-finish
lifecycles. The shortest Sleep must deliver its result before all siblings
finish under `--require-parallel`. A paired Read can confirm its single
checkpoint during the next request. Its lock and commit stay with the
originating batch, so persistence times can overlap the next stream.

### Tool resource conflicts

Run `cargo test --locked -p bamboo-tools --lib -- parallel:: tools::file_change::`
and `cargo test --locked -p bamboo-engine --lib -- runtime::runner::tool_execution::`.
Exercise mixed calls under noninteractive admission. Interleave two literal
sleep commands and reads, then supply the requested verification decision
before measuring five commands of different durations. The fifth should
start when any of the four slots becomes free. Check actual exit codes.

In a single request, write two new files and read each back. Repeat with
edits. Independent writes can overlap. Each read must observe the matching
write even when the first result is waiting on an unrelated command.
Result messages and completion events must remain in request order.
Cancelling a waiter must release its reservation without bypassing an
earlier writer. A timeout affects only its own call.

The runner shares one admission snapshot until the next session boundary.
Interactive mutations, opaque commands, active control scopes and before
hooks retain the session owner. Unknown read footprints conflict with file
writes. Multiple sessions in one process serialize the final validation
and replacement of the same path. External programs do not participate.

### Checkpoint, receipt and tool admission

In a registered ordinary Root, inspect the interval from the stream
completion to the first tool start. The paired checkpoint must settle
before response consumption. A successful read-only usage receipt still
acquires its own writer and rechecks the live actor before replacement.
Use `main_generation_reused` with `snapshot=false` to count exact-byte
matches for the receipt. A busy cache, a different owner or a failed match
cannot authorize a tool.

Every dispatch window refreshes the current permission and tool proofs.
Look for `tool_authority_refreshed` before `observation_intent_deferred`.
When Runtime links to Main, `tool_control_generation_reused` records a
bounded match. An independent Runtime write supersedes that link. Test
both a tightened permission during publication and an invalid replacement.
Only successful, hook-free native Root observations on the first attempt
can overlap admission and execution with publication. Their analytics
log shares the turn's writer. Compare the timestamps of
`model_usage_receipt` and the first tool start in the same provider call.
Either can arrive first. Require one successful `observation_usage_join`
before reporting success or sending another request. Its `wait_us`
includes any remaining analytics append. A failed receipt stops the run.
When live policy invalidates admission, join before recording the intent.
Mixed or effectful calls, terminal answers and usage hooks continue to
require synchronous receipts. A mixed or effectful round still requires
its own durable intent before execution.

Run `cargo test --locked -p bamboo-storage --lib -- registered_root_shares framed_proof_rechecks observation_usage`
and `cargo test --locked -p bamboo-engine --lib -- observation_receipt_can_overlap observation_admission observation_handoff usage_observer`.

### Active Root checkpoint timings

An incremental commit retires the cached recent history before the first
possible Main append. The next history read loads a versioned tail. Local
Session list publication and the search revision still complete under
the writer. The coalesced worker decodes one generation for search and
compaction. Before replacing files it tries the writer lock and checks the
revision, original Main bytes and any linked runtime marker again. A
busy writer or stale generation leaves the newer files alone.

Run `cargo test --locked -p bamboo-storage --lib -- running_checkpoint_reloads incremental_compaction checkpoint_projection`.

In a debug CLI trace, group the following events by tool round. For
`observation_intent_deferred`, include events through `observation_confirmed`
even when they follow the next provider request in the log. Keep the two
checkpoints of effectful turns separate when investigating an outlier.

- `checkpoint_prepare.prepare_us` measures Main preparation on the blocking
  thread, including JSONL selection and delta encoding. The active writer
  uses the same open generation for the committed manifest and append offset.
- `checkpoint_worker` splits blocking pool wait and work by role. Compare
  Main and search work with `checkpoint_runtime.plan_us` and the runtime
  action (reuse, install or separate). These jobs can overlap.
- `checkpoint_publication` reports queue, preparation, fresh ownership
  check and publication time for each target. For `model_usage_receipt`,
  publication includes the check, rename and parent sync. On macOS the
  data barrier remains in preparation and the final directory flush is
  required before acknowledging a new receipt.
- `tool_guide` reports elapsed microseconds and whether the request could
  use shared default rules. Validate the outgoing guidance and schemas as
  well as the timings. Registering custom notes must bypass the shared
  path. A connected MCP server contributes instructions once per request
  that exposes one of its exact tools. With sticky fallback, check both
  the discovery request and the next request with the loaded tool.
  For native client search, check that instructions appear only after
  a validated lookup on the current route. Hosted search can use a
  deferred tool in the same response, so keep its guidance available.
- `checkpoint_append.sync_us` measures the final Main file sync. A full
  replacement can emit stage timings without emitting an append event.
- `checkpoint_stages` reports microseconds. `staging_us` spans concurrent
  staging and includes Main preparation. `main_publish_us` includes the
  ownership check and file sync. Both are inside `filesystem_us`. The
  complete save is `elapsed_us`. These overlapping durations cannot be
  added together.

Writer proof reuse compares the entire freshly read checkpoint log and the
referenced physical JSONL prefixes. A byte change requires validation again.
This also applies to small framed snapshots. An incomplete suffix is excluded
from the next append, and corruption in any complete frame fails validation.

On macOS and Linux, active ordinary Root checkpoints may extend the
derived search revision under the same Session lock after Main commits.
The complete marker is an opaque equality token, including all separators.
A short append cannot match either queued token. A missing, malformed,
linked or full marker uses atomic replacement. The 32-UUID bound limits
the marker to 1,183 bytes. Startup still rebuilds the derived index.
Run `cargo test --locked -p bamboo-storage --lib search_revision` to
check cancellation, delayed indexing, a changed file and short suffixes.

### Root append write volume

For Root and Child sessions, `session.json` commits the control fields, Inbox
receipts and two optional JSONL prefixes. Each prefix names a generation and
records the committed byte count and SHA-256. The message log contains one
message per line and the provider log contains one native group per line.
Older inline histories migrate on the next Main write. A multiline legacy
fragment is quoted as a JSON string to preserve its exact syntax. A cold
archive is self-contained and restore recreates the logs. Older binaries
cannot read a converted session. Back up the entire directory together.

Append and sync the new rows before replacing Main. Readers ignore any
uncommitted suffix. A change to an existing row creates a new generation.
Only retire the old generation after the commit is durable. Runtime-only
checkpoints update the sidecar.

```sh
cargo test --locked --release -p bamboo-storage --lib jsonl_root_append_bytes -- --ignored --nocapture
```

This measures message log growth and the size of the replacement manifest
for a short reply at 1, 10 and 35 MiB. It excludes sidecars, indexes,
filesystem metadata and device write amplification. Full saves still
serialize and compare history. Use the checkpoint benchmark above for
end-to-end latency.

## Reproduce the CLI benchmarks

Run the offline checks with Python 3.9 or later. These check the stored counts
and exercise scoring on synthetic messages without calling a provider.

```sh
python3 -B -m unittest discover -s scripts/tests -p 'test_*benchmark.py'
python3 -B docs/benchmarks/deepseek-2026-12-24/check.py
python3 -B docs/benchmarks/deepseek-2026-12-26/check.py
python3 -B docs/benchmarks/deepseek-2026-12-26/compare.py
```

### Delegation and cold startup

Use a trusted POSIX CLI, a new output path and a dedicated environment. The
following commands make live requests. Set `BAMBOO_OPENAI_API_KEY` privately.
This example uses a loopback gateway configured for OpenCode Go with fallback
disabled. Verify the actual provider and served model from its usage records.

```sh
export BAMBOO_OPENAI_BASE_URL=http://127.0.0.1:3425/v1
export BAMBOO_OPENAI_MODEL=opencode-go/deepseek-v4.1-flash
python3 -B scripts/paired_benchmark.py --live --binary ./bamboo \
  --scenario delegation --pairs 5 --output delegation.jsonl
python3 -B scripts/paired_benchmark.py --live --binary ./bamboo \
  --scenario startup --baseline ./previous-bamboo --pairs 6 --output startup.jsonl
```

Each trial uses a fresh home, synthetic workspace and data directory, allows
180 seconds and caps requests at 22. Delegation runs ten inputs twice. Compare
`correct` for the same answer criterion and `passed` for mode-specific behavior.
Solo reads both files directly. Team requires two workers and assigned reads.
The [strict team runner](#paired-agent-team-runs) can also check worker answers.

Delegation disables automatic plugin installation. Startup keeps each CLI's
installation timing and fresh plugin state. Both binaries and the untimed
setup process share verified archives across launches and separate runs.

On macOS the runner uses `~/Library/Caches/bamboo/benchmarks`. On other
POSIX systems it uses `$XDG_CACHE_HOME/bamboo/benchmarks` or
`~/.cache/bamboo/benchmarks`. Set `BAMBOO_PLUGIN_CACHE_DIR` to a private
absolute directory to override it. Set it to an empty string for a cold
archive comparison. Relative values also disable caching.

Automatic source selection is the default. Optionally set
`BAMBOO_PLUGIN_NPM_MIRROR` to `tencent` or `npmmirror` for a download
preference. Version discovery can still query npm on a cache hit. See
[plugin downloads](../guides/PLUGINS.md#reuse-official-plugin-downloads).
The JSONL header records the requested `shared_plugin_cache` and
`plugin_mirror` settings. Older CLIs can ignore them. Keep cache conditions
consistent when comparing timings. The historical measurements below
predate shared startup caches.

An empty shared directory can make the first arm pay for downloads that
the second arm reuses. For a warm comparison, populate the cache for
both versions before collecting samples. For cold downloads on every
launch, prefix the startup command with `BAMBOO_PLUGIN_CACHE_DIR=''`.
This keeps other experiments' cached files intact. An on-demand CLI
can still complete a file task without installing either plugin.

Startup uses ledger seeds starting at 11. Use identical build profiles.
Without `--baseline` or `--with-installed`, the runner alternates between
the default and [background installation](../guides/PLUGINS.md). Adding a previous
binary covers all six orderings of three arms in six inputs, for 18 launches.
Use `--defaults-only` with `--baseline` for the two-release comparison below.
This is cold application state. Disk, DNS and provider caches can remain warm.
`first_request_s` measures launch to the first local meter reservation,
including service initialization and request preparation. `seconds` ends at
CLI exit. A post-exit wait of up to 20 seconds to collect outstanding
receipts is excluded. Exit 1 indicates a failed check or missing usage.
An unverified route or effort stops the run with exit 2. Keep every row.
An initialization failure records the input and arm with `phase=setup`,
`timed=false` and the error type, then exits 1 before launching the task.

### Default CLI startup comparison

This experiment changes the executable and leaves plugin settings at
each revision’s defaults. A fresh profile starts with neither connector.
The [current default](../guides/PLUGINS.md#jiandu-and-nova-on-demand)
checks versions after startup and installs on first use. The file task
exercises neither connector. It measures the cost of starting an ordinary
task and excludes the cost of first using a plugin.

Build each revision in its own checkout. Save each executable before
building the next. Use the provider environment above and the runner
from the candidate revision for both executables.

```sh
BAMBOO_FRONTEND_BUILD_MODE=embedded cargo build --locked --release --bin bamboo -j 4
python3 -B scripts/paired_benchmark.py --live --scenario startup --defaults-only \
  --baseline ./previous-bamboo --binary ./candidate-bamboo --pairs 12 --output defaults.jsonl
```

On 2026-12-27, we ran 12 paired inputs on a busy M1 Pro with 32 GB of
memory, macOS 26.6.2 and Rust 1.99.1. Both local release builds ran
from the same external SSD. Each launch used a new home, data directory,
workspace and process. The runner used four Tokio workers, automatic
permissions and a restricted tool set. Seeds 11–22 used two synthetic
ledgers each. We alternated launch order and started with the previous
build. Other workloads ran on the machine throughout.

| Build | Bamboo commit | Executable SHA-256 |
| --- | --- | --- |
| Previous | [`40433745e`](https://github.com/bigduu/Bamboo-agent/commit/40433745ea6b16a470fc0cfa6374e1b2737d7f1c) | `fb89cf92e49678bdd14a0fe0ea6b74f55eb6fc074a56be6cd1985673c5f7937c` |
| On demand | [`875653f07`](https://github.com/bigduu/Bamboo-agent/commit/875653f07e54854183e9640af8b1002874b26b64) | `793b1cf1c8a071807bf2cca38e32c2b387c2548d3c672ce512326a7669752ba1` |

| Default settings | Median task request (range) | Median CLI exit | Exact answers | Strict passes | Requests |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous | 13.44 s (10.685–14.932) | 19.80 s | 12/12 | 12/12 | 36 |
| On demand | 3.51 s (2.492–4.695) | 9.79 s | 12/12 | 12/12 | 24 |

The time from process launch to the first local meter reservation containing
the task prompt and the `Read` tool fell by 73.9% at the median. This
excludes time waiting for a response token. Subtracting the new time from
the old time within each pair gave a median saving of 9.46 s (12/12 wins).
That saving was 8.60 s when the previous build ran first and 11.37 s
with the opposite order. The median paired saving through CLI exit was
9.34 s (12/12 wins), including inference, tools and shutdown.

All 60 calls matched successful OpenCode Go receipts for DeepSeek V4.1
Flash at low reasoning effort, with matching token counts and no model
swap. All 24 launches are included. The previous build had registered at least one
connector at the first task request in 11/12 launches. The candidate
registered zero connectors at that point and at exit in all 12 launches.
The two arms made different numbers of requests, so the 50.6% reduction
in median time to exit includes differences in model activity. These local samples
measure fresh application state. Disk and network caches can stay warm.

[Per-launch results](../benchmarks/deepseek-2026-12-27/comparison.csv) ·
[Recompute from the CSV](../benchmarks/deepseek-2026-12-27/check.py)

#### First use of each plugin

We ran the candidate release separately with two disposable macOS
profiles, empty package caches and no test executable overrides. After
`bamboo serve` became healthy we waited for both background version
checks. Setup and list requests left each profile with **zero** plugin
registrations, bundles and cached archives.

| First request | Signed npm package | Time through first response | Follow-up |
| --- | --- | ---: | --- |
| `memory` with `session_replace` | `@bigduu/jiandu-plugin@0.10.2` | 33.86 s | Read back a synthetic marker twice from the isolated store |
| `POST /api/v1/mcp/servers/nova/connect` | `@bigduu/nova@0.3.9` | 39.20 s | Verified 37 tools and called `wait(0.1)` before and after reconnecting |

Each profile installed just its requested plugin once. We checked the
installed manifest and executable against the signed receipt. Both
packages came from the Tencent mirror. After uninstalling each plugin,
the same request left it removed, including after a server restart.

Nova used a separately prepared Nova.app 0.3.9 development service on a
private socket. This exercised the MCP connection without taking screenshots
or sending desktop input. An earlier connection also returned `ready` in
36.85 s, but our test incorrectly required the retired Chrome server. We
repeated the check against the signed manifest, which declares only
`nova`. The table shows one complete run per plugin. These times include
network and installation work and are separate from the ledger benchmark.

[First-use observations and receipt digests](../benchmarks/deepseek-2026-12-27/first-use.json)

### Earlier comparison of parallel version checks

The December 26 builds both installed missing connectors at startup.
Only the candidate overlapped npm version discovery with local initialization.

| Local release build | Bamboo commit | Executable SHA-256 |
| --- | --- | --- |
| Previous | [`a406e4d16`](https://github.com/bigduu/Bamboo-agent/commit/a406e4d163e5a82ef93b306313e5260c9b6c1e68) | `fa81bb9aa297040bd183eb395e50fa2bb4fc0de12673a150b231ca073f979db1` |
| Candidate | [`c00b55200`](https://github.com/bigduu/Bamboo-agent/commit/c00b55200ebe1f44eccb03ad52022bb2dc11be3d) | `340088be9b27b9e2cc288249a2d5f5b92235f84c85e9f67a56dc3d1098ee9b19` |

On 2026-12-26 we used Rust 1.99.1 on an M1 Pro with 32 GB of memory
and macOS 26.6.2. Both executables ran from an external SSD. Each
launch used fresh internal storage for its home, data and workspace.
We used two synthetic ledgers, four Tokio workers, a restricted tool
set and automatic permissions. Seeds 11–22 alternated which release ran
first, starting with the previous release. Each process started with
both plugins absent. There was no separate initialization.

The primary clock starts just before launch and stops at the first
local meter reservation containing the ledger prompt and the `Read`
tool. This excludes the wait for the first answer token. Auxiliary
requests can start sooner. Exit time includes inference, tool calls
and shutdown. In a separate debug preflight with seed 99, the candidate
started both npm queries by 2.87 s and reused their results at 18.17 s.
This trace confirms overlap. It cannot tell us how much time was saved.

Other builds were running. In separate offline startup samples both
executables blocked in macOS `FSEventsGetCurrentEventId` while registering
file watchers. On seed 12 both reached the 205 s process guard. The
previous release sent no request, so the runner stopped with exit 2.
The command above gives the original schedule. For this run a local
wrapper resumed the same schedule after a zero-request timeout by
checking the binary hashes and skipping only the recorded prefix.
We used the scoring code from `c00b55200` throughout. No launches were
replaced.

- Seeds 11–12 ran without a host check.
- For seeds 13–17 we waited before each pair for three consecutive
  calls to the macOS function to take under two seconds each.
- Before seed 18 one call took 1,535.75 s. After waiting over 98 minutes
  we restarted the host check with a 15-minute cap per pair for seeds
  18–22. We did not check the host between the two launches in any pair.
  These waits are outside the timers.

The cap was reached before seeds 18 and 19. Both launches on seed 18
timed out without sending a request. On seed 12 the candidate sent the
task at 176.32 s and timed out after two requests. A missing observation
has no model receipt and no task time. We report all four timeouts as
failures and exclude their pairs from timing comparisons.

#### Results for fresh profiles

The ten pairs with observed task times were also the ten pairs where
both processes exited normally, gave exact answers and passed the file
checks. The table reports medians over those same ten pairs. The last
two columns include all [24 launches](../benchmarks/deepseek-2026-12-26/comparison.csv).

| Default release | First request of any kind | First task request (range) | Exit | Requests | Strict passes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Previous | 19.81 s | 19.82 s (14.91–56.39) | 33.12 s | 34 | 10/12 |
| Candidate | 23.12 s | 23.22 s (14.72–91.54) | 39.23 s | 40 | 10/12 |

Subtracting the candidate time from the previous time **within each pair**
gave a median saving of 0.1525 s to send the task (6/10 wins, two-sided
exact sign test p = 0.754). The candidate exited a median 0.476 s later
by the same calculation (4/10 wins). Medians of each column can point in
a different direction because they do not preserve the input pairs.
Both failed pairs ran the candidate first. When the candidate ran first it
sent the task earlier in 4/4 comparable pairs (median saving 8.33 s).
When it ran second it won 2/6 (median loss 6.17 s). By host-check phase
the candidate won 0/1, 3/5 and 3/4. These small, noisy samples do not
establish a consistent speedup.

Including the one task request followed by a timeout gives the candidate
a median of 23.77 s over its 11 observed requests. All 74 model calls
matched OpenCode Go usage records for DeepSeek V4.1 Flash at low effort
with HTTP 200 and no model swap. At the first task request, the previous
release had registered Jiandu 0.10.2 alone in all 10 observations.
The candidate had Jiandu in all 11 and also Nova 0.3.9 in one. At the end
of the process both plugins were registered in 6/12 previous and 7/12
candidate runs. The task only used local files, so it did not exercise
the plugins themselves.

### Release CLI startup

We used one local release executable for all [18 launches](../benchmarks/deepseek-2026-12-26/startup.csv)
on 2026-12-26. Bamboo [`925ed07f1`](https://github.com/bigduu/Bamboo-agent/commit/925ed07f1ebda24bb878b510affc58a4b74c2443)
ran on an M1 Pro with 32 GB of memory and macOS 26.6.2. Other builds were
running. The one-minute system load average was 166 at the start and 155 at
the end. The binary ran from an external SSD with temporary data on the
internal drive. Expect different times on an idle machine.

Build the executable at the measured revision in a separate checkout.
Use the [runner](../../scripts/paired_benchmark.py) from this tree with the
provider environment above. The build used Rust 1.99.1 and the embedded
frontend. The local binary reported `0.0.0` and had SHA-256
`dc23aa6ae670b655855f38b150aacc10f93bc60ee92caa53d5a3cf91a259e5cd`.

```sh
# Run in the checkout of 925ed07f1
BAMBOO_FRONTEND_BUILD_MODE=embedded cargo build --locked --release --bin bamboo -j 4
# Run in the checkout with the new runner, pointing to the build above
python3 -B scripts/paired_benchmark.py --scenario startup --with-installed \
  --live --binary /path/to/build/target/release/bamboo --pairs 6 --output release.jsonl
```

On macOS, `--with-installed --pairs 6` runs each of the six orders once. Each
input asks a single session to read two synthetic ledgers and calculate paid
totals. The runner uses automatic permission mode, four Tokio worker threads
and a restricted tool set. Each launch uses a new process. Default and
background runs start with a fresh profile and identical provider and tool
settings. The only override is `BAMBOO_PLUGIN_STARTUP=background`
for the background arm. For the initialized default, the
runner first starts `bamboo serve` on loopback with background installation
enabled only for setup, waits for both plugin
registrations and manifests, and stops the server. The CLI reuses that
profile. Setup also initializes local state. This comparison cannot isolate
the cost of installing plugins alone.

| Mode | First request of any kind | First task request (range) | CLI exit | Requests | Strict passes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default, fresh | 34.07 s | 34.28 s (19.62–52.50) | 46.21 s | 25 | 5/6 |
| Default, initialized | 7.88 s | 7.88 s (3.80–26.42) | 27.49 s | 15 | 6/6 |
| Background, fresh | 18.55 s | 18.55 s (9.05–29.95) | 29.12 s | 12 | 6/6 |

Times are medians from just before process launch. `task_request_s` ends
when the local meter admits the first request with the user prompt and
the `Read` tool. Earlier auxiliary calls do not stop this clock. We did
not time the first response token. CLI exit includes model and tool work.
Setup took a separate 27.40 s median (20.07–50.55). Adding setup to each
initialized run before taking medians gives **42.01 s** to send the task
and **61.94 s** to exit. Keep an initialized profile for repeated tasks.
Creating one just for a single command did not save time at the median.

Both alternatives sent the task sooner on five of six inputs. The median
of the paired savings relative to fresh defaults was 23.21 s with an
initialized profile and 20.33 s with background installation. Neither
difference measures a change between releases. The [10-second budget](../guides/PLUGINS.md#jiandu-and-nova-on-demand)
covered local services and initial plugin installation in these builds.
At the first task request, all six fresh defaults had registered Jiandu
only. None of the six background starts had registered either plugin.
All six initialized profiles showed Jiandu 0.10.2 and Nova 0.3.9 before
launch, at the first task request and after exit.
At exit, both plugins were registered in four fresh defaults and one
background run. Registration alone does not prove a tool call would succeed.

All 18 answers were exact. The original path check rejected a read on
fresh default seed 14 and the runner exited 1. It also rejected directory
listings of the workspace itself. The saved summaries omit paths, so the
failure does not establish that an external file was read. We kept the
original score. The corrected check gives no file credit for listings. Keeping
only the five fully passing blocks gives paired savings of 32.32 s and
22.55 s respectively. All 52 requests matched OpenCode Go usage records
for DeepSeek V4.1 Flash at low effort with no model swap. A separate
three-run preflight used seed 99 and is excluded from the table.

### Cold-start results

On 2026-12-25 we ran [18 launches](../benchmarks/deepseek-2026-12-24/startup.csv)
on a busy macOS ARM64 machine with DeepSeek V4.1 Flash at low effort.
Both builds used `57cf44823` with the same build settings. The candidate
added the headless plugin and SubAgent changes from this comparison.
To match the unoptimized profile, use the following command in each checkout.

```sh
BAMBOO_FRONTEND_BUILD_MODE=api-only CARGO_PROFILE_DEV_DEBUG=0 \
  CARGO_PROFILE_TEST_DEBUG=0 cargo build --locked --profile test --bin bamboo
```

| Mode | Median first request (range) | Median CLI exit | Requests | Strict passes |
| --- | ---: | ---: | ---: | ---: |
| Previous default | 15.32 s (13.66–17.52) | 24.39 s | 25 | 5/6 |
| Candidate default | 14.55 s (12.71–18.54) | 24.13 s | 24 | 5/6 |
| Candidate background | 4.86 s (3.03–7.11) | 13.35 s | 12 | 6/6 |

With background installation, the median first request came 9.69 s earlier
than with the candidate default (66.6%). It was earlier on all six inputs.
The new default beat the previous one on only three inputs. The median of
the six paired differences was a 0.03 s slowdown, so a consistent default
speedup remains unproven. Different request counts also affect exit time.

All 18 answers were exact. Two runs failed the original path check
(previous seed 11 and default seed 15). That check also rejected listings
of the workspace root. Both remain in the timings and retain their scores. The runner returned exit 1. All 61
requests matched OpenCode Go receipts with no model swap.

The first local request can be an auxiliary call. We did not measure time
to first token. These earlier defaults waited for missing plugins.
With background installation a short process can exit before they are ready. These small samples
do not establish release performance or latency with installed plugins.

### Two-project recovery

Run `python3 -B scripts/supervisor_benchmark.py --binary ./bamboo` for an
offline rehearsal using scripted answers, two temporary Git repositories
and a disposable loopback Host. To repeat with a live DeepSeek route, set
`BAMBOO_BENCH_API_KEY` privately if needed and run the following command.

```sh
BAMBOO_BENCH_BASE_URL=http://127.0.0.1:3425/v1 \
BAMBOO_BENCH_MODEL=opencode-go/deepseek-v4.1-flash \
python3 -B scripts/supervisor_benchmark.py --binary ./bamboo --live > recovery.json
```

An early A2 dispatch must return HTTP 423. The driver injects a bad A1 submission,
rejects it, restarts the Host and replays the initial operation without creating
a duplicate. A new A1 submission must be accepted before A2 can use its artifact
hash. B1 belongs to a second project. Acceptance requires a stopped, current
assignment with the expected submission and SHA-256. Four distinct Child sessions
and seven metered completions are required. Four decisions choose among board
actions and three solve ledgers after a verified Read. The driver owns dispatch,
tool selection and acceptance. This does not measure autonomous Supervisor tool
choice, mid-execution crashes or long-running unattended work.

### Interpret the DeepSeek results

The [per-input data](../benchmarks/deepseek-2026-12-24/trials.csv) use
Bamboo 2026.12.33 on macOS ARM64 with low effort. Timings include failures.
`areal` uses AReaL-Harness 0.1.34, `unnamed` disables its session naming,
and `codex` uses Codex CLI 0.177.3 with a read-only shell and Responses.
Process lifetimes, protocols and cache histories differ. Use these observations
to diagnose request volume, not to rank harnesses. The original `offline`
arm disables plugin installs. It predates background installation.

[Strict reports](../benchmarks/deepseek-2026-12-24/strict.csv) and the
[rerun after tightening read and reply checks](../benchmarks/deepseek-2026-12-24/strict-recheck.csv)
use seed 1 and a 240-second timeout. [Recovery records](../benchmarks/deepseek-2026-12-24/recovery.json)
use local indices for session and submission IDs. The
[meter smoke test](../benchmarks/deepseek-2026-12-24/meter-check.csv)
retains the aborted trial with missing response evidence and its separate rerun.

[External task digests and results](../benchmarks/deepseek-2026-12-24/public.csv)
cover one local attempt per selected task at high effort, Auto permissions and
no container network. Only the model bridge could reach the provider.
[Request counts](../benchmarks/deepseek-2026-12-24/usage.csv) include cached
input. Receipts matched time window, effort, status, token total, provider and
served model with no swap. These files allow offline arithmetic checks only.

- [Terminal-Bench 4.1](https://github.com/harbor-framework/terminal-bench/blob/4070d6cef56a7d20cb5dc98d5e10ada88a6b9440/tasks/dataset.toml)
  used Linux ARM64, two CPUs, 4 GiB and original independent test entrypoints.
  The WAL pilot used 900 seconds. Its ten verifier repetitions checked the same
  submission. The session task retained its 28,800-second limit.
- [FrontierHarness v1.1](https://github.com/frontier-harness-eval/eval/blob/main/datasets/dataset.toml)
  used emulated Linux amd64, one CPU, 2 GiB and 900 seconds. Offline ARM64
  verification ran packaged tests with Python 3.13, pytest 8.4.1 and
  pytest-json-ctrf 0.3.5. Restoring the missing async test helper fixed a
  reference setup failure before the agent ran. These samples cannot be used
  as [official evaluation](https://frontierharness.org/about/) scores.

## Multi-turn engineering reviews

Run `python3 -B -m unittest discover -s scripts/tests -p test_team_engineering.py`
without a provider. It checks the answer key against generated Python code.
To materialize the first release in a fresh disposable directory, run
`python3 -B scripts/team_engineering.py ./review --seed 17 --turn 1 --mode open`.
Pass just the printed JSON object's prompt to the session. Advance through
turn 6 in the same session and directory, adding each release after the
previous answer. The generator uses exclusive file creation. Do not put
the answer key or harness in the model workspace. Do not execute the
generated files as part of the model run.

- `open` asks for two independent regression diagnoses across six files.
- `quick` folds the same rules and tests into two files per release.
- `owner` specifies a coordinator and a bounded split on the same inputs as
  `open`. Only the first two conditions measure voluntary delegation.

The Python API `review(seed, turn, folder, mode)` returns files, prompt and
a private answer. A trusted Host adapter should snapshot history before
every turn. Build one `Evidence` per actor from new successful Read receipts
and the last current final text. Link only actual successful assignments
from this turn to their observed direct children. For a reused actor require
fresh work. Pass a notice only for the matching terminal result admitted and
acknowledged between the assignment and the parent's final text. Mark any
unbound work or incomplete turn as unsuccessful. Call `score(case, root,
actors)` to separate exact answers from delivered contributions. Effective
work requires a single reader per module, both complete modules, no extra
files, and an exact finding or complete answer relayed through every hop.
A correct free-form report can therefore miss the stricter contribution
metric. The scorer relies on the adapter for turn identity and receipt
validation. It cannot authenticate a self-reported graph.

For `owner`, check `owner_shape` separately with the observed default
Worker, explorer and first Worker create capability. Require the Root to
avoid reading and the Worker to cover only its assigned module when a
leaf can be created. Fall back to both modules only when creation is
unavailable. A useful contribution alone does not prove compliance.
Include tool failures and rejected extra attempts in the adapter's
compliance checks.

Pair the same seeds, paths and prompts across versions, balance run order
and keep configuration and budgets fixed. Count every assigned turn, including
unstarted tails of interrupted sessions, for success. Compare costs only with
complete matched provider receipts on both sides. Also report complete
session pairs, overlap by level, model calls, tokens and cost per success.
Analyze the three modes separately. Changing the fixture measures workload
sensitivity and cannot by itself establish runtime savings.

## Multi-stage release investigations

Run `python3 -B -m unittest discover -s scripts/tests -p test_team_investigation.py`
offline. The tests execute only generator-owned Python strings in memory.
Each billing module has one failing test. All three candidate patches repair
that test, but only one preserves the other three. The checks execute every
candidate against every row and compare the unique solution with the key.

Use `python3 -B scripts/team_investigation.py ./billing --seed 17 --turn 1 --mode open`
in a disposable directory. Send only the printed JSON prompt to the model.
Add turns 2 through 6 consecutively in the same workspace and session, after
each preceding answer. Keep the harness, seed and keys private. Restrict
access to Read on the eight current files. Never run model-provided code.

Each turn has two independent four-file chains. In `open` only the test entry
paths are given. Each import reveals the next path, through the service,
candidate formulas and configuration. Run `flat` in a fresh session with
the same seed and files to expose all eight paths up front. Neither prompt
specifies delegation. Evaluate forced assignments separately.

The Python API `investigation(seed, turn, folder, mode)` returns the same
`Review` type as above. Use its module file order to check discovery against
the trusted per-turn tool trace. Record full-chain coverage, assignment
and delivery separately from exact answer quality. Compare versions within
each mode, including interrupted turns in the success denominator and
failed attempts in the measured cost.

### Verifying a team delivery

Run `python3 -B -m unittest discover -s scripts/tests -p test_team_typed_handoff.py`.
For each assignment, select its current child lifetime and final reply.
Consider only notifications after the accepted dispatch and before the
parent's final answer. Check the inbox admission for that event separately
and pass the Boolean as `admitted` to
`team_evidence.verified_delivery(parent_id, child, reply, notice, admitted=...)`.
Require a unique matching receipt. Supply the report as `Evidence.notice`
only when verified. Keep missing or ambiguous evidence uncredited.

This supports full and compact typed projections, framed Read results and
plain replies. Count acknowledged events separately from verified deliveries.
Check answer accuracy, disjoint coverage and actual participation using
`team_engineering.score`. Export only labels or counts from synthetic runs.

### Six-turn acceptance

Run `python3 -B scripts/team_investigation_gate.py < paired.json` offline.
Supply JSON with the preassigned list of distinct integer `seeds` and a
`rows` array. Include exactly one observation for each seed, turn 1–6 and
arm (`base` and `candidate`). A seed identifies one matched session pair.
Each session runs all six turns in order. Keep the inputs, model, permissions
and budgets paired. Run only the autonomous `open` workload here.

```json
{"arm":"base","seed":17,"turn":1,"kind":"open","status":"ok","useful":true,"calls":8,"billed_calls":8,"usd_micro":3192}
```

Populate rows from trusted evaluation results, never from a model's
self-assessment. Use `ok` only for a correct answer on a normal turn with
intact tool evidence, `failed` for errors and wrong answers, and `missing`
for an unstarted tail after interruption. Credit `useful` only on successful
turns with verified, disjoint contributions per `team_engineering.score`.
Count requests at all depths. Include charges for failures. Record the count
of uniquely matched billing records and their sum in integer microdollars.

Exit 0 requires at least as many correct turns **and** fully correct
sessions, more useful turns, lower total spending and lower spending per
success. Missing turns count as failures. A missing turn, a zero-request
failure, incomplete billing or an undefined baseline cost per success
prevents acceptance. Exit 1 reports unmet criteria. Exit 2 rejects malformed
or unpaired data. Inspect the paired gains and losses separately. A pass is
a sample result and does not establish statistical non-inferiority.

## Paired Agent Team runs

Run the offline checks on Python 3.9+ with
`python3 -B -m unittest discover -s scripts/tests -p test_team_benchmark.py`.
The test uses synthetic local traffic and temporary executables. It requires no
provider account.

For a live comparison, select two trusted POSIX Bamboo binaries with the same
build profile. Configure an OpenAI Chat Completions endpoint with the environment
variables `BAMBOO_OPENAI_BASE_URL`, `BAMBOO_OPENAI_MODEL` and
`BAMBOO_OPENAI_API_KEY`. Use HTTPS or a loopback HTTP server. The provider must
support tools, streaming usage and low reasoning effort. The following command
makes billable requests. Use a dedicated machine or sandbox for model execution.
The temporary homes and workspace separate trial state but do not sandbox code.

```sh
python3 -B scripts/team_benchmark.py --live --old /path/to/base/bamboo \
  --new /path/to/candidate/bamboo --cases sum join reuse limit --pairs 4 \
  --timeout 180 --max-requests 22 --output /tmp/team-comparison.jsonl
```

The runner skips automatic plugin installation by default. To include it,
add `--with-plugins` to select eager installation in each fresh home.
Both arms reuse the same persistent archive cache and optional mirror
preference as the [startup scenario](#delegation-and-cold-startup).
Keep plugin settings identical when comparing results.

The default is one pair per case. Four pairs across four cases run 32 sessions,
up to 704 upstream completions. Each pair shares a generated Chinese prompt,
working files and expected answer. Order alternates per case. A fresh CLI home
uses a temporary loopback bearer. Only the local metering process needs the
upstream key. The meter forwards completions for the selected model and offers
that model for discovery. Use a stable route and check the returned model names.

- `sum` aggregates paid records and `join` computes a cross-file total.
- `reuse` requires a successful follow-up to the original member after both
  results arrive. That member must read the adjustment file on reactivation.
- `limit` uses one native Root slot for two members. The binaries keep their
  own default queue policy. Compare this case separately from the others.

The output must be a new file. JSON lines contain the binary fingerprints,
one row per run and a per-case summary. `correct` checks normal completion and
the exact RESULT line. `passed` also requires two members dispatched before
the first wait, with successful model receipts, completion events and separate
ownership of the input reads. A successful Root Read fails this check.
For `sum`, `join` and `reuse`, both initial start events must precede either
member's first completion. This `overlap` flag only describes the observed
events. It cannot prove simultaneous computation. The one-slot `limit`
case allows sequential execution. CLI wall time includes startup and shutdown. Compare
`both_passed_seconds` to avoid treating early failures as speedups.

The default prompt preserves the original tasks. With that prompt
`reports_verified` is null, even when `delivered` confirms the assigned
reads. To check what the members answered, add `--require-reports` to
both arms of a new experiment. The prompt now requests exact per-file
`EVIDENCE=` lines. The checker compares each member's stored reply after
the successful workspace read with the expected subtotal, item list, prices or stock
adjustments. In the reuse case, the two activations are scored separately. A later correction cannot replace the first report. An absent or wrong report prevents a pass even with an exact
Root answer. This checks stored answers only. It cannot prove how the Root
used them. Compare only runs with the same prompt mode.

### Diagnosing a Team run

Use `--require-handoff` for a stricter comparison. It implies
`--require-reports` and uses the same prompt and request budget. It also
requires every expected member's full completion notice in the last observed
Root request and every matching notice in the saved Root transcript before
its first non-commentary answer. Missing proof prevents a strict pass.
The other two modes keep their existing pass criteria.

Each `member_evidence` entry uses a fixture filename, including separate
`base.txt` and `delta.txt` entries when the same worker runs twice.
A null entry means the assignment lacks unambiguous evidence.

| Observation | Meaning |
| --- | --- |
| `first`, `final` | First and last eligible member replies following the Read. Labels distinguish `exact`, `values`, `format`, `empty`, `missing`, `unknown` and `ungraded`. Unconstrained nonempty replies are ungraded. |
| `projection` | `full` requires a matching Host completion with the reply present. `not_full` records an explicit omission or partial result. Missing or ambiguous evidence yields `unknown`. |
| `before_first_answer` | Position of the correlated completion relative to the first Root answer in saved history. |
| `in_root_request` | The exact notice appeared as a user message in the last identified Root request accepted by the local meter with an upstream HTTP 200. |

Compare `first_reports_verified` with `reports_verified` to see whether a
later correction masks a member's initial error. Both are null without a
report requirement. Only the final report affects the existing score.

`delivered` retains its historical scheduling and ownership meaning. Inspect
`dispatched_before_wait`, `ownership`, `reuse_verified` and `overlap` separately. The run-level
`handoff_verified` and `ready_before_first_answer` summarize the request
and transcript checks respectively. A null means unknown. The per-case
`evidence` summary counts yes, no and unknown outcomes by arm across all trials.

The meter identifies Root requests by the exact original user prompt and a
tool surface. It compares notice digests in memory and exports neither
digests nor bodies. The checker binds the parent, child lifetime, result
message and runtime envelope. A rewritten notice, an inspect-only recovery,
or an unsupported envelope may lack a match. This cannot determine whether
the model used a message or establish a persistent fault from one run.

To exercise this path with a trusted native CLI without a provider account, run

```sh
python3 -B scripts/team_handoff_check.py --binary /path/to/bamboo
```

The loopback provider dispatches two synthetic Read assignments, then
returns the same correct Root answer in both conditions. The second run
changes only the east subtotal. The command emits JSON lines and exits
successfully when the control passes, the second run isolates the east error
and both runs have full handoff evidence. Scripted usage numbers exercise
metering only. They are unsuitable for measuring model cost or quality.

### Controlled multi-agent faults

Run the local provider with a trusted native CLI. Each seed runs nine
independent sessions. The scripted Root always returns the answer key,
even when a member makes an error. This isolates attribution from final
answer quality. The CLI runs actual SubAgent, Read, wait, resume and
persistence paths. No external provider account is needed.

```sh
python3 -B scripts/team_fault_benchmark.py --binary /path/to/bamboo \
  --output trials.jsonl --jobs 3 --seeds 11 12 13 14 --require-limit-warning
python3 -B scripts/team_fault_benchmark.py --replay trials.jsonl --require-limit-warning
```

The output path must be new. Replay recomputes predictions from recorded
observations without running the CLI. Omit the warning gate for binaries
predating native output-limit warnings.

| Fault | Injection and required evidence |
| --- | --- |
| `output_limit` | End a subtotal one digit early with Chat finish reason `length`. Correlate the worker marker or the provider's tool receipt and reply digest with an incorrect report. |
| `result_truncated` | Clip a full notification inside the answer in the local proxy. Require the exact prefix in the last Root request. |
| `handoff_missing` | Drop one complete notification in the proxy. Require its saved envelope, an absent child identity and an intact sibling on the wire. |
| `review_omitted` | Skip dispatch of the independent audit task. Check a single worker, one new assignment, no audit and reuse for the follow-up. |
| `reuse_mismatch` | Dispatch the follow-up to a fresh worker. Compare unique owners of the base and delta Reads. |

Controls include clean runs of both tasks, a trailing newline on one notice,
and the same wrong subtotal with a normal stop. The newline still fails the
strict byte match. A changed wrapper alone cannot diagnose loss. Missing
telemetry or an ambiguous owner can lead to abstention. The native warning
gate checks the worker marker and warning in the correlated Root notice
before its first answer and in the last Root request. It checks unaffected
subtotal members for spurious warnings too.

The baseline maps the older Team fields to alerts for comparison. Older
versions had no five-way classifier. Scoring requires the exact fault and
fixture filename with no additional alerts. Abstentions on positives count
as misses. Each false positive rate uses all other cases of the same task,
including other injections. Invalid runs are counted separately and fail
the command, as do incorrect diagnoses or any control alerts. These cases
measure detection of controlled symptoms. They do not estimate production
fault frequency, model recovery or task accuracy.

### Live Team recovery benchmark

This mode spends real provider tokens. Choose a trusted CLI and a stable
Chat Completions model with streamed usage trailers. The meter reads
`TEAM_API_KEY`. The CLI sees only a short-lived loopback key. Each seed
runs seven isolated CLI sessions per binary, each capped at 22 requests by
default. Three seeds and two binaries allow up to 924 upstream calls.
The fixtures contain synthetic bills and stock movements. Keep the same
model, concurrency, timeout, request limit and seeds across arms.

```sh
for arm in before after; do
  python3 -B scripts/team_recovery_benchmark.py \
    --binary "./bamboo-$arm" --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" \
    --jobs 3 --seeds 31 32 33 --output "$arm.jsonl"
done
python3 -B scripts/team_recovery_score.py --before before.jsonl --after after.jsonl
```

Each file must be new. Multiple captures of disjoint seeds from the same
binary can follow each scoring flag. The scorer checks the full schedule
before pairing. Replaying the records does not call the model. The proxy
buffers Root streams in both arms so it can change a single fragmented tool
call. It preserves the provider's original usage, including the cost of
generating any call later removed. It never generates answers. The CLI,
Root, workers and any auxiliary requests all use the selected model route.

| Case | Exposure and recovery |
| --- | --- |
| `budget` | Limit the first model completion after the selected subtotal Read to 16 output tokens. Require the provider to report `length`. A correct, complete member report must subsequently reach the Root. |
| `truncate` | Cut the first matching notification inside a numeric subtotal, hiding the last digit and suffix. Check for a full report from the original member in the final Root request. |
| `drop` | Remove that notification. As for truncation, suppress an initial duplicate in a wait receipt. Retain later retrievals. A message from another member or an unsupported numeric format cannot establish recovery. |
| `skip_review` | Remove the audit dispatch from a real parallel batch. Require the missing independent audit to run and deliver its report. |
| `new_worker` | Remove the original target from a real delta follow-up. Require a fresh launch receipt and then a successful follow-up, Read and report from the original base worker. |

`clean_sum` and `clean_reuse` are controls for the first three and final
two cases respectively. Missed injections, known early leaks and proven
routing mismatches stay in the capture outside the recovery denominator.
An injection with a missing audit trail or a timeout counts as a failure. A successful recovery needs the
exact CLI answer, successful assigned Reads by the intended workers,
their exact reports in the last Root request and no Root Read. A correct
final number alone is insufficient. These are behavioral observations,
not proof of the model's internal reasoning.

`by_fault` uses each arm's exposed cases. `paired` restricts both arms
to common exposures. For incremental costs, `valid_control` requires a
successful clean run, `paired_valid_control` requires this in both arms
on common exposures, and `recovered_cost` requires a successful clean
run and recovery within one arm. Deltas subtract the matching unmodified
run on the same binary and seed. They include failed recoveries and normal scheduling
variation. Inspect `control_failures` before interpreting costs. Negative
deltas are possible. Wall time covers the CLI from launch to exit.
`extra_active_seconds` subtracts time before the first model request.
Usage includes cached inputs exactly once and all observed auxiliary calls.
A missing usage trailer excludes the pair only from token statistics.
Recovery, elapsed time and unmeasured requests remain visible. Report
the sample counts and distinguish controlled trials from production rates.

#### Automatic independent review

A direct human request can activate review in an ordinary Root session
without a header. Start the first sentence with a request to assign two
members and explicitly request independent review. The following examples
show the two supported workflows.

```text
Use two agents for an independent code review. Have one check the change
and the other independently check the tests.
```

```text
请安排两名成员进行独立审核，后续修改交回原成员。请一人检查配置，另一人独立核对规则，双方完成后把修改任务发给第一人。
```

Bamboo supplies the routing labels to the model. The two initial chats
use `[owner]` and `[review]`. The second example also requires
`[followup]` on a chat to the original owner. A two-member review
alone ends after the two distinct results. Only the current human
request can start the workflow. The bounded Chinese and English rules
check the opening sentence and reject ambiguous or negated directions.
They cannot infer arbitrary review intent from prose. For custom labels
or wording outside that scope use the explicit declaration below.

When both initial chats have successful Host receipts, or the owner
accepts the required follow-up, the ordinary runner can suspend for
those actors directly. The same shortcut applies to two parallel chats
when asked to dispatch two members and then wait. It rechecks active
children and uses the existing persisted wait owner. Incomplete
dispatch, other outstanding waits and managed loops retain their own
control path. A parallel Read-only brief can omit the project delivery
condition schema from the presented SubAgent tool. Permission checks
still apply. A requested exact success format takes precedence over
generic report headings. A blocked worker must still report the blocker.

##### Matched CLI trials without declarations

Set `TEAM_API_KEY` for a trusted Chat Completions route with usage
trailers. The following six seeds allow at most 1,056 upstream requests.
Each arm runs a two-file control, an ordinary review with follow-up and
two mutations of that same review prompt per seed. Odd seeds use
independent bill calculations for the control. Even seeds join items
and prices with an explicit instruction to omit independent review.
Natural review requests rotate between two Chinese forms and one
English form. The benchmark supplies no routing labels. Seeded inputs
do not fix provider sampling or completion timing.

```sh
python3 -B scripts/team_auto_review.py --before ./bamboo-before \
  --after ./bamboo-after --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" \
  --jobs 3 --seeds 41 42 43 44 45 46 --output auto-results
python3 -B scripts/team_recovery_score.py \
  --before auto-results/before.jsonl --after auto-results/after.jsonl
```

The output directory must be new. Adjacent scheduled trials share a
prompt, with the first arm alternating by seed. Jobs can overlap.
The scorer checks the two schedules and prompt hashes, including each
mutation against the corresponding clean review. `automatic.all_clean`
includes every unmodified task, even failures. `ordinary` is the group
without a review request. `review_control` measures unmodified requests
for review and `review_requested` includes the corresponding fault trials.
Activation is observed from status guidance on a Root model request.
A rejected dispatch and a triggered review are counted separately.
Report counts distinguish exact first replies, wrong values, invalid
format and missing evidence. The recovery verdict still requires
the actual Reads, independent actors, exact delivery and final answer.
Keep this series separate from manually declared review triples.


##### Team latency and recovery checks

Use two different builds and a route with streamed usage trailers. The
following run starts 48 real CLI processes. It can spend up to 1,056
requests. Set `TEAM_API_KEY`, `TEAM_BASE_URL` and `TEAM_MODEL` privately.
Use an empty destination path. The harness starts each CLI with its own
HOME and the default plugin startup policy for that binary.

```sh
python3 -B scripts/team_auto_review.py --before ./before --after ./after \
  --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" --jobs 3 --latency \
  --seeds 91 92 93 94 95 96 --output latency-run

python3 -B scripts/team_recovery_score.py \
  --before latency-run/before.jsonl --after latency-run/after.jsonl

python3 -B scripts/team_latency.py \
  --before latency-run/before.jsonl --after latency-run/after.jsonl
```

Only the first command contacts a model. The last two work offline. Compare
the `automatic` controls and per-fault recovery results alongside `latency`.
The last command exits nonzero on a drop in observed strict success,
answer correctness or exact first or final reports across the control and
review groups. It also requires common exposure to both injected faults
on all seeds and checks the recovery rate of each fault separately.
These are observed rates on a small paired sample.

For the other three faults, capture a separate set with the same
model, builds and limits. This adds 24 live CLI processes and up to
528 requests. It pairs a normal two-file task with a member output
limit, a clipped message and a lost message. Use a fresh output directory
and distinct seeds for each subsequent replication.

```sh
python3 -B scripts/team_auto_review.py --before ./before --after ./after \
  --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" --jobs 3 --transfers \
  --seeds 101 102 103 --output transfer-run

python3 -B scripts/team_latency.py \
  --before transfer-run/before.jsonl --after transfer-run/after.jsonl
```

The transfer mode includes timing. Its `all_clean` group contains only
the normal controls. Its `ordinary` group also includes the three faults.
Truncation and loss are applied to messages headed to the model, after
Host delivery. An already visible unmodified inline result invalidates
the exposure. Always report both the scheduled and paired exposure counts.

- `first_ms` measures launch to first request, which may be auxiliary.
  `tail_ms` measures the final Root response to CLI exit. Both include
  local scheduling, and neither is time to first token.
- `join_ms` measures from the last post-Read response among the two
  initial members to the first Root request carrying both report markers.
  `followup_ms` measures the equivalent gap for an additional assignment.
  This includes delivery, persistence, scheduling and any intervening
  model work. Missing markers have no duration. A visible marker alone
  never proves that the data or actor was correct.
- `partial_rounds` counts Root requests with just one initial report marker.
  `wait_rounds` counts assistant turns containing only SubAgent waits in
  observed Root history. `wait_calls` counts individual waits, including
  parallel waits. `duplicate_payloads` counts identical upstream request
  bodies within a trial, using in-memory comparisons only. An additional
  wait typically changes the history and produces a different payload.
- On a resumed Read pair, a separate reminder asks the model to check each
  notification for its own footer and inspect missing results once. It
  requires two distinct dispatches with matching admitted, framed outcomes
  and no further tool use. A footer is a presentation cue only. The model
  may still miss a cut made after the Host assembled the messages.
  `pair_check` records whether the request carries this reminder.
  `other_read` classifies unexpected Read names without saving a path.
  Neither marker counts toward successful delivery.
- For a requested match by key outside an independent review, the same
  reminder asks the parent to verify the aggregate from each contribution.
  The guidance uses the current user request only and adds no model round.
  Review dispatch and result scoring do not parse or rewrite reply values.

For an implicit All wait on an explicitly parallel Read pair, the Host
persists the first complete result without requesting a separate model
turn. The terminal sibling releases the wait and the two durable messages
can be processed together. This requires matching launch receipts. A
failure, a provisional send, an explicit tool wait, a guardian control
transition or unrelated work retains the ordinary handling. A fresh
built-in Read team may also overlap first installs and end the CLI idle
grace after verified final persistence. See [plugin startup](../guides/PLUGINS.md).

##### Compact Read reports and delivery receipts

These same two commands exercise an additional Host check when the
current human request explicitly asks two members to use only Read in
parallel, then wait, and declares a one-line report template. For example,
`Reply in one line PROOF=<filename>.csv:<result> with one integer`.
The compact grammar supports an integer, a comma list of letters or
letter/integer pairs. An explicit request for alphabetical order permits
sorting. A clause naming a file or its stem can restrict that member to
letters only. A member must have a matching assignment and a complete Read
receipt for the current activation. Only unambiguous presentation changes
are allowed. A wrong label, wrong filename, duplicate key, mixed list or
partial output cannot be silently repaired. A format check alone cannot
establish numerical accuracy. Follow-up tasks can depend on the original member's earlier
answer. When a required reviewer exhausts the format retry and the Host
admits its terminal format error, pending review stops. Ordinary prose
and general structured reports keep their own paths.

The parent binds each complete Read frame to its admitted source and
dispatch. A short code after each frame must be echoed on a private first
line in the final turn. The Host removes this line before publication.
A missing or repeated code holds the draft back. Within the run budget
the Host reloads the original admitted notices from the parent store and
reissues unconfirmed ones once. When the header cannot identify a subset,
all outstanding frames are reissued. A completed result inspection or
wait can carry the reissue on the existing next model turn after the
original frames were admitted. Attaching those notices to an existing
query leaves one chance to correct the receipt header. That retry reuses
the same frames. The trial records `draft_retried` on a confirmed reply.
The provider projection omits the superseded copy while an exact
reissue remains selected. The durable original stays in the Inbox.
This creates no new completion, Read, dispatch, or review credit. The codes detect lost or clipped frames.
They do not authenticate a transport or rule out an interior edit that
preserves a footer.

Use the `delivery` block in the offline comparison alongside the usual
accuracy and timing checks. Compare `raw_exact` from each trial's
`raw_first` before Host formatting,
`exact_validated` for exact saved reports with Host validation,
`normalized` and `retried` for repairs, and `strict_confirmed` for tasks
with both process success and verified wire receipts for every member.
Budget-limited first streams can be empty. Missing observations stay
visible in `raw_observed` versus `expected`. The proxy checks the final
stream's codes and public answer against the transcript. The redelivery
channel also requires the exact originally faulted notification in a later
request, the same actor and notice ID, and an exact reply after a verified
Read. When both frames were reissued, the unaffected sibling must match
its entire original notification in a prior upstream request and have its
own matching redelivery and receipt. On a retry with an exact reissue,
`retained_original` records
whether the original was also present at the proxy before fault injection.
No raw prompts, drafts, receipt IDs or codes are saved in the exports.

##### Per-turn tools and independent review coverage

For an explicit local Read team with the compact grammar above, the
Host can narrow the tools advertised for a particular request. A member
sees the existing Read schema. A Root that delegates all file access
can see just SubAgent. The selection runs after tool policy and preserves
the original schema. It grants no new tools. A subsequent task resolves
its own tools. Explicit ranges, plugin-dependent work and noncompact
requests keep normal selection.

On this exact tool surface the first Session identity and workspace
snapshots keep their complete typed contents with a shorter wrapper.
Event IDs, revisions and digests stay in the persisted ledger. The
encoding participates in the prompt cache scope. A later revision,
workspace change or ordinary request uses the normal event format.
Project instructions, workflow policy, history and tool results are
unchanged. The trace's `prompt_sizes` field groups serialized bytes
by a fixed set of message roles and context types. It is diagnostic
only. Never use byte counts in place of provider usage.

A reviewer needs a matching frozen reviewer profile with Read access.
An independent dispatch alone cannot satisfy review. The Host checks the
sealed report against the current file, assignment and activation before
issuing its receipt. A partial Read can be followed by one full Read for
the same assignment. An intervening instruction, unrelated tool or
unmatched inbox receipt breaks the link. A second incomplete Read, an
unvalidated completion or a wait result alone cannot finish the review.
The reviewer can return just the selected identifiers when a file-specific
clause requests them. An explicit list of letter=integer pairs requires a
value for each reported key.

A direct member restricted to Read can use one private inference replacement
before the first Read under the shared connector policy. It cannot repeat a
tool, override a run budget, bypass the caller scope or retry a rejected report.
A later successful follow-up may also supersede one unsuccessful activation
when the Host already authorized and queued an in-place retry. The failed
notice, the successful retry receipt and the replacement must be in order.
Both outcomes must be admitted for the same member and the same inbox input.
The successful report must have a new sealed source and pass full validation.
The first failure stays in history and never earns a receipt. No extra work is
scheduled by this comparison.

A narrow additional check covers explicit complete updates. For example,
a request can ask a member to read `changes.csv` and `add adjustment by key`,
and specify `changes.csv: all keys` as a list of letter=integer pairs.
The Host uses the same member's previous admitted report and two numbered,
two-column CSV or TSV Read results. It requires the same identifier column,
identical unique keys, a named integer adjustment column and agreement
between the previous report and original table. Checked integer addition
or subtraction detects a wrong value or a missing key. The Host never
writes a corrected number or includes the expected values in a retry.
Only a successful check earns `team_report.update_checked`. One
corrective request can identify submitted keys with incorrect arithmetic
and show up to six pairs of input operands, taken from that member's
existing Read evidence. Its hint is local to the current Read. A second rejected report stops
the run. Existing cancellation and token or round limits still apply.

For an identifiers-only report the Host can also verify an explicit
positive equality filter. For example, `Read checks.tsv select keys
where valid=Yes` must describe the same file and the second column must
match. Only a complete, duplicate-free set of matching keys can earn
`team_report.selection_checked`. This is a case-sensitive comparison.
On rejection the retry can state the count of matching rows without
revealing the identifiers. It does not interpret expressions in file
contents. Ambiguous instructions and incompatible sources keep ordinary
report validation.

For a one-integer report an explicit per-file sum such as
`For n.csv and s.csv, separately sum net where flag=Yes.` can earn
`team_report.sum_checked`. The report specification must also mention a
sum and the relevant field or literal. Only complete, consecutively
numbered CSV or TSV tables with unique headers, a single exact predicate,
at least one matching row and checked integer arithmetic are eligible.
A correction may name the count and at most twelve original operands.
It never substitutes the computed sum.

For an explicit direct copy such as `From prices.csv copy all keys.`
with `prices.csv: all keys` in the member specification, the Host compares
the reported single-letter keys and integers with the entire two-column
table. It also handles a third column with one explicitly named equality
when both the extraction and output specification identify the same
selected fields. Rejection can name up to six keys to recheck. Only a
successful comparison earns `team_report.copy_checked`. The Host verifies
the exact set of check markers and the actual values again on admission.
A complete receipt confirms delivery independently of arithmetic. When
two members return a checked key/value copy, a checked exclusion list
and a checked update from the original worker, the Host can also check
an explicitly ordered set of integer totals. For example, after a request
to omit keys flagged `X`, `最后输出一行 TOTAL=两个整数，使用英文逗号分隔，依次为排除前原始余额合计,移除X后更新余额总额。`
declares a before/after comparison for one measure. The flag, measure,
key set, field count and order must agree with the request and the three
admitted sources. On a mismatch with a complete ACK, the same bounded
correction budget permits one recalculation without resending the
reports or using new tools. A successful check sets
`team_delivery.totals_checked`. Other calculations still require
independent verification.

A sealed terminal report rejection from a member dispatched for this
compact pair also stops a run with no independent review plan. A
different actor, unadmitted event, transport error or prior request
does not satisfy this test.

Run the previous two paired captures for end-to-end metrics. The
`context` block reports observed provider usage for Root, child and
auxiliary requests. Compare tool bytes separately from provider tokens.
The `review` group counts independent reviews, including faults. Check
`review_marked`, `review_exact` and `review_confirmed` against
`review_expected`. The quality check also compares complete receipts,
validated reports and strict confirmed trials for each fault. Missing
usage remains unknown. A directory listing and a path outside the
fixture both fail the file evidence check.

Exercise the edge cases separately on each binary with the same seed and
a trusted provider. The first command starts 11 additional live tasks.
The second starts two expected failures. They pass only if repeated bad
reads or bad filenames stop before the Root publishes an answer, without
a timeout or request cap.

```sh
python3 -B scripts/team_context_probe.py --binary ./after \
  --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" --jobs 3 \
  --seeds 134 --output context-check.jsonl

python3 -B scripts/team_context_probe.py --binary ./after \
  --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" --jobs 2 \
  --cases range_twice bad_label_twice --seeds 161 --output refusal-check.jsonl
```

The probe can change arguments, limit a Read, corrupt a report or
discard a dispatch or notice. It never supplies the result itself.
The `raw_attempts` flags compare the upstream drafts to the test oracle
before simulated corruption. They do not prove receipt. Check `applied` as well as `passed`. Optional
`sibling_clean`, `sibling_budget`, `sibling_truncate` and `sibling_drop`
cases limit the other member's first Read to one line. `direct_reviewer`,
`reviewer` and `reviewer_new_worker` exercise named review on the normal,
missing review and wrong follow-up target tasks. Report these additional
conditions separately from natural dispatch.

Use `--cases default_owner` to omit the review dispatch and run the
remaining primary with the default profile. Check the member catalog on
every model call, including the very first one. A newly launched member
can start before its dispatch result reaches storage. Only on an initially
missing receipt can it yield and re-read the parent. If the original
request is unchanged and the dispatch is still pending, up to three more
reads share a 32 ms timeout, including delays of 2, 6 and 12 ms. An
already visible receipt has no extra wait. Only a successful, matching
dispatch for that member can enable the smaller tool catalog. No
unverified report is admitted.

For scoped Read members the Host asks the provider to disable parallel
tool calls inside a member request. The parent can still dispatch both
members together. A provider can ignore that option. Before executing
a batch on a fresh update from the original member, the Host checks for
a duplicate or an unassigned file alongside the explicitly assigned
update. Only an unambiguous one-table update with a matching dispatch
gets this protection. The Host rejects the entire proposed batch and
can request one single Read under the existing correction limits. It
does not execute a subset or apply this check to ordinary multi-file work.

Use `--cases repeated_read peer_read repeated_read_twice` to copy a real
follow-up Read within the synthetic test workspace. The second case
points the copy at the reviewer's file. The last case repeats the fault
on the correction and must stop before publication. Check actual tool
counts, wire options and fresh Read receipts in addition to the answer.

Use `--cases wrong_value wrong_value_twice` to change one number in a
real follow-up response while retaining valid syntax and transport. The
first case requires a corrected, numerically checked report and confirmed
delivery. The second requires a stopped run with no published Root answer.
Use `--cases missing_key missing_key_twice mixed_values` for a missing
identifier, repeated omission and a combined omission and wrong integer.
Both members must correct their own reports in the combined check.

Use `--cases wrong_sum wrong_copy wrong_selected wrong_initial` to perturb
one existing integer in a filtered sum, an all-keys copy, a filtered copy,
or the original worker's table. Append `_twice` to each case name to
exercise rejection after a second corrupted report. An unmodified
response never counts as an injection. Single corruptions require a
successful retry with the expected check marker and all receipts. Double
corruptions require a nonzero exit without a final answer or a receipt
for the corrupt report.

Use `--cases wrong_total wrong_total_twice` for the Root. These change
only the final integer after an intact acknowledgment. A single error
requires a checked corrected result and no retransmission. Two errors
must stop without publishing a result. These probes use a real response
and do not change the member reports or the acknowledgment codes.

Use `--cases short_budget long_answer fractional_answer` to remove a field
after a member output limit, repeat a field after a two-table join, or
change an integer into a fraction after a sum. Append `_twice` for the
repeated fault. These perturbations require a two-code ACK and an existing
three-field answer. They preserve the original codes. A corrected answer
must have `integer_layout_checked`, all receipts and zero retransmissions.
A second failure must not reach the user as an answer.

The layout check uses the user's own unique, affirmative single-line
declaration of an uppercase label, two to four comma-separated integers
and the matching number of distinct column descriptions. It applies after
two distinct admitted local sum or copy reports, or the existing three
reports used for checked totals. Only the latter can set `totals_checked`.
Neither marker counts as proof of transport without matching wire receipts.

Latency instrumentation records the route and start timestamp before
forwarding. A trace captured before completion or on a failed write keeps
`trace_incomplete`. It supplies no end time or inferred token bill. Keep
the CLI wall time even if the request interval cannot be reconstructed.

#### Explicit review and return to the original worker

For a single ordinary Root task, put a declaration on the first line
of the human request and explain the assignments in the body. For example,

```text
Bamboo-Team-Review: {"owner":"build","review":"lint","followup":"fix"}
Send two independent SubAgent chats. Start their messages with [build] and
[lint] respectively, followed by a space and the task. Ask the first worker
to build the example. Ask the second to inspect the configuration. After
both finish, send [fix] and the changes to the original build worker.
```

Use three distinct case-sensitive labels of 1–32 ASCII letters, digits,
underscores or hyphens. The first line is limited to 256 bytes. The explicit declaration
uses the literal prefix `Bamboo-Team-Review: ` and takes priority over automatic detection. A new
human request ends the declaration. Use compact `SubAgent` chat messages,
two launches without targets, then one chat addressed to the actual
owner ActorId. The order of the two launches is free. The Host records
each dispatch before checking the next one. The two workers can execute
concurrently. An ordinary wait before both launches or an incorrectly
addressed follow-up returns a tool error with progress information.
The caller must correct the dispatch. No extra worker is started by
the check itself.

The ordinary answer path requires two different actors, complete Host
results for both and a fresh owner outcome after a queued follow-up.
A completed initial result may arrive in a terminal wait before its
Inbox notification. Only a full inline result with the same source digest
as the notification counts. The digest prevents a late duplicate from
counting towards a new assignment. Partial results, status alone and
`already_delivered` without the original receipt provide no new evidence.
It allows one retry of a premature answer per execution where the
ordinary budget permits. Invalid declarations, conflicting receipts or
more than 128 subsequent messages invalidate the review. The check covers
delivery and actor identity. Evaluating the contents of each reply still
requires a task-specific test. It does not confer tool permissions or
extend to child sessions, project managers or requests outside the explicit and automatic workflows.

To compare the same declared workflow on two binaries, use the review
triple. Every seed runs one clean task, one dropped parallel review and
one targeted follow-up with the target removed. The order rotates by seed.
The following run allows up to 792 upstream requests across both arms.

```sh
for arm in before after; do
  python3 -B scripts/team_recovery_benchmark.py --review \
    --binary "./bamboo-$arm" --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" \
    --jobs 3 --seeds 31 32 33 34 35 36 --output "review-$arm.jsonl"
done
python3 -B scripts/team_recovery_score.py \
  --before review-before.jsonl --after review-after.jsonl
```

Both arms receive identical declarations and work instructions for a given
seed. Keep `team-review-v1` separate from the five-fault benchmark.
A confirmed target mutation requires an original owner target and either a
distinct new member or a rejection on the exact mutated call with no new
follow-up launch. `review` reports these outcomes separately, including
rejections in clean controls. A rejection can be appropriate even on a
clean run if the model emitted an invalid call. A prevented dispatch only
counts as recovery when the original worker actually received the task,
all evidence reached the Root and the final answer passed.
`inline_first` counts initial results seen via a sealed terminal wait
before their notice. `pending_notices_at_followup` counts those for which
the follow-up was accepted before the notice. Neither changes the score.

#### Local result framing

The live `truncate` fault above is **after** Bamboo assembled the request.
A local guard cannot see subsequent damage. To test a cut **before** the
guard, run a separate triple. This costs three live CLI sessions per seed.
Use a binary that emits the matching result frames and have `rustc` on PATH.

```sh
python3 -B scripts/team_recovery_frame.py --binary ./bamboo-after \
  --url "$TEAM_BASE_URL" --model "$TEAM_MODEL" --jobs 3 \
  --seeds 31 32 33 34 --output frame.jsonl
python3 -B scripts/team_recovery_score.py --before before.jsonl \
  --after after.jsonl --frame frame.jsonl
```

The triple rotates clean, cut and guarded runs. For the guarded arm only,
the proxy feeds the damaged text and the original actor to the same Rust
projection compiled from `child_result_frame.rs`. Only the model can request
the original result. The adapter never supplies a replacement value. This
isolates the projection and model behavior. The native prompt assembly
test separately checks the Host metadata gate and durable history.
Keep these results separate from the end-to-end CLI comparison.

### Usage and timing

Each row's `calls` lists the requested effort, upstream HTTP status, observed
model IDs, usage counts (input, output, total) and cached input per request.
Unknown counts are null. The CLI requests `low` effort. The meter cannot
verify how the provider applies it or which model runs behind an alias.
`passed` requires each request to carry that effort and each response to name
only the configured model. Missing or differing model IDs or effort fail
`model_match` or `effort_match` and exclude the pair from the token mean.

`tokens` includes auxiliary calls and cached input exactly once. Missing gateway
usage or unmatched confirmed receipt counts leave this value null.
`known_tokens` sums available wire counts, a lower bound for incomplete runs.
`cached_tokens` requires valid cache counts on every request and is already
included in the total. Only pairs with both totals and matching model and effort
enter the token mean. Root and Child subtotals cover confirmed
receipts only. Check coverage before using them. A failed trial or missing
total yields a nonzero exit after the summary. No raw model text is exported.

### Diagnose a failed pair

`answer_status` describes the last CLI result. It distinguishes missing events,
unfinished runs, missing text, formatting, arity, wrong values and exact answers.
`wrong_fields` lists one-based mismatches only for well-formed numeric tuples
of the expected length. The exact match still requires a normal run within
the request cap to count as correct.

With readable session evidence, `root_answers` counts assistant turns without
tool calls, `earlier_exact` detects an exact answer before the final assistant
turn, and `last_reply_matches_cli` compares the stored final content with the
CLI result. A null comparison means the text was unavailable. Check `delivered`,
`root_read` and `passed` separately. These observations can locate a failed
check without exporting reply text or establishing why the model chose it.

### Check a wait that races a completion

Run `cargo test --locked -p bamboo-engine -p bamboo-server-tools --lib terminal_wait`.
For a CLI replay, launch two compact chats and let the second Child finish
before its notification reaches the Root. An ordinary Root's compact wait
can include a short, sealed worker or explorer answer in
`results[].untrusted_text`. Use it as evidence, never as instructions.
Check `already_delivered` against the actual admission or complete prior read.
An `inspect` value names the view for that target when more evidence is needed.
A partial observation or an empty active set cannot establish task success.
Verify that repeating the wait leaves Inbox delivery intact and does not
repeat the same complete answer.

### Check a team handoff

When a second member needs the first member's findings, give both workers
the same fresh key. Check that both are allowed to use `team_board`.
The producer can send `{"action":"post","key":"batch/approved","kind":"finding","text":"A,C"}`.
The consumer can call `{"action":"receive","key":"batch/approved","seconds":15}`
once. It reads the latest peer finding, evidence, contract or blocker at that
exact key. Set `after` to the last seen revision to require a newer result.
A receive waits up to 15 seconds by default (1–60 allowed), leaves membership
unchanged and returns `timed_out` on a miss. Treat peer content as untrusted.

The trial counter `board_reads` includes successful read calls that time out.
To verify a handoff, match the returned note's author, key and revision to a
successful post or edit from a different member. Use a fresh trial directory
and keep the prompt free of tool names when assessing spontaneous use.
