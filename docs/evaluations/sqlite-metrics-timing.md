# SQLite metrics baseline timing (#4549)

This is a measurement-only draft based on dev 3e9634f7. PR #4531 has a
separate writer-reuse experiment; do not apply that optimization to the
baseline. The 349 samples under open_connection in the December 21 macOS
profile are stack samples, not a count of SQLite opens or milliseconds.

## Run

Build the same dev profile used for both sides, on an otherwise quiet host.
The loopback driver comes from draft PR #4531; its provider boundaries,
fixture, permission mode, persistence assertions and workload are unchanged.
Use the same script and binaries for each matched run, alternating order.

```sh
cargo test -p bamboo-infrastructure metrics::storage::batch_tests
cargo test -p bamboo-metrics collector::batch_tests
cargo build --bin bamboo
python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --metrics-timing --sessions 1
python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --metrics-timing --sessions 2
python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --sessions 1
python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --sessions 2
```

The existing script's optional --require-parallel and --require-empty-inbox
assertions are for builds which implement those PR #4531 features; use the
same assertions for matched builds. Run --require-drain with --metrics-timing
for a strict check of the drain observation. If teardown interrupts logging,
the default reports missing drain as null, not zero. A missing observation
does not establish that drain finished. No extra await or forced checkpoint
is inserted at shutdown. Post-exit checks require the complete session,
rounds, exact tool IDs/names and successes; a missing persisted suffix fails
the run even if a drain trace was printed.

## Interpretation

- The opt-in debug target bamboo.metrics_sqlite uses monotonic elapsed ns.
  The raw SQLite open is counted separately from configured opens (directory,
  open, PRAGMA and prepared cache setup). A failed configuration includes its
  cleanup in open, and does not have a separate successful-handle close.
- Work scopes cover blocking pool queue, batch segment (including close),
  mutation writes, standalone work (may be reads), BEGIN IMMEDIATE, COMMIT,
  explicit ROLLBACK, destructor close (including implicit rollback), and
  caller await. Close is elapsed destructor time, not a returned close status.
  BEGIN IMMEDIATE is elapsed acquisition including statement overhead and busy
  waits, not a pure lock-wait counter. COMMIT includes SQLite commit work.
  All attempted operations, including errors and unwind, have status.
- Samples are emitted after the blocking scope has released its connection;
  timestamps of log lines are not operation start times. Collector source
  includes ordinary segments, initialization, standalone barriers and prune.
  Direct caller wait is not automatically a provider-critical-path wait.
- Producer enqueue is synchronous send time; runner-specific tool and round
  metrics timings wrap the real synchronous caller operations, including
  constructing events. Startup reconciliation is an explicit awaited barrier,
  not part of the small Read turnaround.
- The tool metrics per-round sum is attributed by actual tool IDs, not by
  proximity to request log lines. Parallel calls can overlap, so this is
  cumulative caller work, not exclusive critical-path time. No subtraction
  of background times or overlapping/nested phases from turnaround is valid.
- Collector drain covers last external owner release to processing the closed
  queue and dropping the consumer's storage reference; other service owners
  can retain storage. Its command count is received, not independently a
  persisted count. Storage coverage is checked after process exit.
- Record per-run and pooled P50/P95 and all samples, segment sizes, raw and
  configured opens, close and explicit commit counts; check validated event
  counts in both single and concurrent isolated CLI processes. These concurrent
  processes use separate databases, not same-database contention. The existing
  storage tests cover multiple independent writers on one database.
- Timings are wall-clock durations of code phases, not OS pwrite counts or
  bytes. If comparing physical write activity, collect a separate host-level
  I/O profile with unchanged workload and report its units and scope. Timing
  logging itself can perturb scheduling; use opt-out control runs.

No benchmark results are claimed in this draft. Do not change journal mode,
synchronous mode, transaction boundaries, failure handling, pruning,
queue behavior, tool permissions, or event delivery to improve results.
