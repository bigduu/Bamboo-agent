# Active Root checkpoints in V2

A running ordinary Root can publish a new Main checkpoint without replacing
the file. Both existing durable boundaries remain. The assistant call must
be recoverable before tool execution, and the tool results must be
recoverable before the next model request.

## Read and write order

1. The writer retains the physical session lock and validates ownership.
   V2 prepares and syncs the JSONL prefixes and publishes the runtime
   sidecar. The search worker's revision marker is staged in parallel.
2. A stable compact authority section allows an append. The new manifest
   uses the original JSON snapshot as a Zstd dictionary. Each frame has a
   version marker, a length and its complement, and a cumulative SHA-256
   checksum. The writer checks ownership again at publication, appends and
   syncs the frame. An incomplete last frame leaves the previous committed
   JSONL lengths in effect. A complete frame with a bad checksum fails the
   read. If publication is uncertain, preserve the history rows for recovery.
3. The writer atomically replaces the search revision and queues the latest
   session by ID. Search revisions are disposable on restart. The runtime
   sidecar, JSONL and Main still require durable writes.
4. After 350 ms without another eligible save, the background worker stages
   a complete compact manifest. A three-second deadline bounds coalescing
   during a burst. Explicit flush makes queued jobs eligible immediately.
   The worker tries the writer lock and compares the revision and original
   bytes before replacing Main. On contention or a stale generation, it
   skips compaction. FTS updates use their own revision check in SQLite.

The reader validates the frames and decompresses only the latest complete
one. Each frame depends solely on the base snapshot. The log is bounded
at 128 frames or 4 MiB, with a 2 MiB limit per manifest. Oversize, ineffective
compression, changed authority and ineligible saves use atomic replacement.
Terminal saves return Main to its ordinary compact representation.

## Compatibility and measurement

Read through the V2 store. Older binaries cannot decode an active Main
with appended frames. Avoid mixed-version writers. After an interrupted
run, reopen using a checkpoint-aware build and complete a normal full save
before downgrading. Idle compaction is best effort. A process may exit
before the worker runs.

Run `python3 scripts/benchmark_tool_rounds.py target/debug/bamboo --require-parallel`
with a trusted local CLI. The `commits` field counts logical saves.
`checkpoint_appends` counts physical Main appends. Compare
`checkpoint_bytes` against `manifest_bytes` for the same appends. Neither
includes background snapshots, runtime state, JSONL rows or filesystem
metadata. Use the provider turnaround for latency targets.
