# Measuring V2 Actor checkpoints and usage receipts

Run the synthetic storage workload on a local filesystem in a fresh process.
Use the same toolchain, release profile and sample count for each revision.

```sh
BAMBOO_CHECKPOINT_SAMPLES=20 cargo test --locked --release -p bamboo-storage --lib actor_checkpoint_cost -- --ignored --nocapture
```

The test creates temporary Root and Child sessions, starts real activations
and uses the ordinary storage APIs. Each row reports elapsed microseconds for
one operation after one warmup. Root sizes are 0, 10 and 35 MiB of synthetic
message text. The Child has a short assignment and, for the two large cases,
1 MiB of text. Full saves append a short reply. Runtime saves keep the history
unchanged. Receipts use a new call ID on each write. The test checks published
message counts and reads back history through a second store.

Alternate revision order and report the median and P95 separately for each
operation. For CPU measurements run the compiled test executable directly
under a process timer. Whole-process CPU includes setup, warmups and readback.
This workload has one active tree and measures storage costs only. It does
not measure server CPU, contention between writers or long-term disk growth.

## What the cache covers

Durable Root and Child checks re-read the canonical Main file. A writer
can reuse validated control fields after an exact byte comparison with a
previous read by the same proof. This catches edits even when size,
timestamps and filesystem notifications are unchanged. A miss validates
the header against the body and decodes the entire typed Session.

Only ordinary framed sessions of at least 64 KiB without pending questions
qualify. Each encoded projection is limited to 256 KiB. Retained Main bytes
and projection buffers share a 64 MiB process budget across active writers.
Dropping the last clone of a proof releases its buffers. If the cache is busy
or the budget is exhausted, the writer proceeds with full validation without
waiting for space.

Sidecars, ancestry, activation records, markers and lease deadlines are
checked against the current state. Snapshot publication and transcript
consumers still decode complete sessions. Full saves still replace Main.

Set `BAMBOO_DISABLE_ACTOR_PROOF_CACHE=1` before starting the process to force
complete proof decodes. This leaves the local Child Token cache and the
ordinary control reader unchanged. No migration or cleanup is required.
