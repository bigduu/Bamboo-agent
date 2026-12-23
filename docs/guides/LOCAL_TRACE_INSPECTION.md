# Local model usage and trace inspection (schema 1)

The Bamboo executable records a bounded, in-memory projection of its own OTel
agent, primary model-call and tool-dispatch spans by default. It does not run a
collector and does not accept arbitrary OTLP data. Records are lost on restart;
the process keeps at most 2,048 completed spans across all sessions. The local
store uses a nonblocking insertion path, so it is best effort and is not a billing
ledger. Set `BAMBOO_LOCAL_TRACES_ENABLED=false` to disable and clear it. Library
hosts retain control of their own telemetry initialization.

Only fixed operation names, validated identifiers, timestamps, fixed outcome
categories, provider-reported token counts, and operation-level performance
timings and counters are projected. No prompts,
responses, tool arguments/results, paths, credentials, span events or raw error
messages are stored. As with the existing OTel mapping, operators must not place
secrets in syntactically valid session, model or tool identifiers. For a session
ID outside that policy, local inspection uses a process-keyed HMAC reference
instead of retaining the original in spans; request the API with the original,
URL-encoded session ID. Completed children can appear before their parent;
`partial` is conservative when a parent is absent, retention has evicted data,
or insertion contention has caused a drop. It cannot prove an entire trace was
observed, and remote or separately managed spans may be missing.

The OpenAI-compatible Chat and Responses, Anthropic Messages and Gemini
GenerateContent paths supply optional per-call snapshots. Anthropic reports
fresh input, cache creation and cache read as disjoint components; the snapshot
forms input total only when all three are present and the sum fits. It emits a
single snapshot at `message_stop` or, if the HTTP body ends first, at clean EOF
or immediately before a reported stream error. The snapshot contains the
latest reported counters, including explicit zero. When a user stops an open
Messages response, the cancelled hook and local model span retain the counters
the provider has already reported. Fields the provider has yet to report
remain unknown. A watchdog timeout can still leave usage unknown. At the
semantic deadline, an error preceded by a usage snapshot can be reported as a
timeout without retaining that snapshot. A clean EOF before `message_stop` can
still be treated as a successful call.
Gemini reports prompt and cached content separately from candidate and thought
tokens. Its snapshot combines candidate and thought tokens once for output
only when both are present; otherwise output remains unknown. When reported,
tool-use prompt tokens are included in input. The current adapter sends
client-side function declarations, not Google-managed server tools. In repeated
Gemini frames, omitted fields retain their previous values, while an explicitly
malformed field becomes unknown until a valid value is reported again. A
malformed thought count also makes the combined output unknown. If only one
component of a previously combined count is updated, the combined count can be
unknown until sufficient components are reported together. Snapshots are
observed on content-bearing nonterminal frames as well; existing legacy cache
and summary events still follow their terminal/emit-once rules. These
rules follow the [Anthropic prompt-cache fields](https://platform.claude.com/docs/en/build-with-claude/prompt-caching)
and [Gemini usage metadata](https://ai.google.dev/api/generate-content).
Legacy session counters may have different availability; do not infer a
missing snapshot value from them.

External OTLP still requires an explicit endpoint and opt-in. Local recording
remains enabled when exporter setup fails. When export sampling drops a span,
that span remains locally recorded but is not sent to the exporter. See
[OpenTelemetry](OPENTELEMETRY.md) for build and export configuration.

## Read-only HTTP API

Both endpoints use the existing HostOwner authorization boundary, the process's
data-authority scope and the exact persisted session lifetime. An opaque,
process-local key separates data directories without retaining their paths in
trace records or sending that key to OTLP. They return `Cache-Control: private, no-store`, do
not accept Codex run tokens, and never mix another session's spans. A missing
session or trace returns 404. The list limit is 1–100 (default 50); `cursor` is
opaque, and a client should deduplicate by `trace_id` when refreshing. A cursor
can become stale as the bounded store changes.

`GET /api/v1/sessions/{session_id}/traces?limit=50&cursor=...`:

```json
{
  "schema_version": 1,
  "session_id": "session-1",
  "collection_state": "enabled",
  "coverage": "best_effort",
  "traces": [{
    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
    "started_at": "2026-10-29T02:00:00Z",
    "ended_at": "2026-10-29T02:00:01Z",
    "status": "success",
    "span_count": 2,
    "partial": false
  }],
  "next_cursor": null,
  "retention": {"max_spans": 2048, "evicted_spans": 0}
}
```

`collection_state` is `enabled` or `disabled`. `evicted_spans` is scoped to the
session lifetime; `null` means its bounded eviction counter was retired and the
number is unknown. `GET /api/v1/sessions/{session_id}/traces/{trace_id}` returns:

```json
{
  "schema_version": 1,
  "session_id": "session-1",
  "trace": {
    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
    "partial": false,
    "spans": [{
      "span_id": "00f067aa0ba902b7",
      "parent_span_id": null,
      "kind": "llm",
      "name": "chat",
      "started_at": "2026-10-29T02:00:00Z",
      "ended_at": "2026-10-29T02:00:01Z",
      "status": "success",
      "error_type": null,
      "model": "synthetic-model",
      "provider": "openai",
      "run_id": "run-1",
      "call_id": "call-1",
      "usage": {
        "input_tokens": 100, "output_tokens": 20, "reasoning_tokens": 3,
        "cache_read_input_tokens": 0, "cache_creation_input_tokens": null,
        "cache_write_input_tokens": 12
      }
    }]
  }
}
```

The detail example is schematic: an actual child retains its actual parent ID.
`kind` is `agent`, `llm`, or `tool`; status is `success`, `error`, or
`cancelled`. Missing identifiers, usage and individual counters are `null`.
A `null` counter is unknown; `0` is an explicit provider-reported zero. Input
is the provider's total input; cache read/creation are input subsets, cache
write is separate provider metadata, and reasoning is an output subset. Do not
add subsets to the totals. A cache-read ratio is meaningful only when both
input and read are known, input is positive, and read does not exceed input.
An optional `performance` object contains numeric measurements for the
operation: Grep queue and scan time and counts, time to the first upstream text
chunk, or Gemini frame counts. The process-wide token cache totals are available
through OpenTelemetry export.

For Grep, compare `grep_scan_cpu_us` (scan worker thread CPU time) with
`grep_scan_us` (elapsed scan time) and `grep_queue_us` (time before the worker
started). The CPU field is absent when its clock is unavailable.
`grep_read_buffer_peak_capacity_bytes` reports the high-water capacity of
Grep's reusable input buffer. It is zero if no capacity was allocated and
excludes other allocations and process RSS.

## Read-only hook event

Configured native hooks and reviewed portable plugins may subscribe to the
Bamboo extension `BambooModelCallUsage`. It is emitted once per dispatched
primary model call after success or a reported error. A `session_id` that meets
the identifier policy is unchanged. Other nonempty session IDs are represented
by `~` followed by a 64-digit lowercase HMAC reference. That reference is
stable within one process only, changes after restart, is not intended to be
reversed or used as an authorization credential, and must not be treated as
the persisted session ID. A run ID outside the identifier policy remains
unknown (`null`); the session reference is not substituted for a run ID.
For executions without V2 usage receipts, dropping an in-flight call emits a
best-effort cancelled/error observation with unknown usage. Internal transport
retries share a call ID. A new outer dispatch gets a new ID. A provider stream
error can retain previously observed counters. Timeouts, cancellation or
protocol-specific handling can leave them unknown.
Repeated cumulative snapshots update known counters instead of adding them.
Hook execution is best effort: a process-wide
maximum of 32 queued/running observers and a two-second deadline can drop work.
Return values never control the model call. Up to four usage-plugin registry
and file reads, manifest parsing and validation, path resolutions, bundle hash
checks and data-directory creations may remain active after a timeout; further
such work is dropped until a slot becomes free. For this event, registry and
manifest reads are limited to 64 MiB and hook configuration reads to 64 KiB;
exceeding a limit drops that portable delivery. Native handlers receive the
existing envelope with a `payload` of type `model_call_usage`; portable
handlers receive `observation` at top level. Both contain the same schema-1
snapshot and no workspace path in the event payload.
Portable usage commands retain the existing plugin-operation trust lock while
they run, so a foreground portable hook or plugin update may wait for the
observer's two-second deadline. Releasing that lock early would weaken update
and revocation checks; foreground-priority cancellation remains future work.
Programmatic native observers receive a deliberately minimal Session: its id and
root id follow the same reference policy, and its birth identifies the original
lifetime. Other Session fields are not a snapshot of runtime state. Consume the
usage observation itself.
Deduplicate on `event_id`; retain IDs according to your plugin's own policy.
When present, `trace_id` and `span_id` identify the real model-call span and can
be matched with the authenticated local trace API. They do not grant access.

With the diagnostic `token-usage.jsonl` journal enabled, each new row carries
that versioned usage observation under `model_call` when available. Use its
`call_id` to match a journal row to a hook event or trace span. The nested
provider counters distinguish unknown values from reported zero. Existing
analysis scripts can continue reading the flat journal columns.

The existing legacy numeric session counters cannot represent an unknown
value; when malformed provider evidence clears a count, compatibility paths
may use zero or a local estimate. The optional prompt/cache detail is omitted
for every provider when either provider input or cache read is unknown; for
example an OpenAI-compatible response without cache usage no longer appears as
an exact zero-percent cache hit. Use the optional hook or trace fields for the
provider-reported value. Ticket budget settlement retains its reservation after
malformed usage even if later frames recover, while still enforcing observed
over-cap lower bounds when the snapshot chunk is read. Text from that same
provider frame may already have been delivered. Rust stream consumers that exhaustively match the public
`LLMChunk` enum must handle its new `ProviderUsageReplace` bookkeeping variant;
the existing `ProviderUsage` variant is still emitted for known Gemini counts
available on terminal or content-free usage frames.

A reviewed, runnable portable example is in
[`crates/infra/bamboo-plugin/examples/model-usage`](../../crates/infra/bamboo-plugin/examples/model-usage).
It reads JSON from stdin and keeps the last 1,000 distinct event IDs in the
plugin data directory. This is an example, not a billing or durable audit system.

## Root usage receipts

The ordinary native Root runner commits an accepted primary model stream's
usage before publishing its terminal usage observation. V2 stores one
`root-model-call-usage-<call_id>.json` receipt in the Root Session directory.
The receipt identifies the Root's lifetime, run, activation attempt, provider,
and model. The same call ID identifies the usage event. Provider and model
identifiers outside the observer identifier rules use stable digest references.

The terminal status covers success, stream failure, and Stop. Confirmed usage
contains the provider-reported counts, including an explicit zero. A missing
counter stays absent, and an accepted stream with no counters records
`unavailable`. When Stop or a watchdog ends a stream early, the receipt can
capture counts already parsed by the adapter. A repeat commit by the active
writer with identical contents reuses the receipt. Reopening V2 preserves
committed receipts. A bootstrap
failure before an accepted stream still reports its diagnostic observation.
If the process exits before committing a receipt, any counters it held in
memory can be lost.

A successful ordinary Root request for eligible native Read or Glob calls
can publish its statistics by atomic rename without forcing the parent
directory to disk. The writer still orders the file data, proves ownership,
rejects a conflicting call ID and publishes before the usage event. A power
failure can lose recent receipt names, so the per-run sum can undercount.
There is no one-round bound on lost statistics after power loss. Explicit
durable replay also syncs the directory. Calls with model usage hooks,
mixed or effectful requests, failures, stops, final responses and Child
calls keep the durable path. Tool intent and result checkpoints are separate.

The session token budget gauge is a local display sample. A full channel
or busy runner registry can skip it. Late subscribers see the most recent
published sample. This does not affect budget enforcement or provider usage.

## Replay prompt frame changes locally

The engine adds a version 1 `prompt_frame` to the existing session
`token-usage.jsonl` when persistence and journal collection are enabled.
Debug builds collect it. Release builds require the engine's
`token-usage-log` feature. This does not change hooks, trace exports or the
request. The journal covers calls reaching the existing append point.
An interrupted run can leave gaps.

The frame records ordered SHA-256 fingerprints and byte counts for the
selected tool schemas, system blocks (or the joined system field) and stable
prefix messages. The latter include the tool guide. Tools and stable messages
use engine JSON serialization, system blocks use UTF-8. Message IDs, timestamps
and conversation growth do not participate. The frame also records session birth
and selected policy signals including effort, continuation and TTL hints.
The provider may transform this input, add tools, route requests differently
or ignore cache hints. Identical frames cannot establish a provider hit.
Keep journals private. Matching hashes can reveal repeated or guessable content.

From the repository root, run the deterministic three-call example with a
read rate of 0.1 and a cache creation rate of 2 relative to normal input.

```sh
cargo run --locked -p bamboo-analytics --example frame_replay -- \
  crates/infra/bamboo-analytics/fixtures/frame-replay-v1.jsonl 0.1 2
```

Replace the fixture with one session journal in append order and choose rates
for the traffic under study. Pass `read-only` instead of the last number to
charge all non-read input at the ordinary rate. Neither mode accounts for
output, storage fees or mixed price schedules. The report uses nested
`model_call.usage` totals. Creation and read are subsets of input. The
overlapping write count is displayed separately. Flat legacy zeros cannot
establish a measured zero. Missing cost evidence reduces `priced_calls`.
Totals are null when no call is priceable.

Use the line numbers to inspect the first differing section and the actual
drop in read tokens. Comparisons require adjacent successful observations
from the same session lifetime, provider and model. A new epoch reports the
reset reason once. Missing evidence and malformed lines break comparison.
Repeated call IDs count once. Reports omit identifiers and hashes.

The fixture costs 38 + 132 + 140 = 310 base input units. On line 2 the
system changed and reads fell by 60. Only 50 tokens were created. The
sensitivity scenario moves at most those 50 tokens to reads, holding the
100-token input fixed. Line 3 loses another 20 reads with an unchanged
frame, so no recovery is modeled. The result is 215 hypothetical units.
Policy changes, continuations and epoch changes also exclude recovery.
The difference is a what-if calculation. A trace alone cannot determine
causation, cache residency, realized savings or task quality.

## Inspect recent cache behavior in Lotus

Open **Inspector → Cache diagnostics**. The panel fetches up to 40 recent
primary calls when expanded, on manual refresh and when a running turn ends.
Select a row to compare its reported counters with the preceding observation.
A zero is a reported value. A dash means the value is unknown or cannot be
compared. A read drop can also follow a shorter request, idle expiry or a
routing change. The panel does not label drops as avoidable costs.

The host-owner endpoint
`GET /api/v1/sessions/{session_id}/cache-diagnostics` returns schema 1 in
completion order, scoped by data directory, session ID and session birth.
`partial` flags omitted or potentially dropped records. Restarting the host
clears the local window. Disabling local tracing disables this view. No
journal or external collector is required. Only comparison labels, completion
times, statuses and counts reach this endpoint. The local span processor
uses the frame during synchronous completion without emitting fingerprint
attributes to OpenTelemetry exporters.

## Stable prompt frames

The engine retains a single compiled system and guide head per execution
for source inputs up to 256 KiB. Larger heads are rendered without retention.
Exact changes in the session lifetime, provider boundary, model, base, core
directives or guide replace the slot. History breakpoints, the callable tool
set, permissions, project context and memory are evaluated on each request.
Existing provider TTLs and budget checks still apply.

Session routing remains the default. For a controlled experiment on a
single-owner host, set `BAMBOO_PROJECT_FRAME_AFFINITY=1` before starting
Bamboo. Eligible OpenAI Responses requests from ordinary root sessions can
share a process-local routing hint when the host, assigned project, provider,
model, selected schemas, stable sections and frame policy agree. No workspace
path is used as a project identity. Child sessions, stateful continuations,
supervisors and unassigned projects keep session routing. No history is
copied between sessions. The adapter's explicit cache support gate and
operator overrides still apply. Shared routing can expose timing differences
to other callers, so leave it off for unrelated users. Unset the variable
and restart to disable the experiment.
