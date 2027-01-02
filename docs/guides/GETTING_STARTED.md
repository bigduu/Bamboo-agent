# Getting started

A first-run walkthrough: install, configure a provider, run one agent turn
three different ways (CLI, HTTP, in-process SDK), then where to go next.

## 1. Install

Download the executable for your platform from the [latest release](https://github.com/bigduu/Bamboo-agent/releases/latest), or install the published crate.

```bash
cargo install bamboo-agent --locked
```

### Build from source

Use Rust 1.97 or newer. Run these commands from the repository root to stage the locked Lotus Next frontend and install Bamboo.

```bash
node scripts/frontend-package.cjs stage
cargo install --path . --locked
```

For an API-only build, set `BAMBOO_FRONTEND_BUILD_MODE=api-only` in your shell before running `cargo build --bin bamboo`. Use `$env:BAMBOO_FRONTEND_BUILD_MODE = "api-only"` in PowerShell. See the [frontend staging script](../../scripts/frontend-package.cjs) for other frontend options.

## 2. Configure a provider

```bash
bamboo init
```

The interactive wizard prompts for a provider (`anthropic`, `openai`, or
`gemini`) and its API key. Scripts can run it non-interactively.

```bash
bamboo init --non-interactive --provider anthropic --api-key "sk-ant-..."
```

This writes `~/.bamboo/config.json` (override with `--data-dir`) and stores
the key **encrypted at rest** (see [encryption at
rest](../config-reference.md#encryption-at-rest)). Verify the install is
sound at any point with:

```bash
bamboo doctor    # checks the selected provider, model, and credential; reports local server reachability
```

### Use a custom gateway

To try a model from a shell or CI job, supply the gateway key, base URL, and
exact model ID in the process environment.

```bash
BAMBOO_OPENAI_API_KEY="$GATEWAY_API_KEY" \
BAMBOO_OPENAI_BASE_URL="https://gateway.example/v1" \
BAMBOO_OPENAI_MODEL="your-model-id" \
  bamboo -p "Reply with OK." --provider openai
```

Switch both the prefix and `--provider` for Anthropic Messages
(`BAMBOO_ANTHROPIC`, `anthropic`) or Gemini
(`BAMBOO_GEMINI`, `gemini`). An env-only setup can be checked with
`BAMBOO_PROVIDER=openai bamboo doctor` after exporting the matching variables.

For repeated local use, save the address and model with `init`. It prompts for
the API key and stores it encrypted.

```bash
bamboo init --provider openai --base-url https://gateway.example/v1 --model your-model-id
bamboo -p "Reply with OK."
```

For several accounts, save each under its own provider instance ID. Select
an admitted model with `bamboo -p "Reply with OK." -m work:your-model-id`.
[Provider configuration and precedence](../config-reference.md#choosing-a-provider-and-model).

## 3. Your first agent turn — three ways

### a) Headless one-shot (fastest way to see it work)

```bash
bamboo -p "List the files here and tell me what this project does."
```

The command starts the agent runtime, runs one turn, prints the result, and
exits. Answer tool or clarification prompts in the same terminal. Permission
choices apply once. With piped input, Bamboo denies the request once if
permitted. Otherwise it leaves the request pending. JSON modes pause for an
operator without reading an answer.

For a run owned by `bamboo serve`, review the current question first.

```bash
bamboo respond "$SID" --pending
bamboo respond "$SID" Deny --request-generation "$GENERATION"
```

Use the generation shown by `--pending` for the exact operation you reviewed.
Choose `Approve` or `Deny` only when offered. If the request changes, inspect
it again before deciding. An ordinary clarification takes a text answer
without `--request-generation`.

For a conversation with follow-up questions, use the web interface from a build
with the frontend. Run `bamboo serve` and open [localhost:9562](http://127.0.0.1:9562).
`bamboo -p "ping" --echo` checks the local transport using an echo executor.
It makes no model calls.

Use `--json` with the full headless command for one terminal `result` object on
stdout.

```bash
bamboo -p "Check the build." --json
printf '%s\n' 'Check the build.' | bamboo -p - --json
```

Use `--stream-json` (or `--raw`) for an NDJSON event stream that ends with the
same `result` object. Choose one output flag per invocation. Both modes write
logs to stderr and preserve the process exit code.

If a reader closes the pipe, the headless CLI stops writing on the first
failed write or flush, reports `stdout delivery failed` on stderr and exits
with code 1. If the opening stream event fails, Bamboo does not start the
model request. If output fails during execution, Bamboo cancels the active
work and drains it. A completed run keeps its recorded outcome even when
delivery of the final JSON fails. Check `run.json` in the run's
`--artifacts-dir` before deciding whether to repeat a task.

Use `run_id` to match the root execution to `execution_started` and
`run.json`, even when the same session has several turns. It is `null` if
no run ID was obtained. The `termination` field reports how the run ended
(`finished`, `error`, `timed_out`, `cancelled` or `paused`). The existing
`status` field reports overall command success or error, including export
errors. These fields are available without `--artifacts-dir`.

With `-s`, a saved pending permission request pauses the command before it
can queue a new prompt or change the session settings. Resolve that request
before retrying. The blocked command reports `paused`, zero usage and a
null `run_id`. A new prompt cannot grant permission.

The answer in `result` comes from this prompt only. It is `null` when
there is no current assistant text. An interrupted run can retain partial
text even when the process exits with an error.

Check `finish_reason` for how the last root model response ended and
`truncated` for an explicit output limit. For example,
`length` sets `truncated` to `true` even when the model returned text. Both
fields are `null` when the reason is unavailable.

`final_round_tool_call_count` counts calls in that response. For the current
prompt, `tool_call_count` counts calls across rounds. `pending_tool_calls`
includes calls awaiting a result or permission. `failed_tool_calls` counts
settled failures, including denials. A successful retry can finish the run
with a nonzero failure count. Counts are `null` when the response or prompt
history is unavailable. A missing tool outcome also makes the failure count
`null`. A known absence of calls gives zero.

After argument parsing, startup failures also produce a `result` with
`status: "error"` and a null `session_id` when no session was opened. For success
and failure, `result.usage` contains `input_tokens`, `output_tokens` and
`total_tokens` from the engine's run-budget accounting for the root execution
started by this command. The counters include accounted retries and can use
engine estimates if the provider omits usage. Child executions and background
services have separate accounting.
Known pre-execution failures report zero, and a missing execution snapshot
reports `usage: null`.

Use `--artifacts-dir` to keep the run's outputs in a fresh directory.

```bash
bamboo -p "Check the build." --stream-json --artifacts-dir ./evaluation/run-1
```

`run.json` records the run and session IDs, status, resolved model, effective
reasoning and permission settings, configured context and tool policy, and
accounted root usage. The settings are selected fields without credentials.
The last `stage` and `failure.kind` distinguish setup, prompt admission,
execution and agent failures. A rejected HTTP operation includes its status.
When Bamboo can verify the same run, session and error, `failure.diagnostic`
includes the validated model request receipt. Raw error text is omitted.
Timeout has its own failure kind. Cancellation, pause and success have no failure.
`first_model_activity` timestamps the first observed text, reasoning, tool
start or upstream retry. A null value means no such event was observed.
It cannot tell you whether a request reached the provider.

`trajectory.json` is an [ATIF](https://docs.harborframework.com/agents/atif)
projection of the root turn's saved text messages, reasoning, tool calls, and
tool results. Bamboo checkpoints the prompt at startup and finalizes the saved
trajectory on completion or a handled failure, including its own timeout. Use
a separate output directory for each invocation.

#### Check completion against the request

The model interprets the request, selects the checks and explains remaining
uncertainty. The host enforces permissions, budgets and tool contracts.
For ordinary headless CLI and ACP root prompts, it can add one inline
reminder after four distinct successful foreground commands. Command
volume alone never requests another generation.

After those successes, if every command in the latest batch finished in
the foreground with a nonzero exit, the host can hold a provisional answer
for one reporting turn without tools. A mixed batch, a later success or a
poll clears that signal. A nonzero exit can be an expected probe. Complete
any repairs before giving a final answer. Managed runs, fixed total token
budgets and insufficient time or rounds bypass the reporting turn.

In `run.json`, inspect `settings.acceptance_guidance_after_commands` for
the inline reminder. The fields `acceptance_review_requested`,
`acceptance_review_after_commands` and `acceptance_review_reason` describe
the separate reporting turn. A missing count means that stage was skipped.
Neither the counters nor a finished run certify the result.

#### Manage unfinished headless commands

With `-p` or ACP, keep the numeric `command_id` from each
`exec_command` result together with its `session_id`. Pass both to
`write_stdin` when polling, sending input or stopping the command. When
several results remain outstanding, omitting the number rejects the
interaction. A mismatched pair fails before consuming output or sending
input. A lone Ctrl-C targets the owned command group. Read the terminal
status before relying on completion.

At successful prompt completion Bamboo stops and drains unfinished
`exec_command` work launched by that invocation. When a transient shell
exits, Bamboo also cleans up background processes still in its group.
Use `service: true` only
when asked to leave a service running. This exemption applies only on
success. Cancellation and errors still stop the invocation's commands.
These rules cover tracked handles. Detached daemons, external supervisors
and a process that leaves its group can have independent lifetimes. Service
survival across host shutdown or resource limits is not guaranteed.

#### Preserve workspace inputs before a headless run

For work on fragile input files, first stop other writers. Use an isolated
workspace and an owner-private Bamboo data directory outside the workspace
and any exported logs. Pass the exact canonical workspace path to
`--protect-workspace-originals` with `-p` or `acp`.

```bash
root="$(pwd -P)"
bamboo -p "Inspect the damaged files on copies first." \
  --workspace "$root" --protect-workspace-originals "$root"
```

This opt-in flag authorizes a local copy of eligible inputs before **each**
prompt in that workspace, including resumed turns. Ordinary root
`exec_command` calls get a disposable working tree via
`BAMBOO_INPUT_COPY`. Check the variable and required files before probing.
Save approved results in their actual destination. Bamboo does not switch the
working directory or expand sandbox access. Confined project shells do not
receive the temporary path.

Bamboo keeps a separate backup under `<data-dir>/originals-<id>/files/`.
Find the ID on stderr or in `run.json` under `settings.workspace_originals`.
Check `receipt.json` beside `files/` before restoring. Copy the relevant
files together into a fresh directory, verify them there, and replace the
working inputs only when authorized. The disposable copy is cleaned up on
normal unwinding. Delete the specific retained directory once recovery is
no longer needed. Backups accumulate until removed.

The limit per prompt is 128 MiB of input, 8,192 entries and 24 levels.
Allow room for two copies. Each successful copy chunk or file sync renews a
15-second idle window. Capture gets at most 120 seconds and at most one
quarter of the remaining run timeout, when configured. Check `input_capture`
in `run.json` for progress, timing, cancellation and timeout details.
A budget or read failure blocks execution. Hidden names, common credential
names, symbolic and hard links, special files and other filesystem devices
are excluded. The receipt reports skipped entries, counting a skipped
directory once. Name filters cannot identify all secrets. Use a dedicated
workspace with only data approved for this operation.

Protection preserves file bytes, not an atomic image or file metadata.
It does not contain malicious processes with the same account privileges.
The receipt omits source paths and contents. Ordinary command output can
still reach the model and logs.

#### Check consequential assumptions

When more than one interpretation fits a request and a wrong choice would
invalidate much of the result, separate explicit requirements from examples.
Look for an authorized independent observation that could disprove your
preferred interpretation. Choose the competing predictions before probing.

For example, does a line reader preserve the line terminator? Test it on a
small control using the standard library before depending on that behavior.
In a headless CLI or ACP root shell with `BAMBOO_COMPARE_PY` and Python 3.8+:

```sh
python3 -I -B - <<'PY'
import io, json, os, runpy
check = runpy.run_path(os.environ["BAMBOO_COMPARE_PY"])["check_assumption"]
def probe():
    return len(io.StringIO("abc\n").readline())
print(json.dumps(check("strips", {"strips": 3, "keeps": 4}, probe,
                       source="StringIO.readline on a controlled line")))
PY
```

The receipt reports `contradicted` with observed length 4 and `keeps` as the
only match. Check the actual deliverable against the evidence after revising
the assumption. Printing the receipt makes it visible in ordinary tool output.
Keep labels and observations free of secrets.

Supply a claim naming one of 2–8 predictions, a zero-argument observation
function and a source label. Use exact, same-type booleans, integers (up to
512 bits), finite floats or nonblank strings (up to 128 characters). Names
are limited to 64 characters and the source to 160. Invalid setup raises
`ValueError` before the probe runs. The helper calls the probe once.

- `supported` means only the claim matched.
- `contradicted` means the claim failed, even if no alternative matched.
- `ambiguous` means multiple interpretations including the claim matched.
- `incomplete` means the observation failed or returned missing or invalid data.

For unresolved evidence, try a more discriminating check or report the
uncertainty. The caller must establish that the source is independent and
the alternatives are meaningful. One probe cannot certify correctness. Bound
the probe's runtime and use only data the task authorizes. The same shell
permissions and library availability rules apply as for performance comparisons.

#### Predict a single observation before running a command

In a headless run, give `exec_command` two competing predictions
alongside an authorized noninteractive command. For example, a separate
control file might record which unit an upstream system actually uses.

```json
{"cmd":"cat control/unit","assumption":{"expected":"seconds","alternative":"minutes"}}
```

The host validates both strings before starting the command. Use different
lines of 1–128 bytes with no padding or control characters. Predictions stay
out of the shell and may appear in the tool call history. Avoid secrets.
For plain text the host compares the initial combined output, excluding a final LF or CRLF.
It never repeats a command or waits for a later poll to make a match.

The sibling `assumption_check.status` is `expected`, `alternative` or `neither`
for a usable plain line. A matched string occurring anywhere in the command
gives `shared_literal`, even on a coincidental substring. A failed, running,
empty, padded, multiline, lossy or truncated result is `inconclusive`.
A match alone cannot establish independent sourcing. A command may still
compute its answer from the same assumptions as the implementation.

Inspect aggregate counts under `settings.assumption_checks` in `run.json`.
A submitted forecast alone establishes no result.

Submit a forecast with the command that will test it. Headless command
results no longer include an automatic `assumption_request` after the
second success. The `prompted` field remains false in new runs.

A separate reminder can flag a shared numeric premise across successful
command batches.
Check that the expected value has an independent source. A repeated
constant can also be legitimate.

#### Migrate from tracked verification

Use just `expected` and `alternative` in an `assumption`. Remove extended
fields such as `claim` and `source` before calling the tool. Unknown
prediction fields fail validation before command execution.
Keep any source description with the task evidence. The Python helper
`emit_observation(name, observer)` still prints a tagged boolean or
signed 64-bit integer. The host treats it as ordinary command output.
To match a scalar forecast, print just the observed line.

The host no longer interprets acceptance declarations in prompts,
infers candidate semantics or replays checks against changed files.
Recheck a revised result against the original independent evidence.
Clients should handle the absence of the optional `delivery` and
`counterevidence` metadata in JSON and ACP. Use the observed tool result
and the model's report when deciding what still needs verification.
A successful transport status alone cannot settle that question.

#### Revisit an earlier command without starting it again

For long ordinary headless runs, earlier successful command results can
have a `context_preview` in the model request. The saved conversation and
original command receipts remain intact. The host keeps at least two recent
tool batches intact and moves the preview boundary in groups of four.
It leaves running, failed, protected, truncated and verification outputs
intact. This view requires access to log reads and is disabled for native
transcript replay and stateful continuation.

Use `write_stdin` with the preview's `output_log.session_id`, matching
`command_id` and `output_offset` of 0. Omit input, EOF and wait arguments.
Continue from `output_log.next_offset` until `end_offset`. These reads
cannot send input, execute commands or replace earlier verification.
Only the same root invocation can use the handle. The in-memory archive
admits up to 128 complete outputs and 1 MiB total. The minimum output
size is 1,536 bytes or 768 bytes when the invocation tracks candidates.
For tracked outputs the archive assigns each new preview a fixed allowance
that decreases as more results arrive. The original text and omission
markers in these previews occupy less than 8 KiB together in one request.
That bound excludes metadata and results kept in full, including recent
batches and previews that would cost more tokens. At capacity new outputs
stay in full. The handle becomes
readable when a stream is established for a request with the preview.
See `settings.assumption_checks.context.receipt_context` for retained and previewed counts,
presentations, total omitted output bytes across these presentations and
successful page reads. These counts exclude budget estimates and do not
predict billable tokens or cache savings.

When a tracked root uses the shared Chat Completions transport,
`settings.assumption_checks.context.prompt_footprint` counts decoded UTF-8 text bytes in
accepted streams. Each stream contributes its tool observations, assistant
function arguments, explicit reasoning text and other message text.
Repeated history counts each time. `peak_tool_bytes` is the largest set
of tool observations in one stream. A retry that establishes a new stream
counts again. Rejected attempts, nontext attachments, tool schemas and
JSON framing are excluded. Compare these counters with provider token usage
separately. Missing counters mean no supported measurement was recorded.

#### Identify assumptions that change outputs

Start with a fixed, independently enumerated population before applying any
filter, conversion or default. Compare it with the actual delivery by stable
ID. Use the decision trace or rerun each rule against the same original
population to identify affected IDs, including overlaps. Don't derive the
denominator from surviving outputs.

For example, a conversion from days to seconds can use the correct scale and
still lose a row. An independent control tests the scale. Comparing both rows
also uncovers the omission, even when the caller supplied no rule for it.

```sh
python3 -I -B - <<'PY'
import json, os, runpy
from datetime import timedelta
h = runpy.run_path(os.environ["BAMBOO_COMPARE_PY"])
before = {"first": 1, "second": 2}
after = {"first": 86400}
rules = {"seconds": ["first"]}
proof = h["check_assumption"]("seconds", {"seconds": 86400, "minutes": 1440},
                              lambda: int(timedelta(days=1).total_seconds()),
                              source="standard library one-day duration")
print(json.dumps(h["audit_assumptions"](before, after, rules,
                 source="both incoming rows", evidence={"seconds": proof})))
PY
```

The audit reports a population of 2 with one change and one unexplained
omission. Its status stays `review`. Start with an empty rule dictionary if
necessary. Investigate unexplained effects, then supply an independent
`check_assumption` receipt for each rule with its name as the claim. Recheck
after revising the output. Use `proxy=True` and disclose the evidence gap
when the baseline only approximates the required population.

- Pass dictionaries with unique, nonblank string or integer IDs. Preserve
  duplicate occurrences using distinct IDs. Values can be strings, booleans,
  nulls, integers of up to 512 bits or finite floats. Compare complex values
  via consistent fingerprints. Comparisons are exact and type-sensitive.
- Supply up to 32 named rules with lists, tuples or sets of affected IDs.
  The audit ranks unresolved rules first by the number of affected IDs.
  It counts missing, changed and additional IDs independently of rule labels.
  An effect attributed to multiple rules counts once in the overall overlap.
- Empty populations or rule inventories, proxy baselines, unexplained changes,
  unknown IDs, unexercised rules and unsupported evidence require review.
  `accounted` means every observed difference has a supported attribution.
  The caller must establish coverage of the original population and the
  independence, relevance and freshness of the supplied evidence. The audit
  cannot infer the cause of a difference or certify the user's requirements.
  It returns counts and labels without listing records. Keep labels private
  where necessary and bound the size of the workload in the task environment.

#### Check a revision before replacing a working result

Preserve the current version and test the proposal separately. Reuse existing
evidence if it covers both versions. When a revision could drop or change
correct results, `compare_revision` can check both snapshots against the
same independently established expectations. For example, a revised import
might fix two missing counts while losing a previously correct count.

```sh
python3 -I -B - <<'PY'
import json, os, runpy
h = runpy.run_path(os.environ["BAMBOO_COMPARE_PY"])
expected = {"north": 7, "east": 2, "west": 3}
current = {"north": 7}
proposed = {"east": 2, "west": 3}
print(json.dumps(h["compare_revision"](expected, current, proposed,
                 source="independent regional counts")))
PY
```

The report recommends `keep` with two gains and one lost correct item.
It reports counts and the supplied source label without exposing IDs or
values. Use separate ID-to-scalar dictionaries with the same rules as the
assumption audit. Counts partition the fixed reference into correct, missing
and conflicting values for each version. Outside IDs are counted separately.

- `prefer_proposed` requires at least one correction and every changed ID
  must become correct. Removing a wrong value or changing it to another
  wrong value cannot count as progress.
- Ties, empty references, reusing a candidate as the reference, or any IDs
  outside the reference yield `keep`. Set `proxy=True` for partial or
  substitute references to keep the current version and report uncertainty.
- The caller must establish independence, use the same inputs and verify
  other acceptance conditions. Unchanged gaps can remain after a strict
  improvement. The helper never writes files or applies revisions.

#### Compare performance candidates

For optimization work, ordinary root `exec_command` calls in headless CLI
and ACP can use a temporary Python library provided by Bamboo. Check for
`BAMBOO_COMPARE_PY` and Python 3.8+ in the task environment. This example
compares two implementations on one fixed input.

```sh
python3 -I -B - <<'PY'
import json, os, runpy
compare = runpy.run_path(os.environ["BAMBOO_COMPARE_PY"])["compare"]
data = list(range(100_000))
variants = {"sum": lambda: sum(data), "loop": lambda: sum(x for x in data)}
print(json.dumps(compare(variants, lambda total: total == 4_999_950_000, budget_s=5)))
PY
```

Supply 2–8 named, repeat-safe callables with no arguments. Each should
return its full result. Use the same inputs and reset mutable state between
runs. Validate every result against an independent expectation. Validation
must return a boolean and runs outside the timed interval.

Bamboo's helper warms each candidate once and rotates the order for 3 timed
rounds by default (also supports 5, 7 or 9). It reports individual samples
and medians in nanoseconds. A wrong answer disqualifies that candidate.
Errors, unfinished comparisons, fewer than two valid results or a tie for
first leave the winner unset. The optional time budget applies between
calls. Bound each workload separately. On interruption there may be no
report. Treat a winner as local evidence on those inputs, check variability
and verify the actual deliverable before claiming an improvement.

Only the ordinary root shell receives the library path when staging succeeds.
Project-confined shells do not receive it. The helper runs with the shell's
existing permissions and never publishes or replaces a file for you.

#### Recover drafts after an interruption

Use a private, persistent recovery directory outside the protected workspace,
Bamboo data, logs, and all output roots. In containers, mount it on durable
storage. Supply existing, absolute, symlink-free paths. Use one to sixteen
output roots dedicated to the run. Both CLI and ACP accept these flags.

```sh
bamboo acp --recovery-dir /private/recovery \
  --recovery-root /work/output --recovery-root /work/scratch
```

Bamboo inventories authorized roots before execution and saves **unverified**
revisions of new files. Ordinary shell commands trigger a scan at completion
and a final scan on interruption, including nested files created by programs,
copies and atomic replacements of new outputs. Structured writes and literal
shell redirects get direct checkpoints. Keep other writers out of these roots.
Any new file there can be treated as an output, including copies of inputs.
Never use a shared temporary directory or a home directory as a recovery root.

For every admitted version Bamboo reads back the private checkpoint and
compares the entire copy with the source bytes before publication. A mismatch
stops admission. A byte match establishes only that the checkpoint was
copied intact. Check the content before relying on a recovered draft.

An ordinary interactive or headless turn can replace a disconnected stream
once before the answer starts. Chat Completions, Responses, Messages and
Gemini share that policy. A time-limited headless turn can also spend the
same allowance when only heartbeats arrive before the first semantic deadline.
While Bamboo buffers initial reasoning, empty reasoning events signal activity.
A retry discards unpublished reasoning and unexecuted indexed function
arguments, keeping completed tool results. Answer text, provider-side
actions and stateful continuations close the retry window. A response ID
alone does not start an answer. An earlier HTTP retry or compatibility
fallback uses up the opportunity to replace a stream.
A gateway error type or a 5xx code alone cannot trigger a retry. The
consumer must also recognize a disconnect and the request must still
have its original retry allowance. A denial for a recognized disconnect
logs a fixed reason, managed request count and remaining connector
budget in milliseconds. Zero also covers an unavailable budget.

For an engine model call that retries or reaches a request budget limit,
the INFO log emits one `LLM request retry summary` with its generated
`call_id`. Sum the fields across calls to measure recovery.

- `retries_attempted` counts admitted request retries, including a private
  stream replacement. Cancelling a scheduled wait adds no attempt.
- `retries_succeeded` is one when a retried call produces an accepted stream.
  Receiving HTTP 200 alone is insufficient.
- `retries_exhausted` is one when a call stops at a request policy limit.
  A Retry-After that exceeds the budget can stop the first request.
  A later stream failure or cancellation can leave both outcome fields zero.

The runner reports `turn_attempt` and `turn_attempt_limit` separately.
Several request attempts can take place within the first turn attempt.

Bamboo keeps the private journal on error, timeout, cancellation, or pause.
A hard kill may leave a running journal. Successful completion removes it. Inspect
`<recovery-dir>/<id>/manifest.json` for status, skipped entries, and revision
metadata. Verify the local copy against its SHA-256 and the original request
in isolation. Never execute a draft or trust a path from a manifest without
inspection. Only restore to an authorized destination. Remove private copies
after use.

Each run can retain 64 revisions, up to 4 MiB per file and 16 MiB total.
The baseline has a five-second cooperative budget across 8,192 entries,
24 levels and 4 MiB of paths. An incomplete baseline blocks the prompt.
Each later scan has a one-second cooperative budget and reads at most 32 MiB
of candidate contents. Up to 16 literal destinations get priority. Pre-existing
paths, links, hidden components, empty files, other devices and common
credential patterns are excluded. Input identity checks use creation times
where supported. Recycled file IDs on other filesystems may hide new files.
Filters cannot detect every secret or track individual files moved out of
excluded directories. Use trusted, isolated writers.
Confined project shells do not trigger scans. Intermediate changes within
a command, budget exhaustion, concurrent writes or storage faults can leave
missing or incomplete drafts. Recovery never approves or publishes them.

#### Separate the task shell from an evaluation controller

On Linux, run a fresh headless Bamboo process per evaluation. Set
`BAMBOO_EVALUATION_SHELL` in its startup environment to an absolute path
to a **trusted launcher outside the workspace**. This process-wide option
restricts shell execution to native `exec_command` and `write_stdin`,
including at dispatch. An authorized ordinary root may also receive
`session_history_current` from the Host. This read-only port can recover
visible assistant text and paired shell arguments and results from this
request only. Use `search_current` for literal matches, `read_current`
for an index and `read_slice` for exact text. It cannot browse peer sessions
or access controller files. Use a clean controller without plugins, external
tools, repository hooks or user credentials. Do not combine with project
shell mode. An empty, missing-on-disk or failing launcher will not fall
back to local command execution. Leaving the variable unset selects the
ordinary tools.

Bamboo passes the requested working directory and command as two literal
arguments. The launcher starts in `/` with a minimal PATH and any explicitly
granted input copy and comparison helper. It must route the command into
an independently isolated worker, relay standard streams and exit status,
and cancel live work on disconnect. The launcher receives
`BAMBOO_EVALUATION_SERVICE=1` for explicit services. The example reaps
remaining group members on leader exit except for a successful service
launch. A handed-off service is then owned by the disposable worker.
A launcher alone provides no sandbox.

For example, use [evaluation_shell.py](../../scripts/evaluation_shell.py)
with two disposable Linux containers on the same kernel. Use Python 3
at /usr/bin/python3 in the controller and Python 3 plus Bash in the worker.
Install the launcher read-only in the controller, set the variable to that
path and start `python3 -I /opt/evaluation_shell.py --serve` **only inside
the task container** with a clean task environment. Use matching UIDs.
Prepare fresh private volumes for every pair.

- Mount a dedicated socket directory at `/run/bamboo-worker` in both,
  read-only on the controller. Never expose host sockets.
- Mount task files at identical absolute paths, read-only on the
  controller. For protected inputs, pre-create and share only
  `<data-dir>/evaluation-probes`. Keep original snapshots, controller
  configuration, transcripts, logs and the recovery vault private.
- To enable comparison, set `BAMBOO_EVALUATION_HELPERS` to a dedicated
  absolute directory on the controller. Mount it at the same path,
  read-only on the worker. Do not share controller temp space. Keep tests and
  answers out of both containers until grading. Stop the worker listener
  before grading and destroy the pair after collection.

The example trusts the controller and the task-side listener for command
results. It separates files and processes, not network access, and does
not attest to results from a compromised worker. Restrict egress externally.
A detached process may escape command-group cleanup. This mode does not
make a shared host safe for untrusted code.

#### Evaluate Bamboo with Harbor

[harbor-bamboo.yaml](../benchmarks/harbor-bamboo.yaml) runs Bamboo with the
generic ACP agent in Harbor 0.28.0. The Docker runner mounts the selected
Linux Bamboo binary and the supplied
[Python ACP dependency constraint](../benchmarks/harbor-acp-constraints.in)
into each agent sandbox. The constraint keeps Harbor's runner on the SDK
version that provides its expected text helper.

1. Use a Linux Bamboo binary with `bamboo acp` for your Docker architecture.
   For a development build, run the following on Linux.

   ```sh
   BAMBOO_FRONTEND_BUILD_MODE=api-only cargo build --locked --release --bin bamboo
   ```

2. In a copy of the YAML file, set the task path, the absolute path to the
   executable and constraint file, the Bamboo version, and the model ID and
   endpoint. Set `BAMBOO_OPENAI_API_KEY` in your shell before starting Harbor. The model
   YAML anchor gives Harbor and Bamboo the same model ID. Set the agent
   command's permission mode and optional `--reasoning-effort` and
   `--skill-mode` flags to suit the task. The template
   uses Bamboo's OpenAI-compatible provider. Configure other Bamboo providers
   with the corresponding provider flag and provider settings.

   Set Bamboo's per-prompt `--timeout` below the effective Harbor agent
   timeout. The example allows 570 seconds inside a 600-second outer
   budget. Adjust the gap for startup and cleanup on your host. Group
   tasks by budget or set the argument separately for each trial.
   Harbor 0.28's generic ACP runner does not pass its deadline to the
   agent. Cancelling a Docker exec client can leave the command running
   inside the container. If the outer timeout fires, check that execution
   has stopped before trusting a shared-environment verifier result.

3. Run the job with your config file.

   ```sh
   uvx --from 'harbor==0.28.0' harbor run --config ./harbor-bamboo.yaml
   ```

Harbor writes the verifier's score in the trial's `result.json` and the
ACP-derived trajectory in `agent/trajectory.json`. Bamboo also writes its
native files at `agent/bamboo/<session>/<prompt>/run.json` and
`agent/bamboo/<session>/<prompt>/trajectory.json`. The native run
report records the settings Bamboo resolved and the usage for that prompt.
With `--artifacts-dir`, each ACP connection also writes a best-effort
`acp-*.jsonl` file at the artifact root, even before a prompt exists.
Its timestamped markers cover startup, model resolution, initialization,
session creation, model selection, prompt admission, execution and connection
termination. Match `session_id` and `turn_id` to the prompt directory when
present. Execution markers describe Bamboo's outcome before the client
receives a reply. A missing final marker alone does not establish a cause.

`bamboo acp` serves ACP v1 over stdio. It streams assistant text, reasoning
and tool calls. Use Bamboo settings for permissions, skills and MCP.

- Pass `--model` to pin every session to a single model. Without that
  flag the picker also offers compatible entries in the selected provider's
  explicit `runtime_models` list. All choices share the connection's
  negotiated native image capability. Provider discovery adds no choices.
  Removing an alternative from the list revokes it for future prompts.
  Reconnect to pick up new entries.
- Read the `model` option in `session/new` or `session/resume` and pass
  one of its values to `session/set_config_option`. The choice takes
  effect on this session's next prompt. A running turn keeps its model.
  Other sessions and the shared default stay unchanged. A private checkpoint
  records the model used for the last completed turn. Restart with that
  model still eligible to resume the conversation.

- To let a trusted editor append session instructions, start
  `bamboo acp --allow-system-prompt`. This grants the client on this
  stdio connection permission to send system-level text. Enable it only
  for a client that obtains approval for the exact instructions. Keep
  text from files, model replies and ordinary user input in user messages.
- Check for `agentCapabilities.sessionCapabilities.systemPrompt` before
  sending `"systemPrompt":{"mode":"append","content":[{"type":"text","text":"Use metric units."}]}`
  in `session/new` or `session/resume`. Send 1 to 16 nonblank text blocks
  totaling at most 8192 UTF-8 bytes including the joining newlines.
  Overrides are unsupported. Bamboo retains its built-in and Project
  instructions, workspace limits and tool permissions.
- The append lasts for the live handle. Provide it again on resume.
  Omitting it uses the normal instructions. The provider receives the
  text on each request and the model may repeat it in replies.
- Include unsaved editor text as a `resource` block in `session/prompt`.
  Bamboo accepts UTF-8 text with no MIME type, a `text/*` type or
  `application/json`. The selection stays in the user message in input
  order. Bamboo ignores the embedded URI after validation. A
  `resource_link` continues to send the name and URI as text.
- Check `agentCapabilities.promptCapabilities` at initialization.
  `embeddedContext` supports text. For inline screenshots, set
  `model_capabilities.<model>.supports_vision` to `true` on the selected
  provider instance and check that `image` is true. Send standard base64
  PNG or JPEG data in an `image` block. Accepted images are stored with
  the session. Resuming a session with user images requires the same
  explicit Vision support, even for a text follow-up. Removing it leaves
  the checkpoint intact. Audio and binary resource blobs are unsupported.
- Prompts with inline content allow up to 128 blocks, 1 MiB of text and
  four images totaling at most 8 MiB of base64 data. Each image is
  limited to 4096 pixels per side and a 64 MiB decoder allocation budget.
  An invalid block rejects the whole prompt before it enters history.
- `session/list` returns up to 32 live handles and their working directories
  on this connection. To filter, pass an absolute `cwd`. Pass `nextCursor`
  back as `cursor` with the same filter. Restart listing if the cursor's
  session has closed.
- `session/cancel` stops a turn and keeps the handle. `session/close` also
  retires the handle, waits for the active turn to settle and leaves saved
  history intact. Closing an unknown or already closed handle succeeds.
  Prompt and model requests for unavailable handles return `-32002`.
- Up to two sessions can run prompts concurrently in disjoint workspaces.
  Wait for the previous response before reusing a session, the same directory
  or a parent or child directory. Workspace confinement, original protection
  and output recovery each limit the process to one prompt. Overlapping or
  excess prompts return `-32602` without queuing.

[Harbor ACP documentation](https://docs.harborframework.com/agents/acp)

#### Decide tool requests in an editor

Start `bamboo acp --ask-client` only with a trusted editor that shows the
requested operation and obtains a decision from the user. This lets that
stdio client decide individual tool requests in its live sessions. Without
the flag an approval still pauses the run and the prompt returns an error.

- Keep the original `session/prompt` open while handling
  `session/request_permission`. Show the Host question for that session
  and tool call. Return the exact offered `optionId` for `allow_once` or
  `reject_once`. Never cache option IDs or resubmit the prompt.
- Approval resumes the parked operation through Bamboo's normal checks.
  Rejection skips the operation and reports a failed tool. Neither choice
  creates a rule. Clarification questions stay with their existing owner.
- Cancel the prompt with `session/cancel` and answer outstanding requests
  with the `cancelled` outcome. Disconnection, invalid replies and clients
  without permission support cannot authorize a tool. A prompt's
  `--timeout` continues to run during review.
- For an unanswered editor request Bamboo sends one pending update after
  15 minutes and denies that operation once after 30 minutes if still
  available. Earlier Host limits apply.

#### Select a Project and limit native reads

For a registered workspace, start the client with `bamboo acp --project-id ID`.
Use the ID of the active Project in this Host's registry, including when
Projects share the same directory. The working directory must belong to
that Project. Leave out the flag for an unassigned workspace. An isolated
runtime has its own registry and does not inherit personal Projects.

By default, `cwd` selects the workspace and the usual Bamboo permission
rules apply. It does not restrict the native `Read` tool to that folder.
To restrict file reads and directory listings, supply each permitted root
at launch. For example, with two disjoint directories in the same Project,

```sh
bamboo acp --project-id "$PROJECT_ID" \
  --read-root "$HOME/work/app" --read-root "$HOME/work/docs"
```

- Use 1 to 16 existing, absolute, non-overlapping directories. Omit
  `--project-id` if the directories are unassigned. The client chooses
  one of the approved directories as `cwd`.
- Check `sessionCapabilities.additionalDirectories` before requesting
  additional roots. Send their canonical absolute paths in
  `additionalDirectories` on `session/new`. The session can read only
  the selected roots. Unselected launch directories remain outside
  that session. Overlapping sessions take turns.
- On private `session/resume`, supply the same launch permissions and
  repeat the complete list in the original order. A different scope
  cannot restore the checkpoint. Start a new session to change scope.
- Native `Read` checks the current session and Project before releasing
  content. Use plain files and directories under the canonical paths.
  Reads outside the scope, symlinks, parent traversal, an unavailable
  grant or a replaced root fail closed. Existing permission checks still
  apply. Children receive no implicit grant to use the Root's directories.
- The option covers native `Read` only. Use OS isolation to restrict shell
  commands, other tools and processes. Backups and recovery serve separate
  purposes.

#### Approve a local MCP tool for an ACP session

By default, pass `"mcpServers":[]`. To opt in, start the Host with
`bamboo acp --mcp-allowlist /private/host/acp-tools.json`. Keep this file,
the executable and any scripts it loads under trusted Host control, outside
editor-writable directories. The file is a JSON array read at startup.

```json
[{
  "cwd": "/work/docs",
  "name": "docs",
  "command": "/opt/tools/docs",
  "args": ["--stdio"],
  "env": [{"name": "INDEX", "value": "public"}],
  "tools": ["lookup"]
}]
```

In `session/new` or `session/resume`, use the approved `cwd` and put the
same `name`, absolute `command`, ordered `args` and complete `env` in a
`mcpServers` entry. The Host alone selects `tools`. Use the server's
handshake name. Keep credentials out of the file and client declarations.
An empty list gives the session only the normal Bamboo integrations.
Session-local declarations expire with the handle. Supply them again on
resume. Shared MCP settings are unchanged.

List at most 64 grants in the file. Select up to four local stdio servers
per session, each with up to 32 tool names. Server
and tool names use ASCII letters, digits, hyphens and single internal
underscores. The combined name, e.g. `acp__docs__lookup`, must fit 64 bytes.
Use `discover_capabilities` to load a deferred tool before calling it.
Additional roots, redirected workspaces, managed server ID collisions,
duplicate declarations, HTTP and SSE are rejected. Project ownership must
remain valid. The Host starts a fresh process per prompt in the approved
directory after any recovery inventory and input backup. The Host clears
inherited environment variables and checks server identity and listed tools
before contacting the model. The handshake shares the prompt deadline and
has a 15-second overall limit. A failed startup or a cancelled
or completed prompt drains the process group on Unix or the Job Object on
Windows. Tool results follow the shared MCP text, structured content and
image handling rules. These programs run with the
Host user's OS access. Native Read roots do not sandbox them. Approve only
trusted programs and tool outputs suitable for the model and chat history.

#### Isolate an ACP job

For a scheduler or evaluation harness, start one process per independent job.
Use the first command with your usual Bamboo home. The second selects an
existing home explicitly, which also works when a scheduler sets a fresh
`HOME` for each job.

```sh
bamboo acp --isolated
bamboo acp --isolated --data-dir /path/to/configured-bamboo-home
```

The usual `--data-dir` and `BAMBOO_DATA_DIR` precedence selects the provider,
credentials, permissions, skills and MCP settings. Bamboo opens them in place.
By default each isolated connection gets its own private temporary directory for sessions,
search indexes, startup recovery and local memory. Consecutive prompts in
one ACP session retain context. The next process starts with empty history.
Plain `bamboo acp` continues to use the configured home for sessions.

Bamboo removes temporary state on normal shutdown. A forced kill can leave
a `bamboo-acp-*` directory under the operating system's temporary directory.
Use a private temporary root managed by your scheduler if you need cleanup
after a crash. The flag does not restrict workspace file access, undo tool
actions or remove explicitly exported artifacts and recovery files. Keep
`--artifacts-dir` and `--recovery-dir` outside both the workspace and the
Bamboo home. The CLI rejects `--protect-workspace-originals` with
both `--isolated` and `--session-dir`. Input backups require the regular Bamboo home.

#### Resume a private ACP session after restart

For a multi-turn job, allocate a dedicated directory outside the workspace
and the Bamboo settings directory. Use the same absolute paths on every
launch. On Unix, the directory must belong to the current user with mode
`0700`. It must already exist and be empty on first use.

```sh
session_dir="$HOME/.local/share/acp-jobs/job-42"
mkdir -p -m 700 "$session_dir"
bamboo acp --session-dir "$session_dir"
```

`--session-dir` implies `--isolated`. The longer form
`bamboo acp --isolated --session-dir "$session_dir"` still works and is
compatible with earlier releases that require both flags. You can switch
between the two forms on restart. The selected Bamboo home supplies settings.
The private directory holds the session history and indexes.

Choose a different local directory for each job. Keep it on durable storage
outside system temporary directories. Git checkouts may be recreated at
the original path. Do not include the private directory in the checkout
or synchronize it to another worker. An idle process timeout does not
expire a completed checkpoint.

Only this mode advertises `agentCapabilities.sessionCapabilities.resume`.
Save the `sessionId` returned by `session/new`. After a successful turn,
stop the first process and restart it with the same directory and settings.
After `initialize`, send `session/resume` with the saved ID, the same
canonical `cwd` and `mcpServers` (empty by default). The response contains the
model configuration. Resume does not stream old messages or call the model.
Send only the new input to `session/prompt` using the original ID.

Keep the same settings home, provider, permitted model and permission mode. Store
artifacts and recovery output separately. This mode disables automatic
redispatch of pending work and scheduled jobs when the process starts.
One process holds the directory at a time. `session/list` continues to
show only live handles on the current connection. A new turn withdraws
the last resume checkpoint until it completes. If the process dies during
execution or a checkpoint is unavailable, check the original job before
retrying. The scheduler owns retention and deletion of this directory,
including native history, local memory and indexes. Treat it as private.

#### Read the ACP prompt result

Keep the streamed text when `session/prompt` returns `stopReason: "max_tokens"`.
The final model response reached its output limit. Let the user decide
whether to continue. An ordinary final answer returns `"end_turn"`.

Bamboo keeps `result.usage` as the running total for that ACP session.
Replace the previous total for that session on each result. Summing these
snapshots counts earlier prompts more than once. The optional Bamboo
extension `result._meta["bamboo/turnUsage"]` counts just this prompt,
including model calls around tools. Both objects report `inputTokens`,
`outputTokens` and `totalTokens`.

```js
const totals = new Map()
function record(sessionId, { result, error }) {
  if (error || !result) return
  if (result.usage) totals.set(sessionId, result.usage.totalTokens)
  if (result.stopReason === "cancelled") return
  return result._meta?.["bamboo/turnUsage"]?.totalTokens
}
```

For two prompts in session A and one in B, each with 12 input tokens
and 1 output token, `record` returns 13 each time, including the first
prompt. The stored totals are 26 for A and 13 for B. Missing counts
are unknown. An older agent may omit the extension. Avoid guessing a
prompt's usage from a previous total or a gap between snapshots. An
error supplies no result. A cancelled prompt can update the session
total and omits the per-prompt extension.

#### Compare outcomes across repeated Harbor jobs

The offline [MC-OE baseline](https://arxiv.org/abs/2612.17799) measures how well
disagreement predicts failure on a primary run. Choose that job before looking
at grades. Run the same single-step tasks once per job in isolated environments.
Supply two or more finished Harbor 0.28 job directories, primary first. Python
3.9+ reads local files without calling a model.

```sh
python3 -B scripts/outcome_eval.py --adapter answer jobs/main jobs/repeat-1 > answers.json
python3 -B scripts/outcome_eval.py --adapter state jobs/main jobs/repeat-1 jobs/repeat-2 jobs/repeat-3 > states.json
```

Keep job summaries, trial results and one native Bamboo prompt per trial.
The script checks trial counts, unique invocations, task rosters and checksums,
initial prompts, Bamboo versions and recorded settings excluding workspace.
Pin the binary and endpoint separately.

- **answer** compares the final native agent text after trimming outer whitespace
  and converting CRLF to LF. Paraphrases can count as distinct. Blank and
  tool-only endings count as `no_answer`.
- **state** compares observable output. Have a trusted task harness capture a
  fixed public probe before grading, for example
  `{"state":{"exit_code":0,"rows":[{"id":1,"count":7}]}}` in
  `/logs/artifacts/outcome.json` inside the Linux sandbox. Harbor collects it
  at `<trial>/artifacts/logs/artifacts/outcome.json`. Bamboo alone does not
  generate it. Supply only a non-null `state`, without expected values, grades
  or incidental timestamps. Object keys are sorted and array order matters.
  Snapshots take precedence even on timeout. Missing snapshots are errors for
  finished runs. Other runs without a snapshot are grouped by status.

The JSON includes hashed outcomes, run statuses and root token counts in job
order. `entropy_nats` measures disagreement using equal votes. Identical
outcomes yield zero even if all are wrong. A two-two split yields ln(2).
Full PMI-OE would require additional decision samples and likelihoods.

Only primary trials with `reward_valid` true and binary
`verifier_result.rewards.reward` contribute to pass rate and ranking metrics.
Others retain their entropy scores. `failure_average_precision` ranks higher
entropy first with failure positive and returns null if there are no failures.
`risk_coverage` retains lower entropy first and reports the failure fraction
at each threshold. Both metrics include tied scores together.

#### Compare native engine behavior offline

Run the same synthetic read in each of two checkouts containing the replay
test. Use a separate log name for each revision. Record the commit IDs
alongside the logs and use the same Rust toolchain and build settings.
The command needs the locked dependencies in the local Cargo cache.

```sh
cargo test --offline --locked -p bamboo-engine --lib native_replay_report -- --nocapture > baseline.log
```

After the second run succeeds with output redirected to `candidate.log`,
compare the two logs from either checkout.

```sh
python3 -B scripts/compare_engine_replay.py baseline.log candidate.log
```

The test supplies fixed model replies and a synthetic Read result. The
native loop executes one bounded iteration in temporary session storage.
It checks repeatability before printing a single `BAMBOO_REPLAY` record.
No live provider or file tool is invoked. The record contains fingerprints
for the first request, dispatch, follow-up, selected event order, persisted
transcript and terminal status. Request checks cover the model, output
limit, ordered schemas and message structure. Dispatch checks cover the
call and the actual bypass, automatic approval and read-only flags.
Message comparisons retain roles, call links, tool success and the
presence of fixture text. They
ignore dynamic prose, timestamps, paths and generated message IDs.

Exit 0 means these observations agree. Exit 1 reports the first differing
stage and field in that order. Exit 2 means the inputs cannot be compared,
including a missing record, different fixture or incomplete coverage. Use
only successful test runs. The test filter
`native_replay_detects_capability_drift` runs two positive controls.
One hides Edit and the other changes approval mode. Both preserve the
final answer. This checks engine behavior under fixed replies. A live task
evaluation still needs independent scoring and repeated trials.

#### Use the retrieval window

Bamboo defaults to `retrieval_window`. It keeps the live request in context
and archives eligible older messages. The model can search and read the
original text through `session_history_current`. The shared trigger and
target remain 80% and 25%. An explicitly saved strategy stays in effect.
Set `context_management.strategy` to `state_first` to add a current-state
card alongside the same archive. See [context management](../config-reference.md#context-management)
for recovery permissions, budget limits and the optional summary strategies.
The isolated evaluation shell omits the ordinary user-source card. The
current request stays in the transcript. Inspect session archive events
to tell whether the pressure threshold was reached.

#### Try adaptive retrieval windows

For automatic `retrieval_window` only, set
`context_management.retrieval_window.adaptive_remaining_rounds` to a positive
integer (1–65535). Omit it for standard behavior. This is a fixed estimate of
how many requests will reuse the current context at each boundary.

After the usual trigger, Bamboo keeps the first active user turn, failed tool
turns, the latest tool result turn and plain turns with more user text than
assistant text by UTF-8 byte count. A long reply can hide a short instruction
from this heuristic. A later unrelated tool result can displace an earlier
successful check. In this experiment, `never_compress` is also a preference.
These preferences may exceed the soft target. If keeping them together with
fixed and system tokens would reach the effective compression trigger,
Bamboo uses ordinary exact archival for this boundary. For example, with
an 80% trigger and a 55% target, optional evidence cannot hold the window
at 90%. The current request and unsafe tool groups remain protected, and
the newest tool batch stays available when it fits the input limit.

When mandatory content still raises the automatic target to or above the
trigger, a warning reports the configured and effective targets, fixed
and system costs, protected group costs and incomplete protocol counts
and costs. These diagnostics exclude message text and identifiers.

With input below 90% of the effective request limit and the context ledger
within bounds, Bamboo defers an archive if expected input savings over the
estimated rounds would not cover one extra request with all archived text
read back. This conservative estimate excludes cache pricing and future growth.
Once the request fits, adaptive retrieval can restore one text turn from
the latest automatic retrieval archive. This requires the effective
`session_history_current` tool with `read_slice`. Bamboo checks the current
session's archive correlations and restores the original roles and order for
this request only. It makes no chat generation or tool call. Manual archives, migration
boundaries, interrupted resumes and requests with an existing Responses
continuation are excluded.

Recovery matches the latest user question against archived user text or tool
results. It requires at least two distinct terms missing elsewhere in the active
conversation. It considers up to 24 terms including adjacent Han pairs and
ignores ASCII terms shorter than four characters. The newest eligible match wins,
even if an older turn matches more terms. If it exceeds the budget, Bamboo
skips recovery. Matching can miss paraphrases or select a stale record.
Explicitly pin critical requirements and check conflicting facts.

A complete turn including any tool calls and results must fit within 512
tokens, 10% of the effective input limit and the remaining space below the
trigger. Hidden records, attachments and history tool exchanges are excluded.
Bamboo rechecks the provider request with its context ledger and tool schemas.
If the candidate cannot be admitted, the original request stays intact.

#### Recover a paraphrased question locally

In **Settings → System → Context Management**, choose the retrieval
window, turn on adaptive retrieval and set the estimated reuse horizon.
Use the MiniLM card here or in **Settings → Plugins → Local models** to
[download and verify the model](API.md#install-the-shared-minilm-model).
When the model is ready, enable semantic recovery and save. Changes apply
to the next run. Downloading the model alone leaves recovery off.

The encoder runs in the Bamboo process. Recovery needs no HTTP inference
key, separate server or additional provider. It never initiates a download.
For API clients, the equivalent settings are shown below.

```json
{
  "context_management": {
    "strategy": "retrieval_window",
    "retrieval_window": {
      "adaptive_remaining_rounds": 3,
      "semantic_recovery": true
    }
  }
}
```

The default is off. After a lexical miss with at least two terms still
missing, a question of up to 512 bytes can trigger one local batch. Bamboo
compares up to 12 recent archived user or tool texts with the question and
uses up to 6 visible messages to check for competing evidence. It encodes at
most the first 1,024 bytes of each text and 64 model tokens per input.
A short field such as “上线验收标准” can also be compared as a question.
Only the original complete turn can re-enter the request.

The default minimum cosine score is 0.55 with a lead of 0.08 over other
turns. Date questions require 0.65 and a time cue. Clock questions require
0.60 and a clock value. When the original
text has an explicit value and matching unit for a duration, amount, count
or status code, a direct score of 0.45 with a wider 0.12 lead can suffice.
Similar competing records, mismatched numeric identifiers and explicit time
questions without a time cue can veto recovery. These heuristics can still
miss corrections, especially outside the search window, or select a related
but incorrect fact. Check important values against the source.

If the encoder is busy, the pack fails verification or inference exceeds
1.2 seconds, Bamboo uses the original request. The worker retains its single
recovery slot until it finishes. Rebuilding a request after a checkpoint reuses
the same decision for identical retrieval inputs, including a miss or timeout.
A changed input cannot reuse that decision. All authority and budget checks
run again. No session text or vectors are indexed.
Omit `semantic_recovery` to return to lexical recovery only.

#### Replay a context compaction offline

Start with the [sanitized delivery fixture](../../crates/infra/bamboo-compression/tests/fixtures/compaction_eval.json).
Run these commands at the repository root. The first emits metrics. The second
exports **plaintext prompts**, including tool arguments and results, for a
separate decision experiment. Use only sanitized inputs.

```sh
fixture=crates/infra/bamboo-compression/tests/fixtures/compaction_eval.json
cargo run --locked -p bamboo-compression --example compaction_eval < "$fixture"
cargo run --locked -p bamboo-compression --example compaction_eval -- --views < "$fixture"
```

Each case starts with text messages, stable unique IDs and no prior summary.
Use an opaque case ID. The evaluator prepares the baseline, applies one manual
compaction in memory, then prepares the next context with the same budget.
Choose `summary` or `message_summary` with frozen summary text, or
`retrieval_window` without a summary. The latter keeps the latest user
request and requires input above the target. Summary planning uses the default
summary ratio. The replay uses zero working reserve and no external prompt
overhead. Token counts estimate the prepared input only. No model runs and no
live sessions change. A rejected plan stops the suite.

To simulate an automatic decision at this boundary, add a top-level
`"adaptive_remaining_rounds": 3` to a `retrieval_window` suite. The replay
assumes the trigger has been reached. Check `archived` on each case to
distinguish deferral from successful compression. `recovered_messages` and
`recovered_tokens` measure request-only restoration. A recovered probe can
be both visible as `original` and stored as `archived_original`. Replay assumes
read access and omits the provider-specific admission check. Remove stale observations
before changing policy and collect new ones for changed views.

To evaluate paraphrases, add `"semantic_recovery": true` at the suite root
along with `adaptive_remaining_rounds`. Use an optimized build for the local
encoder. The replay reports an unavailable encoder as an error when needed
so a missing pack cannot be counted as a correct rejection.

```sh
cargo run --locked --release -p bamboo-compression --features local-minilm --example compaction_eval < suite.json
```

Define each probe as a trimmed, complete line of content unique to one source
message and visible in the baseline. The report lists probes in input order.
`in_summary_input` tracks the planner's source selection. `after` locates the
line in the original message, summary, other context or nowhere (`absent`).
`archived_original` checks the archived message in memory. Actual retrieval
requires a separate operation. A paraphrase counts as missing and a repeated
line can still be misleading. Inspect the prepared views for semantic changes.

To measure decisions, fix the reference answer before sampling. Use the
SHA-256 keyed views in isolated runs with the same model, settings and grading
rule. Give each run only its message array. Keep probes, gold labels, case
identities and pair assignments outside the prompt. Record the two view keys
from the experiment and add an optional `observations` object to the case.
For example, replace the placeholder hashes and illustrative decisions below
with the actual paired results.

```json
{
  "before_sha256": "<baseline view key>",
  "after_sha256": "<compacted view key>",
  "expected": "REJECT",
  "pairs": [{"id": "seed-1", "before": "REJECT", "after": "INSPECT"}]
}
```

Rerun the first command to score exact labels. Stale hashes and repeated pair
IDs within a case fail validation. The evaluator trusts the supplied labels and
pairing. Each pair has equal weight. `regression_rate` is the fraction of correct
baseline decisions that became incorrect. A missing denominator gives `null`.
`with_loss` groups cases missing at least one probe and `without_loss` groups the
rest. These rates describe the sample. They do not establish causation.

### b) HTTP server + curl

With the server running, submit a message and observe the resulting turn.

```bash
SID=$(curl -s http://127.0.0.1:9562/api/v1/chat \
  -H 'Content-Type: application/json' \
  -d '{"message":"List the files here and tell me what this project does.","model":"claude-sonnet-4-6"}' \
  | jq -r .session_id)

printf 'Session: %s\n' "$SID"
curl -iNfsS "http://127.0.0.1:9562/api/v1/events/$SID"
```

Chat starts the turn and returns the session ID. A short reply can finish before
the event subscription opens. Read the session's history for the complete reply.

```bash
curl -fsS "http://127.0.0.1:9562/api/v1/sessions/$SID/history" | jq '.messages'
```

Per-turn options and startup receipts are described in the
[API reference](./API.md#create-chat-message).

### c) In-process Rust SDK (no server)

```rust
use bamboo_sdk::agent::{Agent, Session};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let home = dirs::home_dir().unwrap().join(".bamboo");
    let agent = Agent::builder()
        .model("claude-sonnet-4-6")
        .instruction("You are a helpful coding agent.")
        .with_defaults_for_data_dir(home)
        .await?
        .build()?;

    let session = Session::new("demo-session", "claude-sonnet-4-6");
    let mut rx = agent.run_stream(session, "List the files here and tell me what this project does.");
    while let Some(event) = rx.recv().await {
        println!("{event:?}");
    }
    Ok(())
}
```

Runs the exact same agent loop as `bamboo serve`, in your own process — see
[`examples/`](../../examples/) for compiling, runnable versions of this and
several other patterns (streaming real event types instead of `Debug`-printing,
a custom tool, resuming a session, the `ExecuteRequest` escape hatch,
connecting an MCP server).

## 4. What's next

| Want to... | Read |
|---|---|
| Know every `config.json` key | [Configuration reference](../config-reference.md) |
| Drive Bamboo from Telegram/Feishu | [Magpie setup and migration](./CONNECT.md) |
| Install/trust a plugin (e.g. Nova) | [Plugins how-to](./PLUGINS.md) |
| Run it as a long-lived server | [Deploy how-to](./DEPLOY.md) |
| Embed the agent loop in your own Rust app | [`examples/`](../../examples/), the [README integration links](../../README.md#build-with-bamboo) |
| See the full HTTP/SSE API | [`docs/guides/API.md`](./API.md) |
| Check release history | [Changelog](../../CHANGELOG.md) |
| Understand the crate layout / architecture | [`docs/README.md`](../README.md) |
