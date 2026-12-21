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
exits. Answer tool or clarification prompts in the same terminal. The
`bamboo respond` command applies to separate runs owned by `bamboo serve`.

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

For ordinary headless CLI and ACP root prompts, Bamboo can add a brief
acceptance check to an existing request after four distinct successful
foreground commands. The check asks the model to use existing evidence,
identify any material gaps, and preserve the current deliverable until it
has tested a better alternative. Command volume alone does not trigger
another generation. Regular work can still use authorized tools.

If every command in the latest tool batch is a foreground execution that
finished with a nonzero exit after those successes, Bamboo can hold a
provisional answer for one final reporting round. A later success, a mixed
batch or a poll clears that signal. A nonzero exit may be an expected probe.
The reporting round has no tools, and the runner rejects tool calls even
if a provider ignores that restriction. It cannot repair files. Make any
necessary corrections before giving a final answer. Managed runs, fixed
total token budgets, and insufficient time or round budget bypass this step.

In `run.json` the settings field `acceptance_guidance_after_commands` records
the successful command count when inline guidance was selected. The fields
`acceptance_review_requested`, `acceptance_review_after_commands` and
`acceptance_review_reason` describe a separate reporting request. Counts
are null for skipped stages. These signals do not certify correctness or
prove that a model followed the guidance.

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

In a headless root, the second successful foreground command can carry one
`assumption_request` if no check was submitted. Skip it for settled questions.
`run.json` records aggregate counts under `settings.assumption_checks`.
A prompt or a submitted forecast by itself establishes no result.

The headless root can also receive one advisory if a later checking script
appears to reuse a numeric premise from an earlier generated calculation.
The host examines bounded snippets from distinct successful command batches.
This heuristic misses opaque programs and may flag a legitimate constant.
Recheck the premise against an independent source if it could change the
delivery. The advisory never launches a command or invalidates work.
`shared_premise_warnings` counts advisories selected for a request.

#### Check a named field in a complete report

Use two different predictions about the same integer or boolean field.
For example, an authorized source might report both a quantity and a count
of damaged items.

```json
{"cmd":"cat control/totals","assumption":{"claim":"There are two damaged items","source":"original","expected":"damaged=2","alternative":"damaged=5"}}
```

The host can evaluate that prediction against either `{"total":16,"damaged":2}`
or two lines such as `total=16` and `damaged=2`. The result identifies the
comparison as `structured_field`. A prediction selects one field before
execution. Unknown fields, mismatched types, duplicate keys, mixed logs,
failed commands and truncated output cannot establish a match. A matching
numeric or boolean literal found in the shell command is weak evidence and
is marked `shared_literal`. This lexical check can miss computed echoes.

Use at most 4,096 ASCII bytes and 32 unique identifier keys up to 64 bytes
each, signed 64-bit canonical decimal integers or lowercase booleans. Use
flat JSON with unescaped keys or one assignment per line with consistent
`=` or `:` delimiters. Avoid tabs, padding and other diagnostics. Plain lines
remain available for text. Object-shaped or numeric field predictions
select the structured protocol and never fall back to matching raw text.

In ordinary headless root commands, a complete successful report can produce
`host_observation` even without a forecast. The run summary retains up to
32 such observations, their command IDs, field counts and whether earlier
reports with the same keys had identical values. Values and field names
stay out of the summary. Similarity alone does not test a premise.

#### Inspect host-managed evidence

After two successful foreground commands without a forecast, the next
eligible headless round asks for one decision in the native shell schema.
This does not reserve a generation or grant a tool. Test a material premise
with an independent, authorized observation when possible.

```json
{"cmd":"cat control/unit","assumption":{"claim":"Input delays use seconds","source":"original","expected":"seconds","alternative":"minutes"}}
```

The source is a declaration. Choose `original`, `specification`,
`independent_control`, `candidate` or `unknown`. Keep claim text to one
line of at most 256 bytes. If the question is settled, immaterial or lacks
a safe probe, give just `{"defer":"settled"}`, `{"defer":"not_applicable"}`
or `{"defer":"no_safe_probe"}` in the assumption field. Finish directly
when ready. Once the host requests a decision, the next noninteractive
foreground command of this headless root needs either a full prediction or
one explicit deferral. The host rejects a missing decision before starting
the process. Correct just that call. Do not repeat other commands from the
same batch. The host never launches a verification command on your behalf.
The request stays pending until an eligible command delivers a receipt.
Child sessions, log reads, interactive shells and services cannot discharge
it. A ready answer needs no extra command.

Use `verification.decision` to distinguish `not_requested`, `pending`,
`forecast` and `deferred`. Its `blocked` counter tracks decision-gate
rejections. Syntax errors and other validation failures are separate.
A forecast receipt links to the originating command ID even if the result
is inconclusive. Measure without first asserting the predicted answer.

The host independently recognizes simple, standalone predicates such as
`test -s report`, `cmp first second` or `git diff --exit-code`. Use
`not_applicable` for a silent predicate when a decision is requested.
Compound scripts, pipelines and ambiguous options are deliberately excluded.
Under the utilities' normal semantics, exits 0 and 1 respectively match and
contradict the predicate. Other exits are inconclusive. A running predicate
can settle when its original process finishes. Polling adds no check.

Inspect `settings.assumption_checks.verification` in `run.json`. It records
whether a decision was requested, the first deferral and up to 32 checks
plus the overflow count. Use each command ID to locate its original tool
arguments and observation. Text and secrets are not copied into the summary.
Only a match to the alternative contradicts a line forecast. If neither
line matches, the host retains `neither` as the comparison result and
marks the evidence inconclusive. It never promotes a substring match.
A pending or inconclusive check leaves the premise open. A deferral carries
no evidence. A match concerns that observation alone. It cannot establish
that a source is independent or that a later file revision is correct.

For tracked headless outputs, `verification.counterevidence` follows
contradicted forecasts with a declared claim and a source of `original`,
`specification` or `independent_control`. It covers exact lines and structured
fields. Candidate metrics and inferred predicates keep their own evidence.
A contradiction prompts the next turn to revisit affected work. To recheck,
measure again in a later batch using the same claim, source and pair of
predictions. Swap the pair when correcting the forecast. The host requires
a matching observation bound to the stable current set of outputs.
A revision expires the recheck. Missing snapshots and conflicting results
keep the question open. Revalidation concerns the declared observation
only. The host cannot prove the origin of the data or infer every dependency.

Unresolved contradictions produce `needs_verification` in the report and
a warning on stderr. Machine clients receive an optional `counterevidence`
field or ACP `_meta["bamboo/counterevidence"]`. The host preserves the reply
and stop reason without replaying commands or requesting another answer.

#### Identify assumptions in a saved transformation

For an admitted plain text revision the host looks for possible scaling,
offsets and boundary conditions, including simple named numeric constants.
For instance, a conversion that multiplies a reading and adds an offset
may need an independent observation at zero and at a known nonzero input.
Check both sides of a threshold when a boundary changes the result.
Use a safe measurement with an independent source. Disclose any uncertainty
that remains when a check cannot run.

Optional `premises` in a measurement contain a kind and a one-based line
number. The first delivery of each kind can include `premise_guidance`.
In the saved report, current cues remain `needs_verification` and earlier
cues become `expired` or `unavailable` with their candidates. These
are lexical hints only. A cue cannot prove a rule, trigger a command,
or mark a forecast as independently verified. Review observations in the
verification ledger separately.

Discovery examines UTF-8 text of at most 128 KiB under the nonblank plan,
skipping recognized JSON. It is limited to 4,096 lines, 16,384 tokens,
128 tokens per statement and 64 simple bindings. The host retains at most
one location per kind and omits source literals. Unknown syntax can yield
false positives or missed assumptions.

#### Declare an approach and respond to evidence

When a headless root tracks candidate outputs, its initial foreground
`exec_command` schema asks for an `intent`. Give a short goal, constraint
and observable success criterion (one line each, up to 240 UTF-8 bytes).
Choose a strategy and the planned kind of evidence. Use task facts only.
These fields travel with the tool arguments and must not contain secrets.

```json
{"cmd":"cat inventory.txt","intent":{"goal":"Export inventory","constraint":"Keep the input unchanged","criterion":"Output contains all original IDs","strategy":"compare","proof":"behavior"}}
```

Strategies are `inspect`, `reproduce`, `compare` and `incremental`. Evidence
plans are `measurement`, `behavior` and `inspection`. A plan cannot override
the request or authorize a command. Older callers may omit it. The first
delivered intent sets the route, including in a parallel batch. The host
summary keeps command IDs and categories, without copying free text.
Services and interactive calls do not advance the foreground route.

A contradicted or inconclusive prediction, a missing planned check,
repeated deferral or a behavior failure can prompt one change of course
in an existing budgeted turn. Use the `after` ID in the live `adapt`
schema. Select `measure` with an independently sourced prediction or a
separate acceptance check on that command. Select `change` with a different
strategy, or `disclose` to leave the gap explicit. Omit `strategy` for
measure and disclose. You can finish directly without another command.
Disclose material gaps when the response format permits.

```json
{"cmd":"python3 measure.py","adapt":{"after":3,"action":"measure"},"acceptance":{"suite":"export","source":"original","expected":"all_ids=true"}}
```

When a correction is pending, missing, stale or invalid choices stop the
foreground command before launch. Only a delivered command can record a
response. The invocation's `verification.course` records the signal and
response. Check measured outcomes and snapshot bindings separately.
A change of strategy or disclosure supplies no evidence by itself.
An unambiguous structured prediction must contrast two different values
of one field of the same type. The root rejects malformed contracts before
launch. Use separate behavior checks for multiple cases.

#### Separate a measurement from diagnostic output

For a forecast such as `rows=42` versus `rows=84`, keep both predictions
in the tool arguments. Measure the value before testing it. If a foreground
probe also logs progress, emit exactly one standalone record like
`BAMBOO_OBSERVATION rows=71` or `BAMBOO_OBSERVATION {"rows":71}`.
The Python helper `emit_observation("rows", measure_rows)` calls a
zero-argument function once. Use a declared original, specification or
independent control. The host can check the declaration and veto shared
literals but cannot verify the independence of the underlying measurement.

The initial delivery must be complete and successful. The record is limited
to 4 KiB and the whole output to 32 KiB. Duplicate markers, a conflicting
assignment, truncation or a missing field leave the result inconclusive.
Inspect `assumption_check.reason` and the verification guidance. A tagged
observation without a prediction supplies no verdict. Omit further deferrals
after a decision. The host counts them in `verification.repeated_deferrals`.

#### Compare the behavior of successive outputs

With candidate tracking enabled, declare up to 32 independently specified
integer or boolean cases in `exec_command.acceptance.expected` (flat JSON
text or key=value lines). Keep case IDs and the suite stable. Run a separate
authorized foreground measurement on an existing output.

```json
{"cmd":"python3 measure.py","acceptance":{"suite":"export","source":"specification","expected":"rows=42\nunique=true"}}
```

For a JSON file with a current candidate ID, Bamboo can read selected fields
directly. For example, a candidate with ID 3 may contain a field named
`7` and a nested list. Use a no-op command for this foreground check.

```json
{"cmd":":","acceptance":{"suite":"inventory","source":"specification","candidate_id":3,"expected":"{\"/7\":7,\"/items/0/ready\":true}"}}
```

With `candidate_id`, the Host reads verified candidate bytes during the
checkpoint. It ignores stdout for the comparison. Provide 1–32 JSON Pointers
of up to 256 bytes each in one object of up to 4,096 bytes. Predict signed
64-bit integers or booleans. An unreadable or changed candidate, missing
field, duplicate key, type mismatch or exceeded parser limit cannot pass.
Preserve the suite and pointers when checking the next version and use its
new ID. The Host tracks regressions on that same output. A pointer token can
equal a measured number without invalidating its origin.

`measurement=host_candidate` identifies Host reads. `command_report`
identifies command-reported observations, where literal reuse remains
ambiguous. Both keep `provenance=declared` because the caller supplied the
expectations. A matching field says nothing about untested behavior.

For a command report, print exactly one line starting with `BAMBOO_ACCEPTANCE `
followed by a flat JSON object of actual measurements. Keep expected values
out of the command. A prediction needs its own command. Do not mix markers.
Use the same independent inputs, measurement command and working directory
for each version. A changed script behind an unchanged command cannot be
detected from its text alone.

The host assembles delivered output across polls, up to 32 KiB. It requires
a successful exit, a complete unambiguous report and a stable, nonempty
inventory through the check. The receipt's `behavior` reports case counts.
A lost previously passing case is a regression. A different command, source,
population or reference under the same suite cannot reset the baseline.
The host stores up to 32 reports in `verification.behavior.checks`. Check the
latest outcome and its binding before citing results. A later output change
expires the binding even on restoration. Agreement covers only those cases.
No check is replayed automatically.

To compare with a measured input, declare an `original` assumption before
the first output exists. A conclusive single-field structured observation
can become a reference. A later, different command can measure a stable
candidate using `acceptance.source` set to `original` and
`acceptance.expected` set to `@observation:1` for command 1. The Host
compares fields without interpolating their values into a command. It
reports `agreed` or `disagreed` with declared provenance. This does not
certify the source or grant a behavioral pass. An edited output expires
the comparison. The input observation remains a record of the earlier read.

To measure a JSON field directly against an earlier single-field input,
combine that observation ID with a JSON Pointer. The pointer after `#`
starts with `/` and uses JSON Pointer escaping without URI decoding.

```json
{"cmd":":","acceptance":{"suite":"quantity","source":"original","candidate_id":3,"expected":"@observation:1#/quantity"}}
```

`expected_origin` distinguishes a caller's `declared_literal` from a
`frozen_observation`. Either can be compared to a `host_candidate` or a
`command_report`. A frozen command observation is immutable but its origin
and relevance remain declared. Only a recognized user reference evaluated
by the Host can verify the corresponding user condition. File structure
alone and model-authored matches cannot do so.

For a decisive comparison, `baseline_command_id` identifies the first
compatible comparison. The low bit of `matched_mask` corresponds to the first
case in sorted key order. `regressed_mask` identifies previously matching
cases which no longer match. Receipts retain superseded records for audit.

#### How evidence affects terminal delivery

For headless runs with candidate tracking, inspect
`settings.assumption_checks.verification.delivery`. The same decision
supplies the State First card and governs the public answer. The supported
user format accepts a single target with one or more cases. Free prose
does not automatically become a test.

- `blocked` means a recognized user check is unresolved, a declared
  comparison failed, or an earlier failure still needs a compatible recheck. A current
  inconclusive case also blocks if there is no verified user condition.
  Changing the suite name or writing an unrelated file cannot resolve it.
  Repair commands remain available. If the run ends here, Bamboo replaces
  the draft with a bounded Host report without requesting another generation.
- `clear` means the applicable user check passed without outstanding
  contradictions. It makes no assertion about untested requirements.
- `unverified` leaves the ordinary reporting path available. A declared
  sample alone does not establish independent verification.

The process can finish normally while delivery remains blocked. A reporting
review prompted by a nonzero shell exit is separate from this decision.
Budget pressure cannot waive an outstanding failure.

#### Plan checks and remeasure revised candidates

With headless output tracking, the Host derives a private plan once from the
original request. State First can show check categories and a suggested
observation before the first tool call. Examples, inferred assumptions and
source-code cues are advisory. They never supply an expected answer.
See `settings.assumption_checks.verification.criteria` for the categories.

A single unambiguous directive such as `Write exactly 3 lines to /work/list.txt.`
or `Write a JSON array with at least 2 items to /work/list.json.` also creates
an executable user constraint. The target filters admitted files and grants
no extra read authority. English and Chinese directives support UTF-8 lines,
JSON object keys and JSON array items with exact, minimum and maximum counts.
Compound and ambiguous instructions remain advisory. Existing explicit checks
retain their own semantics. A passing quantity check only establishes that
constraint.

Within the bounded revision cache, the Host compares adjacent maps, sequences
and possible source transformations. Material changes generate a targeted
review request. A difference alone cannot establish a regression. Where
a prior Host field selection passed, the Host freezes its cases and checks
the same fields against each subsequent admitted revision in a single
streaming pass. It never replays shell commands. Missing or mismatched
protected fields block delivery until repaired. A later, narrower suite
cannot replace those cases. Previously failed explicit checks still need
a compatible recheck. Command-only samples cannot be replayed automatically.

Inspect `candidates.versions` for `change`, `material` and automatic `recheck`
counts. A null match count denotes an inconclusive comparison. The delivery
summary distinguishes `recheck_failed` from advisory `review_pending`.
Selectors, paths, raw answers and source literals stay out of these records.

#### Check which output versions an observation accompanied

With private output recovery enabled, `verification.candidates` describes
the sampled inventory using invocation-local version numbers. Each
version corresponds to an admitted journal entry. `observed_after` identifies
the command at whose completion it was sampled. A concurrent writer could
have produced it. `replaces` links revisions of one path. The summary
excludes paths, digests and content.

`verification.bindings` associates a check or observation with the stable
nonempty set of versions sampled before and after its command. The status
`same_snapshot` describes only that context. It cannot establish which
file the command read or whether a claim is true. `expired` means the
inventory moved on. Even unrelated additions or a return to older bytes
can expire evidence. Incomplete scans and unavailable checkpoints fail
closed. On interruption or during a busy scan the host retains the last
completed measurements, with an incomplete inventory, empty current set,
unavailable bindings and null current verdicts. The private manifest can
include additional versions from the final recovery scan. `unbound` marks a command with no stable context. Recheck the
affected behavior on the current outputs before relying on an earlier result.

The host compares up to four recent maps of stable IDs to primitive values.
It accepts complete flat JSON objects up to the 4 MiB recovery file limit
with at most 16,384 unique keys up to 256 bytes each. Strings over 4 KiB
are compared by decoded length and a private content digest. Integer,
boolean, string and null values remain distinct. A `candidate_update` can report
retained, changed, removed and added entries. When values disappear or
change at the same path, the comparison keeps its earlier reference while
cached. A strict subset in another file is only a possible loss. Consult
`baseline_command` and verify that both observations concern the same inputs.
Each notice includes at most four changes, prioritizing losses.

When either file is at least 4 KiB, `blocks` compares aligned 4 KiB chunks
with the immediately preceding version at the same path. Insertions can
shift later blocks. The counts measure byte changes, including for opaque
formats. A reduction of at least one quarter, missing keys, disappearance
or reappearance of previous bytes warrants attention. Repeated ordinary
changes can share a single advisory. Version history and evidence expiry
advance independently of these notices. Neither byte counts nor matching
keys determine which version is correct.

For an ordered JSON array, `items` reports its length. `sequence` compares
adjacent admitted arrays on the same path. It trims equal ends and counts
the longest common ordered subsequence as retained. Remaining identical
items count as moved with duplicate multiplicity preserved. Remaining pairs
count as changed and excess items count as added or removed. These counts
describe content and order, without inferring item identities. Whitespace
and object key order do not change a decoded item. Limits are four recent
arrays, 16,384 items, 65,536 nested values, depth 24 and the existing 4 MiB
file cap. Unsupported numbers, duplicate keys and ambiguous input skip
the semantic comparison. The byte comparison remains available.

Version tracking uses existing recovery permissions and limits. It never
launches a candidate, changes the deliverable, or restores a private draft
on its own. Successful completion still purges the private journal.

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
See `verification.receipt_context` for retained and previewed counts,
presentations, total omitted output bytes across these presentations and
successful page reads. These counts exclude budget estimates and do not
predict billable tokens or cache savings.

When a tracked root uses the shared Chat Completions transport,
`verification.prompt_footprint` counts decoded UTF-8 text bytes in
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
stops admission. Each `host_measurements` entry includes an automatic
`acceptance` check, even when no prediction was submitted. The host checks
nonblank content, unique keys and syntax for JSON or JSON Lines, and uniform
field counts for UTF-8 CSV or TSV using doubled quotes and LF or CRLF.
Unsupported dialects and exhausted parsing budgets can be inconclusive.
Use `current_verdict` only for the current inventory. It is null for retired
versions and incomplete scans. A structural pass cannot establish task
correctness. Scratch files and intentional empty results need separate review.

For a revision of the same path, the host can compare up to 16 scalar
JSON pointers or nonempty physical lines of UTF-8 text with the preceding
version. It tests the previous sample and selects the next one in one pass,
keeping the first and last eligible entries and spreading the rest across
the file. The `consumer` report records `source: prior_version` and the
number of eligible entries in `population` in the run artifact. Its
`changed` or `unchanged` verdict covers only those lookups. A change
might be a correction. Inspect `consumer_skip` for a missing baseline,
unsupported input or empty sample. An incomplete inventory records its
first gap in `snapshot.incomplete_reason`.

To exercise independent examples, include a single line in the initial
request for this invocation, for example

```text
BAMBOO_CHECKS {"target":"/work/out.pattern","plan":"regex_search","cases":[{"input":"X9","expected":true},{"input":"X","expected":false}]}
```

The absolute target only selects an already authorized checkpoint. The host
runs each example on each new version without running shell commands or
candidate programs. Choose `regex_search` for a Rust regex pattern (one
final newline removed), `json_pointer` for typed integer, string, boolean
or null lookups, or `line_lookup` for exact UTF-8 lines numbered from
zero as decimal strings. A missing lookup fails even when null is expected.
The report records counts and a sample verdict, with the same freshness
rules as structural checks. Only user examples can earn a consumer pass.

For whole-document acceptance, use `json_equal` with one empty input.
The Host compares the parsed document with the declared value on each
authorized checkpoint up to 64 KiB. Object key order is immaterial.
Extra keys, array order and value types matter. Duplicate keys and
floating-point values cannot earn a pass.

```text
BAMBOO_CHECKS {"target":"/work/result.json","plan":"json_equal","cases":[{"input":"","expected":{"ready":true,"rows":[1,2]}}]}
```

Supply one unambiguous JSON object up to 16 KiB with 1–16 distinct inputs.
Inputs and scalar lookup strings are limited to 256 bytes each. Invalid or
multiple declarations supply no independent checks. The host can still
compare prior versions. Inputs that cannot be measured safely, including
ambiguous JSON and unsupported regex syntax, are inconclusive. Consumer
checks cover up to 4 MiB per candidate, 65,536 lines or JSON values,
24 levels of JSON nesting and 4 KiB per regex pattern. Numeric queries
support signed and unsigned 64-bit integers. A queried decimal or exponent
makes the comparison inconclusive.

The initial request can also supply one Markdown example instead of
`BAMBOO_CHECKS`. For JSON use a test-only JSON Patch with scalar values
and distinct paths, as in the following request.

````markdown
Tests for `/work/result.json`:
```json-patch
[{"op":"test","path":"/ready","value":true}]
```
````

For exact text use the heading `Expected output for` followed by a space,
the absolute path in backticks and a colon. Put the expected contents
in a fenced `text` block immediately below. The host accepts LF and CRLF
and ignores one final line ending. Other whitespace counts. Markdown
discovery is limited to requests up to 1 MiB with a block up to 16 KiB.

A time-limited ordinary headless Chat turn can reserve a second attempt
when only transport heartbeats arrive before the first semantic deadline.
It shares one replacement allowance with recovery after a transient stream
disconnect during unpublished initial reasoning. The existing run and
connector budgets still apply. The stream can send empty reasoning events as progress signals
while buffering these fragments. A retry discards only the private fragments
and keeps prior tool results. Visible answer text, a tool
fragment or a stateful provider continuation closes this retry window.
A gateway error type or a 5xx code alone cannot trigger a retry. The
consumer must also recognize a disconnect and the request must still
have its original retry allowance. A denial for a recognized disconnect
logs a fixed reason, managed request count and remaining connector
budget in milliseconds. Zero also covers an unavailable budget.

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

`bamboo acp` serves ACP v1 over stdio, with one active prompt per Bamboo
process. It streams assistant text, reasoning and tool calls, and supports
cancellation and consecutive prompts within an ACP session. The process exposes
its configured model to the client. Use Bamboo settings for permissions, skills
and MCP.

[Harbor ACP documentation](https://docs.harborframework.com/agents/acp)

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

#### Use State First

New Bamboo configurations default to `state_first`. Bamboo keeps the live
request and current state available, archives older messages exactly and
supports on-demand recovery through `session_history_current`. The shared
trigger and target remain 80% and 25%. An explicitly saved strategy stays
in effect. Set `context_management.strategy` to `retrieval_window` for the
previous exact-history mode. See [context management](../config-reference.md#context-management)
for recovery permissions, budget limits and the optional summary strategies.
On long tracked headless runs Bamboo also limits optional review of a stable
output. Inspect `settings.assumption_checks.verification.review_budget` in
`run.json` for the accepted-stream counts, input bytes and early archives.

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
These preferences may exceed the soft target and yield to the effective
input ceiling. Exact archival always keeps tool batches intact.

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
| Upgrade across a breaking change | [`docs/guides/MIGRATION_GUIDE.md`](./MIGRATION_GUIDE.md) |
| Understand the crate layout / architecture | [`docs/README.md`](../README.md) |
