# Local Supervisor task client

From a Bamboo source checkout, use Node 22+ to call an **already running**
Bamboo or Bodhi-owned backend. There are no dependencies to install:

```bash
node scripts/bamboo-task.cjs inspect
node scripts/bamboo-task.cjs status --session-id bamboo-default-supervisor
```

The entry point is `scripts/bamboo-task.cjs`, also executable on POSIX. It is
not an added command in a previously installed native `bamboo` binary.
`bamboo -p --stream-json` starts its own in-process runtime; this client uses
HTTP on the selected backend. It creates no scheduler, task database, permission
grant, Work scope or session attachment. Native CLI and A2A adapters can follow.

## Compatibility and access

The default server is `http://127.0.0.1:9562`. Every command accepts
`--server-url http://127.0.0.1:PORT[/api/v1]` and `--timeout-ms N` (default
30000, maximum 600000). Only literal loopback IPv4/IPv6 addresses are accepted;
redirects, URL credentials, queries and arbitrary base paths are rejected.
The client does not read Bamboo configuration, log in, pair a device, load
environment credentials, install a CLI, start a server or change app settings.
An existing access denial is exit 4; use an already authorized local connection.

`inspect` first validates Bamboo's bootstrap envelope and requires its explicit
`http.single_chat_turn.v1` capability before enabling mutations. It then makes a read-only
GET to a random nonexistent Root's selected-output route, **without** a birth
header. The native API's structured 400 (`Exact output requires one
Bamboo-Session-Created-At header`) also must match. The route alone is insufficient:
Actor-mode Chat receipts landed later. The composite capability advertises those
input-bound Chat startup, birth-selected output and fenced stop. It is
feature detection for the supported Bamboo implementation, not authentication
or an attestation of arbitrary servers. Submit/stop repeat this check before
any POST. A bootstrap version of `0.0.0` or a realtime stop capability alone
does not establish this HTTP contract. There is no legacy mutation fallback or
override flag. `inspect` exits 0 for a valid inspection even when
`mutations_supported` is false; check that boolean before submitting.

Read-only MacBook verification on 2026-10-15 found Bodhi AI 2026.10.11 listening
on :9562 with a valid bootstrap, but the selected-output route returned 404.
That installed backend is unsupported for mutations by this client. No live
task was submitted and no provider was invoked in this verification.

The installed Bamboo reports `0.0.0`, which gives no source revision. Use the
advertised capability and route probe to identify a compatible backend.


## Submit and track

Put a task in a UTF-8 file, avoiding prompt text in shell arguments.
`--prompt-file -` reads stdin. Input is bounded at 128 KiB; the JSON-encoded
prompt string, including quotes and escaping, is also capped at 64 KiB before
any HTTP request. This conservative limit reserves room for the native inbox
envelope and chat wrapping within its 256 KiB budget. `/goal` controls are
rejected locally.
After verifying the existing provider/account cost boundary, choose one target:

```bash
node scripts/bamboo-task.cjs submit --supervisor --prompt-file /tmp/task.txt
node scripts/bamboo-task.cjs submit --supervisor --prompt-file /tmp/task.txt \
  --watch --include-output
node scripts/bamboo-task.cjs submit --session-id ROOT_ID --prompt-file /tmp/task.txt
node scripts/bamboo-task.cjs submit --new --workspace /absolute/public/fixture \
  --prompt-file /tmp/task.txt --request-id sample-1997-1
```

`--supervisor` uses the owner-only atomic `/supervisor/default` bootstrap. Its
actual incarnation receipt supplies identity; spelling a reserved ID does not
create authority. It preserves existing history and scope configuration.
The ordinary `--session-id` form refuses the reserved default Supervisor ID.
New ordinary Roots can select `--project-id ID` and `--workspace ABSOLUTE_PATH`;
existing sessions keep their workspace. Optional `--model ID --provider ID`
must appear together and explicitly select that pair for the submitted chat.
Omitting them uses existing backend defaults. This does not establish model
availability, pricing or a free allowance.

The success JSON contains `request_id`, `session_id`, `session_created_at`, the
server's `message_id`/`ingress_seq`, and the `run_id` when Bamboo identifies one. There is no invented
task ID. Acceptance is not proof of successful task completion:

| `execution_scope` | Meaning |
|---|---|
| `selected_input` | Ordinary Native Root. One Chat supplies the observed birth and activation-receipt scope. The Host binds the admitted input to the run. The CLI validates the response against that birth, input ID and ingress sequence. |
| `session_activation` | Supervisor. One Chat admits the referenced User input and reports session activation. Several inputs may share the run. |

New ordinary Roots are explicitly created first so their birth is known before
chat. The creation receipt's birth must match the following read; a recreated
Root receives no chat. Existing ordinary targets can pin the original birth with
`--session-created-at RFC3339`, including on an operator-directed retry.
All writes retain the server's authorization, permission and runtime
guards. The Host checks the requested ordinary Root birth before admission.
A startup failure after admission keeps the message receipt visible. Supervisor
activation uses the existing session-level lifetime semantics.

`request_id` defaults to a UUID, or accepts an explicit 1–64-character safe ID without `..`.
Root creation and Chat each have a stable Idempotency-Key.
There are no automatic POST retries. Operator-directed retry requires the same
target, request ID, body and original server process/receipt window; the server
cache is bounded (currently ten minutes) and not durable across restart.
For an existing ordinary Root, supply the original `--session-created-at` too.
After an uncertain outcome, inspect known IDs first. Repeating a whole submit
after expiry/restart can admit another input; this is not exactly-once delivery.

## Status, visible output and events

```bash
node scripts/bamboo-task.cjs status --session-id SESSION_ID
node scripts/bamboo-task.cjs status --session-id ROOT_ID --run-id RUN_ID \
  --session-created-at ORIGINAL_RFC3339 --include-output
node scripts/bamboo-task.cjs events --session-id SESSION_ID --max-events 100
```

Plain `status` returns session metadata with `observation_scope=session`, omitting
titles, paths and raw errors. Exact ordinary Root status uses the original birth
and run ID, with nanosecond precision preserved. Calendar days, leap years,
clock and offset components are checked locally; invalid dates are rejected
rather than normalized into another lifetime. Its replacement snapshot exposes
runner status, visible version/terminal and `history_committed`; text is omitted
unless `--include-output` is explicit. An output terminal does not itself prove
history was saved. Replacement, eviction and restart can end output retention.
HTTP 409 (wrong birth/kind), 410 (unretained/unavailable) and 503 (verification
failure) remain distinct, with no successor/history fallback. The current
backend intentionally rejects this exact-output interface for Supervisor.

The exact-output endpoint returns its complete retained snapshot even for
metadata-only status. The client reads and validates that snapshot in memory;
it imposes no additional output byte cap or truncation. Available memory must
accommodate the retained output, and the command timeout still applies. The
Supervisor history fallback uses a 16 MiB limit. Other JSON control responses
retain a 1 MiB limit. Visible text is printed only with
`--include-output`.

Events are bounded NDJSON over **session** SSE. Each record says
`event_scope=session`; run IDs appear only when the original event carries one.
Untagged tokens and Complete replay must never be attributed to a selected run.
`--include-output` adds visible Token content only, not reasoning, tool arguments,
tool results or approval parameters. Defaults omit all those contents.
Use `submit --watch` to submit Chat, print its `execution_receipt`, then observe
the session. A matching ExecutionStarted confirms live observation of a new run.
A different ExecutionStarted ends observation with `session_generation_changed`.
A queued Supervisor input or an accepted replay returns its message ID. With `--watch`, the CLI
checks that input’s history cursor with `require_cursor=true`. A missing cursor
returns an empty response. The CLI watches until an assistant reply appears or the
command deadline expires. It returns `stream_end=input_reply`. The
`--include-output` flag controls whether the reply text is printed.
A running Supervisor with an acknowledged run ID can emit session-scoped events immediately.
For a completed receipt or an already-running acknowledgement without a run ID, the CLI returns
`stream_end=receipt_only`. With `--include-output` it reads the history delta
for the submitted message.
For a new run whose start was missed, the ordinary Root client reads the exact
run output using its original birth. For Supervisor, `--include-output` reads
assistant text following the admitted input up to the next user message. The
CLI requires a complete delta for that exact cursor and labels this history
as session-scoped. Image-only user messages also end the selected turn. Tokens that arrived before subscription can thus be recovered.
A session boundary can precede the completion of other work in the same session.

A stream ends at a session terminal, clarification pause, clean EOF, event limit
(default 1000, maximum 10000), timeout or interrupt. `session_boundary`,
`session_pause`, `event_limit` and `eof` describe only the observer, not goal
completion. A stream has 256 KiB frame and 16 MiB total byte limits. Disconnecting,
timing out or Ctrl-C closes the observer; it never implicitly stops the task.

## Stop and errors

```bash
node scripts/bamboo-task.cjs stop --session-id SESSION_ID --run-id RUN_ID
```

Stop always sends `Bamboo-Run-Id` and validates the exact session/run acknowledgement.
A stale/completed run's HTTP 409 does not cancel a successor. Cancellation
acknowledgement does not prove all producer cleanup has finished. No session
deletion, legacy token fallback or unfenced stop is used.

| Exit | Meaning |
|---|---|
| 0 | The JSON command/stream observation succeeded; task success is separate. |
| 2 | Invalid local arguments or prompt. |
| 3 | Transport/output failure. |
| 4 | HTTP 401/403 access denial. |
| 5 | Other HTTP rejection; `error.http_status` distinguishes 409/410/503. |
| 6 | Unsupported API or malformed/mismatched protocol. |
| 7 | A write was accepted before a later failure, or a write outcome is unknown. |
| 124 / 130 | Read timeout / Ctrl-C. |

Exit 7 takes precedence after accepted/uncertain writes, preserving
`cause_exit_code`, `request_id`, known real IDs, HTTP stage and per-stage admission
states. If stdout closes, exit 7 still takes precedence after accepted/uncertain
writes even though no further JSON can reach the pipe reader. A lost/malformed
acknowledgement is **unknown**, not success. Raw backend
error bodies, prompt text, cookies and credentials are never printed. Default
output is suitable for sanitized evidence; explicitly requested visible text
must be handled as user data.

## Lightweight verification and first real sample

```bash
node --test scripts/bamboo-task.test.cjs
```

The suite drives actual CLI subprocesses against local HTTP/SSE fixtures,
including old-backend refusal, exact receipt headers, Native versus referenced
ingress, partial/uncertain writes, denied bootstrap, successor-safe cancellation,
wrong birth, retention loss, redaction, redirects, UTF-8/CRLF fragmentation,
multiline data, malformed/oversize frames and observer interruption. It invokes
no Rust build, provider, tool runtime or paid model.

For a first real sample, prepare a disposable public directory whose README says
`This fixture contains two fruits: apple and pear.` Ask the Supervisor to delegate
a read-only task: report the README's SHA-256 and the two fruit names with a file
reference; make no edits, builds, commits or network tool calls. Record the
precomputed file hash, actual IDs, stages, exit codes and event types. Do not
approve a permission bypass or broaden any existing Work/session scope.

Before submitting, independently verify a compatible running backend and the
already configured provider/model's availability **and account fee boundary**.
Configured model metadata or a subscription name does not prove a free run.
If that cannot be established without credential setup, authentication, app/MCP
changes or new charges, keep the real sample unrun and retain the blocker.
