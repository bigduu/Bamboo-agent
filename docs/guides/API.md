# Bamboo API Documentation

Welcome to the Bamboo AI Agent API documentation. Bamboo provides a fully self-contained AI agent backend framework with built-in HTTP/HTTPS server capabilities.

## Overview

Bamboo offers RESTful API endpoints for creating and managing AI agent conversations, executing agent loops, and streaming real-time events.

Install an SDK to call these operations from Python, JavaScript, TypeScript,
Go or Java. [SDK quickstart](../../sdk/)

## Base URL

```
http://localhost:9562/api/v1
```

## API Endpoints

### Open the Default Supervisor

```http
POST /api/v1/supervisor/default
```

Open the persistent, independent `bamboo-default-supervisor` Session without
appending a message or starting a run. No request body is required. This owner
endpoint uses the atomic Supervisor bootstrap port; concurrent clicks and
reopening after restart return the same `session_id` and `incarnation_id`.
New Sessions start with the title **Personal Bot**. Existing titles, messages,
model selection and birth identity are preserved. Clients can then read the
normal Session detail and history endpoints.

```json
{
  "session_id": "bamboo-default-supervisor",
  "incarnation_id": "550e8400-e29b-41d4-a716-446655440000",
  "created": true
}
```

`created` is false when the authority already exists. First creation uses the
configured default model when available, otherwise it remains unbound until
the user configures/selects a model for normal chat admission. An Ordinary or
Child occupying the reserved identity returns HTTP 409 and is never promoted
or replaced. Unverifiable authority returns HTTP 503. Verified owner access is
required, including on an otherwise open remote instance; Worker run
credentials cannot create or open this authority.

This endpoint is independent of `ticket_mutation` and `ticket_dispatch`: it
does not change either flag or attach/import a Ticket scope. Session-list GETs
remain read-only and include the real empty Supervisor after it is opened.

Show Personal Bot conversation starters only with verified owner access and
the `supervisor.personal_ledger.v1` bootstrap capability. This signals server
support for the conversation tool. Current session policy and permissions
still apply. Older hosts can continue to open the same conversation.

### Ticket ingress from chat

When `GET /api/v1/bootstrap` advertises `tickets.default_supervisor_ingress.v1`,
only `bamboo-default-supervisor` can create a new Ticket ingress record from
chat. Clients may skip `GET /api/v1/tickets/scope` for ordinary chat in other
sessions. Keep scope negotiation for the default Supervisor, explicit Work
views, and pending Work replies or retries. Preserve existing message IDs and
references. On older servers without this capability, retain scope negotiation.

The capability describes routing. It grants no permissions and does not imply
that a Ticket scope exists or allows writes. The Host still checks owner
access, the published binding and the canonical Supervisor identity.

### Personal follow-ups

Require `supervisor.personal_followups.v1` and an existing default Supervisor.
Local bypass or authenticated owner access is required for all three routes.
Worker credentials and finite Host scopes are denied. These private responses
must never be cached. Older servers can still serve the normal conversation.

| Method and path | Result |
| --- | --- |
| `GET /api/v1/personal/followups/status` | Counts `unread`, `proposed`, `active`, and a `paused` flag. No personal text. |
| `GET /api/v1/personal/followups` | Owner snapshot with `revision`, `paused`, nullable `settings` and `next_brief_at`, `watches` and `reports`. |
| `POST /api/v1/personal/followups/actions` | Apply one owner decision and return the new snapshot. |

Pass the snapshot's `expected_revision` as a string on every POST. For example,
to follow a single existing Work ticket, replace both identifiers with the
values for this owner.

```json
{
  "action": "start",
  "expected_revision": "1ab498fb-e029-4f69-a74c-29849a7e3976",
  "goal": "Tell me when the Windows build is ready for review.",
  "source": { "kind": "ticket", "ticket_id": "work-17" },
  "timezone": "Asia/Shanghai",
  "language": "en"
}
```

- `configure` accepts `settings` with IANA `timezone`, `language`, and local
  `morning`, `evening`, `quiet_from` and `quiet_until` in `HH:MM` or null.
  Enable one or both briefs outside quiet hours. Use null for both quiet
  bounds to disable the quiet period. Both briefing times may also be null.
- `start` accepts a goal of 1–500 characters and exactly one source. Use
  `{"kind":"agenda"}`, `{"kind":"ticket","ticket_id":"…"}` or
  `{"kind":"inbox"}`. On the first start or resume, supply the device time
  zone and language if settings are absent. Defaults are UTC and `auto`.
- `pause`, `resume` and `remove` take a watch `id`. Resume starts a reviewed
  proposal or renews an expired watch for seven days. Removing a watch deletes
  its reports too. No action edits the original task. `pause_all` and
  `resume_all` only affect global admission. Relaunch requires explicit resume.
- `signal` takes the `id` of an active inbox watch, an `event_id` of 1–128
  characters and `text` of 1–2000 characters supplied by the owner. The
  latest 128 event IDs are deduplicated per watch. There is no public webhook.
  Raw updates are process-local. The model can summarize them in saved reports.
- `ack` takes an array of report `ids` to mark as read. Watch times are UTC
  RFC 3339 or null. A watch can be `proposed`, `active`, `paused`, `failed`,
  `expired` or `completed`. The global pause overrides individual states.

On 409 reload and review the new state. A 403 may deny a specific source
while owner reads, pause and removal remain available. On uncertain delivery
refresh the snapshot before deciding whether to act again. Never automatically
retry a write. See [check scope, limits and lifetime](../supervisor-identity.md#briefs-and-follow-ups).

### Project Manager goals

Check for `projects.manager_goals.v1` in bootstrap. All routes require a
local or authenticated owner. Run credentials are denied. Responses use
`Cache-Control: private, no-store`. Never replay an uncertain write.

| Method and path under `/api/v1` | Result |
| --- | --- |
| `GET /projects/{project_id}/goals` | Active project's `project_id`, `revision`, `activity`, `monitoring`, `dispatch_enabled`, nullable `goal` and recent `reports` |
| `POST /projects/{project_id}/goals/actions` | Apply one owner action and return the project snapshot |
| `GET /personal/project-reports/status` | Only the aggregate `unread` count |
| `GET /personal/project-reports` | Owner's `revision` and recent reports from active projects |
| `POST /personal/project-reports/actions` | Acknowledge visible reports and return the updated list |

Use each resource's latest opaque `revision` as `expected_revision` on POST.
The project comes from the URL. To monitor two Tickets, submit a body like
this to the project's actions endpoint.

```json
{
  "action": "start",
  "expected_revision": "copy-from-current-project-snapshot",
  "objective": "Prepare the Windows release",
  "acceptance": "The owner accepts the install and upgrade checks",
  "ticket_ids": ["install", "upgrade"],
  "mode": "observe",
  "language": "en"
}
```

The objective is 1–500 characters. Acceptance is 1–1000 characters. Supply
at most 12 unique Ticket IDs. An empty list follows the entire project,
including future Tickets. Only `manage` grants permission to start eligible
Ready work. Hide the delegation choice when `dispatch_enabled` is false.
Keep the default `observe` unless the owner explicitly opts in.

| Action | Additional fields and behavior |
| --- | --- |
| `approve` | Proposal `id`, `language` and explicitly selected `mode`. A proposal alone is inert. |
| `pause`, `resume` | Goal `id`. Resume an individual pause, blocker, review or failure. Renew an expired authorization explicitly. |
| `stop` | End or discard this goal by `id`. Already dispatched Workers keep running. |
| `complete` | Confirm a goal in review by `id`. The Host checks the original acceptance evidence again. No Ticket is accepted by this action. |
| `pause_activity`, `resume_activity` | No additional fields. Control this project's automatic Manager activity. |
| `allow_monitoring_resume` | Current running goal `id` and a future RFC 3339 `expires_at` no later than the goal's own deadline. |
| `revoke_monitoring_resume` | Goal `id`. Cancel any recovered check and disable future recovery. An independently started manual run continues. |
| `ack` | Array of visible report `ids`. Supported by both actions endpoints. |

`activity` exposes `paused`, `needs_resume` and the separate `scan_enabled`
switch. After restart a previously active goal can still have status
`active` while `activity.paused` is true. Checks require manual resume by
default. Paused goals stay paused. A goal includes `steps`, `progress`,
`blocker`, `last_check_at`, `next_check_at`, `next_reason` and `expires_at`.
When present, `last_check_result` describes the attempt at `last_check_at`.
Values are `checking`, `checked`, `deferred`, `blocked` and `interrupted`.
An active goal with `reason: "changes"` and a null `next_check_at` is watching
for relevant evidence changes. No periodic inference runs during this wait.
The project pause switch still takes precedence.

For a standalone `bamboo serve` restart, `monitoring.expires_at` and
`monitoring.state` describe the separate read-only permission. States are
`manual` (default), `armed` (next restart), `resumed` (checking in observe
mode), `held` (requires owner attention) and `expired`. During `resumed`,
`activity.needs_resume` stays true for ordinary Manager activity. Even a
`manage` goal cannot dispatch, resume a Worker, approve a plan or start a
scan this way. Pending Manager work, unresolved assignments, lost permission
or an incomplete update handoff prevent recovery. The Host keeps a completion
receipt for each confirmed update so later updates or deleted sessions do
not invalidate it. If an older update has neither a receipt nor verifiable
completion evidence, resume manually. Existing cooldowns and daily limits
still apply. Read a fresh snapshot on reconnect. Never repeat
an uncertain action with an old revision.

Treat model output as
untrusted text. A report has an `origin` of `manager`
or `host`. Optional `evidence` on reports and goals contains Host counts,
pending and attention flags and a timestamp. Timestamps use RFC 3339.

Handle 400 for invalid input, 403 for denied access, 409 for a stale view
or invalid transition and 503 for unavailable storage or Host. Read the
current view after a conflict. See [scope, limits and lifetime](../supervisor-identity.md#project-manager-goals).

### Ledger todos

Check bootstrap for `ledger.todos.v1`. With verified owner access,
`GET /api/v1/ledger/todos` combines global and project todos, including
terminal records. Each item contains `record`, Markdown `body` and `synced`.
Use `?summary=true` for the sidebar. This keeps `items` empty and returns
the same `pending` count and `alerts` for active reminders due in the last
two minutes. Deduplicate alerts by project key, record id and `at`.

Create a todo via `POST /api/v1/ledger/records` with a title, `kind: "todo"`
and either global scope or project scope with a project key. To edit, send
`PATCH /api/v1/ledger/records/{id}?scope=global` or specify both
`scope=project` and `project_key`. Send the latest `record.updated_at` as
`expected_updated_at`. Reload on HTTP 409 before reapplying changes.

- Use `confirm: true` with any edits to accept an extractor suggestion.
  Unconfirmed suggestions stay out of reminder scheduling.
- Supply an RFC3339 `due_at` and `reminder_lead_minutes` (0 to 525600)
  for an alarm that follows deadline edits. Use `clear_due_at: true` to
  clear the deadline and its relative alarm. Alternatively, `remind_at`
  sets independent timestamps. An empty array clears the alarms.
- Send `snooze_at` with an alert's exact timestamp to move just that alarm
  to ten minutes from now. This turns a relative alarm into a fixed one.
- Set `status` to `done` or `cancelled` to release schedules. Restoring
  an active status schedules future occurrences again. DELETE cancels.

Writes return the saved item. If `synced` is false, the record was saved
but schedule reconciliation needs attention. Retry PATCH with only the latest
revision. Synchronization checks schedule configuration and cannot guarantee
that the user received a notification.

### Ledger change notifications

Subscribe to one Ledger scope through the authenticated account SSE stream.

```http
GET /api/v1/stream?ledger_scope=global
GET /api/v1/stream?ledger_scope=project&ledger_project_key=project-a
```

For a Project subscription, use the same project key as the Ledger record
read. Bamboo applies the selected scope to both live changes and replay.

A committed creation, update, or cancellation produces a
`ledger_record_changed` account event. Its `change` contains `record_id`,
`scope`, `project_key` for Project records, `kind` (`created`, `updated`,
or `cancelled`), and `revision`. The revision equals the committed record's
`updated_at`. Use the record endpoint to retrieve its current contents.

Resume the same subscription with `Last-Event-ID` or `since`. Fetch the
current Ledger records when changing scope or receiving a `feed_reset`.

### Responses Tool Limit

Ordinary forwarding through `POST /openai/v1/responses` accepts at most
**128 top-level `tools` entries** per request, including unsupported or malformed
entries. Both Responses route registrations use this same bound. For otherwise
valid forwarding requests, a larger collection returns HTTP 400 with
`error.type: "api_error"` and
`error.message: "Bad request: Responses tools[] supports at most 128 entries"`
before reserving conversion output or processing any tool, with no provider call.

Within the limit, flat Responses function declarations and legacy nested
function declarations retain their existing behavior. Existing skips for
unsupported types and errors for malformed function declarations or missing
string `type` fields are unchanged, as are provider routing and wire protocol
selection.

This bound limits tool conversion work and output reservation after parsing.
Initial JSON deserialization still relies on the shared **25 MiB** request-body
limit; the count guard does not bound total request memory.

### Working directory picker

When `GET /sessions` advertises `workspace_folder_picker`, pass
`"scope": "workspace"` to `POST /workspace/browse-folder` and
`POST /workspace/validate` to choose an existing directory on the Bamboo Host.
A browse without a path starts at the configured confinement root when
confinement is enabled, or at the Host's home directory. The response includes
the full current path, navigable breadcrumbs, and an optional parent. Scoped
browsing and validation enforce the same configured root. Validation returns
the canonical selected path, and directory selection makes no workspace writes.

### User Worktree Management

All routes below use the existing `/api/v1` access gate. Git is the only
worktree registry; Core configuration stores directory preferences only.

| Method and path | Purpose |
| --- | --- |
| `GET /worktrees/preferences` | Read `default_root` and `project_roots` |
| `PUT /worktrees/preferences` | Set or clear one directory scope |
| `POST /worktrees/validate-root` | Check a chosen directory before using it |
| `GET /projects/{project_id}/worktrees` | Discover repositories within Project source directories and native Git worktrees |
| `POST /projects/{project_id}/worktrees` | Create a new branch and user worktree |

A preference write is `{"root":"/Volumes/External/worktrees"}` for the global
scope, or includes `"project_id":"<id>"` for one Project override. `root` is
required; explicit `null` clears only that scope. The directory must already
exist, be readable and writable, and be outside any Git checkout, bare repository,
or Git metadata directory. Broken `.git` markers and unexpected Git discovery
errors are rejected; they are never treated as proof of an outside directory.
The existing configuration transaction persists the change before publication;
other Project overrides and unrelated configuration remain intact.

Send `{"root":"/Volumes/External/worktrees"}` to validate a directory. The response
contains its canonical `path`. Validation reads the path and does not save a
preference or create anything. Save and create check the destination again.
The Project inventory reports the effective `default_root` alongside
`default_root_source` (`project`, `global`, or `null`).

Creation accepts:

```json
{
  "repository": "/existing/project/backend",
  "root": "/Volumes/External/worktrees",
  "name": "task-42",
  "branch": "feature/task-42"
}
```

`root` may be omitted to use the Project override or global default, in that
order. An absent default is an error. `repository` must exactly match a canonical
source returned by current Project repository discovery. Creation repeats discovery;
being below the Project directory or sharing Git metadata alone does not authorize
a source. The new branch starts at that checkout's current `HEAD`.
Folder names accept 1–80 ASCII letters, digits, hyphens or underscores.
Success returns HTTP 201 with `{"path":"<canonical-root>/task-42"}`.

Listing returns `project_id`, effective `default_root`, and `repositories`.
Each repository includes `path`, `common_dir` when available, `error`, and
`worktrees`. Optional `warnings` contains discovery diagnostics affecting an
otherwise usable repository; clients should display them without disabling that
source. A worktree contains `path`, `branch` (null for detached HEAD),
`head`, `dirty` (null when inspection fails), `locked`, `prunable`, `occupied`,
`error`, `openable`, `project_owned`, and observed `sessions` (`id`, `title`, `active`).
`openable` is false when a path cannot be verified as an available checkout;
clients must disable opening it. Such entries remain visible with diagnostics,
and other usable linked worktrees remain available. This includes Git metadata
entries that cannot be mapped to a verified main checkout.
`project_owned` means the canonical checkout is already covered by a registered
Project root. Clients may skip redundant child-directory binding when opening it;
session creation still applies the existing backend ownership checks. Occupancy is an
observation of Bamboo Sessions/Git locks, not a cross-application lease.
Unavailable paths are reported rather than dropped or pruned.
Path-bearing Git output is parsed as raw OS bytes. `path_encoding` is `utf-8`
for actionable paths. An existing Unix checkout with non-UTF-8 bytes is retained
as an escaped display label with `path_encoding: "escaped"`, unknown dirty state
and an explicit diagnostic; consumers must disable opening that label. Its
native Git lock/prunable facts remain unchanged, and other checkouts remain
available. Raw filenames inside a Unicode checkout do not prevent dirty/clean
inspection. Creation/preferences require Unicode paths because their authority
is JSON; no raw-byte path is silently replaced or migrated.

A Project may keep a plain parent folder such as `/existing/project` while its
`frontend` and `services/backend` children are separate Git repositories. Discovery
reads `.git` directories and files (including submodules and linked worktrees),
returns each repository for selection, and does not change `project_path` or
`workspace_bindings`. An empty ordinary folder returns an empty repository list,
not a Git failure. Broken metadata and unreadable paths remain diagnostics.
Discovered checkouts must also match Git's registered worktree paths or the
common metadata's explicit `core.worktree` back-reference; an arbitrary `.git`
pointer is not sufficient. Sources sharing a Git common directory are grouped
once, and the displayed source path determines the `HEAD` used for creation.

Scanning is limited to 12 descendant levels and 20,000 directory entries per
registered root; reaching a limit is reported explicitly. Child-directory symlinks
are not followed. Git metadata and common dependency/build directories
(`.git`, `.hg`, `.svn`, `node_modules`, `target`, `dist`, `build`, `.next`, `.nuxt`,
`.venv`, `venv`, `__pycache__`, `.cache`, `.turbo`, `.parcel-cache`, `coverage`) are
not traversed. A directly registered source remains selectable even when its
directory name is normally excluded from descendant scanning. Explicit bare
sources remain supported, but their metadata is never scanned for children.

Offline volumes, unwritable paths, existing destinations/branches, traversal,
creation locks and boundary violations return explicit errors. There is no
fallback directory or automatic retry. Creation uses a nonblocking OS advisory
lock whose file is retained without truncation or deletion. An exiting process
releases ownership; an active owner or unavailable locking returns an error.
Preferences do not migrate checkouts.

Manager Git calls disable fsmonitor, hooks, recursive submodule inspection,
automatic maintenance and lazy fetching. Configured clean/smudge/process filters
are suppressed per command without changing repository configuration. When
conversion is needed, the operation fails explicitly instead of materializing
raw content or silently bypassing a required filter. Registration uses `--no-checkout`;
initial materialization re-reads configuration in the new branch/gitdir context
and uses Git's protected two-tree merge from an empty tree. It refuses untracked
collisions, carries forward staged/unstaged content, and never uses reset/force
cleanup. Filter errors explain the boundary and suggest a trusted Git client. Existing CLI-created
checkouts remain discoverable/openable. Submodule working-copy changes are not
inspected: known parent/Gitlink changes remain dirty, otherwise a checkout with
Gitlinks reports unknown dirty state and an explicit diagnostic.
Opening an existing checkout uses the normal revisioned Project workspace binding
API before Session selection; creation itself does not add another registry.
No delete/prune/force operation or runtime-child GC is invoked by these endpoints.

### Chat Operations

#### Create Chat Message

```http
POST /api/v1/chat
```

Submit a message to a new or existing session and start or join its run.

Clients upgrading from `POST /api/v1/execute/{session_id}` or
`POST /api/v1/sessions/{session_id}/execute` send the turn options in Chat's
`execution` object. Both former POST routes have been removed. Upgrade the
server and callers together.

Supply an optional `Idempotency-Key` header when a client may retry after an
ambiguous timeout. For 10 minutes, an equivalent retry returns the first
response without appending the message again. Reusing the key with another
payload returns `409 idempotency_key_conflict`. Receipts are process-local and
bounded; omitting the header preserves the normal behavior.

**Request Body:**

```json
{
  "message": "Help me write a function",
  "session_id": "optional-session-id",
  "model": "claude-sonnet-4-6",
  "system_prompt": "You are a helpful assistant",
  "enhance_prompt": "Additional instructions",
  "workspace_path": "/path/to/workspace",
  "execution": {"skill_mode": "code", "no_human_approver": false}
}
```

Root sessions can opt into delegation guidance with
`"root_orchestration_prompt": true` in the chat request. The choice is stored
with the session and applies to the first execution and later resumes; omitting
the field keeps the current choice, and `false` turns it off. The guidance
covers child planning, progress checks, correction, scope control, and final
evidence. Child sessions do not receive it. This prompt choice does not change
tool permissions.

In Standard with Team enabled and in legacy Ultra, an ordinary Root considers
who should read each input before starting work. It keeps quick checks local,
launches independent assignments in parallel when allowed and checks evidence
delivered by members before repeating their reads. It can still check missing
or conflicting evidence and perform required verification.
A member's report alone never authorizes a change of scope.

Set `thinking_mode` to `standard` and `root_orchestration_prompt` to `true`
on first chat to enable Team with any ordinary `reasoning_effort`, including
`low` or `none`. Leaving Team off retains ordinary discretionary delegation.
`features.chat_team_by_default` seeds omitted choices on new ordinary chats.
The legacy `features.chat_ultra_by_default` still takes precedence when active.
`GET /api/v1/bamboo/settings/provider-instances` returns the Team default
and a read-only `features.chat_ultra_effort` for the configured Chat model.
That value is null when the route has no named tier.

On eligible interactive Roots, Session detail returns a boolean
`root_orchestration_prompt`. Legacy Ultra returns true and includes its
`ultra_reasoning_effort` when the model has a named tier. To separate
these choices, leave Ultra through the recoverable mode operation, retain
the desired ordinary effort and send the Team choice with the next chat.
Changing Team does not modify the reasoning effort, tool mode or existing
assignments.

For independent investigations that require many reads of separate inputs,
the Root can assign one check to a suitable member while doing another itself.
For example, one can trace a server request through its handlers while the
other reviews regression tests. Quick checks can stay local. A plan with
parallel steps is an opportunity to reconsider the cost of delegation.
It neither starts a member nor changes existing assignments.

For a subproject that justifies a second level, tell the default Worker
exactly what it may delegate in the chat `message`. For example, "Check the
implementation yourself. Within the same read-only scope and five-minute
budget, you may assign one explorer to review only the regression tests.
Return evidence from both checks and stop. If creation is unavailable,
perform both checks yourself." This instruction grants no Host privileges.
Respect restrictions on delegation and keep leaf assignments local.

See [Agent Team across batches](#use-agent-team-across-batches) for first-turn assignments,
continuation in the same session and returning to direct handling.

The `session_message` tool accepts optional `delivery_intent` on send/reply:
`queue_only` admits durable input without starting an idle/finalizing receiver;
`trigger_turn` permits activation through the existing router. Both explicit
intents respect existing waits. Omission keeps legacy behavior. See the
[delivery and receipt contract](SESSION_MESSAGING.md); an accepted message or
activation receipt is not terminal completion.

Root sessions can select `thinking_mode: "ultra"` or its legacy equivalent
`"root_orchestration_only": true`. An ordinary Ultra Root prioritizes parallel
SubAgents and uses the same eligible tools as Standard, including any
authorized Skills, Workflow, memory and MCP capabilities. Tool loading follows
the provider's discovery mode. Project and workspace scope, Plan restrictions,
and permission checks apply in both modes. Feature entry points such as
`session_loop` and attaching an existing Session to Work have their own
admission rules. Children use their assigned tool profiles.

On the Native Host, a new `/goal <objective>` in an ordinary Root has the
same Skill discovery rules as a chat message with Goal enabled. The foreground
model can use `skills_list` and `skills_read` from the first request and during
automatic continuations of that run, subject to provider tool loading,
permissions and Skill eligibility. Setting a Goal does not explicitly select
any Skill. The separate Goal evaluator receives no Skill tools. Replaying a
saved Goal prompt cannot grant discovery access to a new run.

The trusted default Supervisor handles conversation, drafts and the
[personal agenda](../supervisor-identity.md#personal-bot) directly in both
Standard and Ultra. It delegates implementation. It can use Work tools with
current Work authority and scoped Session management through the installed
Host ports. Its independent-Root followup
requires an explicitly attached target in current authorized Project/lifetime
scope. The Supervisor prefers eligible Work for deliverables that need durable
tracking or acceptance. For assignments routed to independent Sessions, it lists
and inspects suitable targets. Bounded Child agents assist with planning, review
and verification.
The owner-facing `GET /api/v1/supervisor/default/sessions` observes these links,
and explicit `PUT /api/v1/supervisor/default/sessions/{target_id}` attaches or
detaches an existing Root with the current incarnation and management revision.
These operations start no task and preserve the target's context and permissions.
Ordinary Ultra Roots do not gain that exception. Neither mode nor tool
exposure initializes Work, enables its feature flags, or proves worker readiness.
Unavailable delegation is a recoverable blocker; the Supervisor does not switch
to direct implementation. See [Supervisor role and scope](../supervisor-identity.md#model-role-and-thinking-mode).

The first chat request for a new Root may select this mode with
`root_orchestration_only`. For an **existing** Root, omit that field from
`POST /chat` and use the recoverable mode operation below. An explicit value
on an existing Root chat returns `428 root_mode_operation_required` before a
message is appended. A Child cannot select or clear the mode. The authoritative
selection is returned by `GET /api/v1/sessions/{session_id}`; clients should
read it after reload instead of treating a local choice as persisted state.

For ordinary chat on an existing Root, `expected_root_mode` can require the
observed mode at the moment the Inbox accepts the message. Its `birth_token`
and `epoch` correspond to `root_mode_birth_token` and
`root_mode_transition_epoch` in Session detail. Set `tool_authority_revision`
to `root_tool_authority_revision` from the same response. A mode or lifetime
change before publication returns `409 root_chat_mode_conflict`. The failed
request publishes no User input and starts no model turn. The Inbox keeps the
accepted expectation alongside the message identity. An exact retry with the
same `message_id` and a still-current expectation returns the existing receipt.
An Inbox retry by `message_id` with a stale session identity, mode epoch or
tool authority revision returns the same `409`.
The execution owner checks the expectation again before writing the queued
input to the transcript. If the selection is stale, the owner discards that
input and continues with any eligible siblings. Chat returns
`409 root_chat_mode_conflict` with the discarded `message_id` and `ingress_seq`
when the selected input is stale or the batch has no usable input. The discarded
input adds no transcript message and reaches no provider request. Recompose
against the current Session detail and submit with a fresh message ID.

For a Team change, include the observed boolean in
`expected_root_mode.root_orchestration_prompt` and the desired boolean in
the top-level `root_orchestration_prompt`. This additional check applies
when the Inbox accepts the message. It returns the same conflict for a
stale choice. Each accepted message keeps its own selection until the
execution owner commits that input. Read Session detail again after that
checkpoint to confirm the active choice.

After a Team change takes effect, an exact retry with the same message ID,
input and activation intent can recover the original receipt even though
the observed Team choice has changed. It cannot publish another message.
Receipt lookup does not run submission hooks or write image attachments.
If a hook added context to the original prompt, raw text alone cannot prove
the same input. Check the session history before deciding to resubmit.

The transcript checkpoint for a matching input pins its effective mode through
the turn, including interruptions and durable waits. A mode operation that
would change that mode returns `409 root_chat_mode_pinned` with the input's
`message_id`. The execution owner's terminal checkpoint releases the pin
after confirmed Inbox admission and with no remaining wait. If startup fails
after admission, resume the existing session in its pinned mode.

A successful submission returns the session and stream URL. Actor execution
reports `started`, `already_running`, `queued` or `completed`. Local JSONL
execution reports `local_started`. A startup failure after admission returns
`start_failed` with `start_error.message` and the original input receipt.

```json
{
  "session_id": "uuid-string",
  "stream_url": "/api/v1/events/uuid-string",
  "status": "started",
  "run_id": "run-uuid",
  "message_id": "message-uuid",
  "ingress_seq": 1
}
```

HTTP 200 with `status: "queued"` acknowledges a new input whose activation
is owned in the background. It includes the stable `message_id` and can omit
`run_id`. Follow this input with read-only
`GET /api/v1/sessions/{id}/history?since_message_id={message_id}&require_cursor=true`.
While the cursor is missing, this request returns HTTP 200 with
`cursor_found: false`, `is_delta: false`, an empty `messages` array,
`truncated: false` and `total_message_count: 0`. Once the cursor is visible,
the existing delta response applies. A history reader that omits
`require_cursor` keeps the full-snapshot fallback for an unknown cursor. Wait for a
non-truncated delta from the same session with `is_delta: true`. Read assistant
text following that cursor up to the next user message, including an image-only
user message as a boundary. Tool-call progress can precede the reply. Use a
deadline or cancellation for the wait. An `accepted` replay with a message ID can
be observed with the same cursor. An `accepted` control response without an input
ID acknowledges that control. Session-wide terminal events may belong
to earlier work. A queued input is already admitted and requires no further
POST. An explicit resume of an idle session can still return `completed`.

For native input, `message_id` and `ingress_seq` identify the admitted message
and its inbox order. The serialized inbox envelope requires semantic content
and has a 256 KiB limit. Attachments retain their original content. Once the
consumer checkpoints and acknowledges the input, it becomes visible in history.
Subscribe to `stream_url` after submission. A fast reply that completed before
subscription can be read from session history. [HTTP quickstart](./GETTING_STARTED.md#b-http-server--curl)

#### Use Agent Team across batches

[简体中文](#多批任务如何使用-agent-team)

Use a team when each part can be checked independently. For example, two members can review separate regions while the main session checks the accounting rule and adds the totals. A single short file, steps that depend on one another, or edits to the same lines usually work better in one session.

##### Start a member or send a follow-up

The model can call `SubAgent` with just `{"message":"Read server/routes.rs and report the authentication rule with line numbers."}`. Bamboo saves the first message with the new assignment before starting work. To ask for a clarification, check the receipt and send `{"target":"<actor_id>","message":"Does that rule include the health route?"}`. Omit role and model when continuing. A receipt confirms admission. Check the member's result for the answer.

Use `session_message` to contact a separate Session with its own permissions. A peer address cannot be used as an owned Child target.

##### Assign the first batch

Name the owners, say when to reuse them, specify the evidence you need, and explain when to check the original files. You can use the message directly in an ordinary Root session. HTTP clients send these examples to `POST /api/v1/chat`. They assume a configured default model and readable input files in the active workspace.

```json
{
  "root_orchestration_prompt": true,
  "message": "For this batch send two SubAgents in parallel, one per region. Reuse each region's member in later batches when possible. Ask for the source, filter, subtotal and any gaps. Check their reports and combine them. Reopen an input for missing or conflicting evidence, changed data or a requested recheck. Batch 1 has east1.txt and west1.txt. Read only these files. Sum amount for status=paid in each, ignoring void. Reply only with RESULT=east,west,total using three integers."
}
```

The flag enables delegation guidance. Dispatch still depends on the model, available tools, permissions and capacity. If parallel review is required every time, say so explicitly and ask for any blocked work to be reported. Include that requirement in your acceptance checks.

Give the default Worker its own responsibility and authorize specific subtasks within budget. For example, tell the Worker to coordinate two independent `explorer` checks and combine their reports. It should send each explorer its own check and keep the coordination work. Passing the entire brief to another Worker can repeat the same assignment down the tree.

On its first decision, an eligible direct Worker gets a reminder to honor the named roles. Deeper Workers keep their assigned role and may split distinct, explicitly authorized subtasks. This advice requires a callable `SubAgent.create` route and room in the guide. The Host still checks permissions, capacity and depth. Built-in roles such as `explorer` remain leaves. A [project or global coordinator](../config-reference.md#bounded-delegation-for-a-named-member) can opt into a single built-in inspection role with `delegate_to_builtin`. Start a fresh local assignment after configuring it.

New local chat Workers and built-in members can answer in plain language. Ask a direct question, such as “What caused the pricing test to fail?” Only specify a reply format when the task needs one. A peer message grants no extra permissions.

When splitting a review, have the Worker name one owner per input before reading. For example, keep the implementation review with the Worker and give the test audit to one authorized explorer. The Worker checks the delivered evidence first and opens delegated inputs only for missing, changed or conflicting information or a required check. This guidance in new Worker assignments leaves permissions and existing assignments unchanged.

To get a count of completed reads, list each path explicitly when assigning a check to a built-in `explorer`. For a short answer after one batch of one to four successful full Read calls, the Host can show the count to the assigning Worker. Each path must match the current assignment, including on reuse. The count carries no file contents, grants no authority and leaves the conclusion unverified.

##### Continue in the same session

With Agent Team guidance enabled for an ordinary Root, describe the goal and limits in plain language. Include known paths. For example, ask one member to trace pricing from its failing test while you trace billing. The built-in `explorer` chooses its own read-only checks within the assignment and its authorized workspace. Compare the findings against the acceptance criteria and reopen only missing, changed or conflicting evidence and required checks.

When a request lists separate file entries, the coordinator considers the work behind each entry. It can ask members to investigate independent questions while handling another part itself. Simple lookups can stay local. Explicit assignments and limits take priority. A suggestion grants no authority.

For a specific split suggestion, the preceding completed turn must have the same number of entries. A truncated or interrupted answer disqualifies the preceding turn even if it contains visible text. The coordinator must have read the entries locally, then completed at least two more rounds of Read calls. A batch counts as one round, and every call needs its own successful receipt. Bamboo checks the path spelling and the recorded text result. It cannot establish file identity or distinguish every directory from a file. Earlier delegation, retries, partial reads, incomplete receipts or archived history leave the cost uncertain. The model can still choose to delegate within its permissions and budget. By default, ask for a short answer with the key evidence or a specific blocker. Specify a reply format only if the member needs to follow it. A format for the final answer can stay with the coordinator. Explicit report templates still apply.

Complete short Read reports may omit repeated parent identifiers in model input. Inspection and durable history retain the original.

Wait for the batch to finish, then substitute the returned `session_id`. Leaving the flag out preserves the setting. Asking for a plan alone leaves the choice to delegate to the model.

```json
{
  "session_id": "REPLACE_WITH_SESSION_ID",
  "message": "Use Task to plan both independent checks and the final sum, then complete batch 2. Read only east2.txt and west2.txt. Sum amount for status=paid in each, ignoring void. Reply only with RESULT=east,west,total using three integers."
}
```

Refer to members by responsibility. A temporary address from a past tool call can expire, even after a planning step. Describe changed scope and request a fresh reviewer when independence matters.

##### Return to direct handling

```json
{
  "session_id": "REPLACE_WITH_SESSION_ID",
  "root_orchestration_prompt": false,
  "message": "Handle this only in the current session without delegating new work. State the last batch's filter in one sentence."
}
```

The flag turns off ordinary delegation guidance. Permissions, Ultra mode and work already in progress are separate controls.

##### Check delivery

Check which inputs each member read, the evidence returned, the main session's verification and the final output format. Recheck affected inputs when evidence is missing, conflicting or stale. A dispatch receipt alone cannot establish completion. Include members, retries and failed calls when comparing cost. Retained member history can also add expense.

If a sealed Worker or explorer report cannot fit the 8 KiB typed delivery limit,
an ordinary direct parent may still see the complete short text or the report's
summary. The notice remains unavailable with `reason=result_budget_exceeded`.
Treat it as incomplete, unverified evidence. Some notices carry only the byte
count and digest or just the gap. For missing details, inspect that direct
member's result if permitted. For paged results follow cursors and check
that `current_run_final` is true. Compare the returned digest with
`result_sha256` when available. Some views omit the digest.
If the answer changed or cannot be checked, report the gap. Each level
reports its own results. A grandchild report grants no new access to the Root.

See the [Chat API](#create-chat-message) and [event and history examples](GETTING_STARTED.md#b-http-server--curl).

#### 多批任务如何使用 Agent Team

[English](#use-agent-team-across-batches)

适合把工作分成互不依赖且可单独验收的部分。比如两名成员各查一个地区的账单，主会话核对口径并汇总。只有一份短文件、第二步依赖第一步，或多人需要同时改同一段代码时，主会话直接做通常更简单。

在普通主会话开启委派提示后，如果两项调查各自需要多次读取不同材料，主会话可以派一名合适的成员检查回归测试，自己同时追踪服务端请求。规划中的并行步骤提供了一次权衡分工成本的机会，不会自动启动成员或改变已有分工。

##### 新建成员和追问

模型可以直接调用 `SubAgent`，传入 `{"message":"阅读 server/routes.rs，给出认证规则和行号。"}`。Bamboo 先把首条消息和新任务一起保存，再启动成员。核对回执中的成员身份后，用 `{"target":"<actor_id>","message":"健康检查也适用这条规则吗？"}` 追问，省略角色和模型。收到回执表示派工已被接受，实际答案要看成员的工作结果。

联系独立会话时使用 `session_message`。对方按自身权限处理，不能把其他会话的地址当作直属成员的 `target`。

##### 首批约定分工

在普通主会话中写清每个成员的范围、后续如何复用、报告要带哪些证据，以及何时需要核对原件。用户可以直接使用下面的消息。接入方可把 JSON 发给 `POST /api/v1/chat`。示例假定已配置默认模型，当前工作区内有对应账单且允许读取。

```json
{
  "root_orchestration_prompt": true,
  "message": "本批请用 SubAgent 并行派两名成员各自只读一份账单，你负责汇总。两位成员分别负责东区和西区，后续批次优先复用负责同一区域的成员。请他们简要报告来源、筛选条件、分项数值和未解决的问题。你核对两份报告并汇总。遇到证据缺失、冲突、材料变化或另有复核要求时，查对应原件。其余情况不重复读已经核清的文件。第1批。独立账单 east1.txt 与 west1.txt。分别求 status=paid 的 amount 之和，忽略 void。只读本批文件。只回答 RESULT=东区和,西区和,总和，替换为三个整数。"
}
```

`root_orchestration_prompt` 在普通主会话开启委派提示。能否实际派发还取决于模型的决定、工具、权限和容量。需要每批都并行时，请明确写“每批都由两名成员分别审核两个地区，如果无法并行，说明原因与未覆盖的范围”，并把这项要求纳入验收。

给默认 Worker 明确自己的职责、可转派的子任务和预算。例如，授权它协调两名 `explorer` 分别核查两个模块并汇总。它应自己负责协调，只给每位成员发送各自的核查任务。把整份任务原样交给另一名 Worker，可能造成逐层重复转派。

如果 `SubAgent.create` 可调用且提示空间足够，新建的直属 Worker 在首次决策时会看到遵守指定角色的提醒。更深层的 Worker 会收到保留自身职责的提醒，仍可拆分已明确授权的独立子任务。Host 继续检查权限、容量和深度。内置的 `explorer` 等角色仍不能继续派工。如需让[项目或全局配置的协调员](../config-reference.md#bounded-delegation-for-a-named-member)分派只读核查，可用 `delegate_to_builtin` 指定一种内置核查角色，配置后新建本地任务。

向内建 `explorer` 派工时，请逐项列出文件路径。如果它在同一批次完成一至四次完整读取并随即提交简短结论，Host 可以向派工的 Worker 提示实际读取次数。每条路径都必须与本次派工匹配，复用成员时也一样。计数不包含文件内容，不授予权限，结论仍需核验。

##### 继续同一会话

普通 Root 开启 Agent Team 提示后，可以为每项检查给出入口、目标和返回证据。例如，成员从计价失败用例追查依赖，主会话同时核对账单。主会话按验收条件合并结论，遇到证据缺失、变更、冲突或必须复核的内容再查原件。

首轮决策可参考上一道同类任务中实际成功的读取批次。一批能看完的工作适合本地处理，多批追查额外输入的任务才值得考虑分工。归档过的历史不参与估算。只要上一轮完整答复与新请求仍然可见，协调人仍可依据新任务本身判断是否分工。提示不会授予权限。已核对来源的简短读取回执在模型输入中省去重复的父会话标识，原始回执和历史保持完整。

等本批完成，使用返回的 `session_id` 替换占位符。后续消息省略委派选项就会沿用原选择。下例只要求规划和交付，模型仍能自行决定是否派工。

```json
{
  "session_id": "REPLACE_WITH_SESSION_ID",
  "message": "先用 Task 规划本批两项彼此独立的审核和依赖两项完成的汇总，再完成本批任务。第2批。独立账单 east2.txt 与 west2.txt。分别求 status=paid 的 amount 之和，忽略 void。只读本批文件。只回答 RESULT=东区和,西区和,总和，替换为三个整数。"
}
```

保留相同范围有助于老成员接续。换地区或换任务时注明变更，需要独立复查时明确提出。用职责指代成员，避免粘贴上次工具调用的临时地址。临时地址可能在一次规划操作后就失效。

##### 改为直接处理

```json
{
  "session_id": "REPLACE_WITH_SESSION_ID",
  "root_orchestration_prompt": false,
  "message": "这一批仅由当前会话处理，不派发新任务。请用一句话说明上批的筛选条件。"
}
```

`false` 关闭普通委派提示。工具权限、Ultra 选择和已开始的工作各自独立。需要限制工具时，使用相应的权限设置。

##### 验收

检查实际读取、成员报告、主会话的核对过程和最终格式。报告缺失、相互矛盾或来源已变化时，按需复核原件。单看派发回执无法确认工作已完成。比较成本时包含所有成员、重试和失败请求。复用成员也可能带来额外历史开销。

Worker 或 explorer 的报告经 Host 确认来源后，若超出类型化交付的 8 KiB 预算，普通直属上级仍可能收到完整的短文本或报告中的摘要。通知保持不可用并标记 `reason=result_budget_exceeded`，其中的证据尚未核验，交付仍有缺口。有时只能收到字节数和摘要哈希，或仅收到缺口提示。需要补查时，在权限允许的范围内查看该直属成员的结果。对分页结果，按游标翻页并检查 `current_run_final` 为真。部分视图不返回摘要哈希，可用时将其与 `result_sha256` 核对。结果已变化或无法核实时，应如实说明缺口。每一级独立报告，孙层报告不会给主会话增加权限。

参阅 [Chat 接口](#create-chat-message) 和 [事件与会话历史示例](GETTING_STARTED.md#b-http-server--curl)。

#### Review a JSON reply correction

`GET /api/v1/sessions/{session_id}/correction-shadow` replays the saved conversation on demand. Only the host owner can review an ordinary Root with memory enabled and a registered project workspace. The server selects the current section when present. The endpoint does not change the conversation, write a lesson or invoke a provider.

For example, a user asks “Return JSON only.” The assistant wraps an object in a Markdown JSON code block. The user says “No code block, return raw JSON only.” The assistant returns the same object without the fence. The review compares the payload byte for byte after removing surrounding JSON whitespace. A changed value, repeating “Return JSON only” without a specific format correction, or an ambiguous correction supplies no evidence.

A match returns `revision` and a `candidate` containing the fixed procedure, its destination and two sets of counts, `before` and `after`. All recognized training exchanges are excluded. The latest qualifying correction separates the two periods. Each period includes the following counts.

- `evaluated` counts eligible JSON-only replies. Divide `errors` and `shadow_errors` by this count only when it is nonzero.
- `errors` counts actual format failures. `shadow_errors` counts failures remaining after locally removing a single JSON fence. Malformed JSON stays wrong. This measures format only.
- `regressions` counts correct replies made incorrect by replay. `abstained` counts eligible exchanges the rule could not score.

The server returns `{"candidate":null}` if there is no match or the snapshot is ineligible. Analysis requires completed text turns, 2 to 2,048 messages, at most 64 KiB of text per message and a replay snapshot of at most 5 MiB. A turn may include complete tool batches with uniquely matched calls, ordered receipts and native lifecycle metadata. Tool outputs are never scored. Missing receipts, compressed steps or missing final statistics break adjacency.

After reviewing the destination and rule, the owner can send `POST` to the same URL with only `{"revision":"<revision from GET>"}`. The server loads the session again, checks the revision and submits the fixed procedure to a validation-capable Jiandu plugin. A successful response contains `{"status":"pending","id":"<lesson id>"}`. No transcript or scores are sent. Repeating the request on the same snapshot does not add another observation. Confirmation, independent checks and rollout remain separate.

A stale preview, unavailable scope, replay regression or unsupported plugin returns HTTP 409. Refresh the preview before retrying. A worker token cannot authorize either operation.

#### Compare JSON fence errors across selected sessions

Send `POST /api/v1/sessions/{session_id}/correction-recurrence` with `{"revision":"<revision from correction-shadow>","sessions":["another-root","one-more"]}`. The host owner chooses one to eight distinct other ordinary Roots in the same registered project, workspace and section. The server rejects a stale anchor, mixed scopes and duplicate attempts. The server rechecks peer scope and transcript revisions before returning results. This operation only returns counts and rates, with no provider call or memory write.

The anchor session contributes no attempts. The latest qualifying correction defines the interval from the original request through the corrected reply. Peer turns completed strictly earlier enter `before`. Those starting strictly later enter `after`. Ties and intersecting turns enter `overlapping`. For peer sessions, `corrections` counts verified adjacent repair pairs and `training_turns` counts their distinct turns. Both sides of each pair are excluded from the periods. A correction must start strictly after the original reply finished. Ambiguous pairs and inconsistent completion times return HTTP 409.

Each period uses the same `evaluated` denominator as single-session replay. It includes raw JSON containers, containers inside one recognized fence (`fenced`) and invalid JSON (`malformed`). `fence_rate` is `fenced / evaluated`, or `null` for an empty denominator. Scalars and unrelated requests contribute only to `abstained`. Only eligible completed turns enter the comparison. The selected sample describes recurrence and cannot establish whether a lesson caused a change.

#### Review a possible correction across tool calls

`GET /api/v1/sessions/{session_id}/correction-evidence` uses the same owner, session and workspace restrictions. It returns `{"candidate":null}` or a revision and the latest unambiguous mechanical change between adjacent completed turns. Inspect the two user messages at `request_index` and `correction_index` (zero-based positions in the persisted message list) before deciding whether the second request corrected the first. The response includes the destination and fixed rule, omitting transcripts, commands, filenames, hashes of the tests and tool output.

To review earlier corrections, request `GET /api/v1/sessions/{session_id}/correction-evidence?offset=0&limit=10`. Supplying either paging parameter selects the list response. It contains `items` ordered newest first, each with its own `revision` and `candidate`. Use `next_offset` for the next page until it is null. The default page size is 10 and the maximum is 20. Offsets can move while a conversation changes. Select by revision for any subsequent operation. Refresh the page after changes to the conversation or its workspace. Older retained candidates follow the same consent and confirmation rules as the latest one.

- `raw_json` requires identical JSON after removing one code fence as above. This review allows paraphrases. A wrapper change alone cannot establish user intent.
- `go_repair` requires a host-recorded failing and passing `go test -json -count=1 .` pair in the second turn, a changed source snapshot, unchanged tests, one fixed regression and passing controls. The receipt must match the project, section, session generation, user message and ordered call IDs. `changed_files` counts distinct modified, added or deleted source paths in the supported flat package. A claimed success in chat is insufficient. Older receipts without a count are excluded.
- `rust_repair` requires `cargo test --quiet --locked --offline --test regression -- --format pretty --test-threads=1` with a single library source `src/lib.rs`, `Cargo.toml`, `Cargo.lock` and `tests/regression.rs`.
- `typescript_repair` requires `node --test --test-reporter=tap regression.test.ts` with one top-level TypeScript source and `regression.test.ts` on a Node runtime that supports TypeScript.

The Rust and TypeScript adapters use the same scoped red-to-green checks as Go. They support small packages with a single source file, separate tests and passing controls. Rust requires a reported test failure. TypeScript requires an assertion failure. Changes to tests or manifests invalidate the comparison. The host observes commands already run through native tools and never runs a project to obtain evidence.

Both actions use `POST` to the same resource. They are independent.

1. Optional classification with `{"action":"classify","revision":"<revision>","send_user_text":true}` authorizes sending **both indexed user messages** (up to 512 UTF-8 bytes each) to the configured fast model, which may be remote. Avoid this action for sensitive text. The response gives `nominated`, `abstained` or `unavailable`. Only a label matching the mechanical change can be nominated. Local English or Chinese cues must also support removing JSON fences or repairing Go code and rerunning tests. Rust and TypeScript evidence is local only. Classification returns HTTP 409 before sending text for those kinds. Short paraphrases and other languages may be missed. The server discards stale responses and writes no lesson.
2. If you independently agree with the interpretation, destination and rule, submit `{"action":"propose","revision":"<revision>","confirm":"go_repair"}` or set `confirm` to the exact previewed kind (`rust_repair`, `typescript_repair` or `raw_json`). This sends only the fixed procedure to Jiandu for pending review. It does not contact a model, confirm a lesson, add validation credit or install a skill.

Refresh after HTTP 409. Evidence storage errors return HTTP 503. A successful repair alone cannot supply a denominator for recurrence.

#### Compare repeat test failures

Send `POST /api/v1/sessions/{session_id}/correction-recurrence` with `{"metric":"test_failure","revision":"<revision from correction-evidence>","sessions":["another-root"]}`. Use a saved Go, Rust or TypeScript repair with native receipts for both runs. The JSON comparison above remains the default when `metric` is omitted. Both modes share the same owner, scope, peer and timing restrictions.

For each independent peer turn the server checks the first invocation of the exact runner command. Only a matching workspace, test files, manifest and set of test names can contribute. If that invocation was parallel or has no comparable receipt, the turn contributes to `abstained`. A later retry cannot replace it. Recognized repair pairs and the entire anchor conversation are excluded. This describes selected comparable attempts and cannot establish why a test failed.

Each period reports `evaluated`, `recurrences` of the same failing test, `passed` suites and `other_failures`. The latter three counts sum to `evaluated`. The `failure_rate` is `recurrences / evaluated`, or null without comparable attempts. The server retains up to 64 native observations per session, using digests and runner identity without test names, output or source. Old sessions without observations cannot be backfilled from chat text. Missing anchor evidence returns HTTP 409.

#### Review a validated Skill draft

Use `GET /api/v1/sessions/{session_id}/correction-skill-draft` as the host owner to list applicable Jiandu procedures for the current input. Each entry in `items` has a title and an opaque revision. A procedure must be active, applicable, not withdrawn and at the `skill_ready` tier, which requires at least two positive checks, two negative checks and one regression check.

Send `POST` to the same URL with `{"revision":"<selected revision>"}` to recheck the selection. A successful response includes the instruction-only `draft` (project, section, title, instruction and triggers) and `readiness` counts. Refresh after HTTP 409. A preview does not add evidence, install a Skill or change rollout.


#### Read Output for a Selected Root Run

`GET /api/v1/sessions/{session_id}/runs/{run_id}/output` returns a replacement
snapshot of the visible assistant output for the selected run. Send its
original `Bamboo-Session-Created-At` header. On reconnect, use the latest
`output.version` as `?min_version=N`. The response preserves that version or
advances it. If an available snapshot is older than the requested version,
the endpoint returns HTTP 409.

The Host keeps up to 64 KiB of visible text from the start of the run, with a
limit of 64 messages. `output_truncated` reports omissions. Up to 64 run
checkpoints can be read after runner eviction or Host restart, for five minutes
after the latest checkpoint or until capacity eviction. Unavailable or expired
checkpoints return HTTP 410 without the original runner. A read from the
original runner can establish a new checkpoint after expiry. A changed Root
lifetime or conversation generation returns HTTP 409. On a restored partial
snapshot, `runner_status` is `"unknown"`. `output.terminal` and
`output.history_committed` report the
termination and history evidence captured by the original run.

#### OpenAI Chat Completion for a Selected Root Run

Send `POST /openai/v1/chat/completions` with `Bamboo-Activation: completion`,
`Bamboo-Session-Id`, `Bamboo-Input-Id`, `Bamboo-Ingress-Seq`,
`Bamboo-Session-Created-At`, and an `Idempotency-Key` for the selected input.
Use `{"model":"bamboo-agent","messages":[]}` to receive a
`chat.completion` after the selected run finishes. The response uses the
`bamboo-agent` virtual model and identifies its exact run in `Bamboo-Run-Id`.

Set `stream: true` to read `chat.completion.chunk` events while the run produces
visible text. Successful streams finish with a `stop` choice and `[DONE]`.
`stream_options: {"include_usage":true}` requests the usage trailer. Usage
totals are available when the provider reported both token counts for every
observed call in the run. A failed, cancelled, or suspended run yields an
error, and a stream that has already sent revised text ends with an error.
While Native retains the activation receipt, repeat the same operation key
and input receipt to read that run. Replaying a completed run through this
route requires its complete text, whether it comes from the live runner or
from the checkpoint.


#### OpenAI Responses for a Selected Root Run

Send `POST /openai/v1/responses` with `Bamboo-Activation: completion` and the
same five receipt and idempotency headers as the selected Chat Completion
endpoint. Send `{"model":"bamboo-agent","input":[]}`. The accepted Native
input supplies the prompt. `Bamboo-Run-Id` identifies the run, and the
Responses object uses the same run ID with a `resp_` prefix.

Set `stream: true` for named Responses SSE events. A successful stream emits
the response and assistant text lifecycle, ending in `response.completed`.
A provider failure emits `response.failed`. Cancellation, suspension, or
unavailable output ends the stream with an `error` event carrying a Bamboo
code. The JSON entry returns the corresponding HTTP error.

The JSON result and `response.completed` carry standard `usage` when the
provider reported input, output, cache reads, cache writes, and reasoning
counts for every call. When the run has measured totals and the breakdown is
incomplete, the response preserves known measurements as strings in
`metadata`, using keys such as `bamboo_total_tokens` and
`bamboo_reasoning_tokens`. Repeat the original receipt and idempotency key
to read the same completed run. If its exact output expires, the Responses
completion request returns HTTP 410.

Set the OpenAI SDK's base URL to the Host's `/openai/v1` prefix. Use
`responses.create` for JSON or `responses.stream` for SSE, and pass the
Bamboo selectors as extra request headers.


#### Anthropic Messages for a Selected Root Run

Send `POST /anthropic/v1/messages` with `Bamboo-Activation: completion` and
the same five receipt and idempotency headers as the selected Chat Completion
endpoint. Use `{"model":"bamboo-agent","messages":[],"max_tokens":1024}`.
`max_tokens` is a positive integer in the Messages request shape. The Root
run uses its server-owned budget and tool configuration. `Bamboo-Run-Id`
identifies the run.

Set `stream: true` for named Messages SSE events. `message_start` begins the
response, followed by text block events for visible assistant text. An
`end_turn` delta and `message_stop` mark success. Bamboo executes the Root's
tools inside the Host. The Messages response contains the Root's visible text
blocks, and a run waiting for user approval yields an error. Cancellation or a
runtime failure also ends the response with an error.

The JSON result and final SSE delta carry cumulative input and output token
counts when the provider reported both counts for every observed call.
`message_start` starts with null counts, and a result with unavailable usage
keeps them null. Replay uses the original receipt and idempotency key while
the exact run's complete output remains available.


#### Gemini Content for a Selected Root Run

Send `POST /gemini/v1beta/models/bamboo-agent:generateContent` with
`Bamboo-Activation: completion` and the same five receipt and idempotency
headers as the selected Chat Completion endpoint. Send `{"contents":[]}`,
or use `{"contents":[{"role":"user","parts":[]}]}` with an SDK that
requires a content object. The admitted Root input supplies the prompt.
The `Bamboo-Run-Id` header and `responseId` identify the run.

Use `POST /gemini/v1beta/models/bamboo-agent:streamGenerateContent?alt=sse`
with the same selectors for live text deltas. The final successful candidate
has `finishReason: "STOP"`. A failed, cancelled, or suspended run ends with
a Gemini error frame. In JSON mode the error is the HTTP response body.

`usageMetadata.totalTokenCount` reports the measured total across the Root's
provider calls. The run retains normalized input and output counts, so Gemini's
separate prompt, tool-prompt, candidate, and thinking counts are unavailable.
The JSON result and successful terminal SSE frame omit usage when the total is
unknown. Replay uses the original receipt and idempotency key while the exact
run's complete output remains available.


---

#### Select or Recover an Existing Root Mode

`GET /api/v1/sessions/{session_id}` returns these detail-only fields for a Root:

```json
{
  "session": {
    "root_orchestration_only": false,
    "root_mode_transition_epoch": 0,
    "root_mode_birth_token": "opaque-64-character-hex-token",
    "root_tool_authority_revision": 0
  }
}
```

To change an existing Root, generate one canonical lowercase UUID and form the
operation ID as `<expected_epoch>:<uuid>`, for example
`0:550e8400-e29b-41d4-a716-446655440000`. Send the detail's birth token,
epoch, and desired mode to:

```http
POST /api/v1/sessions/{session_id}/root-mode-operations/{operation_id}
```

```json
{
  "birth_token": "opaque-64-character-hex-token",
  "expected_epoch": 0,
  "enabled": true
}
```

A committed response is `200 OK`, with `Cache-Control: no-store`:

```json
{
  "status": "committed",
  "operation_id": "0:550e8400-e29b-41d4-a716-446655440000",
  "expected_epoch": 0,
  "resulting_epoch": 1,
  "enabled_at_completion": true,
  "root_tool_authority_revision": 1
}
```

If the response is lost or times out, keep the **same** operation ID and body
and call `POST /api/v1/sessions/{session_id}/root-mode-operations/{operation_id}/recover`.
Recovery returns the committed terminal receipt if selection finished first.
If recovery reaches the durable writer first, it records a terminal `fenced`
receipt and prevents a late selection from changing the mode. An ordinary
selection replay after that fence returns `409 root_mode_operation_fenced`.
If a later operation has already advanced the epoch after this receipt was
evicted, recovery returns `200` with `status: "fenced_by_successor"`,
the validated `operation_id` and `expected_epoch`, `current_epoch`,
`current_enabled`, and `root_tool_authority_revision`; the old
selection remains unable to commit.

The server retains the latest eight terminal receipts for exact retries across
process restarts. Older receipts are replaced by the durable successor epoch;
their original operation ID cannot be rebound to another epoch. Reuse of a
retained operation ID with a different `enabled` value returns
`409 root_mode_operation_conflict`. A stale epoch or changed Root birth returns
`412`; a selected Skill or Workflow, or active legacy PlanMode, gives a durable
`rejected_incompatible` terminal result (`409` on selection, `200` on
recovery). A storage backend without this operation returns `503` and makes
no mode change. Other storage or proof errors return
`503 root_mode_outcome_unconfirmed`: the commit may already have happened, so
retain the operation ID and recover it. The default Supervisor uses its
existing strict management proof when refreshing the next provider catalog.

Roots with no terminal mode operation remain readable with their legacy v1
authority proof. The first terminal operation writes a v2 proof, so an older
backend's v1-only writer fails closed rather than discarding its epoch/history.
Run current backend versions for mode operations; old processes cannot serve
that Root after this upgrade. Downgrading an authority proof is unsupported.

A successful mode response and a subsequent ordinary chat are separate
operations. Another client can change the mode between them; clients should
check session detail if the mode used by that chat matters. A running tool
batch retains its admitted catalog snapshot, while later tool boundaries
adopt durable Root authority. Legacy clients that hold an ambiguous combined
`POST /chat` marker cannot clear it with this new operation: that old POST had
no operation ID, so its terminal result cannot be proven here.

---

### Agent Execution

#### Resume an Existing Session

Use the same Chat endpoint to start pending work in an existing session without
creating another message. Both message submissions and explicit resumes take
an optional `execution` object and an optional `Idempotency-Key` header. An
equivalent retry within the process's replay window returns the original result.

```http
POST /api/v1/chat
Content-Type: application/json

{"action":"resume","session_id":"session-id","execution":{"model":"claude-sonnet-4-6"}}
```

The resume response contains `session_id`, `status`, `events_url`, and the
`run_id` when one is assigned. An already settled session can return `completed`.


---

### Actor snapshots

Only the host owner can read a snapshot. Send this header to request the
inspector profile with fallbacks for older servers.

```http
GET /api/v1/actors/{root_id}/snapshot
Accept: application/vnd.bamboo.actor-snapshot.v2+json;profile=inspector, application/vnd.bamboo.actor-snapshot.v2+json, application/json;q=0.9
```

The inspector profile uses the same v2 JSON schema and response media type as
plain v2. At equal quality, the server prefers the inspector profile over
plain v2, then v2 over v1.

| Read | Nodes including the root | File reads | Total source bytes | Response bytes |
|---|---:|---:|---:|---:|
| v1 and plain v2 | 256 | 2,048 | 16 MiB | 256 KiB |
| v2 inspector and host WebSocket subscription checks for actor, activity and tree channels | 1,024 | 8,192 | 64 MiB | 1 MiB |

All profiles limit directory entries to 4,096 and each source to at most 1 MiB.
Private runtime data counts toward the source budget even when the response
omits it. The optional `subtree_id` query
parameter narrows the response. The server still validates the entire root
tree. HTTP 413 means the snapshot exceeded a budget. No partial tree is returned.

---

### Event Streaming

#### Subscribe to Events (Recommended)

```http
GET /api/v1/events/{session_id}
```

Subscribe to real-time agent events via Server-Sent Events (SSE).

**Path Parameters:**

- `session_id` - Session identifier

**Response:** `200 OK` (text/event-stream)

**Event Format:**

```
data: {"type":"token","content":"Hello"}
data: {"type":"tool_start","tool_call_id":"call_1","tool_name":"Read","arguments":{"file_path":"README.md"}}
data: {"type":"tool_complete","tool_call_id":"call_1","result":{ /* ToolResult */ }}
data: {"type":"complete","usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}
```

The `type` discriminant is the snake_case form of the `AgentEvent` variant (the enum is `#[serde(tag = "type", rename_all = "snake_case")]`).

An image-bearing model round can emit `image_request_status` on its session stream. The runner binds the event to the current `run_id` and retains only the latest image observation for replay. It stays off the durable account feed.

```json
{"type":"image_request_status","session_id":"session-123","run_id":"run-1","chat":"held","vision":"failed"}
```

The two fields describe independent legs of this round. `not_attempted` means that leg did not reach a provider call. `held` records a local policy refusal. `attempted` marks entry into the managed HTTP transport, with delivery unconfirmed. `failed` means at least one attempted auxiliary Vision description failed. `unknown` means a provider call lacks transport evidence. An absent event gives no evidence. The status covers model requests during round preparation and Chat execution. It makes no assertion about pixels, OCR, separate tool calls or subsequent rounds.

**Terminal Events:**

- `complete` - Agent finished successfully
- `cancelled` - Run cancelled by the user
- `error` - Agent encountered an error

**Example (JavaScript):**

```javascript
const eventSource = new EventSource('/api/v1/events/session-123');

eventSource.onmessage = (event) => {
  const data = JSON.parse(event.data);
  console.log('Event:', data);

  if (data.type === 'complete' || data.type === 'error') {
    eventSource.close();
  }
};
```

> **Other event transports.** Besides the per-session `GET /api/v1/events/{session_id}` feed above, there is an **account-wide, resumable** change feed `GET /api/v1/stream` (SSE) that multiplexes events across all sessions — resume with `?since=<seq>` or the `Last-Event-ID` header. There is also a **live WebSocket** transport at `/v2/stream` (per-device token auth) which is the primary transport used by the web/desktop clients; the SSE feeds remain available for simple/curl clients.

---

### Session Management

#### List Sessions by Project or Category

Servers that advertise `sessions.project_category_list.v1` in bootstrap and
the list's `features` accept these optional filters on `GET /api/v1/sessions`.

- `project_id` selects Sessions with that recorded Project ID. It combines
  with `kind` and `root_session_id`.
- `category` selects Roots with the exact name after trimming. Names preserve
  case and can contain literal values such as `*` and `__new__`.
- `uncategorized=true` selects Roots with no assigned category.

Category filters require `project_id`. Passing both `category` and
`uncategorized=true`, or an invalid category name, returns HTTP 400.
The server computes `total`, `offset` and `next_offset` over the matching list
in its existing newest-first order.

#### Search Session Content

Hosts that advertise `sessions.content_search.v1` in `GET /api/v1/bootstrap`
support message search under the usual Host access policy.

```http
POST /api/v1/sessions/content/search
Content-Type: application/json

{"query":"release checklist","project_id":"project-id","limit":20}
```

`query` must contain 1–256 characters after trimming. `limit` defaults to 20
and accepts 1–50. The optional `project_id` and `session_id` filters intersect.
Project searches include sessions with that Project ID. Ordinary local text
chats are included in an unscoped search or by their exact Session ID. An exact
Session outside the requested scope or absent from the Host returns HTTP 404.

The response contains `limit` and a `matches` array. Each result has
`session_id`, `root_session_id`, `parent_session_id`, `session_kind`,
`session_title`, `project_id`, `message_id`, `role`, `created_at`, and
`content_preview`. Use the Session and message IDs to open the hit in normal
history. The Host selects indexed matches from each storage backend and returns
the combined results in descending message timestamp order. An empty result is
returned as `"matches":[]`.

Only indexed, committed user and assistant messages from visible Sessions can
match. Actor search uses the existing recent-Session index window and checks
candidate messages in their current transcripts before returning excerpts. Index
maintenance is asynchronous, so recent additions can take time to appear. Very
short literal searches may cover only the latest indexed messages in scope.

#### Resume a Saved Goal

When a user confirms a saved Goal, copy the `ETag` from that Session's
`GET /api/v1/sessions/{session_id}` response into the optional `If-Match` header.

```http
POST /api/v1/sessions/{session_id}/goal/resume
If-Match: "7"
```

The Host accepts one strong Session ETag. A stale revision returns `412` with
the current ETag before resuming any Goal. Reload the Session and confirm the
updated Goal with the user before retrying. Malformed, weak, duplicate, list
and wildcard conditions return `400`.

The revision covers saved Session metadata edits, including the objective
and automatic continuation settings. Transcript progress, execution ownership
and external delivery evidence can change independently. The Host still checks
the current checkpoint and whether it can resume. Requests without `If-Match`
and the chat command `/goal resume` use the current saved Goal.

#### Manual Session Categories

`GET /api/v1/bootstrap` advertises `sessions.manual_categories.v1`.
Session list and detail entries include `category`, a string or `null`.
Bootstrap advertises `sessions.create_category.v1` when `POST /api/v1/sessions`
accepts an initial category. See the [recoverable creation contract](../session-create-idempotency.md).

```http
PATCH /api/v1/sessions/{session_id}
If-Match: "7"
Content-Type: application/json

{"category":"Support"}
```

Send a category edit in its own PATCH request. Use `null` to clear it. The name
is trimmed, preserves spelling and case, and accepts 1–80 Unicode characters
without control characters. The category belongs to the Root Session and
follows it across Project and workspace changes. The response returns the
current Session and ETag. A missing precondition returns `428`, a stale version
returns `412` with the current ETag, and a Child category edit returns `409`.

`GET /api/v1/projects/{project_id}/session-categories` returns the category
names in ascending order with Root Session counts from the complete Project
index. An existing Project with no assignments returns `{"categories":[]}`.
Each category is shaped as `{"name":"Support","session_count":2}`.

Actual changes publish a durable `SessionCategoryUpdated` account event with
`session_id`, `project_id`, `category`, `metadata_version`, and `updated_at`.
Unassigned Projects and cleared categories serialize as `null`. Repeating a
matching edit retains the current ETag and emits no category event.

#### Project Category Suggestions

`GET /api/v1/bootstrap` advertises `projects.session_category_suggestion.v1`
for the authenticated suggestion endpoint.

```http
POST /api/v1/projects/{project_id}/session-category-suggestion
Content-Type: application/json

{"task_text":"Help a customer restore access"}
```

An active Project and 1–2,000 Unicode characters of trimmed task text are
required. Existing names in that Project are the candidates. An empty Project
uses `开发`, `Support`, and `调查`. The fast-model request receives the task and
candidate names. Requests abstain when the complete list exceeds the input
limits of 32 names or 16 KiB of prompt data.

A `200` response includes `project_id`, `category` and `outcome`. `selected`
returns an exact candidate. `uncertain`, `unavailable`, and `timeout` return
`null` for an unclear result, a failed or unavailable model, and a request
that exceeds the two-second suggestion deadline, respectively. Project validation
uses the standard HTTP errors, including `503 project_unavailable` while the
Project is busy. Pass the chosen category in the normal recoverable creation
request to assign it to the new session.

#### Copy Session

```http
POST /api/v1/sessions/{session_id}/copy
```

Create an independent root session from an existing session. The copy receives
a new id and preserves the complete transcript, durable configuration,
permission mode, Project assignment, Workspace assignment, and attachments.
Attachment URLs are rewritten to the copied session id. Durable workflow
selection/activation snapshots are retained so the conversation can be
reconstructed; workflow run ids, lifecycle outbox/cache data, and other
transient execution, pending approval/question, child identity, schedule,
placement, and run-status state are not copied. Copying a child session always
produces an independent root with no parent chain.

The operation is failure-atomic: storage or attachment-copy failure leaves no
target session or index entry. Concurrent requests intentionally create
different copies.

**Response:** `201 Created` with `{ "session": SessionSummary }`, `404 Not
Found` when the source does not exist, or `500 Internal Server Error` when the
copy could not be committed.

---

#### Fork a Session from a Message

```http
POST /api/v1/sessions/{session_id}/fork
Content-Type: application/json

{"up_to_message_id":"message-id"}
```

Create an independent root session with the stored transcript through the
selected user message or assistant reply, inclusive. The source session is
unchanged. The fork keeps the source's durable configuration, Project and
Workspace assignments, and attachments referenced by the retained transcript.
The new session can be continued independently.

Successful requests return `201 Created` with `{ "session": SessionSummary }`.
The response uses the standard error envelope with these codes.

| HTTP status | Error code |
|-------------|------------|
| `404 Not Found` | `session_fork_source_not_found` |
| `404 Not Found` | `session_fork_message_not_found` |
| `400 Bad Request` | `session_fork_invalid_message` for an ambiguous or unsupported message |

Supporting servers advertise `http.session_message_fork.v1` in
`GET /api/v1/bootstrap`.

---

#### Delete Session

```http
DELETE /api/v1/sessions/{session_id}
```

Delete a session and cancel any running execution.

**Path Parameters:**

- `session_id` - Session identifier

**Response:** `200 OK` (no body) or `404 Not Found`

**Side Effects:**

- Session removed from storage
- Session removed from memory
- Running execution cancelled

---

#### Get Session History

```http
GET /api/v1/sessions/{session_id}/history
```

Retrieve message history for a session.

**Path Parameters:**

- `session_id` - Session identifier

**Response:** `200 OK`

```json
{
  "session_id": "session-id",
  "messages": []
}
```

**Note:** Currently returns empty messages array. Full implementation planned.

---

### Execution Control

#### Stop Agent Execution

```http
POST /api/v1/sessions/{session_id}/runs/stop
Bamboo-Run-Id: {run_id}
```

Use the run ID from the chat receipt or execution-start event to stop that
specific run. Send the request immediately, without fetching execution defaults.
The server rejects a missing, duplicate or malformed header with `400`. A stale
run returns `409`. Never retry a conflict with a session-only Stop.

An active run returns `200` with `success`, `session_id` and `run_id`. A background
MCP task can return `202` while cancellation is pending. The response acknowledges
the cancellation request. History can take longer to reflect the interrupted turn.

For a session-only Stop, the legacy endpoint targets the current owner.

```http
POST /api/v1/stop/{session_id}
```

Cancel a running agent execution.

**Path Parameters:**

- `session_id` - Session identifier

**Response:** `200 OK`

```json
{
  "success": true,
  "message": "Agent execution stopped"
}
```

**Behavior:**

- Interrupts the active LLM stream
- Cancels pending tool executions
- Saves session state
- Updates status to `Cancelled`

---

### Interactive Questions

#### Get Pending Question

```http
GET /api/v1/sessions/{session_id}/question
```

Check if the agent is waiting for user input.

**Path Parameters:**

- `session_id` - Session identifier

**Response (Pending Question):** `200 OK`

```json
{
  "has_pending_question": true,
  "question": "Which language should I use?",
  "options": ["TypeScript", "JavaScript", "Python"],
  "allow_custom": false,
  "tool_call_id": "call_123"
}
```

**Response (No Question):** `200 OK`

```json
{
  "has_pending_question": false
}
```

---

#### Submit User Response

```http
POST /api/v1/sessions/{session_id}/respond
```

Submit a response to a pending question from a pause-capable custom tool, a
permission gate, or a compatible persisted session.

**Path Parameters:**

- `session_id` - Session identifier

**Request Body:**

```json
{
  "response": "TypeScript"
}
```

**Response:** `200 OK`

```json
{
  "success": true,
  "message": "Response recorded. Agent loop will continue.",
  "response": "TypeScript"
}
```

**Validation:** If `allow_custom` is false, response must match one of the provided options.

---

### Native desktop clients

When `GET /openai/v1/models` returns `bamboo_vision_model`, use that exact
account-qualified string as `model` for `POST /openai/v1/chat/completions`
with `bamboo_require_vision: true`, `stream: false` and an image in the
user message. If the field is absent or the request fails, stop and check the
server version and Vision configuration before sending another screenshot.
Bamboo rejects changed targets and requests that lose their image during
preflight. Ordinary chat requests keep their existing behavior.

For direct local MCP execution set `x-bamboo-mcp-alias` to the exact
published `mcp__v1_` alias passed as `tool_name`. Browser and proxy requests
are rejected. Refresh the tool list if a previously published alias disappears.
When a tool returns images, the JSON-encoded result includes an optional
`images` array with `mime_type` and base64 `data` alongside the text result.
Text-only clients should report unsupported image results to the user.

### Tool Execution

Use `exec_command` with `cmd` to start a command. When it yields a handle,
use `write_stdin` to collect output and the exit status, send input, close
stdin, or stop the process with a lone Ctrl-C. Direct HTTP calls to either
tool require the owning Bamboo `session_id` in the request. The `session_id`
parameter of `write_stdin` is the handle returned by `exec_command`.

New command handles stay under model control. An empty `write_stdin` call
waits up to its requested yield interval. Use the returned output and status
to decide when to check again. The Host does not suspend the chat or wake it
when the command exits.

For a chat suspended on a command by an earlier version, the Host owner can
send `POST /api/v1/sessions/{session_id}/background-command-wait/cancel` with
`{"exec_session_id":"<command UUID>"}`. A confirmed stop returns `200` with
`{"status":"cancelled","exec_session_id":"<command UUID>"}`. `409` means
the selected command is no longer the cancellable wait. `503` means Bamboo
could not confirm the stop. The exact wait can be retried when still visible.

Callers of `Bash`, `bash`, and `execute_command` should use `exec_command`.
Replace `BashInput`, `BashOutput`, and `KillShell` calls with `write_stdin`.

#### Execute Tool Directly

```http
POST /api/v1/tools/execute
```

Execute a built-in tool without running the full agent loop.

**Request Body:**

```json
{
  "tool_name": "read_file",
  "parameters": [
    {"name": "path", "value": "/path/to/file"}
  ]
}
```

**Response:** `200 OK`

```json
{
  "result": "{\"tool_name\":\"read_file\",\"result\":\"file contents\",\"display_preference\":\"Default\"}"
}
```

**Available Tools:**

- `read_file` - Read file contents
- `write_file` - Write file contents
- `execute_command` - Execute shell command
- `list_directory` - List directory contents
- `file_exists` - Check if file exists
- `get_file_info` - Get file metadata
- `git_status` - Get git repository status
- `git_diff` - Get git diff
- And more...

---

### Recurring chat conversations

Recurring schedules with a task message continue one conversation by default.
The first shared run starts a new conversation and leaves older sessions intact.
Set `run_config.isolated_context` to `true` to start fresh on every trigger.
Use this option with `overlap_policy` set to `allow` for parallel execution.
A trigger that finds the shared conversation busy records a skipped occurrence.
One-time tasks, Workflows and log monitors retain their own execution behavior.

`GET /api/v1/schedules/{schedule_id}/runs` returns one record per occurrence.
Several records can share a `session_id`. Use the optional `task_message_id`
to navigate to the task that started that turn. Older records and occurrences
without a saved task message omit the field.

### Edit a Saved Interval Period

```http
PATCH /api/v1/schedules/{schedule_id}/interval
Content-Type: application/json
```

```json
{ "every_seconds": 900 }
```

The body accepts one positive whole-second period representable by the scheduler.
A successful request returns HTTP 200 with the saved schedule, including its ID,
Interval trigger, and `state.next_fire_at` when present. Repeating the saved period
preserves the record and its timestamp. A changed period preserves the effective anchor
and computes the next occurrence after both the current time and any occurrence
already handled by the scheduler. The saved window, enabled state, run
configuration, policies, and existing run records are preserved.

Read the response's `error.code` for these refusals.

| HTTP status | Code | Condition |
| --- | --- | --- |
| 400 | `invalid_schedule_interval` | Invalid request body or unrepresentable period |
| 404 | `schedule_not_found` | The saved schedule is unavailable |
| 409 | `schedule_trigger_changed` | The saved trigger is no longer Interval |
| 409 | `schedule_no_future_occurrence` | The new period has no future occurrence within the saved window |

Older Hosts may leave this route unavailable. Keep the pending edit and prompt
for a Host upgrade in that case.

---

### Skill management availability

```http
GET /api/v1/skills?include_management=true&include_disabled=true
```

The response adds `management` with the catalog `revision`, row `total`, and
`entries` from the same publication. Each winning Skill row contains `id`,
`name`, `description`, `source`, `revision`, and `availability`.

| Availability | Meaning |
| --- | --- |
| `ready` | The current definition is readable. |
| `retained` | The current source failed to load and the store retained a readable previous definition. |
| `view_only` | The catalog records the Skill and the store has no readable definition for it. |

Ordinary instruction Skills can use plain Markdown or omit display fields in
YAML frontmatter. Discovery derives a missing name from an opening Markdown
heading or the directory slug and a missing description from the first prose
paragraph or display name. Inferred descriptions are limited to 256 characters.
The directory slug remains the Skill ID, and discovery reads the original file
in place.

The management entries include disabled Skills. `search` and `include_disabled`
continue to filter `skills` and its top-level `total`. Skill enablement comes
from the existing configuration. Omitting `include_management` or setting it to
`false` returns the original list shape.

#### Advisory Skill quality

Each management row includes `quality` with `score_version`, `state`, `score`,
and `suggestions`. Version 1 returns a `rated` integer from 0 to 100 when the
current instructions can be assessed. An `unavailable` assessment carries a
`null` score and an empty suggestion list. Retained and view-only rows use this
state, as do instructions longer than 65,536 Unicode characters.

The static rubric starts at 100 and suggests a use case when the display text
offers no context beyond the title. It also looks for visible steps or prose,
order and verification in multi-part instructions, and direct Markdown links
to published files in the `references/`, `assets/`, and `scripts/` directories. Each suggestion
has a stable `code`, a neutral `message`, and a `location` for the field or
instructions it describes.

The score is informational. Enablement, availability, and activation use their
existing rules.

### Pending Skill reuse drafts

```http
GET /api/v1/skills/reuse-drafts/candidates
```

Host owners can list the review-only instruction Skill drafts already emitted
by Bamboo. Successful responses use `Cache-Control: private, no-store`. The
response has `schema_version: 1` and a `candidates` array. Each candidate
contains its stable `id` and `signature`, `representation` set to
`instruction_skill`, the `distinct_session_count` recorded when the draft
was created, and a `status` of `pending_review`.

Bamboo checks up to 128 quarantine directory entries and returns up to 50
complete candidates in ID order. Each draft file can be up to 128 KiB.
`truncated` indicates that the listing omitted entries or candidates. `unavailable`
counts incomplete or unreadable candidate directories among the entries
checked. A missing quarantine returns an empty list. A listing failure returns
HTTP 503.

The list reads the existing quarantine. Generated instructions, observations,
and local paths stay on the Host. Pending candidates remain outside the
installed Skill list and model discovery.

---

### Health Check

#### Health Check Endpoint

```http
GET /health
```

Simple health check for load balancers and monitoring.

**Response:** `200 OK` (plain text "OK")

**Usage:**

- Load balancer health probes
- Monitoring systems
- Kubernetes liveness/readiness probes

---

### Install the shared MiniLM model

**Settings → Plugins → Local models** manages optional model data on the
Bamboo server. This works without installing a plugin. The server fetches the
[45 MB archive](https://github.com/bigduu/Bamboo-agent/releases/tag/model-minilm-zh-en-v1)
only on request, checks its SHA-256 and verifies both runtime files before
installing about 67 MB under `~/.bamboo/models/minilm-zh-en-v1`. The directory
belongs to the server account, even with a custom session data directory.
An existing offline installation with both matching files is recognized.

- `GET /api/v1/plugins/models/minilm` checks installation or reports progress.
- `POST /api/v1/plugins/models/minilm/install` starts or joins the download,
  retries a failure or repairs a damaged pack. It takes no parameters and
  returns the current state. Poll with GET while downloading.

Both routes use the plugin settings access policy. A response includes
`status` (one of `missing`, `invalid`, `downloading`, `ready`, `failed`),
`received_bytes` and `total_bytes`. On failure, `error` is `network`,
`storage`, `integrity` or `internal`. Installation leaves the recovery and
HTTP inference settings unchanged.

### Share local MiniLM inference

Start one Bamboo HTTP server and give it and trusted clients the same
`BAMBOO_MINILM_KEY` environment value. Generate 32 random bytes per session
and encode them as 64 hex digits. Keep the key out of logs and command
arguments. Without a valid key the endpoint is disabled. Only direct loopback
connections are accepted. The CLI removes the key from its environment before
starting workers. Embedded hosts can pass the key to
`bamboo_server::init_minilm_session` before starting HTTP workers.
Clients use `127.0.0.1` without proxies or redirects.

Install Nova's trimmed 66.9 MB Chinese and English MiniLM pack under `~/.bamboo/models/minilm-zh-en-v1` for
the Bamboo account. The first valid batch loads and verifies `model.onnx`
and `tokenizer.json` once per process. All HTTP workers share this encoder.
The old full vocabulary pack stays separate. Both clients select shared
inference automatically when given the key. For a custom HTTP port, set
`BAMBOO_MINILM_PORT` on both clients to the server's `--port` value.
Use `nova live --window Demo --match --shared --port 9562 安排会议` and
set `BAMBOO_MINILM_PORT=9562` for Jiandu builds with `local-semantic`.
Jiandu must opt into semantic retrieval for each passage index. Both clients
send text to Bamboo and rank the results locally. This endpoint does not call
the configured chat provider or keep a text or vector index.

1. Before each batch send `GET /api/v1/local/minilm` with a fresh random
   64-hex-digit `x-bamboo-minilm-nonce`. Check the response against the
   lowercase hex SHA-256 of the exact model ID below followed by the nonce
   and key (ASCII, no separators). Reject any mismatch before sending text.
2. Only after verification, send `POST /api/v1/local/minilm` with the key in
   `x-bamboo-minilm` and the JSON body below.

```json
{"model":"minilm-l12-v2-e8f8c211-zh-en-106185-int8-384-v1","input":["安排会议","Create Meeting"],"truncate":false}
```

The response contains the same `model` and one normalized 384-dimensional
row in `vectors` per input, in order. For Nova, `truncate=false` permits
1–49 labels of up to 640 UTF-8 bytes each and rejects sequences over 64 tokens.
For Jiandu, `truncate=true` permits 1–8 strings of up to 4096 bytes each and
keeps the first 64 tokens including special tokens. At most four batches
may be running or queued. Additional requests return HTTP 429. Loading or
encoding failures return HTTP 503.

### Patrol attempt limits

The owner-only `POST /api/v1/tickets/patrol/status` read returns a saved
incident under `checkpoint.incident` when one exists. Its `attempts` count
tracks diagnostic attempts. The current Host policy supplies
`diagnostic_attempt_limit`. The separate `escalation.deliveries` count has its
own `escalation.delivery_limit`.

Treat missing limits on older Hosts as unknown. Saved counts can exceed
today's limits. A count alone cannot establish that another attempt will run,
that an escalation arrived, or that the Work recovered.

## Typical Workflow

### 1. Create a Chat Session

```bash
curl -X POST http://localhost:9562/api/v1/chat \
  -H "Content-Type: application/json" \
  -d '{
    "message": "Help me write a Rust function",
    "model": "claude-sonnet-4-6"
  }'
```

The turn starts immediately. The response includes `session_id`, `stream_url`
and the assigned `run_id` when available.

### 2. Subscribe to Events

```javascript
const eventSource = new EventSource('/api/v1/events/{session_id}');
eventSource.onmessage = (event) => {
  const data = JSON.parse(event.data);
  console.log(data);
  if (data.type === 'complete' || data.type === 'error') {
    eventSource.close();
  }
};
```

### 3. Handle Interactive Questions (Optional)

If the agent asks a question:

```bash
# Check for pending question
curl http://localhost:9562/api/v1/sessions/{session_id}/question

# Submit response
curl -X POST http://localhost:9562/api/v1/sessions/{session_id}/respond \
  -H "Content-Type: application/json" \
  -d '{"response": "Use async/await"}'
```

### 4. Stop or Delete (Optional)

```bash
# Stop execution
curl -X POST http://localhost:9562/api/v1/stop/{session_id}

# Delete session
curl -X DELETE http://localhost:9562/api/v1/sessions/{session_id}
```

---

## Error Handling

All endpoints return consistent error responses:

```json
{
  "error": "Error message",
  "session_id": "session-id"  // When applicable
}
```

**Common HTTP Status Codes:**

- `200 OK` - Success
- `201 Created` - Resource created
- `202 Accepted` - Request accepted for processing
- `400 Bad Request` - Invalid request or missing parameters
- `404 Not Found` - Resource not found
- `500 Internal Server Error` - Server error

---

## Event Types

### AgentEvent Types

The `type` field is the snake_case name of the `AgentEvent` variant
(`crates/core/bamboo-agent-core/src/agent/events.rs`). The most common
streaming variants:

| `type` | Description | Fields |
|--------|-------------|--------|
| `token` | Assistant text token | `content` |
| `reasoning_token` | Reasoning/thinking token | `content` |
| `tool_token` | Live output from a running tool | `tool_call_id`, `content` |
| `tool_start` | Tool execution started | `tool_call_id`, `tool_name`, `arguments` |
| `tool_complete` | Tool finished successfully | `tool_call_id`, `result` |
| `tool_error` | Tool failed | `tool_call_id`, `error` |
| `token_budget_updated` | Token usage / budget update | `usage` |
| `complete` | Execution finished | `usage` |
| `cancelled` | Run cancelled by the user | `message` |
| `error` | Execution failed | `message` |

The enum also carries session-, task-, plan-, and sub-agent-lifecycle variants
(e.g. `tool_lifecycle`, `need_clarification`, `task_list_updated`,
`sub_agent_started`, `plan_mode_entered`, `message_appended`); consult
`events.rs` for the exhaustive list and exact field shapes.

---

## Configuration

Bamboo can be configured via command-line flags or environment variables:

```bash
bamboo serve --port 9562 --data-dir ~/.local/share/bamboo
```

**Environment Variables:**

- `BAMBOO_PORT` - Server port (default: 9562)
- `BAMBOO_DATA_DIR` - Data directory
- `BAMBOO_BIND` - Bind address (default: 127.0.0.1)
- `BAMBOO_WORKSPACE_ROOT` - Root directory for session workspaces that have no
  explicit path (default: `<data-dir>/workspaces`). A session with no
  configured/explicit workspace gets `<workspace-root>/<session-id>` instead
  of the server process's working directory.
- `BAMBOO_WORKSPACE_CONFINE` - Set to `1`/`true` to require every explicit
  workspace path to be canonicalized and confined under
  `BAMBOO_WORKSPACE_ROOT` (escapes via `..`, a symlink, or an absolute path
  elsewhere are relocated under the root instead of honored as-is). Off by
  default for local single-user use, where pointing bamboo at an existing
  project directory anywhere on disk must keep working; implicitly enabled
  when `BAMBOO_WORKSPACE_ROOT` is set explicitly. Intended for orchestrated /
  multi-tenant deployments that want "one folder = one tenant's entire state".

### Runtime Config Patching (`POST /v1/bamboo/config`)

The live `config.json` (providers, subagents, notifications, MCP servers,
bamboo-connect platforms, ...) is updated with a partial JSON PATCH — you
only send the fields you want to change. Two rules:

- **An omitted key leaves the existing value unchanged.** This is
  unconditional back-compat: a patch that doesn't mention a field never
  touches it.
- **An explicit JSON `null` deletes that field**, opt-in per value
  ([RFC 7386](https://www.rfc-editor.org/rfc/rfc7386) JSON Merge Patch
  semantics). What "deleted" means depends on what's there:
  - an optional field (e.g. `subagents.claude_code_binary`) → cleared back
    to unset.
  - a whole object subtree (e.g. `notifications: null`) → reset to defaults.
  - one entry of a dynamic map (e.g. `provider_instances: {"<id>": null}`,
    `mcpServers: {"<name>": null}`) → that one entry removed, siblings
    untouched.
  - a whole array (e.g. `connect.platforms: null`) → emptied. A `null`
    *inside* an array element is never a delete marker — arrays are always
    replaced wholesale, not merged element-by-element.

  Secret fields (`api_key`, `token`, `device_key`, `app_secret`) treat
  `null` as an explicit clear, equivalent to sending `""` — both are
  distinct from a masked placeholder (`****...****`, which means "keep the
  existing secret").

  Choose your blast radius by choosing which level you null out: nulling a
  single leaf (`providers.openai.api_key: null`) clears just that field;
  nulling an enclosing object (`providers.openai: null`) wipes the whole
  provider's config.

See `bamboo_config::patch::deep_merge_json`'s doc comment for the full
semantics table and the precedence rules against masked-placeholder
resolution.

### Recover a provider create

`GET /v1/bamboo/settings/provider-instances` advertises `provider_create_operation_v1: true`
when the Host supports durable provider create operations. An owner can supply a UUID in
`operation_id` when posting to the same endpoint. The initial create returns `201`.
Replaying the same payload with that UUID returns `200` and the same provider ID. A different payload
under the same UUID returns `409`. If the provider has since been deleted, the replay returns
`410`.

An owner can check a lost response with
`GET /v1/bamboo/settings/provider-instances/operations/{operation_id}`. A committed operation
returns `{"instance_id":"…","present":true}`. A value of `present: false` indicates the provider
was removed. A `null` result means the Host has no committed receipt at the time of
the read. Retry the original payload with the same operation ID if the write is still needed.

### Work review in Config Share

Add `work_review` to `selection.scenarios` in
`POST /api/v1/bamboo/config/share/export` to include the saved Work review
model. Use the existing preview and apply steps to confirm the destination
provider account. An explicit `reasoning_effort` of `"none"` is preserved.

Bundles retain the `BAMBOO-SHARE:1:` format. A bundle containing `work_review`
requires an updated reader. Earlier Bamboo readers reject that scenario.
Bundles using the previous scenario set remain compatible with earlier
readers. Importing a bundle that omits `work_review` preserves the destination's
saved Work review model.

---

## Architecture

Bamboo follows a session-based architecture with unified server implementation:

1. **Session**: Contains conversation history and state
2. **Agent Loop**: Processes messages and executes tools
3. **LLM Provider**: Communicates with AI model APIs (OpenAI, Anthropic, Gemini)
4. **Tool Executor**: Runs built-in tools (read, write, execute, etc.)
5. **Event Broadcaster**: Streams real-time events via Server-Sent Events
6. **Unified Server**: Single HTTP server with explicit routing (~120 routes)

### Server Architecture

- **`bamboo-server` crate**: Unified HTTP server with explicit routing
- **Explicit routing**: All routes registered in `crates/bamboo-server/src/routes/`
- **Direct provider access**: No HTTP callbacks to self (eliminates proxy pattern)
- **Handler organization** (`crates/bamboo-server/src/handlers/`):
  - Core agent handlers in `handlers/agent/` (chat, execute, events, stop, history, respond, etc.)
  - Provider handlers in `handlers/` (openai/, anthropic/, gemini/, agent_api.rs)
  - Feature handlers in `handlers/` (settings/, tools/, workspace/, skill/, command/)

---

## License

MIT License

---

## Support

- GitHub Issues: https://github.com/bigduu/Bamboo-agent/issues
- Documentation: https://docs.rs/bamboo-agent
