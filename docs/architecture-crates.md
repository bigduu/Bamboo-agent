# Bamboo Crate Architecture

Layered Cargo workspace. Dependencies point **downward only** — no cycles.
The HTTP server is a thin top layer; the agent loop and use-cases live in
`bamboo-engine`; ports invert the dependency between generic tools and the
server's `AppState`.

## 1. Crate dependency layers

```mermaid
flowchart TD
    subgraph APP["Application / HTTP"]
        SERVER["bamboo-server<br/>handlers · routes · AppState<br/>adapters · schedule_app"]
    end

    subgraph TOOLS["Generic tools (subsystem-independent)"]
        STOOLS["bamboo-server-tools<br/>memory · session_inspector · skill_runtime<br/>compact · overlay · sub_agent · ToolSurfaceFactory"]
    end

    subgraph ENGINE["Engine"]
        ENG["bamboo-engine<br/>runtime (agent loop) · session_app (use-cases)<br/>ports: ChildSessionPort · SubagentResolutionPort"]
    end

    subgraph CAP["Capability crates"]
        MEM["bamboo-memory"]
        TLS["bamboo-tools"]
        HOOKS["bamboo-hooks<br/>registry · matching · handler runtimes"]
        SK["bamboo-skills"]
        MCP["bamboo-mcp"]
        PERM["bamboo-permission"]
        MET["bamboo-metrics"]
        CMP["bamboo-compression"]
    end

    subgraph CORE["Core / Infrastructure"]
        AC["bamboo-agent-core<br/>Tool · ToolExecutor · ToolExecutionContext<br/>Session · Storage · AgentEvent"]
        INFRA["bamboo-infrastructure<br/>Config · SessionStoreV2 · ProviderRegistry"]
        LLM["bamboo-llm"]
        CFG["bamboo-config"]
    end

    subgraph FND["Foundation"]
        DOM["bamboo-domain<br/>core types · schedule model · subagent registry"]
    end

    SERVER --> STOOLS
    SERVER --> ENG
    STOOLS --> ENG
    STOOLS --> AC
    ENG --> MEM
    ENG --> TLS
    ENG --> HOOKS
    ENG --> SK
    ENG --> MCP
    ENG --> AC
    ENG --> INFRA
    MEM --> AC
    TLS --> AC
    HOOKS --> AC
    HOOKS --> INFRA
    PERM --> INFRA
    AC --> DOM
    INFRA --> DOM
    INFRA --> LLM
    LLM --> CFG
    LLM --> DOM

    classDef new fill:#1f6f43,stroke:#39d98a,color:#fff;
    classDef port fill:#1e4d8c,stroke:#5aa9ff,color:#fff;
    class STOOLS new;
    class ENG port;
```

- **`bamboo-server-tools`** (green) — extracted in L1. Holds tools that are
  generic agent capabilities. Depends only on lower crates, never on
  `bamboo-server`/`AppState`.
- **`bamboo-engine`** (blue) — owns the agent loop **and** the port traits that
  let generic tools reach server runtime state without depending on the server.
- **`bamboo-hooks`** — owns lifecycle registration, matcher evaluation,
  deterministic dispatch, command execution, and external script runtime
  selection. The engine owns lifecycle seams and applies returned control or
  context effects.

## 2. The port pattern (dependency inversion)

How a generic tool (`SubAgentTool`) reaches `AppState`-bound runtime state
without depending on `bamboo-server`, and why the scheduler tool stays inside
its subsystem instead.

```mermaid
flowchart LR
    subgraph STOOLS["bamboo-server-tools"]
        SUBAGENT["SubAgentTool<br/>holds Arc&lt;dyn Port&gt;"]
        GENERIC["memory · skills · compact<br/>overlay · session_inspector"]
    end

    subgraph ENGINE["bamboo-engine"]
        PORTS["ChildSessionPort<br/>SubagentResolutionPort<br/>(trait definitions)"]
    end

    subgraph SERVER["bamboo-server (composition root)"]
        AS["AppState<br/>sessions · runners · stores<br/>event senders · config"]
        ADAPTER["ChildSessionAdapter<br/>impl both ports"]
        FACTORY["ToolSurfaceFactory<br/>bundles tools into executors"]
        subgraph SA["schedule_app (self-contained vertical slice)"]
            CORE2["trigger · store · manager · session_factory"]
            SCHEDTOOL["scheduler_tool<br/>facade over this subsystem"]
        end
    end

    SUBAGENT -- depends on --> PORTS
    ADAPTER -- implements --> PORTS
    AS -- builds + holds --> ADAPTER
    ADAPTER -. injected as Arc&lt;dyn Port&gt; .-> SUBAGENT
    FACTORY --> SUBAGENT
    FACTORY --> GENERIC
    FACTORY --> SCHEDTOOL
    SCHEDTOOL --> CORE2

    classDef port fill:#1e4d8c,stroke:#5aa9ff,color:#fff;
    classDef glue fill:#6b3fa0,stroke:#b794f6,color:#fff;
    class PORTS port;
    class ADAPTER,FACTORY glue;
```

**Reading it:**

- The dependency edge `SubAgentTool → AppState` is gone. It now points
  `SubAgentTool → Port` (engine), and `Adapter → Port` (server). The arrow was
  *inverted*: the tool and the server both depend on the engine-owned trait.
- `ChildSessionAdapter` (purple) is the only place the `AppState` runtime state
  is bound. It implements `ChildSessionPort` (session lifecycle: load/save/run/
  cancel + parent-wait + active children) and `SubagentResolutionPort`
  (subagent_type → model / metadata / prompt).
- `ToolSurfaceFactory` is the composition root that assembles the per-surface
  tool executors the agent runtime uses (Base / Child / WithTask / Root).
- **`scheduler_tool`** stays *inside* `schedule_app`: it is a facade over that
  subsystem (its args embed schedule-domain types; it returns schedule DTOs),
  not a subsystem-independent capability. Keeping it co-located preserves
  cohesion and makes `schedule_app` a clean slice ready to become its own crate.

## Child wait ownership

- **Engine** decides the lease on runner-created waits and what the watchdog
  should do with an observed wait. Keep that policy in the owning use case,
  rather than adding another shared trait or a published crate.
- **Domain** defines the durable wait and expiry receipt, and permits a caller
  to supply the deadline explicitly. Its historical six-hour constructor stays
  available to existing callers, including the Storage registration path.
- **Storage** remains authoritative for the commit. It revalidates the
  observed wait, deadline, generation and activation under the existing
  locks. An Engine watchdog decision is not permission to skip these checks.

A sealed partial result from a tracked Child in an All wait leaves the wait
armed. A live Parent runner bound to that Session lifetime can consume the
result on its next provider turn. A suspended Parent still wakes through the
durable Inbox. Results can include up to eight observed unfinished direct
Child IDs, so the Parent can use a particular result, correct a specific Child
or continue independent work. Clearing the wait, recording a Guardian verdict
and finalizing the owner retain the successor boundary. Replays retain the
original envelope and cannot reopen that boundary.

## 3. What L1 changed

| | Before | After |
|---|---|---|
| Generic tools (memory, skills, compact, overlay, session_inspector) | `bamboo-server::server_tools` | `bamboo-server-tools` crate |
| `SubAgentTool` | held concrete `Arc<ChildSessionAdapter>` | holds `Arc<dyn ChildSessionPort>` + `Arc<dyn SubagentResolutionPort>`; lives in `bamboo-server-tools` |
| Ports | none | `ChildSessionPort` (extended) + `SubagentResolutionPort` in `bamboo-engine` |
| Scheduler tool | `bamboo-server::tools::schedule_tasks` | `bamboo-server::schedule_app::scheduler_tool` (with its subsystem) |
| `bamboo-server/src` | 49,465 LOC | 45,488 LOC |

Future moves this sets up: **L2** sink handler orchestration into
`engine::session_app` use-cases; **L5** lift the whole `schedule_app` slice
(incl. its tool) into a `bamboo-schedule` crate.

### Project Manager independent Session creation

A Project Manager's `project_manager_work.create_session` uses the current
Project's working directory. The Host resolves the canonical Manager binding
and does not accept a model-supplied Project, directory, permission mode,
or Ticket. It starts a Standard ordinary Root with default permissions and
reuses the same durable Root creation claim, account event, and first-input
Inbox admission as the other independent creation paths. The operation UUID
and complete payload must be reused after an uncertain result. Existing
Ticket dispatch (`start`) and Session discovery/history remain separate.

SessionStore checks the caller and reserved Root under its canonical locks.
The Host reads the canonical manifest under a separate Project admission fence.
Storage retains that fence through the physical job without depending on the
Projects crate or minting a generic Host grant. Project readers can keep using
their existing lock; competing manifest writers fail with a retryable result
instead of blocking on an async Session commit. The fence is not held while
resolving paths, refreshing prompts, or activating the worker.

### Continuing independent Project Workers

The Project Manager can use `project_manager_work` to coordinate up to eight
existing Workers per call. Use `inspect_sessions` with the selected
`session_ids` for an ordered progress check. Each accessible row includes a
bounded excerpt of the latest visible message. The message may predate the
current run. Use `read_session` for more dialogue and verify the actual
deliverable separately.

`list_sessions`, `inspect_sessions` and `read_session` return a
`followup_ref` for an eligible independent Worker. An unavailable Worker has
a blocker instead. A newly created Worker must checkpoint its first input
before it accepts followups. For `first_input_pending`, check the original
creation receipt and use the unchanged `create_session` request and operation
ID to retry if delivery or activation is uncertain. The Manager can send
different instructions to eligible Workers in one call.

```json
{
  "action": "followup_sessions",
  "instructions": [
    {
      "session_id": "<first Worker ID>",
      "target_ref": "<first Worker followup_ref>",
      "operation_id": "0e0ee7d5-73f2-467b-b1b0-42b869136810",
      "message": "Continue the API checks from your previous report."
    },
    {
      "session_id": "<second Worker ID>",
      "target_ref": "<second Worker followup_ref>",
      "expected_run_id": "<second Worker running_run_id>",
      "operation_id": "487ea38c-94b0-4f97-b708-d01386c9cc36",
      "message": "Use the corrected fixture for this run."
    }
  ]
}
```

A conversation followup can activate the same Session. A correction with
`expected_run_id` requires that exact active run and cannot start a successor.
Both use attributed peer text with the Worker's existing permissions. The
Host checks the active Manager binding, Project workspace, Worker origin and
observed conversation under the final Inbox guards. Refresh the selection
when a Worker enters or exits Plan mode. Progress within the same plan does
not invalidate the selection. Human questions, tracked Work, user chats,
other Projects and Plan-mode mutations remain out of scope.

The permission gate evaluates one batch request before publishing any item.
Peer send and legacy followup restrictions apply to every valid target.
Run-bound corrections also honor peer steering restrictions. A Deny blocks
the batch and an Ask requires approval for the original call. Queued and
claimed interactive input blocks new Manager instructions. An exact retry
can still recover a committed receipt while the Worker awaits a human answer
or after the selection becomes stale. Retrieval requires current authority
and a match on the original operation, message, intent and Worker lifetime.
A stale selection cannot publish new input or reactivate the Worker.
A receipt marked `pending_activation_deferred` remains queued until the block
clears. Keep its original UUID when retrying.

After authorization, inspect `results` by index. A failed entry leaves independent entries free to
proceed. Duplicate Session IDs in the same batch are rejected. For an unknown
outcome or `activation_retry_required`, retry just that instruction with all
fields unchanged, including its UUID. An admitted message has a durable Inbox
receipt. Consumption and successful task completion require separate evidence.

### Orchestration V2

#### Worker progress and explicit waits

The executing Manager records up to 64 independent Worker observations in its
Session checkpoint. Each record identifies the last admitted instruction for
one Worker. A new instruction supersedes that Worker's previous observation.
When the set fills, the Host reclaims a delivered result first. If every
slot is still pending, the tool result names the uncovered Workers in
`observation_limit.inspect_sessions_required`. Inspect those Workers
explicitly. Their admitted instructions remain valid.

A Worker event schedules a new read. At startup the Host rebuilds the
schedule from Project bindings and Session checkpoints. Before publishing to
the Manager's Inbox it checks the current Project, both Session lifetimes, the
original admission and the user gates. Distinct results retain separate Inbox
addresses even when they start one Manager turn. Use `inspect_sessions` to
review outcomes and route outstanding input to the authorized user.

Use `SubAgent.wait` for an explicit barrier. Its `until` plan can observe any,
all or a quorum of the listed conditions before a deadline. Only one
condition suspension owns the next turn. Local events can wake the observer
while a forge request is outstanding. New checkpoints use
`waiting_for_conditions`. Recovery also reads the legacy empty shell wait
when it contains a condition plan. Real shell waits retain their own handles.

#### Independent PR commitments

For each PR, use a delivery plan with an existing Session task ID. One task
can own several PRs. The optional `checkout` selects a relative Git checkout
inside the workspace. Omit it for the workspace root.

```json
{
  "intent": "wait",
  "until": {
    "delivery": true,
    "delivery_task": "release",
    "repository": "example/app",
    "checkout": "app",
    "head": "0123456789abcdef0123456789abcdef01234567",
    "base": "dev",
    "mode": "all",
    "deadline_ms": 60000,
    "conditions": [
      { "kind": "ci_passed", "target": "42" },
      { "kind": "review_passed", "target": "42" }
    ]
  }
}
```

The Host retains up to 16 task-scoped plans alongside the older single
delivery plan. Replacing a head on the same task, repository, PR and base
preserves the required checks and invalidates the prior evidence. Each
result expires after 15 minutes. Reading progress rechecks the task and local
Git binding. For old receipts, start another wait to refresh remote evidence.
Delivery checks confer no merge authority.

#### Adapting a Task plan

Start with the requested outcome and constraints. The model can choose the
steps, split work among authorized agents and change its approach as facts
arrive. An existing workflow can help when it fits the request. A workflow
and a code review platform are both optional.

Use `parentId` to group steps and `dependsOn` to describe prerequisites.
The group’s prerequisites apply to each child. A downstream step waits for
the group and its children to finish. A successful tool call contributes a
record. Repeating that call never completes the Task. The Host uses the same
graph for local execution, Parent guidance, condition waits and inspection.

An ordinary Task plan can change incrementally. For example, the model may
discover a limit while preparing an export and choose smaller batches.

```json
{
  "replan": {
    "expected_version": 5,
    "reason": "The export exceeds the size limit",
    "changes": [
      {"id": "export", "approach": "Stream smaller batches", "dependsOn": ["space"]},
      {"id": "space", "content": "Check available space", "priority": "high"}
    ]
  }
}
```

An omitted field retains its previous value. An empty `parentId` detaches
a step. The approach uses the Task’s active phrasing and leaves the original
outcome, evidence, acceptance criteria and per-task commitments intact.
To revise a step, leave it pending or blocked. Refresh a stale version
before retrying. A plan with registered delivery commitments requires
incremental edits. A full rewrite must also retain any unfinished task
with criteria and preserve its outcome and required checks. A Ticket
Worker's private plan keeps its own writer.

For the current session, `GET /sessions/{id}/orchestration` includes a
bounded `process_v1` projection of up to 32 steps. On explicit request,
`?review_outline=true` adds a review-only outline for complete, valid
graphs that fit the limit. The outline renumbers all links and contains
only phases, structure and counts of criteria to define. Reviewing it
creates no Skill, Workflow Run, authorization or evidence.

When a session has a readable Guardian record, this response includes
`guardian_review_v1`. Its `phase` describes the current review pass.
`last_verdict` and `last_finding_count` describe the last recorded pass,
which may concern earlier work. Both are null until a verdict is recorded.
The response omits reviewer text and child identifiers. The review count
is cumulative for the session. Without an enabled saved configuration,
`max_reviews` and `budget_exhausted` are null.

An exhausted budget can end the run with a rejected review. Read
`delivery_status` and `delivery_targets` separately for the current
requirements and missing evidence. The review cannot authorize a merge,
accept a Ticket or schedule a new run through this endpoint.

#### Independent delivery observations

A named check can observe a non-interactive command already running in
the same writable Root. Use the actual handle returned by `exec_command`.

```json
{
  "intent": "wait",
  "until": {
    "delivery": true, "delivery_task": "export", "deadline_ms": 90000,
    "delivery_v3": {
      "id": "integrity", "revision": 1, "background": true,
      "source": {"provider": "host"}
    },
    "conditions": [{"kind": "process_succeeded", "target": "owned-process-handle"}]
  }
}
```

Only a successful exit proves this condition. The observer never runs
commands or reads their output. Business interpretation remains with the
model. Keep any separate acceptance requirements explicit. Task completion
alone cannot verify delivery. After a failure or expiry, the next revision
can bind the same named check to a fresh handle. A stale notice cannot
satisfy the new revision. On restart, a missing process remains unverified.
A recorded success stays valid for the normal receipt lifetime.

A writable Root can use the existing `SubAgent` wait tool to observe
one requirement in the background. This returns control to the parent.
Apply `delivery_v3` to a task in this Session. Use distinct IDs for each
requirement. Replaying the same revision is idempotent. Advance the revision
by one to recheck a new commit or attach the first change number. Earlier
obligations stay required. A changed task or a reset invalidates the binding.
Older writers reject an unfamiliar request in the target set.

```json
{
  "intent": "wait",
  "until": {
    "delivery": true, "delivery_task": "release", "deadline_ms": 600000,
    "delivery_v3": {
      "id": "mobile", "revision": 1, "background": true,
      "source": {"provider": "gitlab", "instance": "gitlab.com", "project_id": 73}
    },
    "repository": "example/mobile/app", "checkout": "app",
    "head": "0123456789abcdef0123456789abcdef01234567", "base": "dev",
    "conditions": [
      {"kind": "checks_passed", "target": "38"},
      {"kind": "change_merged", "target": "38"}
    ]
  }
}
```

Use the target project IID for MR !38. A fork adds `fork` with its own
`project_id` and `repository` under `source`. The checkout must match that
source. To reserve a change, use `unbound` as each target, omit `head` and
supply both number and commit on the next revision. Use `{"provider":"github"}`
and a two-component repository for GitHub. The shared names `change_created`,
`checks_passed` and `change_merged` serialize as the existing `pr_created`,
`ci_passed` and `pr_merged` predicates. An Issue has its own `issue_closed`
requirement. A deployment uses `deployment_succeeded`, an exact deployment ID,
`environment_id` in the GitLab source and an exact commit without `base`.
The receipt reports a historical deployment with the job and finish time
when available. It cannot establish the current version of an environment.
If `source.artifact_sha256` is required, a successful job alone leaves
the requirement open with `artifact_digest_unproven`. The standard
deployment response does not attest to the digest of the deployed binary.

The GitLab adapter is opt-in. Set `BAMBOO_GITLAB_DELIVERY_CONFIG` in the
Host process to an absolute path to a private operator-owned JSON file
outside workspaces. On Unix use mode 0600. List allowed instances and
projects explicitly. Use a separate read-only `token` per instance if
authentication is needed. The example permits public reads only.

```json
{
  "gitlab.com": {"projects": {"73": "example/mobile/app"}},
  "git.example:8443/lab": {"projects": {"73": "example/mobile/app", "74": "example/fork"}}
}
```

Only HTTPS API reads under that instance are allowed. Redirects are disabled.
Bamboo requires an exact source pipeline and a complete, nonempty page of
successful jobs (fewer than 100). Synthetic merge commits and missing jobs
cannot establish passing checks. GitLab approval rules can indicate pending
review. Rule totals alone cannot fulfill `review_passed` for a specific
commit. The Inspector explains this limitation. No automatic merge, approval
or deployment is involved.

For scoped Ticket delivery omit repository, checkout, head and base. Set the
condition target to the Ticket ID and specify a source such as
`{"provider":"ticket","submission":"current-submission-id"}`. Use
`ticket_accepted` for an acceptance requirement. `artifact_verified` additionally
requires the managed file SHA-256 in `source.sha256`. `report_passed` requires
the owner-verified digest plus `source.report` with an exact `head` and a list
of required test names in `tests`. The managed JSON file must be at most
1 MiB, for example `{"head":"0123456789abcdef0123456789abcdef01234567","tests":[{"name":"login","passed":true}]}`.
Every listed result must pass and each required name must appear exactly once.
The ledger retains exclusive authority over acceptance.

Background observers use the Session index only for discovery. A change in
partial results can update an idle Inspector without waking the parent or
moving the original deadline. Each result
is fenced by the Session lifetime, task and exact revision before Inbox
admission is applied. The observer stops at the deadline without removing
the obligation. Reading the Inspector never contacts a forge. For a completed
idle Session the Host can provide an opaque `delivery_refresh_v3` reference.
Send only that reference to `POST /sessions/{session_id}/orchestration/recheck`
to request one observation. The Host compares the reference again under
the Session lock before saving. Stale requests must refresh the snapshot.

#### Ticket actions

The Inspector reads `scoped_actions_v2.items` on the selected Manager's
orchestration snapshot. The Project board reads `scoped_actions_v2` keyed by
Ticket ID. Each entry names the responsible role, availability and reason.
Navigation references expire after two minutes. Re-read the live snapshot
and compare the Project, Session lifetime, target and reference before
opening the selected Worker or Ticket. The Host checks authority again
on each command. Existing owner actions continue to carry the selected
Ticket revision and authority epoch.

Manager, owner, Project scan and Ready scheduling share admission and
receipt checks in `bamboo-orchestration`. Each initiator retains its own
scope and limits. Context adoption, readiness and start publish in one
Ticket transaction. On an uncertain outcome, recover with the original
operation ID and command.

### Adding an external agent

Use an `externalAgents` profile and select it by role in `subagentRouting`.
A compatible agent with a JSON-RPC Agent Card uses `a2a_jsonrpc`. A trusted
stdio coding program can use the opt-in ACP client described in the
[configuration reference](config-reference.md#opt-in-acp-coding-agents).
Leave the built-in Child default in place for other roles.

When adding a protocol, implement the engine's `ExternalChildRunner` contract
and test success, refusal, cancellation, permissions and session continuity.
Keep model-specific transforms in the provider layer. Existing worker executor
variants are a compatibility contract with deployed processes. Their
configuration mapping belongs in `external_agents/actor_executor.rs`.
The CI policy tests check the wire variants and the location of executor
dispatch. Run them from the workspace root with
`node --test scripts/ci-policy.test.cjs`.
