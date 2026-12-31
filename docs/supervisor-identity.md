# Trusted default Supervisor identity

Bamboo provides a trusted host/SDK service for one stable Supervisor Root in
each local data domain. It establishes identity and manages explicitly scoped
links to independent Ordinary Roots. Each management command retains its own
trusted admission checks; identity and a visible tool definition are not a grant.

```rust,no_run
use bamboo_sdk::Agent;

async fn supervisor(agent: &Agent) -> std::io::Result<()> {
    let identity = agent.supervisor_sessions()
        .get_or_create_default("configured-model")
        .await?;
    println!("{} {}", identity.session_id, identity.incarnation_id);
    Ok(())
}
```

Hosts can also construct `SupervisorSessionService::new(agent.storage().clone())`.
Both entry points use the same canonical Storage port. Bootstrap does not call
the model, launch an agent, inherit the SDK's Project/workspace, or replace a
Session cache entry. `initial_model` is used on first creation only; repeat calls
preserve the existing model, history and other context.

The receipt contains only `session_id`, `incarnation_id` and `created`. Keep the
incarnation with the ID: explicitly deleting and recreating the default Root
produces a new incarnation. A receipt is an observation, not a transferable
grant to inspect or control another Session.
Root deletion also retains [canonical lifetime revocation evidence](root-session-lifetimes.md),
so ordinary full/runtime snapshots cannot restore a deleted Root while its ID
is absent. Trusted Supervisor bootstrap publishes a fresh birth after deletion.

`Session.authority_identity` is a typed `Ordinary` or
`Supervisor { incarnation_id }` value, separate from Root/Child kind and raw
metadata. Old serialized sessions default to Ordinary. Normal create, Chat,
metadata PATCH and all Child constructors do not assign authority. Copies are
Ordinary Roots; workers, residents, Guardians and nested children remain Ordinary.

The reserved ID is `bamboo-default-supervisor`; possession of this string is
not authority. If an ordinary Session already occupies it, bootstrap returns an
explicit conflict and preserves that Session. The host must resolve that
conflict through its normal Session management policy; bootstrap never promotes
or deletes the existing conversation.

Cold bootstrap also checks canonical child placements on disk, so a missing or
stale index cannot make an occupied child ID available. This scans Root directories
only when no default Supervisor Root exists; ordinary repeat calls avoid the scan.

The V2 implementation publishes a complete `session.json`/`runtime.json` pair
through one staged-directory publication. Existing lifecycle, Task and per-Session
cross-process locks serialize it with ordinary writers. The session index remains
rebuildable; a complete published identity can repair its missing index entry.
There is no second identity registry, singleton pointer or recovery journal.

`Storage::load_root_authority` is the strict Root control-plane port. It returns
no messages and must never be used to replace a full conversation in a cache.
Absent and damaged published state are distinct: missing/corrupt/mismatched
Supervisor authority fails closed, including during repair and writeback. It
does not recover authority from an older `session.json` when the runtime sidecar
is unavailable. Pair validation still reads the canonical main file's bytes;
the control-plane return type does not promise partial or constant-size disk I/O.
Ordinary sessions outside the reserved Root keep their existing compatibility
reads. Unsupported Storage implementations return
`ErrorKind::Unsupported` for identity and management ports, without ordinary
load/save fallback.

Merge/save adopts durable identity into an Ordinary snapshot of the same Root
(matching creation time) before committing; it does not rebind a different Root.
The final full/runtime writer rejects mismatching identities with a typed
`SessionAuthorityConflict`; it never silently substitutes identity in an internal
copy. This also rejects an explicit different Supervisor incarnation, so a
snapshot from a deleted incarnation cannot overwrite a recreated Root. If
bootstrap wins a concurrent first save, that stale save fails without publishing
its rejected identity to a cache. Unrelated I/O failures keep their existing
runtime publication behavior. Task writes, migration, clear, copy and recovery
must respect the same authority integrity boundary.

## Personal Bot

New default Supervisor conversations start with the title **Personal Bot**.
Opening an existing one preserves its title, history, model and identity.
Changing a title or choosing Ultra never grants Supervisor access.

In either mode, ask questions, draft a message or check the personal Ledger
in this conversation. For example, “I’m waiting for Lin’s quote. Remind me
tomorrow at 10 am Shanghai time to follow up. Draft a message for me to review.”
The assistant can record who you are waiting for and schedule a single
reminder. It does not watch for replies or send the draft. Share personal
details with a worker only when the user authorizes that handoff.

When the server offers `personal_ledger`, the trusted default Supervisor can
read the global personal agenda and manage single-occurrence to-dos.
Project records stay in their own scope. The assistant can create, complete
or cancel a to-do and move a reminder without changing its deadline. For
other edits such as changing the due date, open the [Ledger](guides/API.md#ledger-todos).
Saving a to-do and scheduling its reminder are separate outcomes. A scheduled
reminder still depends on the running service and notification setup.

These items use the existing global Ledger. They are visible in the Ledger
view and to other sessions with global Ledger access. Enabling
`memory.ledger_agenda_injection` can also add personal titles to session
context. Keep sensitive details out of titles you want to share selectively.

This tool does not expose the general scheduler, direct Jiandu memory access,
shell commands or external messaging. See the [embedded manual](../crates/infra/bamboo-skills/assets/bamboo-manual/references/work.md)
for the supported actions and how to interpret their receipts.

### Briefs and follow-ups

Open **Briefs & follow-ups** from Personal Bot or the menu beside its title.
You can enable either daily briefing, choose the time zone, and set quiet
hours. A briefing summarizes up to 16 open personal items, including due dates
and people you are waiting for. It omits project records and note bodies.

For a continuing goal, ask “Watch the Windows acceptance ticket. Tell me if
it needs my input or when it's ready to review.” The assistant can use
`personal_followup` to propose a goal. Review the source in the panel and
choose **Allow and start**. You can also create it there directly.

| Source | What the configured model can use |
| --- | --- |
| Personal agenda | A bounded summary of confirmed, open global Ledger items |
| One Work ticket | Its title, status, blockers, open questions and approval counts, dependencies and acceptance evidence summary |
| Updates you provide | Up to four recent updates for this goal, newest first, within the input size limit. No mailbox login or automatic email access |

Each check includes the goal and its most recent report. The model has no
tools for these checks. It can stay silent, report progress, identify a
blocker or finish monitoring. Finishing leaves the underlying item unchanged.
An update in the panel cannot approve work, send a message, start a worker
or add a schedule. Reports stay in the panel. In other chats the interface
can show counts without personal text.

The model selects a delay of 5 minutes to 6 hours. A material change or an
approaching deadline can bring a check forward. The host enforces quiet
hours, a seven-day lifetime per goal, and a rolling 24-hour budget of 48
model attempts, with two reserved for briefings. Repeated failures stop an
individual check. You can review the cause and resume or remove the goal.

**Quitting Bamboo stops checks.** No background service is installed.
When using Bodhi's bundled Bamboo, quitting Bodhi stops its sidecar.
Closing a tab connected to a separate server leaves that server running.
After relaunch the owner must choose **Resume checks**. Missed briefings
are skipped. Individually paused goals and unconfirmed proposals stay idle.
Existing Ledger reminders and ordinary Schedules keep their own behavior.

The local data directory keeps settings, current goals, up to 16 recently
completed or expired goals and up to 32 reports. History follows the time
monitoring ended. When an old goal leaves history its reports leave too.
Raw progress updates are held in process memory. A report may summarize
an update. Removing a goal deletes its reports without changing the original
task. See the [owner API](guides/API.md#personal-follow-ups).

### Project Manager goals

A Project Manager follows one current goal for its own active project. In
**Project goal**, describe the result and how you will verify it. Choose up
to 12 Tickets or leave the list empty for the whole board, including future
Tickets. The whole board excludes archived Work and cancelled Work once its
execution has settled. A cancelled Ticket you explicitly selected still
needs attention. Whole-board checks also cover outstanding instructions
the Manager gave independent Workers. A chat proposal waits for your
confirmation. Enabling a goal establishes the Personal Bot identity if you
have never opened it. This step starts no conversation.

- **Observe** checks progress. Each private request uses the Manager's
  configured model, the goal and acceptance criteria, the last plan and
  progress, and a bounded summary of Ticket states and Worker outcomes.
  Bamboo omits raw dialogue, worktree paths and Ticket bodies. The model
  has no tools in this request.
- **Manage** adds permission to start one eligible Ready Ticket per check.
  Dependency completion can make a Ticket eligible. One return to Ready can
  qualify for rework after the previous attempt settles. A new dispatch
  still requires current project membership, the selected revision, an
  eligible isolated worktree, capacity and normal Work policy. A Manager
  cannot use this permission to change the scope, approve, reject or accept.
- **Project reports** in Personal Bot collects updates, dispatch receipts and
  requests for help. The Manager's assessment is shown alongside counts
  taken from the board. Check the original Ticket before making a decision.
  Reports do not start a conversation or send a message outside Bamboo.
- **Confirm outcome** ends a goal after you check the result. An empty board and a
  submission alone cannot establish completion. Bamboo requires currently
  accepted evidence across the selected scope and checks it again before
  recording your confirmation. Resume to reassess a changed result.

The model suggests a reason and a delay of 5 minutes to 6 hours. Relevant
changes may bring a check forward after the cooldown. While a Ticket waits
for your decision, the Manager can report the blocker and watch for changed
evidence without scheduled model calls. Accepting or returning the submission
can trigger a fresh check within the existing grant. Each authorization
lasts up to 30 days. The Host limits attempts to 24 per project and 96 across
projects in a rolling 24 hours. Unchanged work that still needs progress for
two hours is raised for review at a check. Three consecutive provider or
resource failures suspend the goal. Reports are kept locally, up to 32 per
project and 128 in total.

**Pause project** suspends checks, the separate project scan and automatic
Manager wakeups. You can still chat with the Manager. Pausing a goal alone
leaves other project activity alone. Neither operation cancels already
dispatched Workers. Stopping a proposal discards it without running it.

Quitting the Bamboo Host ends proactive checks. During a desktop update,
personal and project checks stop as soon as the Host commits the handoff.
Preparing or aborting the update leaves those checks enabled. Closing a browser
tab leaves a separate server running. On restart choose **Resume project** for each
project you want to continue. Individually paused goals and disabled scans
remain inactive. Time offline does not count toward the stall threshold.

On a standalone `bamboo serve` Host you can also use the owner API to allow
read-only checks to resume until a deadline. The permission belongs to the
current project goal. The Host verifies the Manager, owner, work and remaining
budget before a check. It keeps dispatch, scans and queued Manager messages
on hold. You can inspect the last check and revoke automatic monitoring from
another paired device. A project pause takes precedence.
The [owner API](guides/API.md#project-manager-goals) uses a fresh revision
after every restart.

## Model role and thinking mode

Supervisor identity and Ultra thinking mode
are independent. A trusted Supervisor delegates implementation in both Standard and
Ultra. Switching to Standard does not turn it into an implementation worker;
selecting Ultra on an Ordinary Root does not make it a Supervisor.

| Executing Session | Model posture | Management authority |
| --- | --- | --- |
| Ordinary Root, Standard | Existing configured execution tools and permissions | Existing ordinary checks; no Supervisor exception |
| Ordinary Root, Ultra | Proactive parallel delegation and verification with the same eligible tools as Standard | Ordinary Root authority |
| Trusted Supervisor, Standard or Ultra | Direct conversation, personal Ledger, Session and Work orchestration | Only current, explicitly authorized scope |
| Child | Its own profile, tools and permissions | Does not inherit Supervisor identity or management scope |

The Supervisor owns task boundaries, planning, dispatch, progress, coordination,
evidence verification and synthesis. It delegates implementation, including
simple changes. It uses scoped Session and Work views and delegates direct
workspace reads, file edits, shell commands, and Skill or Workflow execution.
Catalog projection, final dispatch, approval replay and queued tool actions
apply the same exact execution-name boundary.

When Work is enabled and can execute the assignment, the Supervisor prefers it
for deliverables that benefit from durable tracking, dependencies, parallel
ownership or explicit acceptance. It checks for a matching Work before creating
one with a deliverable, constraints and acceptance criteria. It starts ready
Work within the current authorization and honors requests to keep it in draft.

For assignments routed to an independent Session, use `session_history` with
`list` and bounded `inspect` to verify a suitable managed Ordinary Root. Continue it
with `session_control` `followup` under its existing context. Explicit attach,
current Project, lifetime and Supervisor checks remain required; discovery is
an observation rather than a grant. If no suitable authorized Root exists,
report the missing scope or target, or create a Root only when separately
authorized.

Use `SubAgent` for bounded auxiliary planning, review or verification. Select
the explorer role for a read-only Child. `work_dispatch` retains the existing Work
authority. The default `session_message` adapter keeps Ordinary/Child sends
within their task tree; the trusted Supervisor adapter may use an explicitly
attached followup with `delivery_intent=trigger_turn` under the same independent
Root checks. Neither messaging nor Child creation grants management authority.

Providers may defer delegation tool definitions. The trusted Supervisor can use
the existing read-only discovery protocol to load its approved orchestration
catalog. Discovery does not open Skill/Workflow catalogs, broaden target scope,
force a named tool call, or make an unavailable worker ready. A saved discovery
receipt cannot restore a tool that is no longer in the current catalog.

If delegation fails or no authorized worker is available, report the actual
recoverable blocker and the owner action needed to proceed. Inspect an existing
assignment or receipt before retrying an uncertain dispatch. Do not self-execute,
create overlapping assignments, retry unchanged failures indefinitely, change
permissions, attach unrelated Sessions, or restore a broker automatically.
Opening a Supervisor or selecting Ultra does not enable Work feature flags or
initialize its Work scope. Tool exposure is distinct from worker readiness and
target authorization.

## Trusted Project scope and links

The same service exposes `inspect_scope`, `configure_project_scope`, `attach`,
`detach` and `inspect_link`. These are trusted in-process host operations;
there is no model self-grant tool, automatic scope inheritance, session
directory or cross-Root history export. The Server's separate verified owner
adapter exposes explicit Project-set GET/PUT at
`/api/v1/supervisor/default/scope`; see [the owner contract](./supervised-root-create.md#explicit-server-owner-project-authorization).
It does not expose attach, initialize Work or authorize a model to change its
own scope.

```rust,no_run
use bamboo_sdk::{Agent, SupervisorReference};

async fn attach_existing_root(agent: &Agent, target_id: &str) -> std::io::Result<()> {
    let service = agent.supervisor_sessions();
    let identity = service.get_or_create_default("configured-model").await?;
    let supervisor = SupervisorReference::from(&identity);
    let observed = service.inspect_scope(&supervisor).await?;
    // The host chooses this complete set from its trusted authorization policy.
    let projects = ["host-authorized-project".parse().expect("valid Project ID")].into();
    let configured = service.configure_project_scope(
        &supervisor, observed.state_revision, projects,
    ).await?;
    let attached = service.attach(&supervisor, configured.state_revision, target_id).await?;
    let observation = service.inspect_link(&supervisor, target_id).await?;
    assert!(observation.authorized);
    service.detach(&supervisor, attached.state_revision, target_id).await?;
    Ok(())
}
```

Scope defaults to empty, including for existing Supervisors. The Supervisor's
own Project, labels, raw metadata, workspace path and caller-supplied Session IDs
never grant Project access. The host scope accepts at most 64 typed Project IDs,
using the existing Project parser's 64-byte bound and path-safe alphabet.

`Session.supervisor_management` is separate from `authority_identity`. Its schema
version is 1, and its persisted incarnation must match the canonical Supervisor.
A missing field means empty scope, no links and revision zero; persisted state
has a positive revision. Only the management CAS port changes it. Ordinary
constructors and copies have no state, and children never inherit it. Canonical
Supervisor `runtime.json` owns updates; later full saves may checkpoint the same
state into `session.json`. There is no relationship registry or target-side grant.

Each link binds the target's exact ID, `created_at`, typed Project and
`metadata_version`. Attach requires a current complete independent Ordinary
Root in the configured Project set. It preserves both target files, including
identity, lineage, Project, workspace, model, permissions and history. A Project
A-to-B-to-A change or deletion/recreation invalidates authorization. Unrelated
metadata revision changes conservatively invalidate it too: the host must inspect
current state and explicitly attach again to revalidate that target.

State revision and each link's own revision increase on changes. Detach disables
a link but retains its tombstone. Removing a Project disables all its enabled
links; regranting the Project never revives them. Explicit attach creates a fresh
binding with the next link revision. A maximum of 256 link entries **including
disabled tombstones** is retained per incarnation. Entries are never evicted;
at capacity an existing entry can be reattached, but another target ID is rejected.
Target IDs also have a 256-byte bound and obey the storage path-safety rules.
Unknown schema versions, malformed identities, invalid scope/link state and
regressing or divergent overlays fail closed before authority use or publication.

Every mutation requires an expected state revision. Independent stores racing
with the same revision cannot both change state. A stale request returns
`ErrorKind::WouldBlock` even if its intended result has since been achieved.
The caller must reload scope and explicitly invoke the operation again with the
new revision; an already-satisfied fresh request returns `changed: false` without
writing. This is idempotent desired-state behavior, not exactly-once command
deduplication. Exhausting either `u64` counter rejects any required increment
with `InvalidInput` before publication; a satisfied no-op can still succeed.

V2 acquires lifecycle shared, Task shared and lexically ordered Session file
locks. It privately reloads canonical Supervisor identity/state and, for attach
or an enabled observation, the target record. These locks remain held through
the durable atomic Supervisor sidecar replacement. No public loader is called
from inside that locked path. Detach and scope revocation need only verified
Supervisor state, so an absent or damaged target cannot prevent revocation.
Disabled or missing links return `authorized: false` without requiring target
authority; damaged enabled target authority returns an error, never authorization.

Ordinary full/runtime writers reject any management-state mismatch. Existing
merge/save paths adopt canonical state into the caller's own snapshot only for
the same Root birth and Supervisor incarnation. Task CAS also rejects a staged
observation when management state changed before its final writer fence: no
Task commit or staged publish callback runs. Conditional wrappers return false;
the unconditional wrapper returns `WouldBlock`. A fresh caller invocation may
retry. This protects the public staged callback observation; production repository
Task callbacks continue to patch only Task fields.

Receipts and observations contain bounded identity/revision/link fields, never
a history-free Session to install in a full conversation cache. `inspect_link`
proves authorization only while its locks are held. The returned boolean is an
observation, not a retained grant for a later command. Command admission must
retain a final relationship/target authorization fence through durable Inbox
acceptance; inspecting a link alone does not authorize a later followup.

Followups, cancellation, Tracker subscriptions and Child delegation still need
their own trusted admission checks. Like the existing Session store, this is not
an OS sandbox against arbitrary data-directory changes by the same OS user.
