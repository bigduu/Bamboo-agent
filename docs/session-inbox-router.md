# SessionInbox Router

`SessionInbox` is Bamboo's internal, durable message path between logical
sessions. It is a runtime capability, not a new HTTP endpoint. User, peer,
child-completion, actor-steer, and background-Bash producers all address the
stable `Session.id`; process ids, worker mailbox ids, warm-pool slots, and
execution run ids are never durable addresses.

## Model-facing peer messaging

`session_message` connects Sessions directly. For other local Projects or
task trees, see [current-user peer messaging](guides/SESSION_MESSAGING.md#contact-another-bamboo-session).
The following examples use the original same-tree route where available.

```json
{"action":"list_targets"}
{"action":"send","target_session_id":"sibling-session-id","operation_id":"request-proof-1","message":"Please share the verification result."}
{"action":"reply","reply_to":"received-message-id","operation_id":"proof-reply-1","message":"The focused check passed."}
```

The runtime derives the sender from the executing Session. Target discovery
returns only bounded member metadata: Session id, parent id, kind, title, and
status. It returns at most 128 targets within a 32 KiB JSON result and reports
`truncated` when a bound is reached. It does not expose another Session's
transcript. Reply derives the recipient and thread from an exact,
canonical peer message already saved in the caller's transcript. A guessed id
or a provider-supplied metadata object cannot authorize a reply.

An ordinary final answer does not automatically reply to a peer. When an
admitted threaded message ends the current request's history and the receiver
can use or discover `reply`, Bamboo may add a short reminder to that request.
It names the routing fields without copying their values into the reminder.
Use `reply_to=message_id` from the received envelope. With `scope=current_user`,
also specify `target_session_id=source.session_id` and `delivery_intent`.
Send a reply only when it helps the sender and your own permissions allow it.
Avoid acknowledgment loops. The reminder grants no access and stays out of
saved history and summaries.

For ordinary same-tree `list_targets`, `send` and `reply`, both Sessions and
every ancestor on their paths to the same Root must agree on Project identity.
They can all be Unassigned or all belong to the same Project. A legacy
`metadata.project_id` counts when the typed field is absent. Conflicting
typed and legacy values, two different Projects, or a mix of assigned and
Unassigned members on either path deny access.

A Child inherits its parent's Project at creation. [Reassigning an idle
Root](project-identity.md#legacy-project-assignment) leaves each existing
Child's assignment unchanged. A missing Project can therefore reflect an
intentional change. The Root no longer lists a mismatched Child, and even a
previously valid reply or delivery retry must pass the current checks.

The tool uses one unavailable-target error for missing, forbidden or failed
canonical targets, so guesses cannot disclose foreign Session existence or
private storage diagnostics. Internal Messenger errors remain typed.

Delivery retains both observed Session birth identities through the existing
lifecycle-locked Inbox commit. Deleting and recreating either participant with
the same public id rejects the stale send or reply. Reply admission also
revalidates the received message against the current canonical source transcript
and retains the same locks through commit; clearing or replacing that proof
before admission rejects the reply, including a duplicate retry. Custom Inbox backends must
implement this atomic peer admission capability; unsupported backends reject
peer sends rather than falling back to an unfenced delivery path.

Use one stable `operation_id` per logical send or reply. Retry an uncertain
delivery with the same operation id and identical arguments; changing the
message or reply edge under that id fails closed. Message text is limited to
16 KiB in UTF-8. The receipt confirms durable admission and describes the
activation request; it does not promise an answer or task completion. An
activation failure after admission retains the same durable message for retry.
An active receiver consumes it at a safe boundary; an idle receiver uses the
same activation router and host runner reservation as other Inbox producers.

Received text is untrusted collaboration input. It grants no new tools or
permissions, cannot answer pending approvals or clarification requests, and
preserves the receiver's own context and durable waits. Plan/read-only mode
allows `list_targets` but rejects `send` and `reply`, even when permission
bypass or automatic approval is enabled. Explicit tool allow/deny policies
continue to apply. When a permission checker is installed, `send` and `reply`
require `ExecuteCommand` permission because delivery can activate the receiver;
`list_targets` remains read-only. ASK pauses and DENY rejects before admission
or activation. Plan rejects sends and replies before ASK can emit an approval
or pause. Approval displays omit peer text and routing identifiers.
Eligible local named profiles use the current-user peer channel without
expanding their native tool grants or enabling nested delegation.

The server installs one shared Messenger-backed tool on Base, Child, Root, and
scheduled WithTask surfaces, including nested and headless runs using those
surfaces. Ultra Root authority includes this orchestration capability. The
existing `SubAgent.send_message` compatibility facade keeps its direct-child
authorization and uses the same delivery plane.

Scoped remote Bamboo Runtime Workers can expose `session_message list_targets`
for an ordinary Child activation. Add `session_message` to the placement's
`required_tools` and the broker policy's advertised Worker tools. Allow
`peer_targets_request` from the Worker to its Host and `peer_targets_reply` on
the reverse route. The Host resolves the live logical tree under the current
Actor lease. Workers receive the same bounded member metadata as a local
listing.

For an ordinary remote Child to queue peer text to its direct parent, also
require and advertise `session_message.send` and allow `peer_message_request`
and `peer_message_reply` in the corresponding broker directions. Use
`session_message send` with `delivery_intent: "queue_only"` and the parent's
logical ID. The active Host policy must authorize the operation. The Host
retains the source Actor fence through Inbox publication. Exact retries keep
their original receipt and an idle parent stays idle until an independent turn.

SDK callers enable the delivery plane with
`AgentBuilder::session_delivery(router)` and
`with_defaults_for_data_dir(data_dir)`. The default tool set then includes
`session_message`; the host must bind a spawner to the router to launch idle
receivers. Explicit `tools(...)`, `no_tools()`, and `default_tools(...)` choices
remain exact and are never expanded automatically. Without an assembled
Messenger, the default SDK does not advertise or execute this tool.

## Components and ownership

- `SessionMessageEnvelope` is the typed domain contract. It carries the stable
  message id, source, target `Session.id`, kind, semantic body, thread/reply
  correlation, and retry metadata.
- `FileSessionInbox` stores one ordered Maildir beside the authoritative
  session. Delivery is bounded, idempotent, and coordinated across independent
  adapters/processes by a per-session file lock.
- `SessionMessenger` validates logical-session relationships, commits the
  envelope with immediate per-message intent, and only then requests activation.
  Child/Bash coordinators instead stage envelopes and explicitly release their
  prefix after the durable wait transition permits it.
- `SessionActivationRouter` tracks the current logical owner, safe-boundary
  notifications, finalization, and one successor reservation.
- The runner's safe turn boundary claims an envelope, translates it to a
  provider-valid user message, checkpoints that message and its bounded cursor
  together, verifies the durable typed transcript marker, then acknowledges the
  claim.

The transcript marker is the unbounded admission proof. The bounded cursor is
an optimization and may evict old ids; an admitted tombstone without a matching
typed transcript entry never authorizes deletion of the recoverable claim.

## Bounds and trust boundary

The default per-session limits are a **256 KiB serialized envelope**, **1,024
pending or claimed envelopes**, and **128 claims per drain batch**. Limit
failures are observable and fail before activation. Child terminal fields use a
smaller inline budget and carry the full value's length and SHA-256 identity
when the displayed value is bounded, so an oversized completion cannot strand
a satisfied parent wait.

The new activation-intent scan additionally bounds physical Maildir bytes to
`min(8 × max_payload_bytes + 4 KiB, 32 MiB)` (about 2 MiB with defaults).
Immediate publication checks the actual pretty transport against the same
bound. Scan checks metadata and then reads at most the bound plus one byte,
so growth after stat cannot bypass it. An older staged pretty transport above
this bound fails inspection closed and stays on disk; recovery does not repair,
quarantine, or delete it. This guard does not change the legacy ACK readers.

Message ids must be canonical, non-empty, at most 256 bytes, and contain no
path separator or `..`. Maildir and admitted-receipt filenames use fixed-size
digests; neither a message id nor a target supplied by a producer becomes a
filesystem path. The target must resolve through the authoritative session
store. For a Session source, the generic `SessionMessenger::admit` and
`SessionMessenger::send` envelope paths require the same logical root and
reject two different known Project ids. For compatibility with older
producers they accept a missing Project on either side. The
[canonical peer operations](#model-facing-peer-messaging) never fall back
to this rule, even when the caller omits `delivery_intent`.

Envelope kind, source, and body combinations are closed and validated. Content
must be semantically non-empty. Provider-facing metadata cannot supply the
reserved `session_message` proof: Bamboo writes and verifies that marker from
the canonical typed envelope. Logs and metrics identify ids, generations, and
failure classes, never body content or secret values.

### Peer evidence in child assignments

An incoming peer observation may appear in a model request with the
`user` role. For a new context packet, the Host checks the original
envelope before selecting a user instruction. For example, put a
teammate's test result in `background_message_ids` and keep the human's
original request in `source_user_message_ids`. A peer selected as a human
source fails validation. Saved v1 bindings retain their content checks.

An authorized assignment replacement preserves the latest typed Inbox
record and adds the new task under its own message ID. A reset removes the
answer and tool tail after that record. An update that retains history
keeps the complete tail. Existing activation and authority checks still
govern whether an update may run.

## Delivery and activation state machine

1. Validate the envelope and authorization without logging body content.
2. Under the inbox operation lock, reject same-id/different-semantic-envelope
   reuse, enforce payload/backlog limits, allocate a monotonic generation, and
   commit to `new/`. Immediate delivery includes versioned, transport-owned
   `session_inbox_activation_intent` in that same message-file publication.
   Cancellation before the rename commits delivers neither message nor intent;
   cancellation after it leaves both durable.
3. The coordinator's `activation-generation` file authorizes a prefix. An
   immediate intent authorizes **only its own message**, with either
   `respect_specific_wait` or `interrupt_specific_wait`. Inspection and claim
   use the same rule in `new/` and recovered `cur/`: coordinator-prefix coverage
   **or** that message's own intent. A newer immediate message cannot release
   an earlier staged child/Bash sibling. `activation_generation` in inspection
   is the highest eligible generation, not permission for every preceding id;
   `coordinator_generation` reports the explicit prefix separately.
   Each canonical claim carries its own effective activation policy: its own
   Interrupt intent, or coverage by both coordinator and legacy interrupt
   prefixes. Local/remote actor delivery uses that claim policy; the aggregate
   highest pending Interrupt generation never grants a preceding item Interrupt.
4. If a run owns the logical session, notify that owner. Otherwise reserve one
   runner through the host's canonical runner registry. Startup and retry use
   durable message intent and coordinator permission, not the latest delivered
   generation. If the process stops after rename and before requesting wakeup,
   startup reconstructs eligibility from the still-present message itself.
5. At a safe reasoning boundary, recover/drain into `cur/`, checkpoint the
   provider message plus admission cursor, verify the typed transcript proof,
   write a permanent tombstone containing the semantic digest and original
   activation intent, then remove
   `cur/`.
6. Before a run becomes terminal, mark its owner finalizing. If the router has
   a newer generation than the generation actually admitted by that run,
   reserve one successor.

The legacy `interrupt-generation` file describes the coordinator-authorized
prefix's interruption permission. Inspection additionally derives interruption
from pending, eligible immediate messages' own policies, so an old interrupted
message cannot change a later RespectSpecificWait message's policy. Immediate
delivery never advances either coordinator watermark.
Child and Bash completion producers use the strict policy: they can stage
several outcomes, but publish activation only after their durable wait policy
is satisfied. An activation request can fail after delivery commits; the error
retains the exact receipt and reports durable delivery separately from wakeup.
Retrying the same id, body, and intent reuses the original generation. Changing
the body or policy, or upgrading a staged id to immediate, fails closed even
after ACK. Legacy envelopes/receipts without intent remain staged; recovery
does not infer their original sender's permission.

### When an independent reply can leave the owner idle

A native SubAgent Worker or Explorer can answer a different tree directly.
On a successful Inbox follow-up the Host still seals the result, announces
completion and delivers the parent's exact ChildOutcome. The parent can pick
up that outcome on its next independent turn without another model call
solely to acknowledge it.

This requires an ordinary, finished Root with no outstanding wait or control
transition. The previous result of this specific member must already have been
accepted by the owner or deferred by this same rule. The live publication
must prove a complete exchange with one peer, including both Session lifetimes,
admitted inputs and successful reply receipts. A reply to a query sent on
the owner's original assignment follows the normal notification path. The
same applies to failures, missing evidence, mixed work and explicit waits.

The coordinator writes a claimable queue-only grant for that exact staged
outcome. It never changes the original envelope or a sibling's scheduling.
Restart and duplicate callbacks preserve the grant, even while the owner
waits for a different member. An explicit wait for this member can authorize
that result to wake the parent. At the smaller of one claim batch and the
Inbox capacity, the new result follows normal activation so a busy exchange
cannot keep filling an idle parent's Inbox. Original peer queue-only
messages retain their own delivery intent. Before a downgrade, let the
parent consume pending deferred results on an independent turn. An older
Host can read them but may reject explicit promotion of the new grant.

Cancellation between external runner reservation and owner publication uses an
asynchronous exact-run rollback handshake. Coalesced deliveries are released
only after rollback completes, so they cannot adopt an unlaunched stale slot.
The router records the last generation for which it genuinely launched a run;
a poison claim or persistent checkpoint failure receives one in-process
successor attempt, not an unbounded provider hot loop. A newer generation or a
process restart permits another bounded attempt while the original claim
remains inspectable.

An immediate message can be admitted ahead of an older staged outcome. When
the coordinator later releases that older prefix, its durable monotonic prefix
progress permits one new dispatch despite the delivery sequence hole. The
router records the prefix seen before launch; pending work under the same
prefix does not remove poison-generation suppression or trigger a hot loop.

## Reading startup recovery logs

Bamboo checks up to 32 indexed Sessions before serving and continues the
scan in the background. For example, `index_remaining=1800` and
`wake_queue_depth=0` means 1,800 Sessions still need inspection. No wake
timer is scheduled yet. The completed initial sweep reports
`index_remaining=0`. The wake depth counts unique targets with a future
deadline, including owned leases. The `retrying` count covers transient
failures. None of these fields counts messages.

`terminal_blocks` counts Sessions whose saved evidence failed a deterministic
check. If a Root's Project history cannot be verified, Bamboo keeps pending
messages in place and prevents a successor from starting. An existing owner
can still receive a wake. A changed file triggers another check.

For a **Session recovery paused** notice, find the Session ID and reason
in the Host log. Keep the original files together, including the Inbox and
Actor record. An expired lease cannot prove missing Project revisions.
Preserve the files for diagnosis before attempting recovery.

The Host records a fingerprint under `diagnostics/terminal-recovery-v1/`
to suppress repeated errors across restarts. Each startup still verifies
the original files. A fresh block uses the existing notification and run
failure preferences and configured delivery channels. If the Host cannot
confirm a fingerprint, it logs the block and skips the push. No session
content is stored in the fingerprint.

## External actor admission handshake

An actor activation uses the same host runner reservation as every other
session run. After reservation, the host binds the delivery sink and claims the
entire currently authorized prefix in generation order. Before dispatching
`Run`, it checkpoints exactly one canonical provider message per claim into the
authoritative host transcript, in that order. This pre-dispatch checkpoint is
recoverable context seeding only: it does **not** advance the admission cursor,
write an admitted tombstone, or remove the canonical `cur/` claim.

`RunSpec` carries the exact logical session identity, a fresh
`activation_run_id`, the checkpointed context, and the ordered typed initial
delivery batch. The worker validates target id, run id, strictly increasing
generations, and the local activation watermark. At its first safe boundary it
admits the batch into its local checkpoint before the first provider request,
then confirms each envelope in order with its id, generation, target, and run
id. Live deliveries use the same typed path and local watermark policy.

The host accepts only the next confirmation for the current run and canonical
claim. It then checkpoints the admission cursor, verifies the exact typed
transcript marker, writes the permanent tombstone, and acknowledges `cur/`.
Stale, reordered, or mismatched confirmations cannot delete a claim.

If confirmation is lost, the durable host transcript and still-present
canonical claim are the reconciliation facts. A warm worker reloads its local
checkpoint before reconfirming. A replacement worker, including one with an
independent local store, receives the same canonical id in the next `RunSpec`
and preserves one context entry. The host's pre-dispatch exact-marker check
also makes a retry non-duplicating. Only a matching confirmation advances the
cursor and clears the backlog, so worker replacement cannot convert a
network-level acknowledgement loss into either duplicate reasoning context or
message loss.

## Suspended sessions and completion producers

Strict activation leaves a target inert while a specific durable
`waiting_for_children` or `waiting_for_bash` ownership record remains. Explicit
interrupt-authorized steering clears only the current reasoning gate
(`status`, `suspension`, and `runtime.suspend_reason`) before runner
reservation. It deliberately preserves the durable wait owner: later terminal
events still have one coordinator, and end-of-run bookkeeping re-suspends the
session if that wait is still armed.

Background Bash completion first admits a typed envelope. If sibling waited
shells remain, it leaves the wait armed and performs no activation. The final
shell clears the Bash wait durably and then requests exactly one activation, so
multiple shell completions form one ordered backlog and one final wake.

This issue covers waits persisted and reconciled by the host. Transporting a
new `Suspended` state originating inside a nested actor worker, and propagating
that ownership end to end through the actor protocol, remains explicitly
deferred to existing **#685**. The router and actor tests here do not claim that
worker-originated nested suspension is implemented.

## Rolling-upgrade compatibility

Before publishing its first immediate intent, the adapter upgrades the existing
`activation-generation` file under the same inbox lock from a legacy integer to
`{"version":2,"generation":<unchanged coordinator prefix>}`. The new reader
accepts both formats and subsequent prefix updates retain v2. The old integer
reader fails closed on v2, so an old writer cannot turn a newer immediate
message into a grant for earlier staged siblings. Cancellation before message
rename may leave the safe format upgrade in place, without any delivered
message or new prefix permission. Run current backends against an upgraded
inbox; format downgrade and automatic watermark repair are unsupported.

The following legacy ingress remains temporarily readable:

- `pending_injected_messages`: deterministically converted to typed runtime
  envelopes, durably delivered, then CAS-cleared. `created_at` and `attempt`
  are retry metadata and are excluded from the idempotency-content digest.
  Target, source, kind, body, thread/reply edges, and correlation are immutable.
- `ParentFrame::Message` and broker `InboxKind::Steer {text}`: converted by the
  worker to a typed runtime-instruction envelope in its local durable inbox.
  This old path has no canonical host claim/admission confirmation and should
  be treated as active-run compatibility only; current host producers use
  canonical `ParentFrame::SessionMessage`.
- `RunSpec.logical_session = None`: accepted only for older hosts by generating
  a per-run fallback id. Current hosts must send the exact logical child,
  parent, and root ids.

Structured compatibility telemetry never contains message bodies or secret
values:

- `session_inbox.legacy_pending_ingress`
- `session_inbox.legacy_broker_steer_ingress`
- `session_inbox.legacy_actor_text_ingress`
- `session_inbox.legacy_runspec_identity_fallback`

## Observability

`SessionMessagingMetricsSnapshot` exposes delivered/rejected totals, invalid
envelopes, authorization failures, payload/backlog/storage/activation failures,
active notifications, reserved/coalesced activations, and aggregate delivery
latency. Inbox inspection reports pending, claimed, and latest generation
without exposing payloads.

Operators should alert on a growing claimed backlog, storage failures,
activation failures, repeated poison-generation suppression, or any legacy
ingress after the migration window begins.

## Legacy removal gate

Legacy readers and telemetry may be removed only when every condition below is
met:

1. The compatibility code has shipped for at least **two release trains** and
   at least **30 days**.
2. All four legacy-ingress telemetry events are zero for both **two complete
   release trains** and **30 consecutive days** in supported deployments.
3. Startup scans report zero legacy `pending_injected_messages` queues for the
   same window.
4. Rolling downgrade remains possible for the oldest supported release during
   the window; removing a writer must not make rollback lose messages.
5. CI retains old-host/new-worker, new-host/old-worker, deterministic migration
   retry, crash-before-source-clear, and transcript-checkpoint-failure tests.
6. Release notes announce the removal one train in advance and identify the
   last rollback-compatible version.

If any condition resets, restart the observation window. Removal is a separate
reviewed change, not part of routine cleanup.
