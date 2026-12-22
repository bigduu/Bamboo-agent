# Objective-driven Supervisor

[Delivery tracker](https://github.com/bigduu/Bamboo-agent/issues/4654) · design and migration contract

A user objective can outlive a run, span authorized projects and require several independent deliveries. The model decides how to pursue it. Rust reconciles facts and enforces admission. A Session is an executor or coordinator with a lifetime, never the definition of completion.

## Ownership and invariants

| Concept | Canonical reference | Rule |
| --- | --- | --- |
| Objective | Ticket scope binding and Goal ID, or a standalone Work ID | A Goal has its own acceptance and every descendant must still be complete. A session-local Goal remains local unless explicitly associated. |
| Outcome | Work ID and contract revision | A separate deliverable has its own contract. Internal actions stay on the plan when they do not need separate owner decisions. |
| Task | Assignment, plan revision and local step ID | TaskGraph and LocalPlan describe progress. Neither can accept an outcome. |
| Attempt | Work generation, Assignment and runtime receipt | Bind progress to this execution. A replaced run cannot advance a later generation. |
| Evidence | Submission ID, exact attempt, dependency inputs, artifacts and checks | Separate reported, verified and accepted. Unresolved effects, stale inputs and outstanding stop confirmation prevent acceptance. |

Use one authorized published snapshot at a time. Only the Ticket service mutates delivery state. A projection carries neither authority nor a new persisted copy of that state. Keep existing private steps, standalone sessions, scheduler grants and explicit human acceptance semantics. Never treat visibility as authority. A complete ledger snapshot is required for negative conclusions. Pages are transport, not separate graphs.

## Control flow

1. Coalesce material input, delivery, dependency, resource and evidence changes. Resolve current identity and read the authorized board. Load the focused subset needed for model decisions.
2. At a decision boundary, including before an ordinary idle transition, compare the current objective with covered outcomes. The planning layer proposes actions or a changed plan. A deterministic selector filters stale, blocked, overlapping, unaffordable or unauthorized actions. Preserve independently runnable siblings.
3. Route actions to compatible executors and verifiers. Recheck versions, budgets, permission and workspace at the existing admission boundary. Reuse operation receipts on uncertain responses. Never repeat an unresolved effect to probe its status.
4. Reconcile evidence on handoff. A changed input invalidates dependent evidence. Missing checks produce focused verification work. Repeated failures need a different approach or an explicit stop reason. Only the designated owner can discharge mandatory acceptance.
5. Record a bounded decision with its observed version, selected action or reason for waiting, and wake condition. Recover by reconciling receipts with current authority. Do not recover expired grants. Explicit stop, takeover, resource ceilings and revocation outrank continuation. Suppress unchanged events and keep discoveries outside the approved objective advisory.

## Phase boundaries

This is the target architecture. Each phase activates only after its production paths and failure cases are reviewed and tested.

### [P0 · Define objective, outcome, task, attempt and evidence semantics](https://github.com/bigduu/Bamboo-agent/issues/4655)

Map long-lived objectives and deliverable outcomes to the existing Ticket graph. Project internal tasks, attempts and evidence using stable references and revisions. Consolidate completion and dependency invariants. Publish the P0–P9 architecture and migration contracts.

A stale or superseded attempt cannot complete an outcome. User acceptance stays mandatory when required. Cover incomplete graphs and current accepted dependencies.

Dependencies — foundation.

### [P1 · Project bounded global, objective and focus views](https://github.com/bigduu/Bamboo-agent/issues/4656)

Build one authorized projection for Supervisor decisions and Lotus. Expose coverage, dependencies, ownership, verification, blockers and resource state without reading whole transcripts. Provide versioned reads and explicit resync/truncation.

Test isolation, pagination, stale revisions, missing coverage and cross-project dependencies. Exercise the production consumer.

Dependencies — P0.

### [P2 · Unify Ready and Project Scan scheduling](https://github.com/bigduu/Bamboo-agent/issues/4657)

Share deterministic candidate ordering and resource checks between production schedulers. Respect explicit priority, downstream unlocks, waiting and capacity. Preserve route-specific grants, exact snapshots and write exclusion. Compare cross-project candidates where authorized.

Exercise competing Critical/Low, equal priority unlocks, fairness, busy resources, conflicting writes, authorization expiry and replay.

Dependencies — independent scheduler seam.

### [P3 · Drive bounded decisions from events and before a Supervisor stops](https://github.com/bigduu/Bamboo-agent/issues/4658)

Use the objective projection to reconcile remaining work before idle and on material change. Persist decisions, wait reasons, wake selectors and replay identity. Recover on restart with current authority, no busy polling or duplicate dispatch.

A waits for approval while independent B proceeds. No repeated action on unchanged evidence. Verify crash recovery, stop, budget, revocation and human takeover.

Dependencies — P0, P1, P2.

### [P4 · Route work by executable and verifiable capabilities](https://github.com/bigduu/Bamboo-agent/issues/4659)

Model requirements against effective tool, workspace, worker and budget facts. Preflight before dispatch and expose a viable authorized route or specific blocker. Keep execution and verification scopes distinct.

Test create-only versus editing and testing, no route, stale worker and conflicting scope. Prevent escalation and validate the production call path.

Dependencies — independent admission seam.

### [P5 · Bind outcome verification and rework to current evidence](https://github.com/bigduu/Bamboo-agent/issues/4660)

Reconcile checks with the exact contract, generation, submission and dependency inputs. Project missing checks, invalidate stale evidence and feed bounded verification or corrective actions back to the Supervisor. Preserve owner decisions.

Test unverified worker claims, stale evidence, failed checks, corrected results, unknown side effects and explicit user acceptance.

Dependencies — P0, P1.

### [P6 · Replan after repeated failures and changes in the goal](https://github.com/bigduu/Bamboo-agent/issues/4661)

Track meaningful progress, repeated failed approaches and revised plans across decisions. Make the model select a changed approach, bounded investigation or precise blocker. Preserve successful independent work and enforce cost ceilings.

Test identical failures, genuine progress, changed objectives, alternate route and exhaustion with production decision replay.

Dependencies — P3, P4, P5.

### [P7 · Discover unowned and invalidated work across authorized objectives](https://github.com/bigduu/Bamboo-agent/issues/4662)

Detect unowned outcomes, newly unblocked dependencies, stale evidence and shared blockers. Reconcile against existing assignments. Deduplicate actionable opportunities and emit suggestions for new scope, with dismissal or cooldown.

Test independent goal gaps, duplicate events, a covered outcome, permission loss, and suppression of out-of-scope execution.

Dependencies — P1, P3, P5, P6.

### [P8 · Show Supervisor objectives, actions and wait reasons in Lotus](https://github.com/bigduu/lotus-next/issues/1507)

Render Bamboo objective progress, active workers, next actions, decision evidence and waits. Link to relevant tasks and existing controls. Respect authority and handle loading, missing capability, stale and truncated views.

Component and interaction tests plus rendered verification, including narrow layout, legacy backend and unauthorized cases.

Dependencies — P1 API, P3/P7 integration.

### [P9 · Benchmark autonomous completion, recovery and cost](https://github.com/bigduu/Bamboo-agent/issues/4664)

Build a deterministic replay harness for dependency, correction, restart, budget and takeover scenarios. Measure evidence-backed completion without nudges, actionable idle time, dispatch latency, interventions, overhead, duplicates and incorrect completion. Compare with baseline and run authorized live model cases in isolation.

Publish commands, fixtures, measured limitations and live versus replay results. Verify safety invariants and regression thresholds on the combined dev implementation.

Dependencies — fixtures parallel, final verification after P0–P8.

## Migration and evaluation

P0 keeps the current schema. P1 publishes read projections without taking ownership of commands. P2 and P4 replace selection and capability decisions behind existing callers. P3 joins the decision path to current runtime and Inbox ownership. P5–P7 add evidence, replanning and discovery signals to that loop. Lotus consumes negotiated capabilities and keeps existing controls. Legacy clients must retain useful behavior. Roll back a decision producer without discarding accepted artifacts or creating an extra scheduler.

Compare deterministic event traces under fixed budgets before exercising live models. Count unnecessary human nudges separately from mandatory approvals. Report first-action delay after unblock, actionable idle time, stale completions, duplicate effects, correction rate and cost per verified objective. Distinguish model experiments from deterministic replay and release evidence.
