# Coordinating a run

A parent can apply completed results while other agents are busy. The ready preview ranks up to four independent tasks and proposes one available Worker per task. An empty target means the parent should do the task itself or find another permitted route. Rank and availability are hints. The Host rechecks identity, permissions, capacity and assignment state on dispatch.

## Declare planned writes

With a new SubAgent chat request, supply workspace-relative paths when a write is expected.

```json
{"intent":"chat","message":"Update the search index tests","write_paths":["tests/search"]}
```

The Host checks up to 16 declared paths against active child launch records. A directory conflicts with descendants in the same canonical workspace. The caller receives `write_scope_busy` without another agent's private details. Continue independent work while the writer finishes. Declarations coordinate launches on one Host. They confer no file access and do not intercept arbitrary commands. Ticket assignments retain their own claims.

## Wait for a fact

Use a single SubAgent call after exhausting independent steps. An ordinary wait still handles child results as they arrive. For an owned noninteractive command, use its session ID. Do not repeatedly call write_stdin to check for changes.

```json
{"intent":"wait","until":{"deadline_ms":600000,"mode":"any","conditions":[{"kind":"process_exited","target":"command-id"},{"kind":"task_ready","target":"review"}]}}
```

Use `any`, `all` (default), or `quorum` with an integer threshold. A writable Root can request one to eight conditions with a deadline of one second to six hours. The Host saves the lease and releases the model. Checks back off from one second to one minute when unchanged. Recovery rechecks the original session lifetime and wait. A missing target can make the threshold unreachable and cause an early return. The receipt records the final observations and whether the deadline elapsed. A command that no longer exists after restart is unconfirmed.

The Inspector reads `GET /api/v1/sessions/{id}/orchestration` for the selected session. It refreshes a visible wait and stops when idle. A stalled observation calls for a different action, a bounded wait or help with the blocker. Identical completed observations include the result in their comparison. Timing metadata alone cannot establish progress.

## Verify the requested outcome

Declare delivery requirements explicitly. For example, when a merge and issue closure are requested, supply the actual workspace origin, base branch, local head, PR number and issue number.

```json
{"intent":"wait","until":{"delivery":true,"deadline_ms":900000,"repository":"owner/repository","base":"dev","head":"0123456789abcdef0123456789abcdef01234567","conditions":[{"kind":"ci_passed","target":"17"},{"kind":"review_passed","target":"17"},{"kind":"pr_merged","target":"17"},{"kind":"issue_closed","target":"9"}]}}
```

Use `pr_created` alone for an open-only request. The GitHub observer is read-only and needs an available Host credential. It compares the PR head and base, and checks the revision of the CI rollup. Review means GitHub's approval decision. A review comment alone cannot satisfy that condition. An updated head requires fresh observations. A prior receipt records its observed revision and time. It cannot predict subsequent remote changes.

All declared delivery conditions must hold. `task_completed`, `process_succeeded` and `ticket_accepted` are also available. A mere exit or an approval decision cannot prove delivery. A finished run with unmet requirements shows `completed_with_open_loops`. An untracked run has no delivery assertion. A wait grants no authority to merge, approve or accept a Ticket.

## Revise an existing plan

Use the Task version in the current session. A revision changes pending dependencies and can insert new prerequisites. It preserves completed and running steps. A stale version, duplicate reference or cycle leaves the plan unchanged.

```json
{"replan":{"expected_version":5,"reason":"Migrate before deploying","changes":[{"id":"migration","content":"Migrate the schema","dependsOn":[]},{"id":"deploy","dependsOn":["migration"]}]}}
```

A bound Project Manager uses the existing board. Inspect the Ticket and use its current record revision.

```json
{"action":"replan","work_id":"deployment","expected_record_revision":3,"add_dependencies":["migration"],"reason":"Migrate before deploying"}
```

This adds prerequisites in the same Project to an unassigned, unpaused Draft or Ready card. It cannot relax an existing constraint or grant a tool. Only an authorized owner can revise the execution contract. To upgrade an eligible older Draft, use the existing UpdateContract operation to keep Task and add Read if needed. For creation, authorize Write and use SetArtifactVerification with the exact required new files. Inspect the card again before making it Ready. The managed path cannot overwrite files, edit outside the worktree or launch a general shell. Existing Task-only cards keep their current scope.
