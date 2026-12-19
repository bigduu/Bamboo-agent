# Bounded goal timeout recovery

Goal recovery is disabled by default. A session's `gold_config` can enable it:

```json
{
  "enabled": true,
  "auto_continue_enabled": true,
  "goal": "Finish and verify the requested change",
  "recovery": {
    "max_attempts": 3,
    "max_elapsed_seconds": 900
  }
}
```

Lotus Next exposes these choices in the goal editor. Recovery requires an active goal, no pending completion declaration, no input/child/Bash suspension, available run budget, and coordinated persistence.

After the ordinary three turn attempts, only structured replay-safe stream timeouts can reserve an extra attempt. A timeout after any semantic output or a partially emitted tool call is ineligible. Formatted provider error strings never qualify for these extra attempts.

A reservation records its counter, goal identity, start time and next attempt time in session metadata before waiting. Extra attempts use exponential backoff from five seconds up to sixty seconds. The policy caps attempts at ten and the recovery window at one hour even if a larger value is supplied. The run's accumulated token/tool/subagent limits still apply; recovery does not replenish them. The current run retains ownership, so no second execution is launched. Stop interrupts both ordinary retry waits and recovery waits.

Counters persist across reloads and are scoped to the goal. A resumed goal respects any remaining recorded backoff. A timeout retry reservation alone does not start an idle session after a process restart; an explicit resume retains the existing retry budget. Terminal goals, corrupt recovery records and elapsed recovery windows do not receive extra retries. No account routing, provider-specific message matching, or unrestricted watchdog is introduced.

## Completion and restart

A terminal Gold review confirms achievement before the Goal becomes complete.
A Goal using automatic continuation checks each natural stop candidate once.
A continue verdict starts another work round within the Run's resource limits. Set
`gold_config.post_round_evaluation_enabled` to `true` to add observations after
tool rounds. A blocked report goes through Gold review regardless of
the number of prior attempts. The terminal gate accepts a blocked verdict when
it meets the confidence threshold, identifies a required external prerequisite,
and gives no actionable next step. The saved continuation count records how many
automatic work rounds have started. If the no-progress guard stops the Run or
verification becomes unavailable, the objective and review history remain
available for resume. The old `max_auto_continuations` config field is accepted
for compatibility with stored settings. The previous `continuation_budget`
stop reason remains readable in saved history.

At each autonomous stop, Bamboo rechecks tracked delivery conditions before
accepting achievement, even if the agent skipped `update_goal`. The review
also checks tool receipts since the latest human message. Hidden continuations
preserve that evidence. A failed, ambiguous or incomplete result, a running
command or a nonzero exit requires a later check. Gold must cite its
`verification_id` from up to eight eligible observations. A declaration, wait
acknowledgment or parallel sibling cannot verify recovery. The runtime validates
the reference and execution status. Gold judges relevance to the objective.

If evidence is insufficient, the published and saved verdict becomes
`continue` with a verification step. The gate never replays the operation.
For an expected negative result, verify the expected behavior independently.
The normal budget and no-progress limits still apply. Text-only turns without
tracked delivery conditions require no tool citation.

A session can explicitly set `gold_config.resume_after_restart` to `true`
to allow one startup continuation of that Goal. This applies to an ordinary
locally owned Root when Bamboo saved the continuation and had yet
to admit its next model round. The running owner withdraws the checkpoint
before starting that round. Startup verifies the Session lifetime, the Goal,
the last committed message, and the expired Actor owner before taking the
checkpoint. Pending waits, newer input, a separate Loop, an execution-specific
budget or deadline, and process loss after the next round starts require
ordinary recovery.

Use `/goal resume` to explicitly continue a stopped or interrupted Goal
with the same saved history, continuation count, and timeout recovery record.
Accepting the request reactivates a blocked or budget-limited Goal and clears
its previous stop reason. Resolve outstanding waits and verify any tool call
with an unknown result before resuming.
Chat clients can submit the command through
`POST /api/v1/sessions/{session_id}/goal/resume`. Bamboo starts that run under
its Root owner as part of accepting the request.

A completed Goal normally returns its status when resumed. If a current
delivery check has reopened, for example after a change to the reviewed Git
head or withdrawal of a Ticket acceptance, an explicit resume can reactivate
that same Goal for verification. Bamboo checks the evidence again under
the execution reservation. It preserves the evaluation history, prior
continuation count and current permissions. A pending wait, newer input in
the Inbox or replacement of the saved Goal prevents a stale resume.

`GET /api/v1/sessions/{session_id}/orchestration` reports the saved
`goal_delivery_v1.checkpoint_status` and whether the completed Goal
`needs_reverification`. Reading the response never schedules work.
`guardian_review_v1` describes the review of an earlier run. It supplies
neither a delivery receipt nor permission to repeat a write.

Use `/goal clear` to retire the saved objective. A replacement Goal does
not grant any tool permission. To withdraw permission for an outstanding
write, deny its approval or change the session to read-only Plan mode.
Replacing or withdrawing an existing keyed user constraint also retires
an unexecuted write requested under the previous instruction. The next
write must be evaluated afresh. Revising a constraint cannot grant
permission or undo work that has already started.
