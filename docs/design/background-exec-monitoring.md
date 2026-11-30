# Background monitoring for the yielding shell API

The standard model catalog uses `exec_command` and `write_stdin` for the
yielding shell protocol. Explicit SDK catalogs can select foreground `bash`.

An ordinary `exec_command` remains pull based: it yields an owner-scoped handle,
and `write_stdin` retrieves incremental output and the real terminal result.

An ordinary Root can ask the Host to wait for a non-interactive command with
`SubAgent`, `intent=wait`, and `target` set to its exact `exec_command`
`session_id`. A command continues running while the Root advances independent
work. Wait when a dependent step needs the command's outcome. A supported chat
Host commits the existing exec wait and delivers the terminal result through
SessionInbox. Headless runs wait for the same capture in the active run, with
run cancellation and the CLI timeout still available. Both paths use the
original process and require zero model requests while waiting.

For input or incremental output, use `write_stdin`. A process with open stdin
must be handled there before waiting for exit. A lost command handle leaves
its outcome unknown. The wait result reports the command's real exit code,
including nonzero exits, and preserves the existing unread output cursor.

When repeated empty polling reaches the existing trusted quiet-poll boundary in
a Human-controlled Root, a capable Host can hand that exact command to background
monitoring before spending another diagnostic model request.

The runner reserves the existing capture, then commits an ordinary assistant
handoff notice and the existing `WaitingForBashState` together. The suspension
keeps the normal composer recovery and Human steering path available. It creates
no pending question, second job store, process, permission grant, or command retry.
If durable persistence or a capable completion hook is unavailable, the current
finite diagnostic policy still applies.

A Root with `no_human_approver` can wait in its active runner. An explicit longer
empty `write_stdin` wait for a command with closed stdin can continue within
the tool deadline. Short polls keep their requested wait. After three empty
results and the advisory, a sole follow-up empty poll of the same handle can
hand off waiting to the runner. The tool result is paired first. The active run
waits up to 180 seconds for the terminal capture and sends its bounded result
before the next model request. On expiry, it reports the unconfirmed outcome
and keeps the live command and handle available. A new empty poll is required
before another bounded wait can start. Run cancellation interrupts the wait.

A Human follow-up that repeatedly polls the same quiet handle yields back to
the existing wait. It keeps the original monitor and waits for the actual
completion. At a provider boundary, a newly admitted terminal result supersedes
quiet observations for that handle so the model can act on the result.

The monitor waits for the same drained terminal capture as `write_stdin` without
provider requests. It takes a bounded snapshot without advancing the pull cursor.
Completion enters SessionInbox as `background_exec_completed` while the exact
Session lifetime, originating Run, command handle, and wait still match. The
Host rechecks ownership when it clears the wait and again when the Inbox
selects the completion. An owned Root resumes through the exact completion
receipt. A newer task can still inspect the earlier command with `write_stdin`
within the existing output retention window. A staged result whose waiter was
superseded is retained in the Inbox cancellation record. It has no activation
or model-input authority.

If a Root saves the typed completion and its admission cursor before the Inbox
ACK, the exact checkpoint can finish startup while it remains the current input.
Recovery acknowledges that receipt and uses the saved message once.

Runtime checkpoints reconcile a previously committed wait against durable
state before saving a runner's older snapshot. Exact retries use the same
completion identity. Normal exec completion runs its original tool hooks once.

The existing shell-wait backstop covers completion during suspension finalization
and re-arms after Host restart. If the session still records a background shell
suspension and its wait is missing, startup and periodic reconciliation restore
the wait using its saved exec handle or the session's live legacy Bash shells.
When no handle can be recovered, the reconciler allows one sweep interval for
the wait to settle, then resumes with an unconfirmed outcome notice. An
ordinary Root commits that notice through its reserved, bound continuation.
The commit checks the original wait and honors any previously recorded Stop.

The backstop checks the captured handles. Losing a live handle or reaching the wait
ceiling is an unknown outcome; the recovery notice requests a real status check
with `write_stdin` and does not authorize replaying the command. Host restart does
not reconstruct an OS process. Unread terminal output retains its existing
five-minute expiry; the completion envelope remains in the durable inbox.

The Host owner can stop the exact command selected from a suspended Root's
monitoring notice. Bamboo records the stop intent before terminating the owned
process group and suppresses that command's automatic resume. The original
wait stays retryable until process exit is confirmed. An independently queued
user message keeps its existing scheduling behavior.
