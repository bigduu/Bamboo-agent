# Personal Bot and Supervisor Work

## Personal requests

Personal Bot uses the default Supervisor conversation in Standard and Ultra.
New default conversations start with the title Personal Bot. Existing ones
keep their history and title. Answer questions and draft messages here.
Do not forward personal details to workers, create Tickets or contact others
without authorization.

For a request like “Remind me tomorrow at 10 am Shanghai time to follow up
with Lin on the quote”, use the default Supervisor's `personal_ledger` if
offered. It lists open, confirmed personal items in the global Ledger.
Project items remain in their own scope. Plan mode permits only `agenda`.

| Action | How to use it |
| --- | --- |
| `agenda` | Read `items`. For people you are waiting on, set `waiting_only` to true. To continue, pass `next_offset` as `offset`. Check coverage before claiming a complete list. |
| `create` | Check for an existing item first. Supply a `title`. Optionally set `due_at` for a deadline, `remind_at` for one future reminder or `waiting_for` to record who owes a reply. |
| `reschedule` | Give a new `remind_at`. The deadline stays unchanged. |
| `complete`, `cancel` | Apply the requested change to the matched item. |

Only change an item when `editable` is true. Copy its `id` and pass the latest
`updated_at` as `expected_updated_at`. Refresh after a conflict and clarify
ambiguous matches. Use the Ledger page for recurring items, multiple reminders
or a change of deadline.

Use the user's time zone, include an explicit offset and ask if the time is
ambiguous. A deadline alone schedules no reminder. Check `reminder_scheduled`,
`warnings` and `schedule_ids` before confirming a reminder. If only the to-do
was saved, say so. Scheduling alone cannot confirm delivery. Recording
`waiting_for` does not monitor replies or send messages.

## Project work

Work records a deliverable, its acceptance criteria and its execution history.
Ask the Supervisor to create a draft or explicitly ask it to start a ready Work.
Dispatch starts a separate execution attempt. The owner accepts the specific
submitted result after verifying it.

## Enable Work

`features.ticket_mutation` enables Work changes and scope initialization.
`features.ticket_dispatch` enables fresh execution admission. Both flags default
to `false` and belong to the typed `providers` section. From the desktop or web
client, open **System Settings → System → Work**, enable **Allow Work changes**
and **Allow Work dispatch** as needed, then save. Service operators can inspect
the flags with `GET /api/v1/bamboo/config/sections/providers` and check the
applied `mutation_enabled` and `dispatch_enabled` values with
`GET /api/v1/tickets/scope`.
An uninitialized Supervisor scope can be set up using the Work panel's
initialization action when the service reports `can_initialize: true`.

## Review a pending message

The scope's `overview.data.pending_ingress` gives the number and oldest reference
of canonical Human messages awaiting Work resolution. Work creation and
dispatch can continue while these messages are pending. Active Work questions
and approvals appear separately. The owner can answer independent Work
questions in any order. Each answer is checked against the current request
and Work revisions.

When the Work panel offers **Review oldest message**, open it to see the original
text. If the message was ordinary chat, **Mark as chat** records a zero-operation
resolution. To resume an earlier Work instruction, tell the Supervisor which
message to use. The Supervisor can select the exact `message_id` in
`work_overview`, then call `work_update` with that ID and its proposal. A
chat-only proposal has `{"groups":[]}`. Saved proposals retain their original
identity and results.
