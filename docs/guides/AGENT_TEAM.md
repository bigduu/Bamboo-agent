# Use Agent Team across batches

[简体中文](AGENT_TEAM.zh-CN.md)

Use a team when each part can be checked independently. For example, two members can review separate regions while the main session checks the accounting rule and adds the totals. A single short file, steps that depend on one another, or edits to the same lines usually work better in one session.

## Assign the first batch

Name the owners, say when to reuse them, specify the evidence you need, and explain when to check the original files. You can use the message directly in an ordinary Root session. HTTP clients send these examples to `POST /api/v1/chat`. They assume a configured default model and readable input files in the active workspace.

```json
{
  "root_orchestration_prompt": true,
  "message": "For this batch send two SubAgents in parallel, one per region. Reuse each region's member in later batches when possible. Ask for the source, filter, subtotal and any gaps. Check their reports and combine them. Reopen an input for missing or conflicting evidence, changed data or a requested recheck. Batch 1 has east1.txt and west1.txt. Read only these files. Sum amount for status=paid in each, ignoring void. Reply only with RESULT=east,west,total using three integers."
}
```

The flag enables delegation guidance. Dispatch still depends on the model, available tools, permissions and capacity. If parallel review is required every time, say so explicitly and ask for any blocked work to be reported. Include that requirement in your acceptance checks.

## Continue in the same session

Wait for the batch to finish, then substitute the returned `session_id`. Leaving the flag out preserves the setting. Asking for a plan alone leaves the choice to delegate to the model.

```json
{
  "session_id": "REPLACE_WITH_SESSION_ID",
  "message": "Use Task to plan both independent checks and the final sum, then complete batch 2. Read only east2.txt and west2.txt. Sum amount for status=paid in each, ignoring void. Reply only with RESULT=east,west,total using three integers."
}
```

Refer to members by responsibility. A temporary address from a past tool call can expire, even after a planning step. Describe changed scope and request a fresh reviewer when independence matters.

## Return to direct handling

```json
{
  "session_id": "REPLACE_WITH_SESSION_ID",
  "root_orchestration_prompt": false,
  "message": "Handle this only in the current session without delegating new work. State the last batch's filter in one sentence."
}
```

The flag turns off ordinary delegation guidance. Permissions, Ultra mode and work already in progress are separate controls.

## Check delivery

Check which inputs each member read, the evidence returned, the main session's verification and the final output format. Recheck affected inputs when evidence is missing, conflicting or stale. A dispatch receipt alone cannot establish completion. Include members, retries and failed calls when comparing cost. Retained member history can also add expense.

See the [Chat API](API.md#create-chat-message) and [event and history examples](GETTING_STARTED.md#b-http-server--curl).
