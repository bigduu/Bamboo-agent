# Bamboo Agent SDKs

Connect Python, JavaScript, TypeScript, Go or Java to a running
`bamboo serve` instance with a configured model. The clients default to
`http://127.0.0.1:9562` in Python and JavaScript/TypeScript. Go and Java
take a server URL when creating the client. Each client also accepts an
explicit URL ending in `/api/v1` or a reverse-proxy prefix.

| Operation | HTTP route beneath `/api/v1` |
| --- | --- |
| Discover server and access capabilities | `GET /bootstrap` |
| Send a message and start or join its turn | `POST /chat` |
| Resume pending work without adding a message | `POST /chat` with `action: "resume"` |
| Find the currently active run IDs | `GET /runs/active` |
| Read session metadata | `GET /sessions/{id}` |
| Read conversation history | `GET /sessions/{id}/history` |
| Subscribe to session events | `GET /sessions/{id}/events` |
| Stop a particular run | `POST /sessions/{id}/stop` |

`chat` admits the input and starts or joins its run. Its response includes the
`session_id`, `stream_url`, status, and a `run_id` when assigned. To continue the
conversation, send the next message with the same `session_id`. Pass per-turn
settings such as `skill_mode` or `no_human_approver` in `execution`. An optional
idempotency key allows a caller to repeat the same submission after a timeout
within the server process's replay window. A `start_failed` receipt identifies
the accepted input and includes the startup error. Call `resume` on the existing
session to retry pending work without appending the message. A settled session
can return `completed` without a run ID.

A `queued` receipt and an `accepted` input replay carry the admitted `message_id`. Its worker may take
ownership before a run ID is available. Poll `replyTo` (Python `reply_to`, Go
`ReplyTo`) with the session and message IDs until it returns text or your
deadline expires. This read requests `require_cursor=true`, so a missing input returns an empty
result without transferring older messages. Once the cursor exists, it checks for a visible
assistant reply, and stops at the next user. A session-wide completion can
describe an older input. Resubmitting the message would start another mutation.

For a started turn, subscribe to events as soon as Chat returns. A fast response can finish before
the subscription opens. Fetch the session history after the stream ends for
the complete reply.

Each event carries its Bamboo `type` and JSON fields. The clients consume
`[KEEPALIVE]` and finish at `[DONE]`. A closed connection without `[DONE]`
raises an error. The stream describes a session and can deliver events from
its children. After a `complete` event and the end of the stream, a sequential
caller can read session detail until `is_running` is false and
`last_run_status` is `completed` before fetching the final history or sending
the next turn. Use a deadline on that wait. The stream can also deliver
`error`, `cancelled`, and events for interactive prompts.

Use the `run_id` returned by Chat or the active-runs snapshot when stopping a run. The client checks
for `http.single_chat_turn.v1` and the stop receipt confirms the same run.
`bootstrap` reports server access capabilities. For servers that require
device authentication, pass the paired device token and device ID together
when constructing the client. HTTP errors expose the status and response
body for application handling. [Bamboo API reference](../docs/guides/API.md)

## Python

Install from the checkout using Python 3.11 or later.

```sh
python -m pip install ./sdk/python
```

```python
from time import monotonic, sleep
from bamboo_sdk import BambooClient

client = BambooClient()
chat = client.chat({"message": "Say hello in one sentence."})
if chat["status"] in ("queued", "accepted") and chat.get("message_id"):
    deadline = monotonic() + 60
    while (reply := client.reply_to(chat["session_id"], chat["message_id"])) is None:
        if monotonic() >= deadline:
            raise TimeoutError("Waiting for the queued reply")
        sleep(1)
    print(reply)
else:
    with client.events(chat["session_id"]) as events:
        for event in events:
            if event["type"] == "token":
                print(event.get("content", ""), end="", flush=True)
```

## JavaScript and TypeScript

Pack the shared module from the checkout and install the resulting archive
in your application. The package contains JavaScript and TypeScript
declarations and supports Node.js 22.14 or later.

```sh
npm ci --prefix sdk/typescript
npm pack ./sdk/typescript
```

```sh
npm install /path/to/bigduu-bamboo-sdk-0.0.0.tgz
```

This example can run as JavaScript or compile as TypeScript.

```javascript
import { BambooClient } from "@bigduu/bamboo-sdk";

const client = new BambooClient();
const options = { signal: AbortSignal.timeout(60_000) };
const chat = await client.chat({ message: "Say hello in one sentence." }, options);
if ((chat.status === "queued" || chat.status === "accepted") && chat.message_id) {
  let reply;
  while ((reply = await client.replyTo(chat.session_id, chat.message_id, options)) === undefined) {
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  console.log(reply);
} else {
  const events = await client.events(chat.session_id, options);
  try {
    for await (const event of events) {
      if (event.type === "token") console.log(event.content);
    }
  } finally {
    await events.close();
  }
}
```

## Go

Use Go 1.18 or later. From your application's module, resolve the SDK to
your Bamboo checkout.

```sh
go mod edit -require=github.com/bigduu/Bamboo-agent/sdk/go@v0.0.0
go mod edit -replace=github.com/bigduu/Bamboo-agent/sdk/go=/path/to/Bamboo-agent/sdk/go
```

Import the module as `bamboo` and construct the client with
`bamboo.NewClient(serverURL, bamboo.Options{})`. The client methods take a
`context.Context`. For `ChatQueued`, poll `ReplyTo(ctx, chat.SessionID, chat.MessageID)` until it returns text or the context expires. For a started turn, call `Events`, close the stream when
finished, and read `Next()` until `io.EOF`. [Runnable Go example](./go/client_test.go)

## Java

Install the Maven module locally using JDK 17 or later.

```sh
mvn -f sdk/java/pom.xml install
```

Add `io.github.bigduu:bamboo-agent-sdk:0.0.0` to your Maven dependencies.
Construct `io.github.bigduu.bamboo.BambooClient` with a `URI`. Its responses
are Jackson JSON objects. For `BambooClient.CHAT_QUEUED`, poll `replyTo(sessionId, messageId)` until a reply is available or your deadline expires. For a started turn, open `events(id)` in a try-with-resources block and
call `next()` until it returns `null`. [Runnable Java example](./tests/Smoke.java)

## Verification

Run the same lifecycle checks in each runtime against an isolated copy
of Bamboo with a loopback fixture model. The checks cover a new session,
a follow-up in the same session, Unicode SSE, idempotent Chat replay, fast completion before subscribe, resumption,
history, and rejection of a stale run ID before successful cancellation.

```sh
npm ci --prefix sdk/typescript
npm run build --prefix sdk/typescript
mvn -f sdk/java/pom.xml package dependency:build-classpath -Dmdep.outputFile=target/sdk-classpath
node sdk/tests/smoke.mjs /absolute/path/to/bamboo
```

Set `BAMBOO_SDK_TEST_PYTHON` to your Python 3.11+ executable if it differs
from `python3`.
