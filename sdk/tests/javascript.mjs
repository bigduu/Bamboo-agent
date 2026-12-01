import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { BambooApiError, BambooClient } from "../typescript/dist/index.js";

const client = new BambooClient({ baseUrl: process.argv[2] + "/api/v1/" });
const options = { signal: AbortSignal.timeout(30_000) };
const marker = "Bamboo SDK JavaScript " + randomUUID();
const chatOptions = { ...options, idempotencyKey: randomUUID() };
const chat = await client.chat({ message: marker }, chatOptions);
const id = chat.session_id;
assert.equal((await client.chat({ message: marker }, chatOptions)).session_id, id);
assert.equal((await client.getSession(id, options)).session.id, id);
await assert.rejects(client.history(randomUUID(), options), error =>
  error instanceof BambooApiError && error.status === 404 && Boolean(JSON.parse(error.body).error));

async function waitForSettledRun(status) {
  for (let attempt = 0; attempt < 100; attempt++) {
    const { session } = await client.getSession(id, options);
    if (!session.is_running && session.last_run_status === status) return;
    await delay(25, undefined, options);
  }
  throw new Error("Bamboo did not persist run status " + status);
}

for (const turn of [0, 1]) {
  if (turn) await client.chat({ session_id: id, message: marker + " follow-up" }, options);
  const events = await client.events(id, options);
  try {
    const executeOptions = { ...options, idempotencyKey: randomUUID() };
    const run = await client.execute(id, {}, executeOptions);
    if (turn === 0) assert.ok(run.run_id);
    assert.ok(["started", "already_running", "completed"].includes(run.status));
    assert.deepEqual(await client.execute(id, {}, executeOptions), run);
    let text = "";
    let completed = false;
    for await (const event of events) {
      if (event.type === "token") text += event.content;
      if (event.type === "complete") completed = true;
    }
    assert.equal(text, "Bamboo SDK 你好");
    assert.equal(completed, true);
  } finally {
    await events.close();
  }
  await waitForSettledRun("completed");
}
const history = await client.history(id, options);
assert.deepEqual(history.messages.filter(message => message.role === "user").map(message => message.content),
  [marker, marker + " follow-up"]);
assert.equal(history.messages.filter(message => message.role === "assistant" && message.content === "Bamboo SDK 你好").length, 2);

await client.chat({ session_id: id, message: "Bamboo SDK hold" }, options);
const events = await client.events(id, options);
try {
  await client.execute(id, {}, options);
  let runId;
  for (let attempt = 0; !runId && attempt < 100; attempt++) {
    const { sessions } = await client.activeRuns(options);
    runId = sessions.find(session => session.session_id === id)?.run_id;
    if (!runId) await delay(25, undefined, options);
  }
  assert.ok(runId, "run must appear in the active snapshot");
  await assert.rejects(client.stop(id, "stale-run", options), error =>
    error instanceof BambooApiError && error.status === 409);
  assert.equal((await client.stop(id, runId, options)).run_id, runId);
} finally {
  await events.close();
}
await waitForSettledRun("cancelled");
