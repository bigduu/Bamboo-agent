import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { BambooApiError, BambooClient } from "../typescript/dist/index.js";

const client = new BambooClient({ baseUrl: process.argv[2] + "/api/v1/" });
const options = { signal: AbortSignal.timeout(30_000) };
const marker = "Bamboo SDK JavaScript " + randomUUID();
const chatOptions = { ...options, idempotencyKey: randomUUID() };
const initial = { message: marker, execution: { no_human_approver: false } };
const chat = await client.chat(initial, chatOptions);
const id = chat.session_id;
assert.ok(chat.run_id || (chat.status === "queued" && chat.message_id));
assert.deepEqual(await client.chat(initial, chatOptions), chat);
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

async function waitForReply(inputId) {
  for (let attempt = 0; attempt < 60; attempt++) {
    const reply = await client.replyTo(id, inputId, options);
    if (reply !== undefined) return reply;
    await delay(100, undefined, options);
  }
  throw new Error("The admitted input did not receive a reply");
}
for (const turn of [0, 1]) {
  const run = turn ? await client.chat({ session_id: id, message: marker + " follow-up" }, options) : chat;
  if (run.status === "queued") {
    assert.equal(await waitForReply(run.message_id), "Bamboo SDK 你好");
    await waitForSettledRun("completed");
    continue;
  }
  assert.ok(["started", "already_running", "completed"].includes(run.status));
  if (turn) await waitForSettledRun("completed");
  const events = await client.events(id, options);
  try {
    let text = "";
    let completed = false;
    for await (const event of events) {
      if (event.type === "token") text += event.content;
      if (event.type === "complete") completed = true;
    }
    if (!turn) assert.equal(text, "Bamboo SDK 你好");
    assert.equal(completed, true);
  } finally {
    await events.close();
  }
  await waitForSettledRun("completed");
}
assert.equal(await waitForReply(chat.message_id), "Bamboo SDK 你好");
assert.equal(await client.replyTo(id, randomUUID(), options), undefined);
assert.equal((await client.resume(id, {}, options)).status, "completed");
const history = await client.history(id, options);
assert.deepEqual(history.messages.filter(message => message.role === "user").map(message => message.content),
  [marker, marker + " follow-up"]);
assert.equal(history.messages.filter(message => message.role === "assistant" && message.content === "Bamboo SDK 你好").length, 2);

await client.chat({ session_id: id, message: "Bamboo SDK hold" }, options);
const events = await client.events(id, options);
try {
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

if (process.env.BAMBOO_SDK_QUEUED_FIXTURE) {
  const probe = new BambooClient({ baseUrl: process.env.BAMBOO_SDK_QUEUED_FIXTURE });
  const queued = await probe.chat({ message: "javascript" }, options);
  assert.equal(queued.status, "queued"); assert.equal(queued.run_id, undefined);
  for (const expected of [undefined, undefined, undefined, undefined, undefined, "queued answer"]) {
    assert.equal(await probe.replyTo(queued.session_id, queued.message_id, options), expected);
  }
}
