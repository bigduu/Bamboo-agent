import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { delimiter, join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const sdk = fileURLToPath(new URL("../", import.meta.url));
const command = promisify(execFile);
const model = "gpt-4o-mini";
const fixtureToken = "bamboo-sdk-fixture-only";
const answer = "Bamboo SDK 你好";

const binary = process.argv[2];
if (!binary) throw new Error("Usage: node sdk/tests/smoke.mjs /path/to/bamboo");
const classpath = [
  join(sdk, "java/target/bamboo-agent-sdk-0.0.0.jar"),
  (await readFile(join(sdk, "java/target/sdk-classpath"), "utf8")).trim(),
].join(delimiter);

async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server.address().port;
}

function close(server) {
  return new Promise(resolve => {
    server.close(resolve);
    server.closeAllConnections();
  });
}

const provider = createServer((req, res) => {
  serveProvider(req, res).catch(() => res.destroy());
});

async function serveProvider(req, res) {
  if (req.headers.authorization !== "Bearer " + fixtureToken) {
    res.writeHead(401).end();
    return;
  }
  if (req.method === "GET" && req.url === "/v1/models") {
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ data: [{ id: model }] }));
    return;
  }
  if (req.method !== "POST" || req.url !== "/v1/chat/completions") {
    res.writeHead(404).end();
    return;
  }
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const request = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  assert.equal(request.model, model);
  const user = request.messages.findLast(message => message.role === "user");
  if (request.stream) {
    res.writeHead(200, { "Content-Type": "text/event-stream" });
    res.flushHeaders();
    if (user?.content === "Bamboo SDK hold" ||
        (Array.isArray(user?.content) && user.content.some(part => part.text === "Bamboo SDK hold"))) {
      return;
    }
    // First turns exercise live Unicode SSE. Follow-ups complete before the clients subscribe.
    if (!JSON.stringify(user?.content).includes("follow-up")) await delay(500);
    if (res.destroyed) return;
    const writeFrame = (delta, finish_reason) => res.write("data: " + JSON.stringify({
      id: "sdk-fixture", choices: [{ index: 0, delta, finish_reason }],
    }) + "\n\n");
    writeFrame({ role: "assistant", content: answer }, null);
    writeFrame({}, "stop");
    res.end("data: [DONE]\n\n");
  } else {
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({
      id: "sdk-fixture", choices: [{ index: 0, message: { role: "assistant", content: answer }, finish_reason: "stop" }],
    }));
  }
}

// Exercise cursor ambiguity deterministically alongside each client's real Host lifecycle.
const queuedReads = new Map();
const queuedFixture = createServer(async (req, res) => {
  const send = data => res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(data));
  if (req.method === "POST" && req.url === "/api/v1/chat") {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const { message: session } = JSON.parse(Buffer.concat(chunks).toString());
    queuedReads.set(session, 0);
    return send({ status: "queued", session_id: session, stream_url: "/events", message_id: "input /🙂" });
  }
  const url = new URL(req.url, "http://localhost");
  const session = /^\/api\/v1\/sessions\/([^/]+)\/history$/.exec(url.pathname)?.[1];
  if (req.method !== "GET" || !queuedReads.has(session) || url.searchParams.get("since_message_id") !== "input /🙂" || url.searchParams.get("require_cursor") !== "true") {
    res.writeHead(404).end();
    return;
  }
  const attempt = queuedReads.get(session);
  queuedReads.set(session, attempt + 1);
  const assistant = content => ({role:"assistant", content});
  const successor = [{role:"user", content:""}, assistant("later answer")];
  const cases = [
    { is_delta:false, cursor_found:false, total_message_count:0, messages:[] },
    { is_delta:false, messages:[assistant("earlier answer")] },
    { is_delta:true, messages:[{...assistant("progress"), phase:"commentary"}, {...assistant("calling"), tool_calls:[{}]}] },
    { is_delta:true, messages:successor },
    { is_delta:true, truncated:true, messages:[assistant("truncated tail")] },
    { is_delta:true, messages:[assistant("queued answer"), ...successor] },
  ];
  return send({ session_id:session, truncated:false, ...cases[Math.min(attempt, cases.length - 1)] });
});

const allocation = createServer();
const port = await listen(allocation);
await close(allocation);
const baseUrl = "http://127.0.0.1:" + port;
const dir = await mkdtemp(join(tmpdir(), "bamboo-sdk-smoke-"));
const log = join(dir, "server.log");
let child;
let exit;
try {
  const providerPort = await listen(provider);
  const queuedPort = await listen(queuedFixture);
  const staticDir = join(dir, "static");
  await mkdir(staticDir);
  await writeFile(join(dir, "config.json"), JSON.stringify({
    memory: { auto_dream_enabled: false, gardener_enabled: false },
    default_provider_instance: "openai",
    provider_instances: { openai: {
      provider_type: "openai", api_key_from_env: true, model,
      base_url: "http://127.0.0.1:" + providerPort + "/v1",
    } },
  }));
  const output = await open(log, "w");
  try {
    child = spawn(resolve(binary), ["serve", "--bind", "127.0.0.1", "--port", String(port),
      "--data-dir", dir, "--static-dir", staticDir, "--workers", "1", "--parent-pid", String(process.pid)], {
      cwd: dir,
      env: {
        PATH: process.env.PATH,
        BAMBOO_OPENAI_API_KEY: fixtureToken,
        BAMBOO_JIANDU_DATA_DIR: join(dir, "jiandu"),
        RUST_LOG: "warn,bamboo_server::server::entrypoints=info",
      },
      stdio: ["ignore", output.fd, output.fd],
    });
    exit = new Promise(resolve => {
      child.once("close", resolve);
      child.once("error", resolve);
    });
  } finally {
    await output.close();
  }
  let bootstrap;
  for (let attempt = 0; attempt < 300; attempt++) {
    if (child.exitCode !== null || child.signalCode !== null) break;
    const text = await readFile(log, "utf8");
    if (text.includes("Unified server running on " + baseUrl)) {
      const response = await fetch(baseUrl + "/api/v1/bootstrap", {
        signal: AbortSignal.timeout(1000), redirect: "error",
      }).catch(() => null);
      if (response?.ok) {
        bootstrap = await response.json();
        break;
      }
    }
    await delay(100);
  }
  assert.equal(bootstrap?.server?.product, "bamboo", "Bamboo fixture must start");
  assert.ok(bootstrap.capabilities.includes("http.single_chat_turn.v1"));
  const cases = [
    ["JavaScript", process.execPath, [join(sdk, "tests/javascript.mjs"), baseUrl]],
    ["Python", process.env.BAMBOO_SDK_TEST_PYTHON || "python3", [join(sdk, "tests/python.py"), baseUrl]],
    ["Go", "go", ["test", "-count=1", "./..."]],
    ["Java", "java", ["-cp", classpath, join(sdk, "tests/Smoke.java"), baseUrl]],
  ];
  const outcomes = await Promise.allSettled(cases.map(async ([language, executable, args]) => {
    await command(executable, args, {
      cwd: language === "Go" ? join(sdk, "go") : dir,
      timeout: 60_000,
      env: {
        ...process.env,
        PYTHONPATH: join(sdk, "python"),
        BAMBOO_SDK_TEST_URL: baseUrl,
        BAMBOO_SDK_QUEUED_FIXTURE: "http://127.0.0.1:" + queuedPort,
      },
    });
    console.log(language + " passed against Bamboo " + bootstrap.server.version);
  }));
  const failures = outcomes.flatMap((outcome, index) =>
    outcome.status === "rejected" ? [new Error(cases[index][0] + " smoke failed", { cause: outcome.reason })] : []);
  if (failures.length) throw new AggregateError(failures, "SDK smoke failed");
} catch (error) {
  console.error((await readFile(log, "utf8").catch(() => "")).split("\n").slice(-25).join("\n"));
  throw error;
} finally {
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill();
    const finished = await Promise.race([exit.then(() => true), delay(5000, false, { ref: false })]);
    if (!finished) {
      child.kill("SIGKILL");
      await exit;
    }
  }
  await close(provider);
  await close(queuedFixture);
  await rm(dir, { recursive: true, force: true });
}
