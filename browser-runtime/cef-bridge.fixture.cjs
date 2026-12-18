'use strict';
const { test } = require('node:test');
const { chromium } = require('playwright-core');
const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const fs = require('node:fs');
const net = require('node:net');
const { once } = require('node:events');
const readline = require('node:readline');
const { smoke } = require('./cef-smoke.cjs');
const { probe } = require('./only-smoke.cjs');

// Exercise the actual Host and Playwright CDP transport against a disposable
// Chromium page acting as the native view. No TCP debugger, account or CEF app.
const options = { skip: process.platform === 'win32', timeout: 60000 };
test('native host rejects peers without clean context support', options, async t => {
  const root = fs.mkdtempSync('/tmp/bamboo-cef-');
  const endpoint = root + '/test.sock';
  const token = randomBytes(32).toString('hex');
  const server = net.createServer(socket => {
    readline.createInterface({ input: socket }).on('line', line => {
      assert.equal(JSON.parse(line).op, 'hello');
      socket.write('{"op":"ready"}\n');
    });
  });
  t.after(() => {
    server.close();
    fs.rmSync(root, { recursive: true, force: true });
  });
  server.listen(endpoint); await once(server, 'listening');
  await assert.rejects(smoke(null, { BODHI_CEF_SOCKET: endpoint, BODHI_CEF_TOKEN: token }),
    { code: 'browser_unavailable' });
});
test('native socket binds one chat to one page and closes it', options, async t => {
  await withSocket(t, 4, credentials => smoke(null, credentials, true), true);
});
test('native-only host keeps clean storage per scope, with no child launch', options, async t => {
  await withSocket(t, 16, probe, false);
});
test('native fixture rejects a late CDP request for a retired page on its original channel', options, async t => {
  await withSocket(t, 1, async ({ BODHI_CEF_SOCKET, BODHI_CEF_TOKEN }) => {
    const socket = net.createConnection(BODHI_CEF_SOCKET);
    socket.setTimeout(10000, () => socket.destroy());
    const lines = readline.createInterface({ input: socket })[Symbol.asyncIterator]();
    const send = record => socket.write(JSON.stringify(record) + '\n');
    async function receive(op) {
      const { value, done } = await lines.next();
      assert.ok(!done, `missing ${op} reply`);
      const record = JSON.parse(value);
      assert.equal(record.op, op);
      return record;
    }
    const id = randomBytes(16).toString('hex');
    try {
      send({ op: 'hello', token: BODHI_CEF_TOKEN });
      await receive('ready');
      send({ op: 'create', id, context: 'shared' });
      assert.equal((await receive('created')).id, id);
      send({ op: 'close', id });
      assert.equal((await receive('closed')).id, id);
      send({ op: 'cdp', id, message: { id: 7, method: 'Runtime.enable' } });
      const reply = await receive('cdp');
      assert.equal(reply.id, id);
      assert.equal(reply.message.id, 7);
      assert.equal(reply.message.error.code, -32000);
    } finally {
      socket.destroy();
    }
  }, false);
});
test('native fixture fails the owning test for CDP on an unknown page', options, async t => {
  await assert.rejects(withSocket(t, 0, async ({ BODHI_CEF_SOCKET, BODHI_CEF_TOKEN }) => {
    const socket = net.createConnection(BODHI_CEF_SOCKET);
    socket.write(JSON.stringify({ op: 'hello', token: BODHI_CEF_TOKEN }) + '\n');
    await once(socket, 'data');
    socket.end(JSON.stringify({
      op: 'cdp', id: randomBytes(16).toString('hex'), message: { id: 7, method: 'Runtime.enable' },
    }) + '\n');
    await once(socket, 'close');
  }, false), /unknown native page/);
});

async function withSocket(t, expected, run, drop) {
  const root = fs.mkdtempSync('/tmp/bamboo-cef-');
  const endpoint = root + '/test.sock';
  const token = randomBytes(32).toString('hex');
  const browser = await chromium.launch();
  let opened = 0, closed = 0;
  const pending = new Set();
  const peers = new Set();
  let failure;
  const server = net.createServer(socket => {
    peers.add(socket);
    socket.once('close', () => peers.delete(socket));
    const emit = record => { if (!socket.destroyed) socket.write(JSON.stringify(record) + '\n'); };
    const pages = new Map();
    const retired = new Set();
    const contexts = new Map();
    // CDP calls can depend on other messages on the same socket. Keep them
    // concurrent, but own every rejection until the peer has disconnected.
    readline.createInterface({ input: socket }).on('line', line => {
      const task = handle(line).catch(error => {
        failure ??= error;
        socket.destroy();
      }).finally(() => pending.delete(task));
      pending.add(task);
    });
    async function handle(line) {
      const { op, id, context, message, token: received } = JSON.parse(line);
      if (op === 'hello') { assert.equal(received, token); emit({ op: 'ready', contexts: true }); return; }
      if (op === 'create') {
        assert.match(id, /^[a-f0-9]{32}$/);
        if (drop && closed === expected) return socket.destroy();
        assert.ok(!pages.has(id) && !retired.has(id));
        opened++;
        assert.match(context, /^(?:shared|[a-f0-9]{32})$/);
        if (!contexts.has(context)) contexts.set(context,
          await browser.newContext({ viewport: { width: 1416, height: 900 } }));
        const page = await contexts.get(context).newPage();
        const client = await page.context().newCDPSession(page);
        pages.set(id, { page, client });
        const { targetInfo } = await client.send('Target.getTargetInfo');
        client.on('event', ({ method, params }) => emit({ op: 'cdp', id, message: { method, params } }));
        // Simulate CEF's managed popup notification. Close the stand-in
        // Chromium window, which never enters the Host's page registry.
        page.on('popup', popup => { void popup.close().catch(() => {}); });
        client.on('Page.windowOpen', ({url, userGesture}) => {
          emit({ op: 'popup', id, url, userGesture: false });
          emit({ op: 'popup', id, url: 'file:///denied', userGesture: true });
          emit({ op: 'popup', id, url, userGesture });
        });
        emit({ op: 'created', id, target: targetInfo.targetId });
        return;
      }
      if (op === 'release') {
        assert.notEqual(id, 'shared');
        const expired = contexts.get(id);
        contexts.delete(id);
        await expired?.close();
        return;
      }
      // A CDP call may cross the close acknowledgement. Reject it on its
      // own channel without accepting unknown IDs or closing a page twice.
      if (op === 'cdp' && retired.has(id)) {
        emit({ op, id, message: { id: message.id, error: { code: -32000, message: 'Page closed' } } });
        return;
      }
      assert.ok(pages.has(id), 'unknown native page');
      const { page, client } = pages.get(id);
      if (op === 'close') {
        retired.add(id);
        pages.delete(id);
        await page.close(); closed++;
        emit({ op: 'closed', id });
        return;
      }
      assert.equal(op, 'cdp');
      try {
        const result = await client.send(message.method, message.params);
        emit({ op: 'cdp', id, message: { id: message.id, result } });
      } catch (error) {
        emit({ op: 'cdp', id, message: { id: message.id, error: { code: -32000, message: error.message } } });
      }
    }
  });
  t.after(async () => {
    await browser.close();
    if (server.listening) server.close();
    fs.rmSync(root, { recursive: true, force: true });
  });
  server.listen(endpoint); await once(server, 'listening');
  try {
    await run({ BODHI_CEF_SOCKET: endpoint, BODHI_CEF_TOKEN: token });
  } catch (error) {
    failure ??= error;
    for (const socket of peers) socket.destroy();
  }
  await new Promise(resolve => server.close(resolve));
  await Promise.all(pending);
  if (failure) throw failure;
  assert.equal(opened, expected);
  assert.equal(closed, opened);
}
