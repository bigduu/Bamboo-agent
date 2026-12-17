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
const options = { skip: process.platform !== 'darwin', timeout: 60000 };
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
async function withSocket(t, expected, run, drop) {
  const root = fs.mkdtempSync('/tmp/bamboo-cef-');
  const endpoint = root + '/test.sock';
  const token = randomBytes(32).toString('hex');
  const browser = await chromium.launch();
  let opened = 0, closed = 0;
  const server = net.createServer(socket => {
    const emit = record => { if (!socket.destroyed) socket.write(JSON.stringify(record) + '\n'); };
    const pages = new Map();
    const contexts = new Map();
    readline.createInterface({ input: socket }).on('line', async line => {
      const { op, id, context, message, token: received } = JSON.parse(line);
      if (op === 'hello') { assert.equal(received, token); emit({ op: 'ready', contexts: true }); return; }
      if (op === 'create') {
        assert.match(id, /^[a-f0-9]{32}$/);
        if (drop && closed === expected) return socket.destroy();
        assert.ok(!pages.has(id));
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
      const { page, client } = pages.get(id);
      if (op === 'close') {
        await page.close(); closed++;
        pages.delete(id);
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
    });
  });
  t.after(async () => {
    await browser.close();
    server.close();
    fs.rmSync(root, { recursive: true, force: true });
  });
  server.listen(endpoint); await once(server, 'listening');
  await run({ BODHI_CEF_SOCKET: endpoint, BODHI_CEF_TOKEN: token });
  assert.equal(opened, expected);
  assert.equal(closed, opened);
}
