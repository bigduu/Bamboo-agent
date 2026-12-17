'use strict';
// Isolated v2 component smoke. The fixture replaces storage admission only.
// Pass a dedicated Bodhi test socket and token, never a user profile.
const { spawn } = require('node:child_process');
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const assert = require('node:assert/strict');
const readline = require('node:readline');
const http = require('node:http');
const { setTimeout: sleep } = require('node:timers/promises');

const handle = () => randomBytes(12).toString('hex');

async function smoke(url, credentials = process.env, verify = false) {
  const { BODHI_CEF_SOCKET, BODHI_CEF_TOKEN } = credentials;
  assert.ok(BODHI_CEF_SOCKET && BODHI_CEF_TOKEN);
  const server = http.createServer((req, res) => {
    res.setHeader('Content-Type', 'text/html;charset=utf-8');
    res.end('<title>Shared CEF test</title><input id="answer"><button id="agent" onclick="this.textContent=document.getElementById(\'answer\').value">Agent</button>');
  });
  if (!url) { server.listen(0, '127.0.0.1'); await once(server, 'listening'); }
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cef-test-')));
  const host = spawn(process.execPath, [path.join(__dirname, 'test-host-fixture.cjs')], {
    env: {
      PATH: process.env.PATH, HOME: root, TMPDIR: root, BAMBOO_BROWSER_HOST_PROTOCOL: '2',
      PLAYWRIGHT_BROWSERS_PATH: process.env.PLAYWRIGHT_BROWSERS_PATH ||
        path.join(os.homedir(), 'Library/Caches/ms-playwright'),
      ...(process.env.BAMBOO_BROWSER_EXECUTABLE ? { BAMBOO_BROWSER_EXECUTABLE: process.env.BAMBOO_BROWSER_EXECUTABLE } : {}),
      BODHI_CEF_SOCKET, BODHI_CEF_TOKEN,
    },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const pending = new Map();
  let id = 0;
  const scope = { version: 2, scope_id: handle(), scope_generation: handle() };
  const exit = once(host, 'exit').then(([code]) => {
    for (const reply of pending.values()) reply({ error: 'host stopped' });
    if (code === 0) fs.rmSync(root, { recursive: true, force: true, maxRetries: 5 });
    return code;
  });
  const call = (action, args = {}, owner = scope) => new Promise((resolve, reject) => {
    const key = ++id;
    const timer = setTimeout(() => reject(new Error(action + ' timed out')), 30000);
    pending.set(key, reply => {
      clearTimeout(timer);
      pending.delete(key);
      if (reply.ok) resolve(reply.result);
      else reject(Object.assign(new Error(action + ' failed: ' + reply.error), { code: reply.code }));
    });
    host.stdin.write(JSON.stringify({ ...owner, action, id: key, args }) + '\n');
  });
  readline.createInterface({ input: host.stdout }).on('line', line => {
    const reply = JSON.parse(line);
    if (!reply.event) pending.get(reply.id)?.(reply);
  });
  try {
    scope.host_generation = (await call('runtime_state')).host_generation;
    const initial = await call('scope_open', { profile_mode: 'shared' });
    const destination = url || 'http://127.0.0.1:' + server.address().port + '/';
    const view = await call('navigate', { url: destination, expected_epoch: initial.page_epoch });
    console.log('native_view_id', view.native_view_id, 'viewport', view.viewport);
    assert.match(view.native_view_id, /^[0-9a-f]{32}$/);
    if (process.env.CEF_HOLD_MS) await sleep(Number(process.env.CEF_HOLD_MS));
    const args = { expected_epoch: (await call('state')).page_epoch };
    const before = await call('dom');
    assert.ok(before.html.includes('id="answer"'));
    await call('fill_selector', { ...args, selector: '#answer', text: '同页验证 42' });
    const after = await call('click_selector', { ...args, selector: '#agent' });
    assert.equal(after.active_tab_id, view.active_tab_id);
    assert.equal(after.native_view_id, view.native_view_id);
    const dom = await call('dom');
    assert.ok(dom.snapshot.includes('同页验证 42'));
    const screenshot = await call('screenshot');
    assert.ok(screenshot.data.length > 100);
    if (verify) {
      assert.equal(after.frame_seq, 0);
      await call('frame_request');
      const deadline = Date.now() + 5000;
      while ((await call('state')).frame_seq === 0) {
        assert.ok(Date.now() < deadline, 'expected a remote JPEG on demand');
        await sleep(50);
      }
      assert.deepEqual(view.viewport, { width: 1416, height: 900 });
      assert.deepEqual((await call('viewport', { ...args, width: 600, height: 500 })).viewport, view.viewport);
      await assert.rejects(call('download', args), { code: 'invalid_target' });
      await assert.rejects(call('dom', {}, { ...scope, scope_id: handle() }), { code: 'browser_scope_closed' });
      const peer = { ...scope, scope_id: handle(), scope_generation: handle() };
      const peerInitial = await call('scope_open', { profile_mode: 'shared' }, peer);
      const peerPage = await call('navigate', { url: destination, expected_epoch: peerInitial.page_epoch }, peer);
      assert.notEqual(peerPage.native_view_id, view.native_view_id);
      assert.equal((await call('dom', {}, peer)).snapshot.includes('同页验证 42'), false);
      const second = await call('tab_create', { ...args, url: destination });
      assert.notEqual(second.native_view_id, view.native_view_id);
      assert.equal((await call('state', {}, peer)).native_view_id, peerPage.native_view_id);
      await call('scope_close', {}, peer);
      const restored = await call('tab_close', { tab_id: second.active_tab_id, expected_epoch: second.page_epoch });
      assert.equal(restored.native_view_id, view.native_view_id);
      assert.ok((await call('dom')).snapshot.includes('同页验证 42'));
      const clean = { ...scope, scope_id: handle(), scope_generation: handle() };
      const empty = await call('scope_open', { profile_mode: 'clean' }, clean);
      const isolated = await call('navigate', { url: destination, expected_epoch: empty.page_epoch }, clean);
      assert.match(isolated.native_view_id, /^[0-9a-f]{32}$/);
      assert.equal((await call('dom', {}, clean)).snapshot.includes('同页验证 42'), false);
      await call('scope_close', {}, clean);
    }
    if (process.env.CEF_HOLD_MS) await sleep(Number(process.env.CEF_HOLD_MS));
    await call('scope_close');
    if (verify) {
      const lost = { ...scope, scope_id: handle(), scope_generation: handle() };
      const empty = await call('scope_open', { profile_mode: 'shared' }, lost);
      // The socket fixture disconnects on this create. Never fall back to
      // another Chromium page when Bodhi can no longer present this one.
      await assert.rejects(call('navigate', { url: destination, expected_epoch: empty.page_epoch }, lost),
        { code: 'browser_unavailable' });
      await call('scope_close', {}, lost);
    }
  } finally {
    host.stdin.end();
    if (server.listening) { server.closeAllConnections(); server.close(); }
    const timer = setTimeout(() => host.kill(), 20000);
    const code = await exit;
    clearTimeout(timer);
    assert.equal(code, 0);
  }
}

if (require.main === module) smoke(process.argv[2]).catch(error => { console.error(error); process.exitCode = 1; });
module.exports = { smoke };
