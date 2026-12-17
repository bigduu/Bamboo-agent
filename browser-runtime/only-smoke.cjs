'use strict';
// Isolated desktop probe. Run with the Bodhi debug test driver only.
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

async function probe(credentials = process.env) {
  const { BODHI_CEF_SOCKET, BODHI_CEF_TOKEN } = credentials;
  assert.ok(BODHI_CEF_SOCKET && BODHI_CEF_TOKEN);
  const tag = 'probe_' + handle();
  const server = http.createServer((req, res) => {
    if (req.url === '/redirect') {
      res.writeHead(302, { location: '/file' });
      return res.end();
    }
    if (req.url === '/oversize') {
      res.writeHead(200, { 'content-type': 'application/octet-stream' });
      res.write(Buffer.alloc(256*1024));
      return res.end('x');
    }
    if (req.url === '/file') {
      res.writeHead(200, { 'content-type': 'application/octet-stream',
        'content-disposition': 'attachment; filename="data.bin"' });
      return res.end(Buffer.from([0, 255, 65, 66]));
    }
    const cookie = (req.headers.cookie || '').split('; ').find(s => s.startsWith(tag+'='))?.split('=')[1] || 'empty';
    const write = /^\/set\/(shared|a|b)$/.exec(req.url)?.[1];
    if (write) res.setHeader('Set-Cookie', tag + '=' + write + '; HttpOnly; Path=/; SameSite=Lax');
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store');
    res.end(`<!doctype html><title>CEF isolation</title><p id="extension">none</p>
      <p id="cookie">cookie=${cookie}</p><p id="store"></p>
      <input id="answer"><button id="agent" onclick="this.textContent=document.querySelector('#answer').value">Agent</button>
      <a id="direct" href="/file">Download</a>
      <a id="redirect" href="/redirect">Redirect</a>
      <a id="oversize" href="/oversize">Oversize</a>
      <a id="html" href="/" download>Reject HTML</a>
      <a id="popup" href="/popup" target="_blank">Popup</a>
      <button id="blob" onclick="const a=document.createElement('a');a.href=window.URL.createObjectURL(new Blob(['ok']));a.download='blob.txt';a.click()">Blob</button>
      <script>
      ${write ? "localStorage.setItem('" + tag + "','" + write + "');" : ''}
      document.getElementById('store').textContent='storage='+(localStorage.getItem('${tag}') || 'empty')
      </script>`);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const url = 'http://127.0.0.1:' + server.address().port;
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cef-only-')));
  const missing = path.join(root, 'no-browser-installed');
  const host = spawn(process.execPath, [path.join(__dirname, 'test-host-fixture.cjs')], {
    env: { PATH: process.env.PATH, HOME: root, TMPDIR: root, BAMBOO_BROWSER_HOST_PROTOCOL: '2',
      BAMBOO_BROWSER_EXECUTABLE: missing, PLAYWRIGHT_BROWSERS_PATH: missing,
      NODE_PATH: process.env.NODE_PATH || '', BAMBOO_TEST_CEF_ONLY: '1', BODHI_CEF_SOCKET, BODHI_CEF_TOKEN },
    stdio: ['pipe','pipe','inherit'],
  });
  const pending = new Map();
  const exit = once(host, 'exit').then(([code]) => {
    for (const reply of pending.values()) reply({ error: 'host stopped' });
    return code;
  });
  let id = 0;
  let generation;
  const call = (owner, action, args = {}) => new Promise((resolve, reject) => {
    const key = ++id;
    const timer = setTimeout(() => reject(new Error(action + ' timed out')), 30000);
    pending.set(key, reply => {
      clearTimeout(timer);
      pending.delete(key);
      if (reply.ok) resolve(reply.result);
      else reject(Object.assign(new Error(action + ' failed: ' + reply.error), { code: reply.code }));
    });
    host.stdin.write(JSON.stringify({version:2,host_generation:generation,...owner, action, id:key, args}) + '\n');
  });
  readline.createInterface({ input: host.stdout }).on('line', line => {
    const reply = JSON.parse(line);
    if (!reply.event) pending.get(reply.id)?.(reply);
  });
  const views = new Set();
  async function open(mode, old) {
    const owner = { scope_id: old?.scope_id || handle(), scope_generation: handle() };
    const state = await call(owner,'scope_open',{profile_mode:mode});
    assert.equal(state.profile_mode, mode);
    assert.equal(state.storage_shared, mode === 'shared');
    return owner;
  }
  async function act(owner, action, args = {}) {
    const state = await call(owner,'state');
    const result = await call(owner,action,{ expected_epoch: state.page_epoch, ...args });
    assert.match(result.native_view_id, /^[0-9a-f]{32}$/);
    views.add(result.native_view_id);
    return result;
  }
  async function write(owner, key) {
    return act(owner,'navigate',{url:url+'/set/'+key});
  }
  async function read(owner, key, newTab = false) {
    const page = await act(owner, newTab ? 'tab_create' : 'navigate', {url:url+'/'});
    const dom = (await call(owner,'dom')).snapshot;
    assert.ok(dom.includes('cookie='+key), 'Unexpected HttpOnly cookie: '+dom.slice(0,256));
    assert.ok(dom.includes('storage='+key), 'Unexpected localStorage: '+dom.slice(0,256));
    console.log('CEF', page.profile_mode, page.native_view_id, 'HttpOnly + localStorage =', key,
      'extension active:',dom.includes('内容脚本与后台已连接'));
    return page;
  }
  async function checkActions(owner) {
    const start = await call(owner,'state');
    const text = '同页验证 42';
    await act(owner,'fill_selector',{selector:'#answer',text});
    const after = await act(owner,'click_selector',{selector:'#agent'});
    assert.equal(after.native_view_id,start.native_view_id);
    assert.ok((await call(owner,'dom')).snapshot.includes(text));
    assert.ok((await call(owner,'screenshot')).data.length>100);
    assert.equal(after.frame_seq,0);
    await call(owner,'frame_request');
    const deadline = Date.now()+6000;
    while ((await call(owner,'state')).frame_seq === 0) {
      assert.ok(Date.now()<deadline,'missing remote frame');
      await sleep(50);
    }
    const result = await call(owner,'download',{expected_epoch:after.page_epoch,selector:'#direct'});
    assert.equal(result.filename,'data.bin');
    assert.deepEqual(Buffer.from(result.data_base64,'base64'),Buffer.from([0,255,65,66]));
    const download = selector => call(owner,'download',{expected_epoch:after.page_epoch,selector});
    assert.equal((await download('#redirect')).sha256, result.sha256);
    await assert.rejects(download('#oversize'),{code:'download_too_large'});
    await assert.rejects(download('#html'),{code:'download_unverifiable'});
    assert.equal((await download('#blob')).data_base64,Buffer.from('ok').toString('base64'));
    assert.equal((await call(owner,'state')).native_view_id,start.native_view_id);
    console.log('CEF', start.profile_mode,'selector, screenshot, frame lease, direct/redirect/Blob and negative download checks OK');
    await act(owner,'click_selector',{selector:'#popup'});
    const until = Date.now()+6000;
    let popup;
    do {
      await sleep(50);
      popup = await call(owner,'state');
    } while (popup.url !== url+'/popup' && Date.now()<until);
    assert.equal(popup.url,url+'/popup');
    assert.equal(popup.tabs.length,start.tabs.length+1);
    assert.notEqual(popup.native_view_id,start.native_view_id);
    assert.ok((await call(owner,'dom')).snapshot.includes('cookie='+(start.profile_mode === 'shared' ? 'shared' : 'a')));
    assert.equal((await act(owner,'tab_close',{tab_id:popup.active_tab_id})).native_view_id,start.native_view_id);
    console.log('CEF', start.profile_mode,'managed popup with opener storage OK');
  }
  try {
    generation = (await call({},'runtime_state')).host_generation;
    const account = await open('shared');
    const peer = await open('shared');
    const a = await open('clean');
    const b = await open('clean');
    await write(account,'shared');
    await read(peer,'shared');
    await checkActions(peer);
    await read(a,'empty');
    const first = await write(a,'a');
    await read(b,'empty');
    await write(b,'b');
    const next = await read(a,'a',true);
    assert.notEqual(next.native_view_id,first.native_view_id);
    const restored = await act(a,'tab_close',{tab_id:next.active_tab_id});
    assert.equal(restored.native_view_id,first.native_view_id);
    await checkActions(a);
    await read(account,'shared');
    await call(a,'scope_close');
    await assert.rejects(call(a,'dom'),{code:'browser_scope_closed'});
    const reopened = await open('clean',a);
    await read(reopened,'empty');
    await read(b,'b');
    await read(peer,'shared');
    for (const owner of [account,peer,b,reopened]) await call(owner,'scope_close');
    assert.equal((await call({},'runtime_state')).scope_count,0);
    assert.ok(!fs.existsSync(missing));
    console.log('CEF-ONLY PASS', views.size, 'native views, 0 remaining scopes');
  } finally {
    host.stdin.end();
    server.closeAllConnections();
    server.close();
    const timer = setTimeout(() => host.kill(),15000);
    const code = await exit;
    clearTimeout(timer);
    fs.rmSync(root,{recursive:true,force:true});
    assert.equal(code,0,'host exit');
  }
}
if (require.main === module) probe().catch(error => {console.error(error);process.exitCode=1;});
module.exports = {probe};
