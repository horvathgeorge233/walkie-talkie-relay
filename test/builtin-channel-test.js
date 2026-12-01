'use strict';
/*
 * Built-in group channel + private channels test for Walkie Talkie v1.4.
 *
 * George's design:
 *   - The "Walkie Talkie" GROUP channel is baked into the app (code
 *     EASN2N): a fresh install enters only a name and lands straight
 *     in it — everybody on it hears everybody, all at once.
 *   - A PRIVATE channel per contact: a fresh channel with its own
 *     random code (e.g. "George & Dave"), just the two of them.
 *   - Channels can be renamed by a member (renameChannel) — this is
 *     how the live EASN2N channel became "Walkie Talkie".
 *   - Private traffic must NEVER leak into the group channel or back.
 *   - Every code is static (join-or-claim), private ones included.
 *
 * This test checks the served client statically (baked-in defaults,
 * switcher, private-invite hook), then at the protocol level:
 *   1. fresh-client auto-join of EASN2N as "Walkie Talkie";
 *   2. rename by non-member (denied), by member (works), members kept;
 *   3. live streaming inside the renamed channel;
 *   4. private channel creation + join by code;
 *   5. channel-list behaviour: each remembered code syncs to its OWN
 *      channel and member list (what the switcher relies on);
 *   6. PRIVACY both ways: private audio is not heard by a group-only
 *      member, group audio is not heard by a private-only member;
 *   7. after a full DB wipe, join-or-claim restores BOTH the private
 *      channel (same code + name) and the group channel EASN2N with
 *      the name "Walkie Talkie".
 * Run with: npm test (runs after the smoke, ws-stream and static tests)
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const WebSocket = require('ws');

const PORT = 3221;
const BASE = `http://127.0.0.1:${PORT}`;
const WS_BASE = `ws://127.0.0.1:${PORT}`;
const DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-builtin-test-'));
const SERVER = path.join(__dirname, '..', 'server.js');
const CLIENT = path.join(__dirname, '..', 'public', 'index.html');
const GROUP_CODE = 'EASN2N';
const GROUP_NAME = 'Walkie Talkie';

let failures = 0;
function check(name, cond, extra) {
  if (cond) { console.log('  ok  -', name); }
  else { failures++; console.log('  FAIL-', name, extra ? ' :: ' + extra : ''); }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function post(route, body) {
  const res = await fetch(BASE + route, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {}),
  });
  let data = null;
  try { data = await res.json(); } catch (e) { /* leave null */ }
  return { status: res.status, data };
}
function startServer() {
  const child = spawn('node', [SERVER], {
    env: { ...process.env, PORT: String(PORT), DATA_DIR },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stderr.on('data', d => process.stderr.write('[server] ' + d));
  return new Promise((resolve, reject) => {
    const to = setTimeout(() => reject(new Error('server did not start in time')), 8000);
    child.stdout.on('data', d => {
      if (String(d).includes('listening')) { clearTimeout(to); resolve(child); }
    });
    child.on('exit', code => { clearTimeout(to); reject(new Error('server exited early: ' + code)); });
  });
}
function stopServer(child) {
  return new Promise(resolve => {
    child.once('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => { try { child.kill('SIGKILL'); } catch (e) {} resolve(); }, 3000);
  });
}
function wipeDataDir() {
  fs.rmSync(DATA_DIR, { recursive: true, force: true });
  fs.mkdirSync(DATA_DIR, { recursive: true });
}
function connect(code, callsign) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${WS_BASE}/ws?code=${code}&callsign=${encodeURIComponent(callsign)}`);
    const client = { ws, json: [], bin: [] };
    ws.on('message', (data, isBinary) => {
      if (isBinary) client.bin.push(Buffer.from(data));
      else { try { client.json.push(JSON.parse(data.toString('utf8'))); } catch (e) { /* ignore */ } }
    });
    ws.on('open', () => resolve(client));
    ws.on('error', reject);
    setTimeout(() => reject(new Error('ws connect timeout for ' + callsign)), 5000);
  });
}
async function waitFor(fn, timeoutMs, label) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (fn()) return true;
    await sleep(25);
  }
  throw new Error('timed out waiting for: ' + label);
}

(async () => {
  // ---------- Static checks on the served client ----------
  console.log('client static checks');
  const html = fs.readFileSync(CLIENT, 'utf8');
  check('client has the built-in group code baked in', html.includes("DEFAULT_CODE = 'EASN2N'"));
  check('client has the built-in group name baked in', html.includes("DEFAULT_NAME = 'Walkie Talkie'"));
  check('client carries a Beta version label', /Walkie Talkie Beta · v1\.\d+ Beta · LIVE/.test(html));
  check('client has the one-tap built-in join (doBuiltinJoin)', html.includes('function doBuiltinJoin()'));
  check('client has the My-channels switcher', html.includes('id="switcher"') && html.includes('function renderSwitcher()'));
  check('client has the private-invite callback hook (WT_onPrivateInvite)', html.includes('WT_onPrivateInvite'));
  check('client has in-page private channel creation', html.includes('id="private-btn"') && html.includes('function doPrivateCreate()'));

  let child = await startServer();
  const clients = [];
  try {
    console.log('server up on', BASE, 'data dir', DATA_DIR);

    // --- 1. Fresh client auto-join: exactly what a brand-new install
    //        does — joinChannel with the baked-in code + name ---
    const fresh = await post('/api/joinChannel', { code: GROUP_CODE, callsign: 'NewContact', name: GROUP_NAME });
    check('fresh auto-join returns 200', fresh.status === 200, JSON.stringify(fresh.data));
    check('fresh auto-join lands on the built-in code', fresh.data.channel.code === GROUP_CODE);
    check('fresh auto-join channel is named "Walkie Talkie"', fresh.data.channel.name === GROUP_NAME,
      fresh.data.channel && fresh.data.channel.name);
    const georgeGroup = await post('/api/joinChannel', { code: GROUP_CODE, callsign: 'George', name: GROUP_NAME });
    check('second member joins the existing group channel (not a claim)',
      georgeGroup.status === 200 && georgeGroup.data.claimed === false);

    // --- 2. Rename: the mechanism that renamed the live channel ---
    const created = await post('/api/createChannel', { name: 'George & Marcita', callsign: 'George' });
    const rCode = created.data.channel.code;
    check('rename fixture channel created', created.status === 200 && typeof rCode === 'string');
    const stranger = await post('/api/renameChannel', { code: rCode, callsign: 'Eve', name: 'Hijacked' });
    check('rename by a NON-member is denied', stranger.status === 403, String(stranger.status));
    const renamed = await post('/api/renameChannel', { code: rCode, callsign: 'George', name: 'Walkie Talkie' });
    check('rename by a member works', renamed.status === 200 && renamed.data.channel.name === 'Walkie Talkie',
      JSON.stringify(renamed.data));
    await post('/api/joinChannel', { code: rCode, callsign: 'Marcita' });
    const afterRename = await post('/api/syncChannel', { code: rCode, callsign: 'George' });
    const memberNames = (afterRename.data.members || []).map(m => m.callsign).sort();
    check('renamed channel keeps its members', JSON.stringify(memberNames) === JSON.stringify(['George', 'Marcita']),
      JSON.stringify(memberNames));

    // --- 3. Streaming works inside the renamed channel ---
    const gR = await connect(rCode, 'George'); clients.push(gR);
    const mR = await connect(rCode, 'Marcita'); clients.push(mR);
    await waitFor(() => gR.json.some(m => m.type === 'hello') && mR.json.some(m => m.type === 'hello'),
      3000, 'WS hello in renamed channel');
    gR.ws.send(JSON.stringify({ type: 'talk-start', sampleRate: 16000 }));
    await waitFor(() => gR.json.some(m => m.type === 'talk-granted'), 3000, 'talk-granted in renamed channel');
    const chunkR = Buffer.alloc(640, 0x11);
    gR.ws.send(chunkR);
    await waitFor(() => mR.bin.length >= 1, 3000, 'chunk in renamed channel');
    check('renamed channel still streams live', mR.bin[0].equals(chunkR));
    gR.ws.send(JSON.stringify({ type: 'talk-end' }));
    await waitFor(() => mR.json.some(m => m.type === 'stream-end'), 3000, 'stream-end in renamed channel');

    // --- 4. Private channel creation (the invite flow's mechanism) ---
    const priv = await post('/api/createChannel', { name: 'George & Dave', callsign: 'George' });
    const pCode = priv.data.channel.code;
    check('private channel gets a fresh random code (not the group code)',
      priv.status === 200 && typeof pCode === 'string' && pCode.length === 6 && pCode !== GROUP_CODE,
      JSON.stringify(priv.data));
    const daveJoin = await post('/api/joinChannel', { code: pCode, callsign: 'Dave', name: 'George & Dave' });
    check('contact joins the private channel with its code',
      daveJoin.status === 200 && daveJoin.data.channel.code === pCode && daveJoin.data.channel.name === 'George & Dave');

    // --- 5. Channel-list behaviour at the protocol level: the list a
    //        phone remembers is just codes; syncing each code must
    //        return that channel's OWN name and members (switching) ---
    const syncGroup = await post('/api/syncChannel', { code: GROUP_CODE, callsign: 'George', name: GROUP_NAME });
    const groupMembers = (syncGroup.data.members || []).map(m => m.callsign);
    check('switch to GROUP: own name + members, no Dave',
      syncGroup.data.channel.name === GROUP_NAME && groupMembers.includes('NewContact') && !groupMembers.includes('Dave'),
      JSON.stringify(groupMembers));
    const syncPriv = await post('/api/syncChannel', { code: pCode, callsign: 'George', name: 'George & Dave' });
    const privMembers = (syncPriv.data.members || []).map(m => m.callsign);
    check('switch to PRIVATE: own name + members, no NewContact',
      syncPriv.data.channel.name === 'George & Dave' && privMembers.includes('Dave') && !privMembers.includes('NewContact'),
      JSON.stringify(privMembers));

    // --- 6. PRIVACY, both directions ---
    const gP = await connect(pCode, 'George'); clients.push(gP);
    const dP = await connect(pCode, 'Dave'); clients.push(dP);
    const nG = await connect(GROUP_CODE, 'NewContact'); clients.push(nG);
    const gG = await connect(GROUP_CODE, 'George'); clients.push(gG);
    await waitFor(() => [gP, dP, nG, gG].every(c => c.json.some(m => m.type === 'hello')),
      3000, 'WS hello for privacy phase');
    // George talks PRIVATELY to Dave.
    gP.ws.send(JSON.stringify({ type: 'talk-start', sampleRate: 16000 }));
    await waitFor(() => gP.json.some(m => m.type === 'talk-granted'), 3000, 'private talk-granted');
    const chunkP = Buffer.alloc(640, 0x77);
    gP.ws.send(chunkP);
    await waitFor(() => dP.bin.length >= 1, 3000, 'private chunk at Dave');
    check('private audio reaches the private contact', dP.bin[0].equals(chunkP));
    gP.ws.send(JSON.stringify({ type: 'talk-end' }));
    await sleep(800); // give any (wrong) leak time to arrive
    check('PRIVACY: group-only member hears NOTHING of the private stream',
      nG.bin.length === 0 && !nG.json.some(m => m.type === 'stream-start'),
      `bin=${nG.bin.length} json=${JSON.stringify(nG.json.map(m => m.type))}`);
    // Now George talks on the GROUP channel.
    const daveBinBefore = dP.bin.length;
    const daveJsonBefore = dP.json.length;
    gG.ws.send(JSON.stringify({ type: 'talk-start', sampleRate: 16000 }));
    await waitFor(() => gG.json.some(m => m.type === 'talk-granted'), 3000, 'group talk-granted');
    const chunkG = Buffer.alloc(640, 0x33);
    gG.ws.send(chunkG);
    await waitFor(() => nG.bin.length >= 1, 3000, 'group chunk at NewContact');
    check('group audio reaches the group member', nG.bin[0].equals(chunkG));
    gG.ws.send(JSON.stringify({ type: 'talk-end' }));
    await sleep(800);
    check('PRIVACY: private-only member hears NOTHING of the group stream',
      dP.bin.length === daveBinBefore && !dP.json.slice(daveJsonBefore).some(m => m.type === 'stream-start'),
      `bin ${daveBinBefore}->${dP.bin.length}`);

    // --- 7. Full DB wipe: BOTH channel kinds come back statically ---
    for (const c of clients) { try { c.ws.close(); } catch (e) {} }
    clients.length = 0;
    await sleep(300);
    await stopServer(child);
    wipeDataDir();
    child = await startServer();
    console.log('server restarted with a WIPED data dir');
    const groupAnon = await post('/api/syncChannel', { code: GROUP_CODE, callsign: 'NewGuy' });
    check('after wipe: GROUP channel restored as "Walkie Talkie" even when the sync passes NO name',
      groupAnon.status === 200 && groupAnon.data.channel.name === GROUP_NAME,
      JSON.stringify(groupAnon.data && groupAnon.data.channel));
    const privBack = await post('/api/joinChannel', { code: pCode, callsign: 'Dave', name: 'George & Dave' });
    check('after wipe: PRIVATE channel restored under the same code',
      privBack.status === 200 && privBack.data.channel.code === pCode && privBack.data.claimed === true,
      JSON.stringify(privBack.data));
    check('after wipe: PRIVATE channel name restored', privBack.data.channel.name === 'George & Dave');
    const groupBack = await post('/api/syncChannel', { code: GROUP_CODE, callsign: 'George', name: GROUP_NAME });
    check('after wipe: GROUP channel EASN2N restored via sync, named "Walkie Talkie"',
      groupBack.status === 200 && groupBack.data.channel.code === GROUP_CODE &&
      groupBack.data.channel.name === GROUP_NAME,
      JSON.stringify(groupBack.data && groupBack.data.channel));
  } finally {
    for (const c of clients) { try { c.ws.close(); } catch (e) {} }
    await stopServer(child);
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
  }

  console.log(failures === 0 ? '\nALL BUILT-IN/PRIVATE CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
})().catch(e => { console.error('test crashed:', e); process.exit(1); });
