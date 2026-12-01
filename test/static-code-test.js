'use strict';
/*
 * Static channel code test for Walkie Talkie v1.3.
 *
 * George's requirement: the channel code must stay the same across app
 * closes, phone restarts — and even a relay restart that wipes the
 * server database (Railway without a persistent volume). Phones
 * remember their code + channel name and rejoin automatically; the
 * server must recreate the channel under that EXACT code
 * (join-or-claim).
 *
 * This test:
 *   1. creates a channel, joins a second member;
 *   2. stops the server and WIPES its whole data dir (the database is
 *      gone, like a volume-less Railway restart);
 *   3. restarts and proves a rejoin via joinChannel with the remembered
 *      code + name brings back the SAME code and channel name;
 *   4. wipes AGAIN and proves the same via syncChannel (the path the
 *      app's auto-rejoin poll uses when the app reopens);
 *   5. proves two members with the same remembered code land in the
 *      same channel and can live-stream to each other;
 *   6. proves brand-new channels still get a fresh random code.
 * Run with: npm test (runs after the smoke and ws-stream tests)
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const WebSocket = require('ws');

const PORT = 3219;
const BASE = `http://127.0.0.1:${PORT}`;
const WS_BASE = `ws://127.0.0.1:${PORT}`;
const DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-static-test-'));
const SERVER = path.join(__dirname, '..', 'server.js');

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
  // The whole database is gone — the volume-less restart scenario.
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
  let child = await startServer();
  const clients = [];
  try {
    console.log('server up on', BASE, 'data dir', DATA_DIR);

    // --- 1. George creates his channel; Marcita joins (v1.2 flow) ---
    const created = await post('/api/createChannel', { name: 'George & Marcita', callsign: 'George' });
    const code = created.data.channel.code;
    check('channel created with a 6-char code', typeof code === 'string' && code.length === 6, String(code));
    const joined = await post('/api/joinChannel', { code, callsign: 'Marcita', name: 'George & Marcita' });
    check('Marcita joins the created channel (not a claim)', joined.status === 200 && joined.data.claimed === false,
      JSON.stringify(joined.data));
    await post('/api/sendText', { code, callsign: 'George', text: 'Before the wipe' });
    await sleep(400);

    // --- 2. Relay restarts and LOSES ITS WHOLE DATABASE ---
    await stopServer(child);
    wipeDataDir();
    child = await startServer();
    console.log('server restarted with a WIPED data dir (database gone)');

    // --- 3a. Rejoin via joinChannel with the remembered code + name ---
    const rejoin = await post('/api/joinChannel', { code, callsign: 'George', name: 'George & Marcita' });
    check('after wipe: joinChannel with remembered code returns 200', rejoin.status === 200, JSON.stringify(rejoin.data));
    check('after wipe: SAME code comes back', rejoin.data.channel.code === code, rejoin.data.channel && rejoin.data.channel.code);
    check('after wipe: channel name is restored', rejoin.data.channel.name === 'George & Marcita',
      rejoin.data.channel && rejoin.data.channel.name);
    check('after wipe: join was a claim (channel had been gone)', rejoin.data.claimed === true);

    // --- 4. Wipe AGAIN; this time rejoin the way the app does on
    //        reopen: the syncChannel poll with remembered code + name ---
    await sleep(300);
    await stopServer(child);
    wipeDataDir();
    child = await startServer();
    console.log('server restarted with a WIPED data dir (second time)');
    const resync = await post('/api/syncChannel', { code, callsign: 'George', name: 'George & Marcita' });
    check('after 2nd wipe: syncChannel auto-rejoin returns 200', resync.status === 200, JSON.stringify(resync.data).slice(0, 200));
    check('after 2nd wipe: SAME code comes back via sync', resync.data.channel.code === code);
    check('after 2nd wipe: channel name is restored via sync', resync.data.channel.name === 'George & Marcita');

    // --- 5. Marcita rejoins with the same remembered code; both land
    //        in the same channel and can stream to each other ---
    const marcitaRejoin = await post('/api/joinChannel', { code, callsign: 'Marcita', name: 'George & Marcita' });
    check('Marcita rejoins under the same code', marcitaRejoin.status === 200 && marcitaRejoin.data.channel.code === code);
    const bothSync = await post('/api/syncChannel', { code, callsign: 'George', name: 'George & Marcita' });
    const names = (bothSync.data.members || []).map(m => m.callsign).sort();
    check('both members are in the SAME channel', JSON.stringify(names) === JSON.stringify(['George', 'Marcita']),
      JSON.stringify(names));

    const george = await connect(code, 'George'); clients.push(george);
    const marcita = await connect(code, 'Marcita'); clients.push(marcita);
    await waitFor(() =>
      george.json.some(m => m.type === 'hello') && marcita.json.some(m => m.type === 'hello'),
      3000, 'WS hello for both rejoined members');
    check('both rejoined members connect over WebSocket', true);

    george.ws.send(JSON.stringify({ type: 'talk-start', sampleRate: 16000 }));
    await waitFor(() => george.json.some(m => m.type === 'talk-granted'), 3000, 'talk-granted for George');
    const chunk = Buffer.alloc(640, 0x42);
    george.ws.send(chunk);
    await waitFor(() => marcita.bin.length >= 1, 3000, 'live chunk at Marcita');
    check('STREAMING WORKS in the reclaimed channel (chunk received mid-stream)',
      marcita.bin.length >= 1 && marcita.bin[0].equals(chunk));
    george.ws.send(JSON.stringify({ type: 'talk-end' }));
    await waitFor(() => marcita.json.some(m => m.type === 'stream-end'), 3000, 'stream-end at Marcita');
    check('stream ends cleanly in the reclaimed channel', true);

    // --- 6. Brand-new channels still get a fresh random code ---
    const fresh = await post('/api/createChannel', { name: 'Someone Else', callsign: 'Eve' });
    check('brand-new channel still gets a random 6-char code',
      fresh.status === 200 && typeof fresh.data.channel.code === 'string' &&
      fresh.data.channel.code.length === 6 && fresh.data.channel.code !== code,
      JSON.stringify(fresh.data));
  } finally {
    for (const c of clients) { try { c.ws.close(); } catch (e) {} }
    await stopServer(child);
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
  }

  console.log(failures === 0 ? '\nALL STATIC-CODE CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
})().catch(e => { console.error('test crashed:', e); process.exit(1); });
