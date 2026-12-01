'use strict';
/*
 * Live-streaming test for Walkie Talkie v1.2.
 * Starts the server on a scratch port with a temporary DATA_DIR, then:
 *   - verifies the served page is v1.2 and the radio-tone code paths
 *     (go-ahead chirp, incoming beep, end beep, busy bonk) exist and are
 *     wired to the press / receive / end / denied events;
 *   - connects two members over WebSocket, streams PCM chunks from one,
 *     and proves the other receives chunks MID-STREAM (before talk-end);
 *   - proves a second talker is denied while the floor is taken;
 *   - proves a member of another channel hears nothing;
 *   - proves the finished transmission is saved and survives a restart.
 * Run with: npm test (runs after the smoke test)
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const WebSocket = require('ws');

const PORT = 3218;
const BASE = `http://127.0.0.1:${PORT}`;
const WS_BASE = `ws://127.0.0.1:${PORT}`;
const DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-ws-test-'));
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

    // --- Page + tone wiring (static verification of the client code) ---
    const home = await (await fetch(BASE + '/')).text();
    check('page is labeled v1.3', home.includes('v1.3'));
    check('tone engine exists (playTone)', home.includes('function playTone('));
    check('go-ahead chirp exists (toneGoAhead)', home.includes('function toneGoAhead('));
    check('incoming beep exists (toneIncoming)', home.includes('function toneIncoming('));
    check('end beep exists (toneEnd)', home.includes('function toneEnd('));
    check('busy bonk exists (toneBonk)', home.includes('function toneBonk('));
    check('chirp is wired to getting the floor', home.includes('toneGoAhead();'));
    check('incoming beep is wired to stream-start', home.includes('toneIncoming();'));
    check('end beep is wired to stream-end', home.includes('toneEnd();'));
    check('bonk is wired to busy/denied paths', (home.match(/toneBonk\(\);/g) || []).length >= 2);
    check('client streams over WebSocket', home.includes("new WebSocket(") && home.includes("'talk-start'"));

    // --- Channels over HTTP (unchanged v1 API) ---
    const created = await post('/api/createChannel', { name: 'George & Marcita', callsign: 'George' });
    const code = created.data.channel.code;
    await post('/api/joinChannel', { code, callsign: 'Marcita' });
    const created2 = await post('/api/createChannel', { name: 'Other Channel', callsign: 'Eve' });
    const code2 = created2.data.channel.code;
    check('two channels created', typeof code === 'string' && typeof code2 === 'string' && code !== code2);

    // --- WebSocket connections ---
    const george = await connect(code, 'George'); clients.push(george);
    const marcita = await connect(code, 'Marcita'); clients.push(marcita);
    const eve = await connect(code2, 'Eve'); clients.push(eve);
    await waitFor(() =>
      george.json.some(m => m.type === 'hello') &&
      marcita.json.some(m => m.type === 'hello') &&
      eve.json.some(m => m.type === 'hello'), 3000, 'hello for all three members');
    check('all three members got the WS hello',
      george.json.some(m => m.type === 'hello') &&
      marcita.json.some(m => m.type === 'hello') &&
      eve.json.some(m => m.type === 'hello'));

    // A bad channel code cannot open a socket.
    let badOpened = false;
    await new Promise(resolve => {
      const bad = new WebSocket(`${WS_BASE}/ws?code=ZZZZZZ&callsign=Nobody`);
      bad.on('open', () => { badOpened = true; resolve(); });
      bad.on('error', () => resolve());
      setTimeout(resolve, 1500);
    });
    check('WS with unknown channel code is rejected', badOpened === false);

    // --- George takes the floor and streams ---
    george.ws.send(JSON.stringify({ type: 'talk-start', sampleRate: 16000 }));
    await waitFor(() => george.json.some(m => m.type === 'talk-granted'), 3000, 'talk-granted for George');
    check('George is granted the floor', true);
    await waitFor(() => marcita.json.some(m => m.type === 'stream-start' && m.sender === 'George'), 3000, 'stream-start at Marcita');
    check('Marcita gets stream-start with sender + sampleRate',
      marcita.json.some(m => m.type === 'stream-start' && m.sender === 'George' && m.sampleRate === 16000));
    check('Marcita gets the talking indicator',
      marcita.json.some(m => m.type === 'talking' && m.callsign === 'George' && m.talking === true));

    // Three chunks, spaced out — the transmission is still IN PROGRESS.
    const chunk1 = Buffer.alloc(640, 0x11);
    const chunk2 = Buffer.alloc(640, 0x22);
    const chunk3 = Buffer.alloc(640, 0x33);
    george.ws.send(chunk1);
    await sleep(200);
    george.ws.send(chunk2);
    await sleep(200);
    // MID-STREAM PROOF: no talk-end has been sent yet, but Marcita must
    // already have received the first two chunks.
    const midStreamCount = marcita.bin.length;
    check('MID-STREAM: Marcita received chunks before talk-end', midStreamCount >= 2,
      'chunks so far: ' + midStreamCount);
    check('MID-STREAM: chunk bytes arrive intact and in order',
      midStreamCount >= 2 && marcita.bin[0].equals(chunk1) && marcita.bin[1].equals(chunk2));
    check('sender does not receive own audio back', george.bin.length === 0);
    check('other channel hears nothing', eve.bin.length === 0 && !eve.json.some(m => m.type === 'stream-start'));

    // While George holds the floor, Marcita is denied.
    marcita.ws.send(JSON.stringify({ type: 'talk-start', sampleRate: 16000 }));
    await waitFor(() => marcita.json.some(m => m.type === 'talk-denied'), 3000, 'talk-denied for Marcita');
    check('second talker is denied while floor is taken',
      marcita.json.some(m => m.type === 'talk-denied' && m.sender === 'George'));

    george.ws.send(chunk3);
    await sleep(200);
    george.ws.send(JSON.stringify({ type: 'talk-end' }));
    await waitFor(() => marcita.json.some(m => m.type === 'stream-end' && m.sender === 'George'), 3000, 'stream-end at Marcita');
    check('Marcita gets stream-end', true);
    check('Marcita received all 3 chunks in order',
      marcita.bin.length === 3 && marcita.bin[2].equals(chunk3),
      'chunks: ' + marcita.bin.length);
    check('Marcita gets talking-cleared indicator',
      marcita.json.some(m => m.type === 'talking' && m.callsign === 'George' && m.talking === false));

    // --- The finished transmission is saved to channel history ---
    await sleep(300);
    const sync = await post('/api/syncChannel', { code, callsign: 'Marcita' });
    const voiceTx = (sync.data.transmissions || []).find(t => t.kind === 'voice');
    check('live transmission saved as a voice clip in history', !!voiceTx, JSON.stringify(sync.data.transmissions));
    check('saved live clip has a duration', !!voiceTx && typeof voiceTx.durationMs === 'number' && voiceTx.durationMs >= 300,
      voiceTx && String(voiceTx.durationMs));
    if (voiceTx) {
      const clip = await fetch(BASE + voiceTx.audioUrl);
      const bytes = Buffer.from(await clip.arrayBuffer());
      check('saved live clip is a WAV containing the streamed PCM',
        clip.status === 200 && bytes.length === 44 + 640 * 3 && bytes.slice(44).equals(Buffer.concat([chunk1, chunk2, chunk3])),
        'bytes: ' + bytes.length);
    }
    check('talking flag cleared in sync after stream-end',
      sync.data.members.every(m => m.talking === false));

    // --- Restart: the saved live clip persists ---
    for (const c of clients) { try { c.ws.close(); } catch (e) {} }
    await sleep(400);
    await stopServer(child);
    child = await startServer();
    console.log('server restarted with the same data dir');
    const sync2 = await post('/api/syncChannel', { code, callsign: 'George' });
    check('after restart: live clip still in history',
      (sync2.data.transmissions || []).some(t => t.kind === 'voice'),
      JSON.stringify(sync2.data && sync2.data.transmissions));
  } finally {
    for (const c of clients) { try { c.ws.close(); } catch (e) {} }
    await stopServer(child);
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
  }

  console.log(failures === 0 ? '\nALL WS CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
})().catch(e => { console.error('test crashed:', e); process.exit(1); });
