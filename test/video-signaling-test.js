'use strict';
/*
 * Video signaling test for Walkie Talkie v1.5.
 *
 * Video media itself is WebRTC peer-to-peer and cannot run headless —
 * what CAN be proven here is the signaling relay the video runs on:
 *   - video-join / video-leave are broadcast to the member's OWN
 *     channel only (never across channels);
 *   - video-offer / video-answer / video-ice / video-decline are
 *     relayed ONLY to the named member, with `from` set by the server
 *     (a sender cannot spoof another name), payloads intact;
 *   - a disconnect broadcasts video-leave so peers clean up tiles;
 *   - malformed signaling (no target, self-target, oversized SDP)
 *     is dropped, not relayed;
 *   - the served client statically carries the video UI: Video button,
 *     camera/mic toggles (George's hard requirement), the 4-tile cap
 *     label, the STUN config, and the "couldn't connect" message.
 * Run with: npm test (runs after the built-in/private test)
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const WebSocket = require('ws');

const PORT = 3223;
const BASE = `http://127.0.0.1:${PORT}`;
const WS_BASE = `ws://127.0.0.1:${PORT}`;
const DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-video-test-'));
const SERVER = path.join(__dirname, '..', 'server.js');
const CLIENT = path.join(__dirname, '..', 'public', 'index.html');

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
const videoMsgs = (c, type) => c.json.filter(m => m.type === type);

(async () => {
  // ---------- Static checks on the served client ----------
  console.log('client static checks (video UI)');
  const html = fs.readFileSync(CLIENT, 'utf8');
  check('client is labeled v1.6 Beta', html.includes('v1.6 Beta'));
  check('client has a Video button', html.includes('id="video-btn"'));
  check('client has a CAMERA on/off toggle', html.includes('id="cam-btn"'));
  check('client has a MIC on/off toggle', html.includes('id="mic-btn"'));
  check('client has an End video button', html.includes('id="video-end-btn"'));
  check('client has an incoming-video prompt with Join / Not now', html.includes('id="video-accept-btn"') && html.includes('id="video-decline-btn"'));
  check('client labels the 4-person video cap', html.includes('up to 4 people at a time') && html.includes('VIDEO_MAX_TILES = 4'));
  check('client uses the Google STUN server', html.includes('stun:stun.l.google.com:19302'));
  check('client has a plain "couldn\'t connect video" failure message', html.includes("Couldn't connect video with"));

  const child = await startServer();
  const clients = [];
  try {
    console.log('server up on', BASE, 'data dir', DATA_DIR);
    // Channel A: George + Marcita + Dave. Channel B: Eve alone.
    const a = await post('/api/createChannel', { name: 'Video A', callsign: 'George' });
    const codeA = a.data.channel.code;
    await post('/api/joinChannel', { code: codeA, callsign: 'Marcita' });
    await post('/api/joinChannel', { code: codeA, callsign: 'Dave' });
    const b = await post('/api/createChannel', { name: 'Video B', callsign: 'Eve' });
    const codeB = b.data.channel.code;

    const george = await connect(codeA, 'George'); clients.push(george);
    const marcita = await connect(codeA, 'Marcita'); clients.push(marcita);
    const dave = await connect(codeA, 'Dave'); clients.push(dave);
    const eve = await connect(codeB, 'Eve'); clients.push(eve);
    await waitFor(() => [george, marcita, dave, eve].every(c => c.json.some(m => m.type === 'hello')),
      3000, 'WS hello for all');

    // --- video-join broadcast: own channel only ---
    george.ws.send(JSON.stringify({ type: 'video-join' }));
    await waitFor(() => videoMsgs(marcita, 'video-join').length >= 1, 3000, 'video-join at Marcita');
    check('video-join reaches channel members', videoMsgs(marcita, 'video-join')[0].from === 'George');
    await sleep(400);
    check('video-join does NOT reach another channel', videoMsgs(eve, 'video-join').length === 0);
    check('video-join does NOT echo back to the sender', videoMsgs(george, 'video-join').length === 0);

    // --- targeted offer: only the named member gets it, intact ---
    const sdpOffer = { type: 'offer', sdp: 'v=0 fake-sdp-offer' };
    george.ws.send(JSON.stringify({ type: 'video-offer', to: 'Marcita', sdp: sdpOffer }));
    await waitFor(() => videoMsgs(marcita, 'video-offer').length >= 1, 3000, 'video-offer at Marcita');
    const gotOffer = videoMsgs(marcita, 'video-offer')[0];
    check('video-offer delivered to the named member with server-set from',
      gotOffer.from === 'George' && gotOffer.sdp && gotOffer.sdp.sdp === 'v=0 fake-sdp-offer',
      JSON.stringify(gotOffer));
    await sleep(400);
    check('video-offer does NOT reach other members of the channel', videoMsgs(dave, 'video-offer').length === 0);
    check('video-offer does NOT reach another channel', videoMsgs(eve, 'video-offer').length === 0);

    // --- answer + ICE + decline relay ---
    marcita.ws.send(JSON.stringify({ type: 'video-answer', to: 'George', sdp: { type: 'answer', sdp: 'v=0 fake-sdp-answer' } }));
    await waitFor(() => videoMsgs(george, 'video-answer').length >= 1, 3000, 'video-answer at George');
    check('video-answer relayed back to the offerer',
      videoMsgs(george, 'video-answer')[0].from === 'Marcita' &&
      videoMsgs(george, 'video-answer')[0].sdp.sdp === 'v=0 fake-sdp-answer');
    const ice = { candidate: 'candidate:1 1 udp 1 192.0.2.1 5000 typ host', sdpMid: '0', sdpMLineIndex: 0 };
    george.ws.send(JSON.stringify({ type: 'video-ice', to: 'Marcita', candidate: ice }));
    await waitFor(() => videoMsgs(marcita, 'video-ice').length >= 1, 3000, 'video-ice at Marcita');
    check('video-ice candidate relayed intact',
      videoMsgs(marcita, 'video-ice')[0].candidate.candidate === ice.candidate);
    dave.ws.send(JSON.stringify({ type: 'video-decline', to: 'George' }));
    await waitFor(() => videoMsgs(george, 'video-decline').length >= 1, 3000, 'video-decline at George');
    check('video-decline relayed to the inviter', videoMsgs(george, 'video-decline')[0].from === 'Dave');

    // --- malformed signaling is dropped ---
    const marcitaOffersBefore = videoMsgs(marcita, 'video-offer').length;
    george.ws.send(JSON.stringify({ type: 'video-offer', sdp: sdpOffer })); // no target
    george.ws.send(JSON.stringify({ type: 'video-offer', to: 'George', sdp: sdpOffer })); // self-target
    george.ws.send(JSON.stringify({ type: 'video-offer', to: 'Marcita', sdp: { type: 'offer', sdp: 'x'.repeat(70000) } })); // oversized
    await sleep(500);
    check('malformed offers (no target / self / oversized) are NOT relayed',
      videoMsgs(marcita, 'video-offer').length === marcitaOffersBefore,
      `before=${marcitaOffersBefore} after=${videoMsgs(marcita, 'video-offer').length}`);

    // --- disconnect broadcasts video-leave for tile cleanup ---
    dave.ws.close();
    await waitFor(() => videoMsgs(george, 'video-leave').some(m => m.from === 'Dave'), 3000, 'video-leave on disconnect');
    check('disconnect broadcasts video-leave to the channel', true);
    await sleep(300);
    check('disconnect video-leave does NOT reach another channel',
      !videoMsgs(eve, 'video-leave').some(m => m.from === 'Dave'));
  } finally {
    for (const c of clients) { try { c.ws.close(); } catch (e) {} }
    await stopServer(child);
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
  }

  console.log(failures === 0 ? '\nALL VIDEO SIGNALING CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
})().catch(e => { console.error('test crashed:', e); process.exit(1); });
