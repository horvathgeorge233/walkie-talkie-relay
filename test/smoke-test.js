'use strict';
/*
 * Smoke test for the Walkie Talkie relay server.
 * Starts the server on a scratch port with a temporary DATA_DIR, then:
 *   create channel -> second member joins -> text -> talking flag ->
 *   voice clip -> sync from both members -> download the clip ->
 *   restart the server -> sync again and verify persistence.
 * Run with: npm test
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');

const PORT = 3217;
const BASE = `http://127.0.0.1:${PORT}`;
const DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-test-'));
const SERVER = path.join(__dirname, '..', 'server.js');

let failures = 0;
function check(name, cond, extra) {
  if (cond) { console.log('  ok  -', name); }
  else { failures++; console.log('  FAIL-', name, extra ? ' :: ' + extra : ''); }
}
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
// Give the debounced save a moment to land before a restart.
const sleep = ms => new Promise(r => setTimeout(r, ms));

(async () => {
  // A tiny valid WAV file (header + a blip of silence) as the "voice clip".
  const wav = Buffer.alloc(44 + 1600, 0);
  wav.write('RIFF', 0); wav.writeUInt32LE(36 + 1600, 4); wav.write('WAVE', 8);
  wav.write('fmt ', 12); wav.writeUInt32LE(16, 16); wav.writeUInt16LE(1, 20);
  wav.writeUInt16LE(1, 22); wav.writeUInt32LE(8000, 24); wav.writeUInt32LE(16000, 28);
  wav.writeUInt16LE(2, 32); wav.writeUInt16LE(16, 34); wav.write('data', 36);
  wav.writeUInt32LE(1600, 40);
  const voiceB64 = wav.toString('base64');

  let child = await startServer();
  try {
    console.log('server up on', BASE, 'data dir', DATA_DIR);

    // Static client is served.
    const home = await fetch(BASE + '/');
    check('GET / serves the web client', home.status === 200 && (await home.text()).includes('Walkie Talkie'));

    // 1. Create a channel as George.
    const created = await post('/api/createChannel', { name: 'George & Marcita', callsign: 'George' });
    check('createChannel returns 200', created.status === 200, JSON.stringify(created.data));
    const code = created.data && created.data.channel && created.data.channel.code;
    check('channel code is 6 chars', typeof code === 'string' && code.length === 6, String(code));
    check('channel name round-trips', created.data.channel.name === 'George & Marcita');

    // 2. Join with a second member (lowercase code + spaces should normalize).
    const joined = await post('/api/joinChannel', { code: ' ' + String(code).toLowerCase() + ' ', callsign: 'Marcita' });
    check('joinChannel returns 200', joined.status === 200, JSON.stringify(joined.data));
    check('joinChannel returns same channel', joined.data.channel.code === code && joined.data.channel.name === 'George & Marcita');

    // v1.3 static codes: an unknown code no longer 404s — joining CLAIMS
    // it, recreating the channel under that exact code (this is what lets
    // a remembered code come back after the relay loses its database).
    const claimed = await post('/api/joinChannel', { code: 'ZZZZZZ', callsign: 'Nobody', name: 'Claimed Channel' });
    check('joinChannel with unknown code claims it (v1.3 static codes)',
      claimed.status === 200 && claimed.data.channel.code === 'ZZZZZZ' && claimed.data.claimed === true,
      JSON.stringify(claimed.data));
    check('claimed channel keeps the supplied name', claimed.data.channel.name === 'Claimed Channel');
    const claimedSync = await post('/api/syncChannel', { code: 'ZZZZZZ', callsign: 'Nobody' });
    check('claimed channel is syncable under the same code',
      claimedSync.status === 200 && claimedSync.data.channel.code === 'ZZZZZZ');

    // 3. Send a text from George.
    const text = await post('/api/sendText', { code, callsign: 'George', text: 'Marcita, can you hear me?' });
    check('sendText returns an id', text.status === 200 && typeof text.data.id === 'number', JSON.stringify(text.data));

    // 4. Talking flag: Marcita holds the button.
    const talk = await post('/api/setTalking', { code, callsign: 'Marcita', talking: true });
    check('setTalking returns ok', talk.status === 200 && talk.data.ok === true, JSON.stringify(talk.data));

    // 5. Send a voice clip from Marcita.
    const voice = await post('/api/sendVoice', {
      code, callsign: 'Marcita', dataBase64: voiceB64, mimeType: 'audio/wav', durationMs: 1200,
    });
    check('sendVoice returns an id', voice.status === 200 && typeof voice.data.id === 'number', JSON.stringify(voice.data));

    // Oversize / non-audio voice is rejected.
    const badVoice = await post('/api/sendVoice', {
      code, callsign: 'Marcita', dataBase64: voiceB64, mimeType: 'video/mp4', durationMs: 100,
    });
    check('sendVoice with non-audio mime returns 400', badVoice.status === 400, String(badVoice.status));
    const longVoice = await post('/api/sendVoice', {
      code, callsign: 'Marcita', dataBase64: voiceB64, mimeType: 'audio/wav', durationMs: 120001,
    });
    check('sendVoice over 120s returns 400', longVoice.status === 400, String(longVoice.status));

    // 6. Sync from both members.
    let audioUrl = null;
    for (const who of ['George', 'Marcita']) {
      const sync = await post('/api/syncChannel', { code, callsign: who });
      check(`syncChannel 200 for ${who}`, sync.status === 200, JSON.stringify(sync.data).slice(0, 200));
      const d = sync.data;
      check(`${who} sees both members`, Array.isArray(d.members) && d.members.length === 2,
        JSON.stringify(d.members && d.members.map(m => m.callsign)));
      check(`${who} sees both members online`, d.members.every(m => m.online === true));
      const marcita = d.members.find(m => m.callsign === 'Marcita');
      check(`${who} sees Marcita talking`, !!marcita && marcita.talking === true);
      check(`${who} sees 2 transmissions`, Array.isArray(d.transmissions) && d.transmissions.length === 2,
        String(d.transmissions && d.transmissions.length));
      const [newest, oldest] = d.transmissions; // newest first
      check(`${who}: newest is the voice clip`, newest.kind === 'voice' && newest.sender === 'Marcita' && newest.durationMs === 1200,
        JSON.stringify(newest));
      check(`${who}: voice has an audioUrl`, typeof newest.audioUrl === 'string' && newest.audioUrl.startsWith('/voice/' + code + '/'),
        String(newest.audioUrl));
      check(`${who}: oldest is the text`, oldest.kind === 'text' && oldest.text === 'Marcita, can you hear me?',
        JSON.stringify(oldest));
      if (who === 'George') audioUrl = newest.audioUrl;
    }

    // 7. The voice clip downloads byte-for-byte.
    const clip = await fetch(BASE + audioUrl);
    const clipBytes = Buffer.from(await clip.arrayBuffer());
    check('voice clip downloads with 200', clip.status === 200, String(clip.status));
    check('voice clip bytes match the upload', clipBytes.equals(wav), `${clipBytes.length} vs ${wav.length}`);

    // Clear the talking flag before the restart checks.
    await post('/api/setTalking', { code, callsign: 'Marcita', talking: false });
    await sleep(400);

    // 8. Restart: everything must survive.
    await stopServer(child);
    child = await startServer();
    console.log('server restarted with the same data dir');
    const sync2 = await post('/api/syncChannel', { code, callsign: 'George' });
    check('after restart: sync still 200', sync2.status === 200, JSON.stringify(sync2.data).slice(0, 200));
    check('after restart: channel name persisted', sync2.data.channel.name === 'George & Marcita');
    check('after restart: both members persisted',
      Array.isArray(sync2.data.members) && sync2.data.members.length === 2,
      JSON.stringify(sync2.data.members && sync2.data.members.map(m => m.callsign)));
    check('after restart: transmissions persisted', sync2.data.transmissions.length === 2,
      String(sync2.data.transmissions.length));
    check('after restart: talking flag cleared', sync2.data.members.every(m => m.talking === false));
    const clip2 = await fetch(BASE + sync2.data.transmissions[0].audioUrl);
    const clip2Bytes = Buffer.from(await clip2.arrayBuffer());
    check('after restart: voice clip still downloads intact', clip2.status === 200 && clip2Bytes.equals(wav));
    check('db.json exists in DATA_DIR', fs.existsSync(path.join(DATA_DIR, 'db.json')));
  } finally {
    await stopServer(child);
    fs.rmSync(DATA_DIR, { recursive: true, force: true });
  }

  console.log(failures === 0 ? '\nALL CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
})().catch(e => { console.error('test crashed:', e); process.exit(1); });
