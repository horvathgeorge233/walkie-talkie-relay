'use strict';
/*
 * Walkie Talkie — standalone relay server (v1.5: video chat signaling).
 * Node server (built-in http/fs + the `ws` package for WebSockets) so it
 * can deploy anywhere Node runs: Railway, Render, Fly.io, a home PC, etc.
 *
 * Since v1.5 the WebSocket also relays WebRTC signaling for video chat
 * (video-join / video-leave broadcasts, and targeted video-offer /
 * video-answer / video-ice / video-decline messages between two channel
 * members). The server never touches media: camera/mic streams flow
 * peer-to-peer between phones (Google's public STUN helps them find
 * each other; there is no TURN server, so on very strict networks a
 * video connection can fail while push-to-talk keeps working).
 *
 * Since v1.4 the client ships with George's channel baked in (code
 * EASN2N, name "Walkie Talkie"): a fresh install only asks for a name
 * and lands straight in that channel — no code to type. The channel
 * was renamed from "George & Marcita" via the renameChannel endpoint
 * (a channel member can rename their channel). Separate channels with
 * their own codes still work exactly as before.
 *
 * Channels are joined with a shareable 6-character code. Since v1.3 a
 * code is STATIC: clients remember their code (and channel name) on the
 * phone and rejoin with it automatically, and joinChannel / syncChannel
 * use join-or-claim semantics — if a code no longer exists here (e.g.
 * this relay restarted without a persistent volume and lost its
 * database), the channel is recreated on the spot under that exact code
 * with the name the rejoining member supplies. So the same code keeps
 * working for everyone who has it, across app closes, phone restarts,
 * and even relay restarts. Brand-new channels still get a random code
 * from createChannel.
 * holding the talk button streams microphone audio LIVE over a WebSocket
 * (/ws?code=…&callsign=…): the client sends small raw-PCM chunks while the
 * button is held and the server forwards each chunk to the other channel
 * members immediately, so they hear the voice while it is being spoken —
 * like a real radio. When the button is released the server also saves
 * the assembled audio as a normal voice transmission, so it shows up in
 * the channel history and can be replayed. The original HTTP actions
 * (createChannel, joinChannel, syncChannel, setTalking, sendText,
 * sendVoice) are unchanged; sendVoice remains as a fallback for clients
 * that cannot open a WebSocket.
 *
 * Storage: a single JSON file plus voice-clip files on disk. Set DATA_DIR
 * to a persistent volume/disk path on hosts that offer one; otherwise
 * data/ next to this file is used.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');
const VOICE_DIR = path.join(DATA_DIR, 'voice');
const PUBLIC_DIR = path.join(__dirname, 'public');

const ONLINE_MS = 90_000;   // a member counts as online if seen in last 90s
const TALKING_MS = 8_000;   // the talking flag goes stale after 8s
const MAX_TRANSMISSIONS = 50; // sync returns the latest 50
const MAX_VOICE_BASE64 = 4_000_000; // ~3 MB of audio once decoded
const MAX_VOICE_MS = 120_000;
const BODY_LIMIT = 5_600_000; // room for a max-size voice upload + JSON

const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';

// ---------- Storage ----------
function emptyDb() {
  return { channels: {}, members: {}, transmissions: [], nextTxId: 1 };
}
function loadDb() {
  try {
    const raw = fs.readFileSync(DB_FILE, 'utf8');
    const db = JSON.parse(raw);
    if (db && db.channels && db.members && Array.isArray(db.transmissions) && typeof db.nextTxId === 'number') return db;
  } catch (e) { /* first run or unreadable file -> start fresh */ }
  return emptyDb();
}
let db = loadDb();
let saveTimer = null;
function flushSave() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    const tmp = DB_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(db));
    fs.renameSync(tmp, DB_FILE);
  } catch (e) {
    console.error('save failed:', e.message);
  }
}
function saveDb() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => { saveTimer = null; flushSave(); }, 150);
}

// ---------- Helpers ----------
function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  res.end(body);
}
function readBody(req) {
  return new Promise(resolve => {
    let data = '';
    req.on('data', c => { data += c; if (data.length > BODY_LIMIT) req.destroy(); });
    req.on('end', () => {
      try { resolve(JSON.parse(data || '{}')); } catch (e) { resolve(null); }
    });
    req.on('error', () => resolve(null));
  });
}
function makeCode() {
  let out = '';
  for (let i = 0; i < 6; i++) out += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
  return out;
}
function normalizeCode(raw) {
  return String(raw == null ? '' : raw).trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
}
function cleanStr(v, min, max) {
  const s = String(v == null ? '' : v).trim();
  return s.length >= min && s.length <= max ? s : null;
}
function findChannel(code) {
  return db.channels[code] || null;
}
// v1.3 join-or-claim: recreate a channel under an exact remembered code
// when it is missing (e.g. the relay restarted and lost its database).
// The rejoining member supplies the channel name they remember; without
// one we fall back to a neutral name. Returns the channel.
// v1.4/v1.5: George's built-in channel is baked into the app. The
// relay has no persistent volume yet, so after a restart the channel
// is re-claimed by whoever syncs first — if that sync passes no name,
// the built-in channel must still come back as "Walkie Talkie",
// never the generic fallback.
const BUILTIN_CHANNEL = { code: 'EASN2N', name: 'Walkie Talkie' };

function claimChannel(code, rawName) {
  const existing = findChannel(code);
  if (existing) return existing;
  const fallback = code === BUILTIN_CHANNEL.code ? BUILTIN_CHANNEL.name : 'My Channel';
  const name = cleanStr(rawName, 1, 40) || fallback;
  db.channels[code] = { code, name, createdAt: Date.now(), claimed: true };
  return db.channels[code];
}
function memberKey(code, callsign) {
  return code + '|' + callsign;
}
function touchMember(code, callsign) {
  const key = memberKey(code, callsign);
  const now = Date.now();
  const m = db.members[key];
  if (m) {
    m.lastSeenAt = now;
  } else {
    db.members[key] = { channelCode: code, callsign, lastSeenAt: now, joinedAt: now, talkingAt: null };
  }
}
function memberInfo(m) {
  const now = Date.now();
  return {
    callsign: m.callsign,
    online: now - m.lastSeenAt < ONLINE_MS,
    talking: m.talkingAt != null && now - m.talkingAt < TALKING_MS,
    lastSeenAt: new Date(m.lastSeenAt).toISOString(),
  };
}
function transmissionInfo(t) {
  return {
    id: t.id,
    sender: t.sender,
    kind: t.kind,
    text: t.text != null ? t.text : null,
    audioUrl: t.voiceFile ? '/voice/' + t.channelCode + '/' + t.voiceFile : null,
    durationMs: t.durationMs != null ? t.durationMs : null,
    createdAt: new Date(t.createdAt).toISOString(),
  };
}

// ---------- API (mirrors the 6 space actions) ----------
async function api(req, res, url) {
  const route = url.pathname;
  if (req.method !== 'POST') return sendJson(res, 404, { error: 'Unknown API route.' });
  const body = await readBody(req);
  if (body === null) return sendJson(res, 400, { error: 'That request could not be read. Try again.' });

  if (route === '/api/createChannel') {
    const name = cleanStr(body.name, 1, 40);
    const callsign = cleanStr(body.callsign, 1, 24);
    if (!name) return sendJson(res, 400, { error: 'Give the channel a name (up to 40 characters).' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    let code = makeCode();
    // Retry a few times on the (unlikely) collision.
    for (let attempt = 0; attempt < 5 && findChannel(code); attempt++) code = makeCode();
    if (findChannel(code)) return sendJson(res, 500, { error: 'Could not create the channel. Try again.' });
    db.channels[code] = { code, name, createdAt: Date.now() };
    touchMember(code, callsign);
    saveDb();
    return sendJson(res, 200, { channel: { code, name } });
  }

  if (route === '/api/joinChannel') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    // v1.3: join-or-claim — a remembered code that no longer exists is
    // recreated under that exact code (with the remembered name, when
    // the client passes one) instead of failing, so static codes keep
    // working even after this relay loses its database.
    const wasMissing = !findChannel(code);
    const channel = claimChannel(code, body.name);
    touchMember(code, callsign);
    saveDb();
    return sendJson(res, 200, { channel: { code: channel.code, name: channel.name }, claimed: wasMissing });
  }

  if (route === '/api/syncChannel') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    // v1.3: same join-or-claim as joinChannel, so a phone that reopens
    // the app and polls with its remembered code transparently gets its
    // channel back (under the same code and remembered name) even if
    // this relay restarted and lost its database.
    const channel = claimChannel(code, body.name);
    touchMember(code, callsign);
    saveDb();
    const members = Object.values(db.members)
      .filter(m => m.channelCode === code)
      .map(memberInfo)
      .sort((a, b) => {
        if (a.online !== b.online) return a.online ? -1 : 1;
        return a.callsign.localeCompare(b.callsign);
      });
    const transmissions = db.transmissions
      .filter(t => t.channelCode === code)
      .sort((a, b) => b.id - a.id)
      .slice(0, MAX_TRANSMISSIONS)
      .map(transmissionInfo);
    return sendJson(res, 200, {
      channel: { code: channel.code, name: channel.name },
      members,
      transmissions,
    });
  }

  if (route === '/api/renameChannel') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    const name = cleanStr(body.name, 1, 40);
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    if (!name) return sendJson(res, 400, { error: 'Give the channel a name (up to 40 characters).' });
    const channel = findChannel(code);
    if (!channel) return sendJson(res, 404, { error: 'Channel not found.' });
    // Only someone who is actually on the channel may rename it.
    if (!db.members[memberKey(code, callsign)]) {
      return sendJson(res, 403, { error: 'Only a member of this channel can rename it.' });
    }
    channel.name = name;
    touchMember(code, callsign);
    saveDb();
    return sendJson(res, 200, { channel: { code: channel.code, name: channel.name } });
  }

  if (route === '/api/setTalking') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    if (typeof body.talking !== 'boolean') return sendJson(res, 400, { error: 'Missing talking state.' });
    const channel = findChannel(code);
    if (!channel) return sendJson(res, 404, { error: 'Channel not found.' });
    touchMember(code, callsign);
    db.members[memberKey(code, callsign)].talkingAt = body.talking ? Date.now() : null;
    saveDb();
    return sendJson(res, 200, { ok: true });
  }

  if (route === '/api/sendText') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    const text = cleanStr(body.text, 1, 500);
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    if (!text) return sendJson(res, 400, { error: 'Type a message first.' });
    const channel = findChannel(code);
    if (!channel) return sendJson(res, 404, { error: 'Channel not found.' });
    touchMember(code, callsign);
    const tx = {
      id: db.nextTxId++, channelCode: code, sender: callsign, kind: 'text',
      text, voiceFile: null, mimeType: null, durationMs: null, createdAt: Date.now(),
    };
    db.transmissions.push(tx);
    saveDb();
    return sendJson(res, 200, { id: tx.id });
  }

  if (route === '/api/sendVoice') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    const mimeType = typeof body.mimeType === 'string' ? body.mimeType : '';
    const durationMs = body.durationMs;
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    if (typeof body.dataBase64 !== 'string' || body.dataBase64.length < 1 || body.dataBase64.length > MAX_VOICE_BASE64) {
      return sendJson(res, 400, { error: 'That recording was too long or empty. Keep it under two minutes.' });
    }
    if (!mimeType.startsWith('audio/') || mimeType.length > 80) {
      return sendJson(res, 400, { error: 'That recording was not audio. Try again.' });
    }
    if (!Number.isInteger(durationMs) || durationMs < 0 || durationMs > MAX_VOICE_MS) {
      return sendJson(res, 400, { error: 'That recording was too long. Keep it under two minutes.' });
    }
    const channel = findChannel(code);
    if (!channel) return sendJson(res, 404, { error: 'Channel not found.' });
    const bytes = Buffer.from(body.dataBase64, 'base64');
    if (bytes.length === 0) return sendJson(res, 400, { error: 'The recording was empty.' });
    const ext = mimeType.includes('mp4') ? 'm4a' : mimeType.includes('ogg') ? 'ogg' : 'webm';
    const fileName = `${Date.now()}-${crypto.randomInt(1e9)}.${ext}`;
    const dir = path.join(VOICE_DIR, code);
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, fileName), bytes);
    touchMember(code, callsign);
    const tx = {
      id: db.nextTxId++, channelCode: code, sender: callsign, kind: 'voice',
      text: null, voiceFile: fileName, mimeType, durationMs, createdAt: Date.now(),
    };
    db.transmissions.push(tx);
    saveDb();
    return sendJson(res, 200, { id: tx.id });
  }

  return sendJson(res, 404, { error: 'Unknown API route.' });
}

// ---------- Voice clips ----------
const VOICE_MIME = { '.webm': 'audio/webm', '.ogg': 'audio/ogg', '.m4a': 'audio/mp4', '.mp3': 'audio/mpeg', '.wav': 'audio/wav' };
function serveVoice(req, res, url) {
  const parts = url.pathname.split('/').filter(Boolean); // ['voice', CODE, file]
  if (parts.length !== 3) { res.writeHead(404); return res.end('Not found'); }
  const code = normalizeCode(parts[1]);
  const file = path.basename(parts[2]);
  const full = path.join(VOICE_DIR, code, file);
  if (!full.startsWith(VOICE_DIR)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const tx = db.transmissions.find(t => t.channelCode === code && t.voiceFile === file);
    res.writeHead(200, {
      'Content-Type': (tx && tx.mimeType) || VOICE_MIME[path.extname(full)] || 'application/octet-stream',
      'Cache-Control': 'public, max-age=31536000, immutable',
    });
    res.end(data);
  });
}

// ---------- Static client ----------
const MIME = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.svg': 'image/svg+xml', '.json': 'application/json' };
function serveStatic(req, res, url) {
  let file = url.pathname === '/' ? '/index.html' : url.pathname;
  file = path.normalize(file).replace(/^(\.\.[/\\])+/, '');
  const full = path.join(PUBLIC_DIR, file);
  if (!full.startsWith(PUBLIC_DIR)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream' });
    res.end(data);
  });
}

// ---------- Live streaming (v1.2, WebSocket) ----------
// Protocol on /ws?code=CODE&callsign=NAME :
//   client -> server (JSON text): {type:'talk-start', sampleRate}
//                                 {type:'talk-end'}
//   client -> server (binary):    raw PCM16 mono audio chunks, sent while
//                                 the talk button is held.
//   server -> others (JSON text): {type:'stream-start', sender, sampleRate}
//                                 {type:'stream-end', sender}
//                                 {type:'talking', callsign, talking}
//   server -> others (binary):    each audio chunk, forwarded immediately.
//   server -> sender (JSON text): {type:'talk-granted'} / {type:'talk-denied'}
// The assembled audio is also saved as a voice transmission on talk-end so
// it appears in the channel history (and syncChannel clients still work).
const MAX_STREAM_BYTES = 16_000 * 2 * MAX_VOICE_MS / 1000; // PCM16 @16kHz for max duration
const liveSockets = new Set(); // { ws, code, callsign, stream|null }

function wsSend(client, obj) {
  if (client.ws.readyState === 1) {
    try { client.ws.send(JSON.stringify(obj)); } catch (e) { /* socket going away */ }
  }
}
function broadcastToChannel(code, except, obj, binary) {
  for (const client of liveSockets) {
    if (client.code !== code || client === except) continue;
    if (client.ws.readyState !== 1) continue;
    try { client.ws.send(binary ? obj : JSON.stringify(obj)); } catch (e) { /* ignore */ }
  }
}
function channelStreamOwner(code) {
  for (const client of liveSockets) {
    if (client.code === code && client.stream) return client;
  }
  return null;
}
// v1.5 video signaling: send a JSON message to every socket of ONE
// named member of a channel (except the sender's own socket).
function sendToMember(code, callsign, except, obj) {
  for (const client of liveSockets) {
    if (client.code !== code || client.callsign !== callsign || client === except) continue;
    wsSend(client, obj);
  }
}
function validSignalPayload(v, maxJsonLen) {
  if (typeof v === 'string') return v.length <= maxJsonLen;
  if (v && typeof v === 'object' && !Array.isArray(v)) {
    try { return JSON.stringify(v).length <= maxJsonLen; } catch (e) { return false; }
  }
  return false;
}
function makeWav(pcm, sampleRate) {
  const header = Buffer.alloc(44);
  header.write('RIFF', 0); header.writeUInt32LE(36 + pcm.length, 4); header.write('WAVE', 8);
  header.write('fmt ', 12); header.writeUInt32LE(16, 16); header.writeUInt16LE(1, 20);
  header.writeUInt16LE(1, 22); header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(sampleRate * 2, 28); header.writeUInt16LE(2, 32);
  header.writeUInt16LE(16, 34); header.write('data', 36); header.writeUInt32LE(pcm.length, 40);
  return Buffer.concat([header, pcm]);
}
function endStream(client, save) {
  const stream = client.stream;
  if (!stream) return;
  client.stream = null;
  const m = db.members[memberKey(client.code, client.callsign)];
  if (m) m.talkingAt = null;
  broadcastToChannel(client.code, client, { type: 'stream-end', sender: client.callsign });
  broadcastToChannel(client.code, client, { type: 'talking', callsign: client.callsign, talking: false });
  const durationMs = Date.now() - stream.startedAt;
  const pcm = Buffer.concat(stream.chunks, stream.bytes);
  if (save && pcm.length > 0 && durationMs >= 300 && durationMs <= MAX_VOICE_MS) {
    try {
      const fileName = `${Date.now()}-${crypto.randomInt(1e9)}.wav`;
      const dir = path.join(VOICE_DIR, client.code);
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, fileName), makeWav(pcm, stream.sampleRate));
      db.transmissions.push({
        id: db.nextTxId++, channelCode: client.code, sender: client.callsign, kind: 'voice',
        text: null, voiceFile: fileName, mimeType: 'audio/wav', durationMs, createdAt: Date.now(),
      });
    } catch (e) { console.error('live clip save failed:', e.message); }
  }
  saveDb();
}
function handleWsMessage(client, data, isBinary) {
  if (isBinary) {
    const stream = client.stream;
    if (!stream) return;
    if (stream.bytes + data.length > MAX_STREAM_BYTES) return; // runaway guard
    stream.chunks.push(data);
    stream.bytes += data.length;
    // The heart of live PTT: forward this chunk to everyone else NOW,
    // while the sender is still holding the button.
    broadcastToChannel(client.code, client, data, true);
    return;
  }
  let msg = null;
  try { msg = JSON.parse(data.toString('utf8')); } catch (e) { return; }
  if (!msg || typeof msg.type !== 'string') return;
  if (msg.type === 'talk-start') {
    if (client.stream) return; // already transmitting
    const owner = channelStreamOwner(client.code);
    if (owner && owner !== client) {
      wsSend(client, { type: 'talk-denied', sender: owner.callsign });
      return;
    }
    const sampleRate = Number.isInteger(msg.sampleRate) && msg.sampleRate >= 8000 && msg.sampleRate <= 48000
      ? msg.sampleRate : 16000;
    client.stream = { sampleRate, chunks: [], bytes: 0, startedAt: Date.now() };
    touchMember(client.code, client.callsign);
    db.members[memberKey(client.code, client.callsign)].talkingAt = Date.now();
    saveDb();
    wsSend(client, { type: 'talk-granted' });
    broadcastToChannel(client.code, client, { type: 'stream-start', sender: client.callsign, sampleRate });
    broadcastToChannel(client.code, client, { type: 'talking', callsign: client.callsign, talking: true });
  } else if (msg.type === 'talk-end') {
    endStream(client, true);
  } else if (msg.type === 'video-join' || msg.type === 'video-leave') {
    // Video presence: tell the rest of the channel (only) that this
    // member entered or left video, so they can offer / clean up.
    broadcastToChannel(client.code, client, { type: msg.type, from: client.callsign });
  } else if (msg.type === 'video-offer' || msg.type === 'video-answer' ||
             msg.type === 'video-ice' || msg.type === 'video-decline' ||
             msg.type === 'video-end') {
    // Targeted WebRTC signaling between two members of this channel.
    // sdp travels as {type, sdp} and candidate as an ICE candidate
    // object (or null) — accept strings or plain objects, size-capped.
    const to = typeof msg.to === 'string' ? msg.to.trim() : '';
    if (!to || to.length > 24 || to === client.callsign) return;
    const out = { type: msg.type, from: client.callsign };
    if (msg.type === 'video-offer' || msg.type === 'video-answer') {
      if (!validSignalPayload(msg.sdp, 65536)) return;
      out.sdp = msg.sdp;
    }
    if (msg.type === 'video-ice') {
      if (msg.candidate !== null && !validSignalPayload(msg.candidate, 8192)) return;
      out.candidate = msg.candidate;
    }
    sendToMember(client.code, to, client, out);
  }
}

const wss = new WebSocketServer({ noServer: true });
wss.on('connection', (ws, req, client) => {
  liveSockets.add(client);
  ws.on('message', (data, isBinary) => handleWsMessage(client, data, isBinary));
  const drop = () => {
    endStream(client, true);
    liveSockets.delete(client);
    // If this member was in a video session, their tiles must go away.
    broadcastToChannel(client.code, client, { type: 'video-leave', from: client.callsign });
  };
  ws.on('close', drop);
  ws.on('error', drop);
  wsSend(client, { type: 'hello', callsign: client.callsign, code: client.code });
});

// ---------- HTTP server ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname.startsWith('/api/')) {
    api(req, res, url).catch(e => { console.error(e); sendJson(res, 500, { error: 'Server hiccup — try again.' }); });
  } else if (url.pathname.startsWith('/voice/')) {
    serveVoice(req, res, url);
  } else {
    serveStatic(req, res, url);
  }
});

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname !== '/ws') { socket.destroy(); return; }
  const code = normalizeCode(url.searchParams.get('code'));
  const callsign = cleanStr(url.searchParams.get('callsign'), 1, 24);
  const channel = code.length >= 4 && code.length <= 12 ? findChannel(code) : null;
  if (!channel || !callsign) { socket.destroy(); return; }
  touchMember(code, callsign);
  saveDb();
  wss.handleUpgrade(req, socket, head, ws => {
    wss.emit('connection', ws, req, { ws, code, callsign, stream: null });
  });
});

if (require.main === module) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.mkdirSync(VOICE_DIR, { recursive: true });
  server.listen(PORT, () => console.log(`Walkie Talkie relay listening on port ${PORT}, data in ${DATA_DIR}`));
  // Hosts (Railway/Render/etc.) stop the app with SIGTERM — save state first.
  const shutdown = () => { if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; } flushSave(); process.exit(0); };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}
module.exports = server;
