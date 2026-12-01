'use strict';
/*
 * Walkie Talkie — standalone relay server.
 * Zero-dependency Node server (built-in http/fs only) so it can deploy
 * anywhere Node runs: Railway, Render, Fly.io, a home PC, etc.
 *
 * This is a plain-Node re-implementation of the walkie-talkie space's
 * server actions (createChannel, joinChannel, syncChannel, setTalking,
 * sendText, sendVoice). Channels are joined with a shareable 6-character
 * code; members hold-to-talk and their voice clips relay to everyone on
 * the channel, with text messages as a backup.
 *
 * Storage: a single JSON file plus voice-clip files on disk. Set DATA_DIR
 * to a persistent volume/disk path on hosts that offer one; otherwise
 * data/ next to this file is used.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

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
    const channel = findChannel(code);
    if (!channel) {
      return sendJson(res, 404, { error: 'Channel not found — check the code and try again. Codes are 6 letters and numbers.' });
    }
    touchMember(code, callsign);
    saveDb();
    return sendJson(res, 200, { channel: { code: channel.code, name: channel.name } });
  }

  if (route === '/api/syncChannel') {
    const code = normalizeCode(body.code);
    const callsign = cleanStr(body.callsign, 1, 24);
    if (code.length < 4 || code.length > 12) return sendJson(res, 400, { error: 'Enter the 6-character channel code.' });
    if (!callsign) return sendJson(res, 400, { error: 'Enter your name first so people know who\'s talking.' });
    const channel = findChannel(code);
    if (!channel) return sendJson(res, 404, { error: 'This channel no longer exists.' });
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
