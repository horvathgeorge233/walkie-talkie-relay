'use strict';
/*
 * Live-playback browser test for Walkie Talkie v1.6.
 *
 * WHY THIS TEST EXISTS: v1.2–v1.5 streamed live audio over the
 * WebSocket correctly (see ws-stream-test.js, protocol level), yet on
 * George's phone the other side heard NOTHING while he talked — only
 * the saved clip afterwards. Root cause, proven from production data:
 * George's transmissions reached the relay as server-assembled .wav
 * files, i.e. his phone WAS streaming live PCM the whole time. The
 * failure was on the RECEIVING client: playLiveChunk() silently
 * dropped every chunk whenever the playback AudioContext was not yet
 * 'running' — and that context is created lazily, outside any tap,
 * most reliably when the app auto-rejoins a channel from a saved
 * session and the listener never taps the radio screen. The saved
 * clip still played afterwards because it uses an <audio> element,
 * which the Android shell explicitly un-gates
 * (setMediaPlaybackRequiresUserGesture(false)).
 *
 * This test runs the REAL client (public/index.html) in two headless
 * Chromium instances with fake media devices against a local relay:
 *
 *   Part 1 (receiver unlocked): A holds the talk button; B must
 *   receive chunks AND schedule them for playback WHILE the button is
 *   still held — not after release.
 *
 *   Part 2 (receiver locked — the WebView failure mode): a third
 *   client whose AudioContext.resume() is gated (stays 'suspended'
 *   until a simulated tap, exactly like a context created without a
 *   user gesture). While A holds the button, B2 must (a) receive
 *   chunks, (b) schedule NONE of them, (c) BUFFER them in
 *   S.playQueue instead of dropping them, and (d) show the
 *   tap-for-sound banner. After a simulated tap on the banner —
 *   still mid-transmission — the held audio must flush and new
 *   chunks must schedule immediately.
 *
 * What this does NOT prove: real-handset behaviour (an actual Android
 * WebView's autoplay policy, real microphone capture, speaker
 * routing, network jitter on carrier data). It proves the client
 * logic and the end-to-end live path in a real browser engine.
 *
 * Requires a Chrome-for-Testing binary (see CHROME_CANDIDATES).
 * Run with: npm test (runs after the other suites)
 */
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const WebSocket = require('ws');

const PORT = 3226;
// WT_TEST_BASE: point the same test at a deployed relay (e.g. the
// production Railway URL) — it then skips starting a local server and
// uses a throwaway created channel there instead of a local one.
const BASE = process.env.WT_TEST_BASE || `http://127.0.0.1:${PORT}`;
const SERVER = path.join(__dirname, '..', 'server.js');
// A vanilla Chrome-for-Testing build (the Hatch-managed Chromium at
// /opt/meta-chromium/chrome refuses to load pages outside the Hatch
// browser runtime, so it cannot be used for standalone tests).
const CHROME_CANDIDATES = [
  '/home/hatch/.cache/puppeteer/chrome/linux-158.0.8127.88/chrome-linux64/chrome',
  '/home/hatch/.cache/puppeteer/chrome-headless-shell/linux-158.0.8127.88/chrome-headless-shell-linux64/chrome-headless-shell',
  '/opt/meta-chromium/chrome',
];
const CHROME = CHROME_CANDIDATES.find(p => fs.existsSync(p)) || CHROME_CANDIDATES[0];
const DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-livepb-test-'));

let failures = 0;
function check(name, cond, extra) {
  if (cond) { console.log('  ok  -', name); }
  else { failures++; console.log('  FAIL-', name, extra ? ' :: ' + extra : ''); }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ---------------- tiny CDP client ----------------
class Cdp {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.ws.on('message', raw => {
      let msg; try { msg = JSON.parse(raw.toString('utf8')); } catch (e) { return; }
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(msg.error.message || 'CDP error'));
        else resolve(msg.result);
      }
    });
  }
  ready() { return new Promise((res, rej) => { this.ws.on('open', res); this.ws.on('error', rej); }); }
  send(method, params, sessionId) {
    const id = this.nextId++;
    const payload = { id, method, params: params || {} };
    if (sessionId) payload.sessionId = sessionId;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify(payload));
    });
  }
  async openPage(url) {
    const { targetId } = await this.send('Target.createTarget', { url: 'about:blank' });
    const { sessionId } = await this.send('Target.attachToTarget', { targetId, flatten: true });
    this.sessionId = sessionId;
    await this.send('Page.enable', {}, sessionId);
    await this.send('Runtime.enable', {}, sessionId);
    if (url) await this.send('Page.navigate', { url }, sessionId);
    return sessionId;
  }
  async addInitScript(source) {
    await this.send('Page.addScriptToEvaluateOnNewDocument', { source }, this.sessionId);
  }
  async eval(expression) {
    const r = await this.send('Runtime.evaluate', {
      expression, returnByValue: true, awaitPromise: true,
    }, this.sessionId);
    if (r.exceptionDetails) {
      const t = (r.exceptionDetails.exception && r.exceptionDetails.exception.description) || r.exceptionDetails.text || 'eval error';
      throw new Error('page eval failed: ' + t);
    }
    return r.result ? r.result.value : undefined;
  }
  async waitFor(expression, timeoutMs, label) {
    const start = Date.now();
    for (;;) {
      let v = false;
      try { v = await this.eval(expression); } catch (e) { /* page not ready */ }
      if (v) return true;
      if (Date.now() - start > timeoutMs) throw new Error('timed out waiting for: ' + label);
      await sleep(150);
    }
  }
  close() { try { this.ws.close(); } catch (e) {} }
}

async function launchBrowser(debugPort, userDir) {
  const args = [
    '--headless=new', '--no-sandbox', '--disable-gpu', '--mute-audio',
    '--use-fake-device-for-media-stream', '--use-fake-ui-for-media-stream',
    '--autoplay-policy=no-user-gesture-required',
    `--remote-debugging-port=${debugPort}`, `--user-data-dir=${userDir}`, 'about:blank',
  ];
  const proc = spawn(CHROME, args, { stdio: ['ignore', 'ignore', 'pipe'] });
  let errBuf = '';
  proc.stderr.on('data', d => { errBuf += d; });
  const deadline = Date.now() + 15000;
  for (;;) {
    try {
      const res = await fetch(`http://127.0.0.1:${debugPort}/json/version`);
      if (res.ok) {
        const v = await res.json();
        const cdp = new Cdp(v.webSocketDebuggerUrl);
        await cdp.ready();
        return { proc, cdp };
      }
    } catch (e) { /* not up yet */ }
    if (Date.now() > deadline) throw new Error('chromium did not start: ' + errBuf.slice(0, 400));
    await sleep(250);
  }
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
    if (!child) return resolve();
    child.once('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => { try { child.kill('SIGKILL'); } catch (e) {} resolve(); }, 3000);
  });
}

const INSTRUMENT = `
  window.__live = { chunks: 0, scheduled: 0 };
  const __origPlc = playLiveChunk;
  playLiveChunk = function(buf){ window.__live.chunks++; return __origPlc(buf); };
  const __wrapCtx = ctx => {
    if (!ctx || ctx.__wtWrapped) return;
    ctx.__wtWrapped = true;
    const __origCbs = ctx.createBufferSource.bind(ctx);
    ctx.createBufferSource = function(){
      const s = __origCbs();
      const __start = s.start.bind(s);
      s.start = function(){ window.__live.scheduled++; return __start.apply(null, arguments); };
      return s;
    };
  };
  // Wrap the playback context instance itself (in part 2 the global
  // AudioContext constructor is gated/patched, so prototype wrapping
  // alone would miss the real context's sources).
  __wrapCtx(S && S.playCtx);
  const __origEpc = ensurePlayCtx;
  ensurePlayCtx = function(){ const c = __origEpc(); __wrapCtx(c); return c; };
  true;`;

// Simulates a playback context the phone keeps locked until a real
// tap: contexts start suspended and resume() is a no-op until
// window.__audioUnlocked is set (the test's simulated tap sets it).
const GATE_SCRIPT = `
  window.__audioUnlocked = false;
  (function(){
    const RealAC = window.AudioContext || window.webkitAudioContext;
    if (!RealAC) return;
    function GatedAC(){
      const c = new RealAC();
      try { c.suspend(); } catch (e) {}
      const realResume = c.resume.bind(c);
      c.resume = function(){ if (!window.__audioUnlocked) return Promise.resolve(); return realResume(); };
      return c;
    }
    window.AudioContext = GatedAC;
    window.webkitAudioContext = GatedAC;
  })();
  true;`;

async function joinClient(cdp, callsign, code) {
  await cdp.waitFor(`!!document.getElementById('callsign')`, 8000, 'setup form');
  await cdp.eval(`document.getElementById('callsign').value = ${JSON.stringify(callsign)}; true`);
  if (code) {
    await cdp.eval(`document.getElementById('join-code').value = ${JSON.stringify(code)}; document.getElementById('join-btn').click(); true`);
  } else {
    await cdp.eval(`document.getElementById('channel-name').value = 'Live Playback Test'; document.getElementById('create-btn').click(); true`);
  }
  await cdp.waitFor(`typeof S !== 'undefined' && !!S && S.wsOpen === true`, 9000, callsign + ' ws open');
  return cdp.eval(`S.code`);
}
const pttDown = cdp => cdp.eval(`document.getElementById('ptt').dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, pointerId: 7 })); true`);
const pttUp = cdp => cdp.eval(`document.getElementById('ptt').dispatchEvent(new PointerEvent('pointerup', { bubbles: true, pointerId: 7 })); true`);

(async () => {
  if (!fs.existsSync(CHROME)) {
    console.log('  FAIL- chromium binary not found at ' + CHROME);
    process.exit(1);
  }
  const server = process.env.WT_TEST_BASE ? null : await startServer();
  const browsers = [];
  const tmpDirs = [];
  try {
    console.log('testing against', BASE, server ? ('data dir ' + DATA_DIR) : '(external — no local server)');

    // --- Static checks on the v1.6 client changes ---
    const home = await (await fetch(BASE + '/')).text();
    check('client is labeled v1.6 Beta', home.includes('v1.6 Beta'));
    check('client has the tap-for-sound banner', home.includes('id="sound-banner"'));
    check('client buffers live audio while locked (playQueue)', home.includes('playQueue'));
    check('client never labels a clip recording as live', home.includes('RECORDING A CLIP'));
    check('saved voice rows are labeled recorded clips', home.includes('recorded clip'));

    // --- Part 1: unlocked receiver hears audio WHILE the button is held ---
    console.log('part 1: two browsers, receiver unlocked');
    const dirA = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-chrome-a-')); tmpDirs.push(dirA);
    const dirB = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-chrome-b-')); tmpDirs.push(dirB);
    const A = await launchBrowser(9331, dirA); browsers.push(A);
    const B = await launchBrowser(9332, dirB); browsers.push(B);
    await A.cdp.openPage(BASE + '/');
    await B.cdp.openPage(BASE + '/');
    const code = await joinClient(A.cdp, 'TestGeorge', null);
    check('sender created a channel and its WebSocket is open', typeof code === 'string' && code.length >= 4, String(code));
    await joinClient(B.cdp, 'TestMarcita', code);
    await B.cdp.eval(INSTRUMENT);

    await pttDown(A.cdp);
    await A.cdp.waitFor(`S.liveActive === true`, 6000, 'sender liveActive');
    check('sender is LIVE while holding (not clip mode)', true);
    await sleep(2200); // still holding — no pointerup yet
    const midB = await B.cdp.eval(`({ remote: S.remoteStream, chunks: window.__live.chunks, scheduled: window.__live.scheduled })`);
    check('MID-HOLD: receiver got the live stream-start', midB.remote === 'TestGeorge', JSON.stringify(midB));
    check('MID-HOLD: receiver got live audio chunks before release', midB.chunks >= 3, JSON.stringify(midB));
    check('MID-HOLD: receiver SCHEDULED chunks for playback before release', midB.scheduled >= 3, JSON.stringify(midB));
    await pttUp(A.cdp);
    await B.cdp.waitFor(`S.remoteStream === null`, 6000, 'stream-end at receiver');
    check('receiver got stream-end after release', true);

    // --- Part 2: locked receiver (the v1.2–v1.5 failure mode) ---
    console.log('part 2: third browser with a locked playback context');
    const dirB2 = fs.mkdtempSync(path.join(os.tmpdir(), 'wt-chrome-b2-')); tmpDirs.push(dirB2);
    const B2 = await launchBrowser(9333, dirB2); browsers.push(B2);
    await B2.cdp.openPage(null); // attach first, inject gate, then navigate
    await B2.cdp.addInitScript(GATE_SCRIPT);
    await B2.cdp.send('Page.navigate', { url: BASE + '/' }, B2.cdp.sessionId);
    await joinClient(B2.cdp, 'TestLocked', code);
    await B2.cdp.waitFor(`!!(S.playCtx && S.playCtx.state === 'suspended')`, 9000, 'locked ctx suspended');
    check('locked receiver: playback context is suspended (WebView failure mode)', true);
    await B2.cdp.waitFor(`!document.getElementById('sound-banner').classList.contains('hidden')`, 6000, 'banner shown up front');
    check('locked receiver: tap-for-sound banner is shown before anyone talks', true);
    await B2.cdp.eval(INSTRUMENT);

    await pttDown(A.cdp);
    await A.cdp.waitFor(`S.liveActive === true`, 6000, 'sender liveActive (part 2)');
    await sleep(2200); // still holding
    const locked = await B2.cdp.eval(`({ chunks: window.__live.chunks, scheduled: window.__live.scheduled, queued: S.playQueue.length, banner: !document.getElementById('sound-banner').classList.contains('hidden') })`);
    check('LOCKED: chunks still arrive at the receiver client', locked.chunks >= 3, JSON.stringify(locked));
    check('LOCKED: nothing is scheduled for playback while locked', locked.scheduled === 0, JSON.stringify(locked));
    check('LOCKED: audio is BUFFERED, not dropped (playQueue non-empty)', locked.queued >= 1, JSON.stringify(locked));
    check('LOCKED: banner is visible during the transmission', locked.banner === true, JSON.stringify(locked));

    // Simulated tap on the banner — STILL mid-transmission.
    await B2.cdp.eval(`window.__audioUnlocked = true; document.getElementById('sound-banner').click(); true`);
    await B2.cdp.waitFor(`S.playCtx.state === 'running'`, 6000, 'ctx running after tap');
    await sleep(600);
    const flushed = await B2.cdp.eval(`({ scheduled: window.__live.scheduled, queued: S.playQueue.length })`);
    check('AFTER TAP (still holding): held audio flushes to playback', flushed.scheduled >= 1, JSON.stringify(flushed));
    check('AFTER TAP: queue drained and new chunks play immediately', flushed.queued === 0, JSON.stringify(flushed));
    await pttUp(A.cdp);
    await B2.cdp.waitFor(`S.remoteStream === null`, 6000, 'stream-end at locked receiver');
    check('locked receiver got stream-end after release', true);
  } finally {
    for (const b of browsers) { b.cdp.close(); try { b.proc.kill('SIGKILL'); } catch (e) {} }
    if (server) { await stopServer(server); fs.rmSync(DATA_DIR, { recursive: true, force: true }); }
    for (const d of tmpDirs) fs.rmSync(d, { recursive: true, force: true });
  }

  console.log(failures === 0 ? '\nALL LIVE PLAYBACK CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
})().catch(e => { console.error('test crashed:', e); process.exit(1); });
