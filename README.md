# Walkie Talkie — standalone relay server

A push-to-talk "walkie-talkie" relay that works over the internet, with no
range limit. One person creates a channel and gets a shareable 6-character
code; anyone with the code joins the channel, holds the big button to talk,
and everyone else hears the voice clip about a second later — like a real
radio. Text transmissions are built in as a backup.

This is a standalone, zero-dependency re-implementation of the walkie-talkie
app's server (originally built on the Hatch space SDK), written in plain
Node so it can be hosted anywhere Node runs.

## Run it

```sh
npm start          # or: node server.js
```

Then open http://localhost:3000 in a browser (the port comes from the
`PORT` environment variable, default 3000).

Requires Node 18+. There are **no dependencies** — nothing to install.

## How it works

- **Channels** — created with a name; the server assigns a random
  6-character code (letters and digits, no look-alike characters). Share
  the code to let people join.
- **Members** — each person picks a callsign (display name). Presence is
  heartbeat-based: a member counts as *online* if seen in the last
  90 seconds, and the *talking* indicator lasts 8 seconds from the last
  "I'm talking" heartbeat (the client refreshes it every 3 s while the
  talk button is held).
- **Transmissions** — voice clips (up to ~3 MB / 120 seconds, recorded in
  the browser with MediaRecorder) and text messages (up to 500 characters).
  Sync returns the latest 50 per channel, newest first.
- **Client** — `public/index.html` is a single-page web client (setup
  screen, radio screen with hold-to-talk and tap-to-talk modes, auto-play
  of incoming voice, share panel). It calls the API with relative paths on
  the same origin, so the same page can later be wrapped in an APK pointed
  at the public server URL.

## API

All endpoints are `POST` with a JSON body and return JSON. Errors come back
as `{ "error": "..." }` with a 4xx status.

| Endpoint | Body | Returns |
| --- | --- | --- |
| `/api/createChannel` | `{ name, callsign }` | `{ channel: { code, name } }` |
| `/api/joinChannel` | `{ code, callsign, name? }` | `{ channel: { code, name }, claimed }` |
| `/api/syncChannel` | `{ code, callsign, name? }` | `{ channel, members, transmissions }` |

Since v1.3, channel codes are **static**: `joinChannel` and `syncChannel`
use join-or-claim semantics. If the code doesn't exist here (e.g. this
relay restarted and lost its database), the channel is recreated under
that exact code, with the `name` the rejoining client remembers
(`claimed: true` in the join response). Clients remember their code and
name on the device and rejoin automatically, so a code never changes
for the people who have it. Brand-new channels still get a random code
from `createChannel`.

Since v1.4, the client ships with George's **group channel baked in**
(code `EASN2N`, renamed to "Walkie Talkie" with `renameChannel`): a
fresh install enters only a name and lands straight in the group
channel — everybody on it hears everybody, all at once. Alongside it,
**private channels** give any two people a channel of their own (a
fresh random code, e.g. "George & Dave"); traffic is scoped strictly
per channel, so private audio/text never reaches the group channel or
vice versa. The client keeps a "My channels" list (the built-in group
channel plus every channel the device created or joined), remembers
all of them, and offers a one-tap switcher; the last-used channel
rejoins automatically on open.

Since v1.5, channels also carry **video chat**: the WebSocket relays
WebRTC signaling (`video-join`/`video-leave` broadcasts and targeted
`video-offer`/`video-answer`/`video-ice`/`video-decline` messages,
size-capped, `from` set by the server), while the camera/mic media
flows directly between phones using Google's public STUN server.
There is deliberately **no TURN server**, so on very strict networks a
video connection can fail — the client reports "couldn't connect
video" and push-to-talk keeps working. The client caps video at
4 tiles (a small mesh), with per-person camera and mic on/off toggles.

Since v1.6, the client fixes a silent live-audio failure on the
receiving phone: the WebAudio playback context is created lazily and,
when the app auto-rejoins a channel and the listener never taps, the
phone can keep it locked (`suspended`) — v1.2–v1.5 then silently
dropped every live chunk, so the listener only ever heard the saved
clip afterwards. The v1.6 client now buffers up to ~3 s of incoming
live audio while locked, shows a prominent "LIVE SOUND IS OFF — tap
here" banner (on entering the channel and again when a transmission
starts), and on tap unlocks and rejoins near-live (only the most
recent ~0.8 s of backlog is played). A sender-side watchdog also ends
a transmission with an honest message instead of streaming silence if
the capture context never starts, and the UI now labels every
transmission unmistakably: "ON AIR · LIVE" vs "RECORDING A CLIP",
with saved voice rows tagged "recorded clip". No server or protocol
change was needed — the relay already forwarded chunks live; the
proof is in `test/live-playback-test.js`, which drives the real
client in two headless browsers, including a locked-context receiver.
| `/api/setTalking` | `{ code, callsign, talking }` | `{ ok: true }` |
| `/api/renameChannel` | `{ code, callsign, name }` | `{ channel: { code, name } }` |
| `/api/sendText` | `{ code, callsign, text }` | `{ id }` |
| `/api/sendVoice` | `{ code, callsign, dataBase64, mimeType, durationMs }` | `{ id }` |

Voice clips are served back over HTTP at `/voice/<CODE>/<file>`; that URL
is what appears as `audioUrl` in sync results.

Limits mirror the original app: channel name ≤ 40 chars, callsign ≤ 24,
text ≤ 500, voice base64 ≤ 4,000,000 chars and duration ≤ 120,000 ms,
mime type must start with `audio/`.

## Data & hosting notes

- State lives in a single JSON file at `$DATA_DIR/db.json` (default
  `./data/db.json`); voice clips are files under `$DATA_DIR/voice/`.
  Set `DATA_DIR` to a persistent volume on hosts that offer one (e.g. a
  Railway volume), otherwise channels and clips are lost when the host's
  filesystem resets.
- The server saves state shortly after each change and again on
  SIGTERM/SIGINT, so a normal host shutdown doesn't lose the channel.
- `Procfile` (`web: npm start`) is included for Procfile-based hosts such
  as Railway and Heroku.

## Test

```sh
npm test
```

Starts the server on a scratch port with a temporary data dir and checks:
channel creation, a second member joining, text and voice transmissions,
the talking flag, sync from both members, voice-clip download, and
persistence across a server restart.
