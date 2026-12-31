'use strict';
// Game + room server. Rooms live in this process, so run exactly ONE instance.
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const CODE_RE = /^[A-HJKMNP-Z2-9]{5}$/;

function config(env = process.env) {
  const n = (v, d) => (v !== undefined && v !== '' && Number.isFinite(+v) ? +v : d);
  return {
    port: n(env.PORT, 3000),
    host: env.HOST || '0.0.0.0',
    origins: (env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim().replace(/\/$/, '')).filter(Boolean),
    roomTtl: n(env.ROOM_TTL_MS, 10 * 60e3),  // how long an empty room survives
    grace: n(env.RECONNECT_GRACE_MS, 90e3),  // how long a dropped player keeps their slot
    maxRooms: n(env.MAX_ROOMS, 500),
    trustProxy: env.TRUST_PROXY === '1',
    heartbeat: n(env.HEARTBEAT_MS, 10e3),
    tick: n(env.TICK_MS, 50),
  };
}

// Keep only the fields the game uses, with sane types and sizes.
function cleanState(s) {
  if (!s || typeof s !== 'object' || Array.isArray(s)) return null;
  const o = {};
  for (const k of ['on', 'x', 'z', 'y', 'f', 'w', 'h', 's', 'de', 'ki', 'c', 'gn', 'j', 'v', 'l', 'tm'])
    if (Number.isFinite(s[k])) o[k] = s[k];
  if (typeof s.lk === 'string') o.lk = s.lk.slice(0, 16);
  if (s.d && typeof s.d === 'object')
    o.d = Object.fromEntries(Object.entries(s.d).slice(-32).filter(([k, v]) => k.length <= 16 && Number.isFinite(v)));
  const nums = (a, len) => Array.isArray(a) && a.length === len && a.every(Number.isFinite);
  if (nums(s.gp, 6)) o.gp = s.gp;
  if (nums(s.cv, 4)) o.cv = s.cv;
  if (Array.isArray(s.dr) && s.dr.length <= 64 && s.dr.every(d => nums(d, 2))) o.dr = s.dr;
  return o;
}

function createServer(cfg = config()) {
  const rooms = new Map();    // code -> { code, max, players: Map<id, player>, emptyAt }
  const expired = new Map();  // code -> time it expired, so we can say "expired" instead of "not found"
  const attempts = new Map(); // ip -> { n, reset }

  const page = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
  const pageGz = zlib.gzipSync(page);
  const etag = '"' + crypto.createHash('sha1').update(page).digest('hex') + '"';

  const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
    if (url === '/healthz') {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    }
    if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('Not found'); }
    const headers = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', etag, vary: 'accept-encoding', 'x-content-type-options': 'nosniff' };
    if (req.headers['if-none-match'] === etag) { res.writeHead(304, headers); return res.end(); }
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    if (gz) headers['content-encoding'] = 'gzip';
    res.writeHead(200, headers);
    res.end(gz ? pageGz : page);
  });

  const originOk = req => {
    const origin = req.headers.origin;
    if (!origin) return true; // non-browser clients (tests, health tools)
    if (cfg.origins.includes(origin)) return true;
    try { return new URL(origin).host === req.headers.host; } catch { return false; }
  };

  const wss = new WebSocketServer({
    server, path: '/ws', maxPayload: 8 * 1024, perMessageDeflate: false,
    verifyClient: ({ req }) => originOk(req),
  });

  const send = (ws, msg) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg)); };
  const fail = (ws, code) => send(ws, { t: 'error', code });
  const onlineCount = room => [...room.players.values()].filter(p => p.ws).length;

  // Join/create attempts are limited per IP to stop code guessing.
  function limited(ip) {
    const now = Date.now();
    let a = attempts.get(ip);
    if (!a || a.reset < now) attempts.set(ip, a = { n: 0, reset: now + 60e3 });
    return ++a.n > 60;
  }

  function newCode() {
    let c;
    do { c = Array.from({ length: 5 }, () => ALPHABET[crypto.randomInt(ALPHABET.length)]).join(''); }
    while (rooms.has(c) || expired.has(c));
    return c;
  }

  const teamFor = room => {
    const t = [0, 0];
    for (const p of room.players.values()) t[p.team]++;
    return t[0] <= t[1] ? 0 : 1;
  };

  function addPlayer(ws, room) {
    const p = { id: crypto.randomBytes(6).toString('hex'), token: crypto.randomBytes(18).toString('base64url'), team: teamFor(room), ws: null, state: null, goneAt: 0 };
    room.players.set(p.id, p);
    attach(ws, room, p, false);
  }

  function attach(ws, room, p, resumed) {
    if (p.ws && p.ws !== ws) { send(p.ws, { t: 'error', code: 'REPLACED' }); p.ws.room = p.ws.player = null; p.ws.close(4000, 'replaced'); }
    const self = p.state;
    p.ws = ws; p.goneAt = 0; room.emptyAt = 0;
    if (p.state) p.state = { ...p.state, on: 0 }; // hidden until the client sends fresh state
    ws.room = room; ws.player = p;
    send(ws, { t: 'joined', code: room.code, id: p.id, token: p.token, team: p.team, max: room.max, n: onlineCount(room), resumed, self });
  }

  function detach(ws, leaving) {
    const { room, player: p } = ws;
    if (!room || !p || p.ws !== ws) return;
    ws.room = ws.player = null;
    p.ws = null; p.goneAt = Date.now();
    if (leaving) room.players.delete(p.id);
    if (!onlineCount(room)) room.emptyAt = Date.now();
  }

  function onMessage(ws, raw) {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (m.t === 'state') {
      if (ws.player) { const s = cleanState(m.s); if (s) { s.tm = ws.player.team; ws.player.state = s; } }
      return;
    }
    if (m.t === 'leave') { detach(ws, true); return; }
    if (!['create', 'join', 'resume'].includes(m.t) || ws.room) return; // ignores duplicate joins
    if (limited(ws.ip)) return fail(ws, 'RATE_LIMITED');

    if (m.t === 'create') {
      if (rooms.size >= cfg.maxRooms) return fail(ws, 'SERVER_BUSY');
      const room = { code: newCode(), max: m.max === 4 ? 4 : 2, players: new Map(), emptyAt: 0 };
      rooms.set(room.code, room);
      return addPlayer(ws, room);
    }

    const code = String(m.code || '').trim().toUpperCase();
    if (!CODE_RE.test(code)) return fail(ws, 'BAD_CODE');
    const room = rooms.get(code);
    if (!room) return fail(ws, expired.has(code) ? 'EXPIRED' : 'NOT_FOUND');
    if (m.t === 'resume') {
      const p = [...room.players.values()].find(q => q.token === m.token);
      if (p) return attach(ws, room, p, true);
      // Slot already released: fall through and join as a new player.
    }
    if (room.players.size >= room.max) return fail(ws, 'FULL');
    addPlayer(ws, room);
  }

  wss.on('connection', (ws, req) => {
    const fwd = cfg.trustProxy && req.headers['x-forwarded-for'];
    ws.ip = fwd ? fwd.split(',').pop().trim() : req.socket.remoteAddress;
    ws.alive = true;
    let windowStart = Date.now(), count = 0;
    ws.on('pong', () => { ws.alive = true; });
    ws.on('message', raw => {
      const now = Date.now();
      if (now - windowStart > 1000) { windowStart = now; count = 0; }
      if (++count > 60) return; // client sends about 13 per second
      onMessage(ws, raw);
    });
    ws.on('close', () => detach(ws, false));
    ws.on('error', () => ws.terminate());
  });

  const tick = setInterval(() => {
    for (const room of rooms.values()) {
      const online = [...room.players.values()].filter(p => p.ws);
      for (const me of online) {
        if (me.ws.bufferedAmount > 64 * 1024) continue; // slow link: drop this frame
        const all = {};
        for (const p of online) if (p !== me && p.state) all[p.id] = p.state;
        send(me.ws, { t: 'snap', all, n: online.length, max: room.max });
      }
    }
  }, cfg.tick);

  const beat = setInterval(() => {
    for (const ws of wss.clients) {
      if (!ws.alive) { ws.terminate(); continue; }
      ws.alive = false; ws.ping();
    }
  }, cfg.heartbeat);

  const sweep = setInterval(() => {
    const now = Date.now();
    for (const [code, room] of rooms) {
      if (room.emptyAt) {
        if (now - room.emptyAt > cfg.roomTtl) { rooms.delete(code); expired.set(code, now); }
        continue; // nobody online: keep every slot until the room expires
      }
      for (const [id, p] of room.players) if (!p.ws && now - p.goneAt > cfg.grace) room.players.delete(id);
    }
    for (const [code, at] of expired) if (now - at > 3600e3) expired.delete(code);
    for (const [ip, a] of attempts) if (a.reset < now) attempts.delete(ip);
  }, Math.max(50, Math.min(5000, cfg.grace / 2, cfg.roomTtl / 2)));

  const close = () => new Promise(done => {
    clearInterval(tick); clearInterval(beat); clearInterval(sweep);
    for (const ws of wss.clients) ws.terminate();
    wss.close(() => server.close(() => done()));
    server.closeAllConnections();
  });

  return { server, rooms, close };
}

if (require.main === module) {
  const cfg = config();
  const app = createServer(cfg);
  app.server.listen(cfg.port, cfg.host, () => console.log(`Listening on http://${cfg.host}:${cfg.port}`));
  for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => app.close().then(() => process.exit(0)));
}

module.exports = { createServer, config, cleanState };
