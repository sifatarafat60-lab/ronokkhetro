'use strict';
const test = require('node:test');
const assert = require('node:assert');
const WebSocket = require('ws');
const { createServer, config } = require('../server');

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function start(env = {}) {
  const app = createServer(config({ TICK_MS: '20', ...env }));
  await new Promise(r => app.server.listen(0, '127.0.0.1', r));
  return { app, url: `ws://127.0.0.1:${app.server.address().port}/ws` };
}
function client(url, opts) {
  const ws = new WebSocket(url, opts), queue = [];
  ws.on('message', d => queue.push(JSON.parse(d)));
  return {
    ws,
    send: m => ws.send(typeof m === 'string' ? m : JSON.stringify(m)),
    async next(t, pred = () => true) {
      for (const end = Date.now() + 3000; Date.now() < end; await sleep(10)) {
        const i = queue.findIndex(m => m.t === t && pred(m));
        if (i >= 0) return queue.splice(0, i + 1).pop();
      }
      throw new Error('timeout waiting for ' + t);
    },
  };
}
async function open(url, msg) {
  const c = client(url);
  await new Promise((res, rej) => { c.ws.once('open', res); c.ws.once('error', rej); });
  if (msg) c.send(msg);
  return c;
}

test('create, join, sync, capacity and bad codes', async () => {
  const { app, url } = await start();
  const a = await open(url, { t: 'create', max: 4 });
  const A = await a.next('joined');
  assert.match(A.code, /^[A-HJKMNP-Z2-9]{5}$/);
  const others = [];
  for (let i = 0; i < 3; i++) {
    const c = await open(url, { t: 'join', code: A.code.toLowerCase() });
    others.push([c, await c.next('joined')]);
  }
  assert.deepStrictEqual([A.team, ...others.map(o => o[1].team)].sort(), [0, 0, 1, 1]);
  const [b, B] = others[0];
  a.send({ t: 'state', s: { on: 1, x: 3, z: 4, junk: 'x' } });
  b.send({ t: 'state', s: { on: 1, x: -7, z: 2 } });
  const seenByB = await b.next('snap', m => m.all[A.id]);
  assert.strictEqual(seenByB.all[A.id].x, 3);
  assert.strictEqual(seenByB.all[A.id].junk, undefined);
  assert.strictEqual((await a.next('snap', m => m.all[B.id])).all[B.id].x, -7);
  for (const [msg, code] of [[{ t: 'join', code: A.code }, 'FULL'], [{ t: 'join', code: 'ZZZZZ' }, 'NOT_FOUND'], [{ t: 'join', code: 'O0' }, 'BAD_CODE']]) {
    const c = await open(url, msg);
    assert.strictEqual((await c.next('error')).code, code);
  }
  await app.close();
});

test('drop, resume, leave and expiry', async () => {
  const { app, url } = await start({ RECONNECT_GRACE_MS: '600', ROOM_TTL_MS: '600', HEARTBEAT_MS: '200' });
  const a = await open(url, { t: 'create', max: 2 });
  const A = await a.next('joined');
  a.send({ t: 'state', s: { on: 1, x: 9 } });
  const b = await open(url, { t: 'join', code: A.code });
  await b.next('joined');
  a.ws.terminate(); // creator drops: the room must stay
  await b.next('snap', m => m.n === 1);
  const c = await open(url, { t: 'join', code: A.code });
  assert.strictEqual((await c.next('error')).code, 'FULL', 'slot is reserved during grace');
  const a2 = await open(url, { t: 'resume', code: A.code, token: A.token });
  const r = await a2.next('joined');
  assert.strictEqual(r.id, A.id);
  assert.strictEqual(r.self.x, 9);
  b.send({ t: 'leave' }); // explicit leave frees the slot at once
  await sleep(50);
  c.send({ t: 'join', code: A.code });
  await c.next('joined');
  a2.ws.close(); c.ws.close(); b.ws.close();
  await sleep(1400);
  const d = await open(url, { t: 'join', code: A.code });
  assert.strictEqual((await d.next('error')).code, 'EXPIRED');
  await app.close();
});

test('duplicate joins, foreign origins and junk input', async () => {
  const { app, url } = await start();
  const a = await open(url, { t: 'create', max: 4 });
  const A = await a.next('joined');
  const b = await open(url, { t: 'join', code: A.code });
  b.send({ t: 'join', code: A.code });
  b.send('not json');
  b.send('null');
  await sleep(100);
  assert.strictEqual([...app.rooms.values()][0].players.size, 2);
  const evil = client(url, { origin: 'https://evil.example' });
  await new Promise(r => evil.ws.once('error', r));
  await app.close();
});
