// Serves the game and runs the multiplayer world. `npm start`, then open the page.
import http from 'node:http';
import { createReadStream, statSync } from 'node:fs';
import { extname, join, normalize, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import { Instance, MAP_COUNT, numbers } from './sim.js';

const PORT = process.env.PORT || 3000;
const ROOT = fileURLToPath(new URL('./public/', import.meta.url));
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.json': 'application/json',
  '.gltf': 'model/gltf+json', '.bin': 'application/octet-stream', '.png': 'image/png', '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg', '.txt': 'text/plain; charset=utf-8', '.mp3': 'audio/mpeg' };
const MAX_PLAYERS = 10, MAX_ROOMS = 50, TICK = 1 / 60, SEND_EVERY = 4; // 15 snapshots a second

const server = http.createServer((req, res) => {
  let path;
  try { path = decodeURIComponent(new URL(req.url, 'http://x').pathname); } catch { res.writeHead(400).end(); return; }
  if (path === '/healthz') { res.writeHead(200).end('ok'); return; }
  const file = normalize(join(ROOT, path === '/' ? 'index.html' : path));
  let info;
  try { info = file.startsWith(ROOT.endsWith(sep) ? ROOT : ROOT + sep) && statSync(file); } catch { info = null; }
  if (!info || !info.isFile()) { res.writeHead(404).end('Not found'); return; }
  const tag = `"${info.size}-${Math.round(info.mtimeMs)}"`;
  if (req.headers['if-none-match'] === tag) { res.writeHead(304).end(); return; }
  res.writeHead(200, { 'Content-Type': TYPES[extname(file)] || 'application/octet-stream', 'Content-Length': info.size, ETag: tag, 'Cache-Control': 'no-cache' });
  createReadStream(file).pipe(res);
});

const rooms = new Map(); // code -> { players, maps: Map(index -> Instance) }
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4096 });
let nextId = 1;

const send = (p, message) => {
  if (p.socket.readyState === 1 && p.socket.bufferedAmount < 256 * 1024) p.socket.send(typeof message === 'string' ? message : JSON.stringify(message));
};
const broadcast = (players, message, except) => {
  const text = JSON.stringify(message);
  for (const p of players) if (p !== except) send(p, text);
};
const look = s => numbers(s, 3, 20) && s.every(v => Number.isInteger(v) && v >= 0) ? [s[0] % 8, s[1] % 8, s[2] % 7] : [0, 0, 0];

function moveTo(room, p, index) {
  const old = p.instance;
  if (old) {
    old.leave(p);
    if (old.empty) room.maps.delete(old.index);
  }
  p.instance = null;
  p.state = null;
  if (index === null) return;
  let instance = room.maps.get(index);
  if (!instance) {
    instance = new Instance(index, m => broadcast(instance.players, m));
    room.maps.set(index, instance);
  }
  instance.join(p);
  p.instance = instance;
}

wss.on('connection', (socket, req) => {
  const code = (new URL(req.url, 'http://x').searchParams.get('room') || 'public').slice(0, 24);
  let room = rooms.get(code);
  if (!room) {
    if (rooms.size >= MAX_ROOMS) return socket.close(1013, 'busy');
    rooms.set(code, room = { players: new Set(), maps: new Map() });
  }
  if (room.players.size >= MAX_PLAYERS) return socket.close(1013, 'room full');
  const id = nextId++;
  const p = { id, name: `Monke-${100 + (id * 37) % 900}`, socket, look: [0, 0, 0], map: null, instance: null, alive: true, budget: 0 };
  send(p, { t: 'hello', id, name: p.name, players: [...room.players].map(o => ({ id: o.id, name: o.name, map: o.map })) });
  broadcast(room.players, { t: 'join', id, name: p.name });
  room.players.add(p);

  socket.on('pong', () => { p.alive = true; });
  socket.on('message', data => {
    if (++p.budget > 400) return; // per second: more than a game ever sends
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m !== 'object') return;
    try {
      if (m.t === 'map') {
        // map 5 is your own level: it's yours alone, so nobody simulates it
        const index = Number.isInteger(m.m) && m.m >= 0 && m.m <= MAP_COUNT ? m.m : 0;
        p.map = index;
        moveTo(room, p, index < MAP_COUNT ? index : null);
        broadcast(room.players, { t: 'where', id, map: index }, p);
      } else if (m.t === 'look') {
        p.look = look(m.s);
      } else p.instance?.message(p, m);
    } catch (e) { console.error('message', e); }
  });
  socket.on('close', () => {
    moveTo(room, p, null);
    room.players.delete(p);
    broadcast(room.players, { t: 'leave', id });
    if (!room.players.size) rooms.delete(code);
  });
  socket.on('error', () => {});
});

let last = performance.now(), owed = 0, ticks = 0;
setInterval(() => {
  const now = performance.now();
  owed = Math.min(owed + (now - last) / 1000, 0.25);
  last = now;
  for (; owed >= TICK; owed -= TICK) {
    ticks++;
    for (const room of rooms.values()) for (const instance of room.maps.values()) {
      try {
        instance.step(TICK);
        if (ticks % SEND_EVERY) continue;
        const world = instance.snapshot();
        for (const p of instance.players) {
          send(p, { ...world, slot: p.slot, score: p.score, car: p.car ? instance.map.cars.indexOf(p.car) : -1, ack: p.carAck ?? 0 });
          for (const o of instance.players) if (o !== p && o.state) send(p, { t: 'p', id: o.id, s: { ...o.state, s: o.look } });
        }
      } catch (e) { console.error('tick', e); }
    }
  }
}, 8);
setInterval(() => { for (const room of rooms.values()) for (const p of room.players) p.budget = 0; }, 1000);
setInterval(() => {
  for (const socket of wss.clients) {
    const p = [...rooms.values()].flatMap(r => [...r.players]).find(o => o.socket === socket);
    if (p && !p.alive) { socket.terminate(); continue; }
    if (p) p.alive = false;
    socket.ping();
  }
}, 15000);

server.listen(PORT, () => console.log(`Just Drones VR on http://localhost:${PORT}`));
