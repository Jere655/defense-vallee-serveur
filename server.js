// Serveur multijoueur temps réel : salles à 6 chiffres, WebSocket (/ws).
// L'ancienne API HTTP (/rooms/...) reste disponible en secours.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 12;          // par salle
const MAX_DEAD = 600;            // zombies tués mémorisés par salle
const MAX_MSG = 2048;            // octets par message WebSocket
const RATE_PER_SEC = 40;         // messages max par seconde et par joueur
const HEARTBEAT_MS = 25000;      // ping pour garder la connexion vivante
const BOARD_MS = 1000;           // classement envoyé chaque seconde

// ---------- Utilitaires communs ----------
const num = (v, lim) => Math.max(-lim, Math.min(lim, Number.isFinite(+v) ? +v : 0));
const cleanStr = (v, def, max) => String(v || def).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, max) || def;
const validCode = c => typeof c === 'string' && /^\d{6}$/.test(c);
const validPid = p => typeof p === 'string' && /^[a-z0-9]{4,16}$/.test(p);
const validKill = k => typeof k === 'string' && /^[\w-]{1,24}$/.test(k);

function sanitize(p, pid) {
  p = p && typeof p === 'object' ? p : {};
  return {
    pid,
    name: cleanStr(p.name, 'Soldat', 16),
    x: num(p.x, 1000), y: num(p.y, 200), z: num(p.z, 1000),
    yaw: num(p.yaw, 100), pitch: num(p.pitch, 10),
    hp: Math.max(0, Math.min(100, Math.round(num(p.hp ?? 100, 100)))),
    kills: Math.max(0, Math.min(1e6, Math.round(num(p.kills, 1e6)))),
    wave: Math.max(0, Math.min(1000, Math.round(num(p.wave, 1000)))),
    weapon: cleanStr(p.weapon, '', 20),
    f: Math.max(0, Math.min(255, Math.round(num(p.f, 255)))), // bits d'état : 1 marche, 2 course, 4 glisse, 8 saut, 16 tir, 32 recharge
    ts: Date.now()
  };
}

// ---------- Temps réel (WebSocket) ----------
const wsRooms = new Map();   // code -> Map(pid -> { ws, state, tokens, last })
const wsDead = new Map();    // code -> Set de zombies tués

function sendWs(ws, obj) {
  if (ws.readyState !== 1) return;
  try { ws.send(JSON.stringify(obj)); } catch { /* connexion en cours de fermeture */ }
}
function broadcast(code, obj, exceptPid, droppable) {
  const room = wsRooms.get(code); if (!room) return;
  const data = JSON.stringify(obj);
  for (const [pid, e] of room) {
    if (pid === exceptPid || e.ws.readyState !== 1) continue;
    if (droppable && e.ws.bufferedAmount > 65536) continue; // client lent : on saute les positions
    try { e.ws.send(data); } catch { /* ignoré */ }
  }
}
function boardOf(room) {
  return [...room.values()].map(e => ({ pid: e.state.pid, name: e.state.name, kills: e.state.kills, wave: e.state.wave, hp: e.state.hp }))
    .sort((a, b) => b.kills - a.kills);
}
function removeFromRoom(code, pid, ws) {
  const room = wsRooms.get(code); if (!room) return;
  const e = room.get(pid);
  if (!e || e.ws !== ws) return;           // déjà remplacé par une reconnexion
  room.delete(pid);
  broadcast(code, { t: 'leave', pid });
  if (room.size === 0) { wsRooms.delete(code); wsDead.delete(code); }
}

const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MSG, perMessageDeflate: false });

wss.on('connection', (ws, req, url) => {
  const code = url.searchParams.get('room');
  const pid = url.searchParams.get('pid');
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('error', () => {});

  if (!validCode(code) || !validPid(pid)) { sendWs(ws, { t: 'error', error: 'bad_request' }); ws.close(4000, 'bad_request'); return; }

  let room = wsRooms.get(code);
  if (!room) { room = new Map(); wsRooms.set(code, room); }
  const old = room.get(pid);
  if (old) { try { old.ws.close(4001, 'replaced'); } catch { /* ignoré */ } }          // reconnexion : on remplace l'ancienne
  else if (room.size >= MAX_PLAYERS) { sendWs(ws, { t: 'error', error: 'room_full' }); ws.close(4009, 'room_full'); if (room.size === 0) wsRooms.delete(code); return; }

  const entry = { ws, state: sanitize({ name: url.searchParams.get('name') }, pid), tokens: RATE_PER_SEC, last: Date.now() };
  room.set(pid, entry);

  sendWs(ws, {
    t: 'welcome', you: pid, now: Date.now(),
    players: [...room.values()].filter(e => e.state.pid !== pid).map(e => e.state),
    dead: [...(wsDead.get(code) || [])]
  });
  if (!old) broadcast(code, { t: 'join', p: entry.state }, pid);

  ws.on('message', (raw, isBinary) => {
    ws.isAlive = true;
    if (isBinary) return;
    const now = Date.now();
    entry.tokens = Math.min(RATE_PER_SEC * 1.5, entry.tokens + (now - entry.last) * RATE_PER_SEC / 1000);
    entry.last = now;
    if (entry.tokens < 1) return;          // trop de messages : on ignore
    entry.tokens -= 1;
    let msg; try { msg = JSON.parse(raw.toString('utf8')); } catch { return; }
    if (!msg || typeof msg !== 'object') return;

    switch (msg.t) {
      case 's': {                                           // position et état du joueur
        entry.state = sanitize(msg, pid);
        broadcast(code, { t: 's', p: entry.state }, pid, true);
        break;
      }
      case 'kill': {                                        // zombies tués (partagés avec tout le monde)
        const ids = (Array.isArray(msg.ids) ? msg.ids : []).slice(0, 20).filter(validKill);
        if (!ids.length) break;
        let d = wsDead.get(code); if (!d) { d = new Set(); wsDead.set(code, d); }
        for (const k of ids) d.add(k);
        for (const k of [...d].slice(0, Math.max(0, d.size - MAX_DEAD))) d.delete(k);
        broadcast(code, { t: 'kill', ids, by: pid }, pid);
        break;
      }
      case 'ev': {                                          // événement visuel : tir, rechargement, etc.
        const k = cleanStr(msg.k, '', 12); if (!k) break;
        broadcast(code, { t: 'ev', pid, k, w: cleanStr(msg.w, '', 20) }, pid, true);
        break;
      }
      case 'ping': sendWs(ws, { t: 'pong', n: msg.n, now: Date.now() }); break;
      default: break;
    }
  });

  ws.on('close', () => removeFromRoom(code, pid, ws));
});

// Classement envoyé chaque seconde à chaque salle
setInterval(() => {
  for (const [code, room] of wsRooms) broadcast(code, { t: 'board', players: boardOf(room) });
}, BOARD_MS).unref();

// Battements : coupe les connexions mortes, garde les autres éveillées
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch { /* ignoré */ }
  }
}, HEARTBEAT_MS).unref();

// ---------- Ancienne API HTTP (secours) ----------
const STALE_MS = 9000;
const MAX_BODY = 4096;
const rooms = new Map();
const dead = new Map();
const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, DELETE, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Access-Control-Max-Age': '600'
};
function send(res, status, body) {
  res.writeHead(status, { ...CORS, 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(body === undefined ? '' : JSON.stringify(body));
}
function readJson(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', c => {
      size += c.length;
      if (size > MAX_BODY) { reject(Object.assign(new Error('too_large'), { status: 413 })); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')); }
      catch { reject(Object.assign(new Error('bad_json'), { status: 400 })); }
    });
    req.on('error', reject);
  });
}
function livePlayers(code) {
  const room = rooms.get(code);
  if (!room) return [];
  const now = Date.now();
  for (const [pid, p] of room) if (now - p.ts >= STALE_MS) room.delete(pid);
  if (room.size === 0) { rooms.delete(code); dead.delete(code); }
  return [...(rooms.get(code)?.values() || [])].sort((a, b) => b.kills - a.kills);
}

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  const url = new URL(req.url, 'http://x');
  const parts = url.pathname.split('/').filter(Boolean);
  try {
    if (req.method === 'GET' && url.pathname === '/health') {
      let ws = 0; for (const r of wsRooms.values()) ws += r.size;
      return send(res, 200, { ok: true, rooms: rooms.size + wsRooms.size, realtime: true, wsPlayers: ws });
    }
    if (req.method === 'GET' && parts[0] === 'rooms' && parts.length === 2) {
      if (!validCode(parts[1])) return send(res, 400, { error: 'bad_code' });
      return send(res, 200, { players: livePlayers(parts[1]) });
    }
    if (req.method === 'POST' && parts[0] === 'rooms' && parts[2] === 'players' && parts.length === 4) {
      const [, code, , pid] = parts;
      if (!validCode(code) || !validPid(pid)) return send(res, 400, { error: 'bad_request' });
      const body = await readJson(req);
      let room = rooms.get(code);
      if (!room) { room = new Map(); rooms.set(code, room); }
      if (!room.has(pid) && room.size >= MAX_PLAYERS) return send(res, 409, { error: 'room_full' });
      room.set(pid, sanitize(body, pid));
      const ks = Array.isArray(body.ks) ? body.ks.slice(0, 20) : [];
      if (ks.length) {
        let d = dead.get(code); if (!d) { d = new Set(); dead.set(code, d); }
        for (const k of ks) if (validKill(k)) d.add(k);
        for (const k of [...d].slice(0, Math.max(0, d.size - MAX_DEAD))) d.delete(k);
      }
      return send(res, 200, { players: livePlayers(code), dead: [...(dead.get(code) || [])] });
    }
    if (req.method === 'DELETE' && parts[0] === 'rooms' && parts[2] === 'players' && parts.length === 4) {
      const [, code, , pid] = parts;
      if (!validCode(code) || !validPid(pid)) return send(res, 400, { error: 'bad_request' });
      rooms.get(code)?.delete(pid);
      if (rooms.get(code)?.size === 0) { rooms.delete(code); dead.delete(code); }
      return send(res, 200, { ok: true });
    }
    return send(res, 404, { error: 'not_found' });
  } catch (err) {
    return send(res, err.status || 500, { error: err.message === 'too_large' || err.message === 'bad_json' ? err.message : 'server_error' });
  }
});

server.on('upgrade', (req, socket, head) => {
  let url; try { url = new URL(req.url, 'http://x'); } catch { socket.destroy(); return; }
  if (url.pathname !== '/ws') { socket.write('HTTP/1.1 404 Not Found\r\n\r\n'); socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req, url));
});

setInterval(() => { for (const code of [...rooms.keys()]) livePlayers(code); }, 15000).unref();

server.listen(PORT, '0.0.0.0', () => console.log(`Serveur temps réel prêt sur le port ${PORT}`));
process.on('SIGTERM', () => { for (const ws of wss.clients) ws.close(1001, 'restart'); server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 3000).unref(); });
