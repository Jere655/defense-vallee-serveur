// Serveur multijoueur : salles à 6 chiffres, présence et classement en direct.
// Aucune dépendance : uniquement les modules intégrés de Node (18+).
const http = require('http');

const PORT = process.env.PORT || 10000;
const STALE_MS = 9000;          // un joueur sans signe de vie depuis 9 s quitte la salle
const MAX_BODY = 4096;          // octets
const MAX_PLAYERS = 12;         // par salle
const rooms = new Map();        // code -> Map(pid -> joueur)
const dead = new Map();         // code -> Set de zombies tués (identifiants partagés)
const MAX_DEAD = 600;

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

const num = (v, lim) => Math.max(-lim, Math.min(lim, Number.isFinite(+v) ? +v : 0));
const cleanName = v => String(v || 'Soldat').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 16) || 'Soldat';

function sanitize(p, pid) {
  return {
    pid,
    name: cleanName(p.name),
    x: num(p.x, 1000), z: num(p.z, 1000), yaw: num(p.yaw, 100),
    hp: Math.max(0, Math.min(100, Math.round(num(p.hp ?? 100, 100)))),
    kills: Math.max(0, Math.min(1e6, Math.round(num(p.kills, 1e6)))),
    wave: Math.max(0, Math.min(1000, Math.round(num(p.wave, 1000)))),
    ts: Date.now()
  };
}

function livePlayers(code) {
  const room = rooms.get(code);
  if (!room) return [];
  const now = Date.now();
  for (const [pid, p] of room) if (now - p.ts >= STALE_MS) room.delete(pid);
  if (room.size === 0) { rooms.delete(code); dead.delete(code); }
  return [...(rooms.get(code)?.values() || [])].sort((a, b) => b.kills - a.kills);
}

const validCode = c => /^\d{6}$/.test(c);
const validPid = p => /^[a-z0-9]{4,16}$/.test(p);

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  const url = new URL(req.url, 'http://x');
  const parts = url.pathname.split('/').filter(Boolean);

  try {
    if (req.method === 'GET' && url.pathname === '/health') return send(res, 200, { ok: true, rooms: rooms.size });

    // GET /rooms/:code  -> liste des joueurs vivants
    if (req.method === 'GET' && parts[0] === 'rooms' && parts.length === 2) {
      if (!validCode(parts[1])) return send(res, 400, { error: 'bad_code' });
      return send(res, 200, { players: livePlayers(parts[1]) });
    }

    // POST /rooms/:code/players/:pid  -> rejoindre ou mettre à jour sa fiche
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
        for (const k of ks) if (typeof k === 'string' && /^[\w-]{1,24}$/.test(k)) d.add(k);
        for (const k of [...d].slice(0, Math.max(0, d.size - MAX_DEAD))) d.delete(k);
      }
      return send(res, 200, { players: livePlayers(code), dead: [...(dead.get(code) || [])] });
    }

    // DELETE /rooms/:code/players/:pid  -> quitter la salle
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

// Nettoyage périodique des salles vides ou abandonnées
setInterval(() => { for (const code of [...rooms.keys()]) livePlayers(code); }, 15000).unref();

server.listen(PORT, '0.0.0.0', () => console.log(`Serveur multijoueur prêt sur le port ${PORT}`));
