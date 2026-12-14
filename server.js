// RubUP: сервер и сайт в ОДНОМ файле. Запуск: node RubUP.html (или открой этот файл в браузере как сайт) (http://localhost:3000)
// Настройки: PORT, DATA_DIR, ROOMS, INVITE_CODES, REG_PER_DAY, TRUST_PROXY, STREAM_KEY (см. README)
// Вход в админку по постоянному паролю: задайте ADMIN_PASSWORD в настройках хостинга.
'use strict';
/* RubUP server: аккаунты (код + пароль), облачное сохранение и прямой эфир NFT (SSE).
   Без зависимостей. Node 18+. Запуск: node server.js */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');

const PORT = +process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const ROOMS = Math.max(1, Math.min(200, +process.env.ROOMS || 5)); // число серверов эфира
const ROOM_MAX = 10;                                               // игроков на сервер (как в клиенте)
const GIFTS = +process.env.GIFTS || 55;                            // сколько подарков в клиенте (G.length)
const VARIANTS = 4;                                                // V.length в клиенте
const INVITES = (process.env.INVITE_CODES || '').split(',').map(s => s.trim().toLowerCase()).filter(Boolean);
const TRUST_PROXY = process.env.TRUST_PROXY === '1' || process.env.TUNNEL === '1';
const STREAM_KEY = process.env.STREAM_KEY || '';                    // ключ для публикации видео в SRS (rtmp://хост/live/livestream?key=КЛЮЧ)
let PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/+$/, ''); // https://твой-домен.ru (необязательно: иначе берётся из запроса)
let streamLive = false;
const REG_PER_DAY = +process.env.REG_PER_DAY || 10;                // регистраций с одного IP в сутки
const TOKEN_TTL = 30 * 864e5;
const SAVE_MAX = 200 * 1024;

fs.mkdirSync(DATA_DIR, { recursive: true });
const DB_FILE = path.join(DATA_DIR, 'db.json');

/* ---------- хранилище ---------- */
let db = { users: {}, sessions: {} };
try { db = Object.assign(db, JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch (e) {}
let dirty = false, writing = false;
function persist() { dirty = true; }
function flush() {
  if (!dirty || writing) return;
  dirty = false; writing = true;
  const tmp = DB_FILE + '.tmp';
  fs.writeFile(tmp, JSON.stringify(db), err => {
    if (err) { dirty = true; writing = false; return console.error('db write', err.message); }
    fs.rename(tmp, DB_FILE, e => { writing = false; if (e) { dirty = true; console.error('db rename', e.message); } });
  });
}
setInterval(flush, 1000).unref();
function flushSync() { if (dirty) { try { fs.writeFileSync(DB_FILE, JSON.stringify(db)); dirty = false; } catch (e) {} } }

/* ---------- утилиты ---------- */
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const scrypt = (p, salt) => new Promise((res, rej) => crypto.scrypt(p, salt, 32, { N: 16384 }, (e, k) => e ? rej(e) : res(k)));
const NICK_RE = /^[A-Za-z0-9_]{3,16}$/;
const clientIp = req => (TRUST_PROXY && String(req.headers['x-forwarded-for'] || '').split(',')[0].trim()) || req.socket.remoteAddress || '?';

const buckets = new Map(); // ключ -> {n, t}
function hit(key, limit, windowMs) {
  const now = Date.now(); let b = buckets.get(key);
  if (!b || now - b.t > windowMs) { b = { n: 0, t: now }; buckets.set(key, b); }
  b.n++; return b.n <= limit;
}
function peek(key, limit, windowMs) {
  const b = buckets.get(key); return !b || Date.now() - b.t > windowMs || b.n < limit;
}
setInterval(() => { const now = Date.now(); for (const [k, b] of buckets) if (now - b.t > 864e5) buckets.delete(k); }, 36e5).unref();
setInterval(() => { const now = Date.now(); let ch = false; for (const k in db.sessions) if (db.sessions[k].exp < now) { delete db.sessions[k]; ch = true; } if (ch) persist(); }, 36e5).unref();

function newSession(key) {
  const token = crypto.randomBytes(32).toString('hex');
  db.sessions[sha(token)] = { u: key, exp: Date.now() + TOKEN_TTL };
  persist(); return token;
}
function auth(token) {
  if (!token || typeof token !== 'string' || token.length > 100) return null;
  const s = db.sessions[sha(token)];
  if (!s || s.exp < Date.now()) return null;
  const u = db.users[s.u]; return u ? { key: s.u, user: u } : null;
}

/* ---------- эфир ---------- */
const rooms = [];
for (let i = 1; i <= ROOMS; i++) rooms.push({ id: i, name: 'Сервер ' + i, players: new Map(), feed: [] });
const conns = new Map(); // user key -> {res, room}
const publicWins = []; // последние подтверждённые выигрыши для публичной ленты
const presence = new Map(); // анонимные посетители сайта, обновляют heartbeat раз в 15 секунд
setInterval(() => { const now = Date.now(); for (const [id, t] of presence) if (now - t > 45000) presence.delete(id); }, 15000).unref();
const roomList = () => rooms.map(r => ({ id: r.id, name: r.name, online: r.players.size, max: ROOM_MAX }));
function send(res, ev, data) { try { res.write('event: ' + ev + '\ndata: ' + JSON.stringify(data) + '\n\n'); } catch (e) {} }
function broadcast(room, ev, data, exceptKey) {
  for (const [k, p] of room.players) if (k !== exceptKey) send(p.res, ev, data);
}
function pickRoom(want) {
  const w = rooms.find(r => r.id === +want);
  if (w && w.players.size < ROOM_MAX) return w;
  return rooms.find(r => r.players.size < ROOM_MAX) || null;
}
function leave(key, res) {
  const c = conns.get(key);
  if (!c || (res && c.res !== res)) return;
  conns.delete(key);
  const room = c.room; room.players.delete(key);
  broadcast(room, 'leave', { pid: c.pid });
}

/* ---------- HTTP ---------- */
const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'X-Content-Type-Options': 'nosniff'
};
function json(res, code, obj) {
  const b = JSON.stringify(obj);
  res.writeHead(code, Object.assign({ 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }, CORS));
  res.end(b);
}
const fail = (res, code, error) => json(res, code, { error });
function body(req, limit) {
  return new Promise((resolve, reject) => {
    let n = 0; const ch = [];
    req.on('data', c => { n += c.length; if (n > limit) { reject(new Error('big')); req.destroy(); } else ch.push(c); });
    req.on('end', () => { try { resolve(JSON.parse(Buffer.concat(ch).toString('utf8') || '{}')); } catch (e) { reject(new Error('json')); } });
    req.on('error', reject);
  });
}

let page = null, pageGz = null, pageTag = '';
function loadPage() {
  try {
    const raw = fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8');
    page = Buffer.from(raw, 'utf8'); // статический клиент
    pageGz = zlib.gzipSync(page, { level: 9 });
    pageTag = '"' + sha(page.toString('latin1')).slice(0, 16) + '"';
  } catch (e) { page = null; }
}
loadPage();

async function register(req, res, login) {
  const ip = clientIp(req);
  let b; try { b = await body(req, 4096); } catch (e) { return fail(res, 400, 'bad_request'); }
  const nick = String(b.nick || '').trim(), pass = String(b.pass || ''), code = String(b.code || '').trim().toLowerCase();
  if (!NICK_RE.test(nick)) return fail(res, 400, login ? 'bad_login' : 'bad_nick');
  if (pass.length < 6 || pass.length > 64) return fail(res, 400, login ? 'bad_login' : 'bad_pass');
  const key = nick.toLowerCase();

  if (login) {
    const fk = 'fail:' + ip + ':' + key;
    if (!peek(fk, 5, 15 * 6e4)) return fail(res, 429, 'too_many_fails');
    const u = db.users[key];
    let ok = false;
    if (u) { try { ok = crypto.timingSafeEqual(await scrypt(pass, u.salt), Buffer.from(u.hash, 'hex')); } catch (e) {} }
    else { try { await scrypt(pass, 'x'); } catch (e) {} }
    if (!ok) { hit(fk, 5, 15 * 6e4); return fail(res, 401, 'bad_login'); }
    buckets.delete(fk);
    return json(res, 200, { token: newSession(key), nick: u.nick });
  }

  if (INVITES.length && !INVITES.includes(code)) return fail(res, 403, 'bad_code');
  if (db.users[key]) return fail(res, 409, 'nick_taken');
  if (!hit('reg:' + ip, REG_PER_DAY, 864e5)) return fail(res, 429, 'reg_limit');
  const salt = crypto.randomBytes(16).toString('hex');
  let hash; try { hash = (await scrypt(pass, salt)).toString('hex'); } catch (e) { return fail(res, 500, 'server'); }
  if (db.users[key]) return fail(res, 409, 'nick_taken');
  db.users[key] = { nick, salt, hash, pid: crypto.randomBytes(4).toString('hex'), created: Date.now(), save: null };
  persist();
  json(res, 200, { token: newSession(key), nick });
}

function stream(req, res, q) {
  const a = auth(q.get('token'));
  if (!a) return fail(res, 401, 'bad_token');
  const room = pickRoom(q.get('room'));
  if (!room) return fail(res, 503, 'full');
  const old = conns.get(a.key);
  if (old) { try { old.res.end(); } catch (e) {} leave(a.key, old.res); }

  res.writeHead(200, Object.assign({
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-store, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  }, CORS));
  res.write('retry: 3000\n\n');
  req.socket.setKeepAlive(true); req.socket.setNoDelay(true); req.socket.setTimeout(0);

  const pid = a.user.pid;
  room.players.set(a.key, { pid, nick: a.user.nick, res });
  conns.set(a.key, { res, room, pid });
  send(res, 'hello', {
    you: pid, nick: a.user.nick, room: { id: room.id, name: room.name },
    rooms: roomList(),
    players: [...room.players.values()].map(p => ({ pid: p.pid, nick: p.nick })),
    feed: room.feed
  });
  broadcast(room, 'join', { pid, nick: a.user.nick }, a.key);
  const hb = setInterval(() => { try { res.write(': ping\n\n'); } catch (e) {} }, 20000);
  const done = () => { clearInterval(hb); leave(a.key, res); };
  req.on('close', done); res.on('close', done); res.on('error', done);
}

async function drop(req, res) {
  let b; try { b = await body(req, 2048); } catch (e) { return fail(res, 400, 'bad_request'); }
  const a = auth(b.token);
  if (!a) return fail(res, 401, 'bad_token');
  const c = conns.get(a.key);
  if (!c) return fail(res, 409, 'not_connected');
  const g = b.gift, v = b.v;
  if (!Number.isInteger(g) || g < 0 || g >= GIFTS || !Number.isInteger(v) || v < 0 || v >= VARIANTS) return fail(res, 400, 'bad_drop');
  if (!hit('drop:' + a.key, 30, 10000)) return fail(res, 429, 'slow_down');
  const s = String(b.src || '').replace(/[\u0000-\u001f<>]/g, '').slice(0, 24);
  const ev = { g, v, s, pid: a.user.pid, nick: a.user.nick, t: Date.now() };
  publicWins.push(ev); if (publicWins.length > 40) publicWins.shift();
  c.room.feed.push(ev); if (c.room.feed.length > 60) c.room.feed.shift();
  broadcast(c.room, 'drop', ev);
  json(res, 200, { ok: true });
}

async function save(req, res) {
  let b; try { b = await body(req, SAVE_MAX + 2048); } catch (e) { return fail(res, 413, 'too_big'); }
  const a = auth(b.token);
  if (!a) return fail(res, 401, 'bad_token');
  const st = typeof b.state === 'string' ? b.state : JSON.stringify(b.state);
  if (!st || st.length > SAVE_MAX) return fail(res, 413, 'too_big');
  try { const o = JSON.parse(st); if (!o || typeof o !== 'object' || Array.isArray(o)) throw 0; } catch (e) { return fail(res, 400, 'bad_state'); }
  a.user.save = st; a.user.saved = Date.now(); persist();
  json(res, 200, { ok: true });
}

/* ---------- постоянный пароль администратора ---------- */
// Установи ADMIN_PASSWORD в Environment Variables хостинга. Никогда не коммить пароль.
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const ADM_SESSION_TTL = 12 * 36e5;
const ADMIN_PASSWORD_SALT = crypto.randomBytes(16).toString('hex');
const ADMIN_PASSWORD_HASH = ADMIN_PASSWORD ? crypto.scryptSync(ADMIN_PASSWORD, ADMIN_PASSWORD_SALT, 32) : null;
const adminSessions = new Map(); // sha256(token) -> expiry

async function adminLogin(req, res) {
  let b; try { b = await body(req, 2048); } catch (e) { return fail(res, 400, 'bad_request'); }
  const ip = clientIp(req);
  if (!hit('admin-login:' + ip, 5, 15 * 60e3)) return fail(res, 429, 'slow_down');
  if (!ADMIN_PASSWORD_HASH) return fail(res, 503, 'admin_off');
  const password = String(b.password || '');
  if (!password || password.length > 256) return fail(res, 401, 'bad_password');
  let ok = false;
  try {
    const candidate = await scrypt(password, ADMIN_PASSWORD_SALT);
    ok = crypto.timingSafeEqual(candidate, ADMIN_PASSWORD_HASH);
  } catch (e) {}
  if (!ok) return fail(res, 401, 'bad_password');
  buckets.delete('admin-login:' + ip);
  const token = crypto.randomBytes(32).toString('hex');
  adminSessions.set(sha(token), Date.now() + ADM_SESSION_TTL);
  return json(res, 200, { ok: true, token, ttl: ADM_SESSION_TTL });
}
function adminSession(req, res) {
  const m = /^Bearer ([a-f0-9]{64})$/i.exec(req.headers.authorization || '');
  const key = m && sha(m[1]), exp = key && adminSessions.get(key);
  if (!exp || exp < Date.now()) { if (key) adminSessions.delete(key); return fail(res, 401, 'bad_admin_session'); }
  return json(res, 200, { ok: true, ttl: exp - Date.now() });
}
async function adminLogout(req, res) {
  let b = {}; try { b = await body(req, 1024); } catch (e) {}
  const m = /^Bearer ([a-f0-9]{64})$/i.exec(req.headers.authorization || '');
  const key = (m && sha(m[1])) || (typeof b.token === 'string' && /^[a-f0-9]{64}$/i.test(b.token) ? sha(b.token) : null);
  if (key) adminSessions.delete(key);
  return json(res, 200, { ok: true });
}
setInterval(() => { const now = Date.now(); for (const [k, exp] of adminSessions) if (exp < now) adminSessions.delete(k); }, 15 * 60e3).unref();

const server = http.createServer(async (req, res) => {
  try {
    const u = new URL(req.url, 'http://x'), p = u.pathname, q = u.searchParams;
    if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }

    if (p === '/' || p === '/index.html') {
      if (!page) { res.writeHead(404, CORS); return res.end('страница не найдена'); }
      if (req.headers['if-none-match'] === pageTag) { res.writeHead(304, { ETag: pageTag }); return res.end(); }
      const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
      const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: pageTag, 'X-Content-Type-Options': 'nosniff', Vary: 'Accept-Encoding' };
      if (gz) h['Content-Encoding'] = 'gzip';
      res.writeHead(200, h); return res.end(gz ? pageGz : page);
    }
    if ((p === '/RubUP.html' || p === '/download') && req.method === 'GET') { // страница с вписанным адресом сервера: работает, даже если открыть файл с диска
      if (!page) { res.writeHead(404, CORS); return res.end('страница не найдена'); }
      const first = v => String(v || '').split(',')[0].trim();
      const proto = (TRUST_PROXY && first(req.headers['x-forwarded-proto'])) || (req.socket.encrypted ? 'https' : 'http');
      const host = (TRUST_PROXY && first(req.headers['x-forwarded-host'])) || req.headers.host || '';
      const base = PUBLIC_URL || (proto + '://' + host);
      if (!/^https?:\/\/[A-Za-z0-9.\-:\[\]]+$/.test(base)) return fail(res, 400, 'bad_host');
      const out = page.toString('utf8').replace('var SERVER_URL="";', 'var SERVER_URL="' + base + '";');
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Disposition': 'attachment; filename="RubUP.html"', 'Cache-Control': 'no-store' });
      return res.end(out);
    }
    if (p === '/health') return json(res, 200, { ok: true, users: Object.keys(db.users).length, online: conns.size });

    if (p === '/api/srs/hook' && req.method === 'POST') { // вызывается только из SRS внутри docker-сети
      const a = req.socket.remoteAddress || '';
      const inner = /^(::ffff:)?(127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)|^::1$/.test(a) && !req.headers['x-forwarded-for'];
      if (!inner) return fail(res, 403, 'forbidden');
      let b = {}; try { b = await body(req, 20000); } catch (e) {}
      if (b.action === 'on_publish') {
        const ok = STREAM_KEY && String(b.param || '').split(/[?&]/).includes('key=' + STREAM_KEY);
        if (ok) streamLive = true;
        return json(res, 200, { code: ok ? 0 : 403 });
      }
      if (b.action === 'on_unpublish') streamLive = false;
      return json(res, 200, { code: 0 });
    }
    if (p === '/api/presence' && req.method === 'POST') {
      let b; try { b = await body(req, 1024); } catch (e) { return fail(res, 400, 'bad_request'); }
      const id = String(b.id || '');
      if (!/^[a-zA-Z0-9_-]{16,64}$/.test(id)) return fail(res, 400, 'bad_presence_id');
      presence.set(id, Date.now());
      return json(res, 200, { ok: true });
    }
    if (p === '/api/public-live' && req.method === 'GET') return json(res, 200, { online: Math.max(presence.size, conns.size), wins: publicWins.slice(-24).reverse() });
    if (p === '/api/servers' && req.method === 'GET') return json(res, 200, { needCode: INVITES.length > 0, rooms: roomList(), stream: { live: streamLive } });
    if (p === '/api/register' && req.method === 'POST') return register(req, res, false);
    if (p === '/api/login' && req.method === 'POST') return register(req, res, true);
    if (p === '/api/logout' && req.method === 'POST') {
      let b = {}; try { b = await body(req, 1024); } catch (e) {}
      if (b.token) { delete db.sessions[sha(String(b.token))]; persist(); }
      return json(res, 200, { ok: true });
    }
    if (p === '/api/me' && req.method === 'GET') {
      const a = auth(q.get('token')); return a ? json(res, 200, { nick: a.user.nick }) : fail(res, 401, 'bad_token');
    }
    if (p === '/api/load' && req.method === 'GET') {
      const a = auth(q.get('token')); if (!a) return fail(res, 401, 'bad_token');
      return json(res, 200, { state: a.user.save || null });
    }
    if (p === '/api/save' && req.method === 'POST') return save(req, res);
    if (p === '/api/stream' && req.method === 'GET') return stream(req, res, q);
    if (p === '/api/drop' && req.method === 'POST') return drop(req, res);

    if (p === '/api/admin/login' && req.method === 'POST') return adminLogin(req, res);
    if (p === '/api/admin/session' && req.method === 'GET') return adminSession(req, res);
    if (p === '/api/admin/logout' && req.method === 'POST') return adminLogout(req, res);

    fail(res, 404, 'not_found');
  } catch (e) {
    console.error(e);
    if (!res.headersSent) fail(res, 500, 'server'); else res.end();
  }
});
server.headersTimeout = 20000; server.requestTimeout = 0; server.keepAliveTimeout = 65000;
server.listen(PORT, () => console.log('RubUP server: http://localhost:' + PORT + '  (серверов эфира: ' + ROOMS + ', приглашения: ' + (INVITES.length ? 'нужны' : 'не нужны') + ')'));

if (!ADMIN_PASSWORD_HASH) console.log('ВНИМАНИЕ: ADMIN_PASSWORD не задан — вход в админ-панель отключён.');
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { flushSync(); process.exit(0); });
process.on('exit', flushSync);

// TUNNEL=1: публичный адрес без хостинга через бесплатный туннель Cloudflare (нужен установленный cloudflared)
if (process.env.TUNNEL === '1') {
  try {
    const ch = require('child_process').spawn(process.env.CLOUDFLARED || 'cloudflared', ['tunnel', '--no-autoupdate', '--url', 'http://localhost:' + PORT], { stdio: ['ignore', 'ignore', 'pipe'] });
    ch.on('error', () => console.log('cloudflared не найден. Установи его: https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/ и запусти снова.'));
    let buf = '';
    ch.stderr.on('data', d => {
      buf = (buf + d).slice(-4000);
      const m = /https:\/\/[a-z0-9-]+\.trycloudflare\.com/.exec(buf);
      if (m && PUBLIC_URL !== m[0]) { PUBLIC_URL = m[0]; console.log('Публичный адрес: ' + PUBLIC_URL + '\nФайл для людей: ' + PUBLIC_URL + '/RubUP.html'); }
    });
    process.on('exit', () => { try { ch.kill(); } catch (e) {} });
  } catch (e) { console.log('Не удалось запустить туннель'); }
}
