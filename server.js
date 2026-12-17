'use strict';

const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || 'admin123';
const SELF_URL = (process.env.RENDER_EXTERNAL_URL || 'https://ru-strangers.onrender.com').replace(/\/+$/, '');

/* ------------------------------ Settings ------------------------------ */
const MAX_LEN = 1000;                 // max characters per message
const MSG_WINDOW_MS = 3000;           // message rate-limit window
const MSG_MAX_IN_WINDOW = 4;          // max messages per window
const STRIKES_BEFORE_MUTE = 4;        // violations before temporary mute
const MUTE_MS = 15000;                // temporary mute duration
const ACTION_WINDOW_MS = 5000;        // find/next/block limiter window
const ACTION_MAX_IN_WINDOW = 6;
const REACT_WINDOW_MS = 5000;         // reaction limiter window
const REACT_MAX_IN_WINDOW = 10;
const MAX_CONN_PER_IP = 6;            // concurrent sockets per IP
const BLOCK_TTL_MS = 10 * 60 * 1000;  // keep block list this long after a user leaves
const ROOM_BUFFER_MAX = 100;          // RAM-only messages kept per room for the admin viewer
const ADMIN_TOKEN_TTL_MS = 8 * 60 * 60 * 1000;
const LOGIN_MAX_FAILS = 5;
const LOGIN_LOCK_MS = 10 * 60 * 1000;
const SELF_PING_MS = 10 * 60 * 1000;
const SID_RE = /^[a-zA-Z0-9_-]{16,64}$/;
const TOPICS = ['all', 'adda', 'study', 'confession'];
const REACTIONS = ['❤️', '😂', '😮', '😢', '👍'];

if (!process.env.ADMIN_PASSWORD) {
  console.warn('[WARN] ADMIN_PASSWORD is not set. Using the default password "admin123". Set ADMIN_PASSWORD in your environment before going public!');
}

/* ------------------------------ App setup ------------------------------ */
const app = express();
app.set('trust proxy', 1);
app.disable('x-powered-by');

app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader(
    'Content-Security-Policy',
    "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; " +
      "font-src https://fonts.gstatic.com; connect-src 'self' ws: wss:; img-src 'self' data:; base-uri 'none'; " +
      "form-action 'none'; frame-ancestors 'none'"
  );
  next();
});

app.get('/health', (req, res) => res.type('text').send('ok'));

app.get('/admin', (req, res) => {
  res.setHeader('X-Robots-Tag', 'noindex, nofollow');
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});

app.use(express.static(path.join(__dirname, 'public'), { maxAge: '1h' }));

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 8 * 1024,
  pingInterval: 20000,
  pingTimeout: 25000
});
const adminNs = io.of('/admin');

/* ------------------------- In-memory state (RAM only) ------------------------- */
const queue = [];                 // sockets waiting for a partner
const rooms = new Map();          // roomId -> room
const roomOf = new Map();         // socket.id -> { room, side: 'A' | 'B' }
const blocks = new Map();         // sid -> Set(blocked sids)
const blockTimers = new Map();    // sid -> cleanup timer
const sidConn = new Map();        // sid -> live socket count
const ipCount = new Map();        // ip -> live socket count
const adminTokens = new Map();    // token -> expiresAt
const loginFails = new Map();     // ip -> { count, resetAt }

/* ------------------------------ Text filtering ------------------------------ */
const LATIN_BAD = [
  'fuck', 'fucker', 'fucking', 'shit', 'bitch', 'asshole', 'bastard', 'dick', 'pussy',
  'slut', 'whore', 'porn', 'nude', 'nudes',
  'madarchod', 'motherchod', 'bokachoda', 'bokachuda', 'khankir', 'khanki', 'magir',
  'chudir', 'harami', 'haramjada', 'kuttar'
];
const BANGLA_BAD = [
  'মাদারচোদ', 'বোকাচোদা', 'চুদি', 'চুদা', 'চোদা', 'খানকি', 'খানকী', 'মাগি', 'মাগী',
  'বেশ্যা', 'হারামজাদা', 'হারামি', 'কুত্তার বাচ্চা', 'শুয়োরের বাচ্চা'
];
const latinRe = new RegExp('\\b(' + LATIN_BAD.join('|') + ')\\b', 'gi');
const banglaRe = new RegExp('(' + BANGLA_BAD.join('|') + ')', 'g');

const URL_RE = /\b(?:https?:\/\/|www\.)\S+|\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:com|net|org|bd|io|me|co|xyz|info|ly|gg|tk|app|link)\b(?:\/\S*)?/gi;
const EMAIL_RE = /[^\s@]+@[^\s@]+\.[^\s@]+/g;
const PHONE_RE = /(?:\+?88[\s-]?)?01[3-9](?:[\s-]?\d){8}/g;

function mask(m) {
  return '*'.repeat(m.length);
}

function cleanText(t) {
  return t
    .replace(/[\u0000-\u001F\u007F\u200B\uFEFF]/g, ' ')
    .replace(EMAIL_RE, '[removed]')
    .replace(URL_RE, '[link removed]')
    .replace(PHONE_RE, '[number removed]')
    .replace(latinRe, mask)
    .replace(banglaRe, mask);
}

/* ------------------------------ Helpers ------------------------------ */
function getIp(socket) {
  const xff = socket.handshake.headers['x-forwarded-for'];
  if (typeof xff === 'string' && xff.length) return xff.split(',')[0].trim();
  return socket.handshake.address || 'unknown';
}

function sidConnect(sid) {
  sidConn.set(sid, (sidConn.get(sid) || 0) + 1);
  const t = blockTimers.get(sid);
  if (t) {
    clearTimeout(t);
    blockTimers.delete(sid);
  }
}

function sidDisconnect(sid) {
  const c = (sidConn.get(sid) || 1) - 1;
  if (c > 0) {
    sidConn.set(sid, c);
    return;
  }
  sidConn.delete(sid);
  if (blocks.has(sid)) {
    const t = setTimeout(() => {
      blocks.delete(sid);
      blockTimers.delete(sid);
    }, BLOCK_TTL_MS);
    if (t.unref) t.unref();
    blockTimers.set(sid, t);
  }
}

function addBlock(blockerSid, blockedSid) {
  if (!blocks.has(blockerSid)) blocks.set(blockerSid, new Set());
  blocks.get(blockerSid).add(blockedSid);
}

function isBlocked(a, b) {
  const set = blocks.get(a.data.sid);
  return !!(set && set.has(b.data.sid));
}

function canMatch(a, b) {
  return (
    a.id !== b.id &&
    a.data.sid !== b.data.sid &&
    a.data.topic === b.data.topic &&
    !isBlocked(a, b) &&
    !isBlocked(b, a)
  );
}

function removeFromQueue(socket) {
  const i = queue.indexOf(socket);
  if (i !== -1) queue.splice(i, 1);
}

function partnerOf(socket) {
  const r = roomOf.get(socket.id);
  if (!r) return null;
  return r.side === 'A' ? r.room.b : r.room.a;
}

function createRoom(a, b) {
  let id;
  do {
    id = crypto.randomBytes(3).toString('hex').toUpperCase();
  } while (rooms.has(id));
  const room = { id, topic: a.data.topic, a, b, startedAt: Date.now(), count: 0, buf: [] };
  rooms.set(id, room);
  roomOf.set(a.id, { room, side: 'A' });
  roomOf.set(b.id, { room, side: 'B' });
  a.emit('matched', { topic: room.topic });
  b.emit('matched', { topic: room.topic });
}

function endRoom(room, reason, initiator) {
  if (!rooms.has(room.id)) return;
  rooms.delete(room.id);
  roomOf.delete(room.a.id);
  roomOf.delete(room.b.id);
  [room.a, room.b].forEach((s) => {
    if (s !== initiator) s.emit(reason === 'admin' ? 'admin-ended' : 'partner-left');
  });
  adminNs.to('watch:' + room.id).emit('room-ended', { roomId: room.id, reason });
  room.buf = [];
}

function endChat(socket) {
  removeFromQueue(socket);
  const r = roomOf.get(socket.id);
  if (r) endRoom(r.room, 'left', socket);
}

function enqueue(socket) {
  if (roomOf.has(socket.id)) return;
  removeFromQueue(socket);
  const idx = queue.findIndex((q) => q.connected && canMatch(socket, q));
  if (idx !== -1) {
    const other = queue.splice(idx, 1)[0];
    createRoom(socket, other);
  } else {
    queue.push(socket);
    socket.emit('waiting');
  }
}

function windowAllowed(socket, key, windowMs, max) {
  const now = Date.now();
  socket.data[key] = socket.data[key].filter((t) => now - t < windowMs);
  if (socket.data[key].length >= max) return false;
  socket.data[key].push(now);
  return true;
}

function checkMsgRate(socket) {
  const now = Date.now();
  if (now < socket.data.mutedUntil) return 'muted';
  socket.data.msgTimes = socket.data.msgTimes.filter((t) => now - t < MSG_WINDOW_MS);
  if (socket.data.msgTimes.length >= MSG_MAX_IN_WINDOW) {
    socket.data.strikes += 1;
    if (socket.data.strikes >= STRIKES_BEFORE_MUTE) {
      socket.data.mutedUntil = now + MUTE_MS;
      socket.data.strikes = 0;
      return 'muted';
    }
    return 'rate';
  }
  socket.data.msgTimes.push(now);
  return null;
}

function snapshot() {
  const now = Date.now();
  const list = Array.from(rooms.values())
    .map((r) => ({ id: r.id, topic: r.topic, age: now - r.startedAt, count: r.count }))
    .sort((x, y) => y.age - x.age);
  return {
    online: io.of('/').sockets.size,
    rooms: rooms.size,
    waiting: queue.length,
    list
  };
}

/* ------------------------------ Admin auth ------------------------------ */
function sha(s) {
  return crypto.createHash('sha256').update(String(s)).digest();
}
function safeEqual(a, b) {
  return crypto.timingSafeEqual(sha(a), sha(b));
}
function tokenValid(t) {
  if (typeof t !== 'string') return false;
  const exp = adminTokens.get(t);
  if (!exp) return false;
  if (Date.now() > exp) {
    adminTokens.delete(t);
    return false;
  }
  return true;
}

app.post('/admin/login', express.json({ limit: '1kb' }), (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const ip = req.ip || 'unknown';
  const now = Date.now();
  let f = loginFails.get(ip);
  if (f && now > f.resetAt) {
    loginFails.delete(ip);
    f = null;
  }
  if (f && f.count >= LOGIN_MAX_FAILS) return res.status(429).json({ ok: false, error: 'too_many' });

  const pw = req.body && req.body.password;
  if (typeof pw === 'string' && safeEqual(pw, ADMIN_PASSWORD)) {
    loginFails.delete(ip);
    const token = crypto.randomBytes(24).toString('hex');
    adminTokens.set(token, now + ADMIN_TOKEN_TTL_MS);
    return res.json({ ok: true, token });
  }
  if (!f) {
    f = { count: 0, resetAt: now + LOGIN_LOCK_MS };
    loginFails.set(ip, f);
  }
  f.count += 1;
  return res.status(401).json({ ok: false, error: 'bad_password' });
});

app.post('/admin/logout', express.json({ limit: '1kb' }), (req, res) => {
  const token = req.body && req.body.token;
  if (typeof token === 'string') {
    adminTokens.delete(token);
    adminNs.sockets.forEach((s) => {
      if (s.data.token === token) s.disconnect(true);
    });
  }
  res.json({ ok: true });
});

adminNs.use((socket, next) => {
  const t = socket.handshake.auth && socket.handshake.auth.token;
  if (tokenValid(t)) {
    socket.data.token = t;
    return next();
  }
  next(new Error('unauthorized'));
});

adminNs.on('connection', (socket) => {
  socket.emit('state', snapshot());

  socket.on('watch', (roomId, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    Array.from(socket.rooms).forEach((r) => {
      if (r.startsWith('watch:')) socket.leave(r);
    });
    const room = typeof roomId === 'string' ? rooms.get(roomId) : null;
    if (!room) return ack({ ok: false });
    socket.join('watch:' + room.id);
    ack({
      ok: true,
      info: { id: room.id, topic: room.topic, age: Date.now() - room.startedAt, count: room.count },
      buf: room.buf
    });
  });

  socket.on('unwatch', () => {
    Array.from(socket.rooms).forEach((r) => {
      if (r.startsWith('watch:')) socket.leave(r);
    });
  });

  socket.on('end-room', (roomId, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const room = typeof roomId === 'string' ? rooms.get(roomId) : null;
    if (!room) return ack({ ok: false });
    console.log('[admin] force-ended room ' + room.id);
    endRoom(room, 'admin', null);
    ack({ ok: true });
  });
});

/* ------------------------------ User sockets ------------------------------ */
io.on('connection', (socket) => {
  const ip = getIp(socket);
  const current = ipCount.get(ip) || 0;
  if (current >= MAX_CONN_PER_IP) {
    socket.emit('notice', { code: 'too_many' });
    socket.disconnect(true);
    return;
  }
  ipCount.set(ip, current + 1);

  const rawSid = socket.handshake.auth && socket.handshake.auth.sid;
  socket.data.sid = typeof rawSid === 'string' && SID_RE.test(rawSid) ? rawSid : crypto.randomUUID();
  socket.data.agreed = false;
  socket.data.topic = 'all';
  socket.data.msgTimes = [];
  socket.data.actTimes = [];
  socket.data.reactTimes = [];
  socket.data.strikes = 0;
  socket.data.mutedUntil = 0;
  socket.data.lastTyping = 0;
  sidConnect(socket.data.sid);

  socket.emit('online', io.of('/').sockets.size);

  socket.on('find', (p) => {
    if (!p || p.agreed !== true) return;
    socket.data.agreed = true;
    socket.data.topic = TOPICS.includes(p.topic) ? p.topic : 'all';
    endChat(socket);
    if (!windowAllowed(socket, 'actTimes', ACTION_WINDOW_MS, ACTION_MAX_IN_WINDOW)) {
      return socket.emit('notice', { code: 'slow' });
    }
    enqueue(socket);
  });

  socket.on('next', () => {
    if (!socket.data.agreed) return;
    endChat(socket);
    if (!windowAllowed(socket, 'actTimes', ACTION_WINDOW_MS, ACTION_MAX_IN_WINDOW)) {
      return socket.emit('notice', { code: 'slow' });
    }
    enqueue(socket);
  });

  socket.on('block', () => {
    if (!socket.data.agreed) return;
    const p = partnerOf(socket);
    if (p) addBlock(socket.data.sid, p.data.sid);
    endChat(socket);
    if (!windowAllowed(socket, 'actTimes', ACTION_WINDOW_MS, ACTION_MAX_IN_WINDOW)) {
      return socket.emit('notice', { code: 'slow' });
    }
    enqueue(socket);
  });

  socket.on('stop', () => {
    endChat(socket);
  });

  socket.on('message', (payload, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const r = roomOf.get(socket.id);
    const partner = partnerOf(socket);
    if (!r || !partner) return ack({ ok: false, reason: 'no_partner' });

    const rate = checkMsgRate(socket);
    if (rate) return ack({ ok: false, reason: rate });

    let text = payload && typeof payload === 'object' ? payload.text : payload;
    if (typeof text !== 'string') return ack({ ok: false, reason: 'invalid' });
    text = text.trim();
    if (!text) return ack({ ok: false, reason: 'empty' });
    if (text.length > MAX_LEN) return ack({ ok: false, reason: 'too_long' });

    const clean = cleanText(text);
    const room = r.room;
    room.count += 1;
    const id = room.count;

    room.buf.push({ id, from: r.side, text: clean, t: Date.now() });
    if (room.buf.length > ROOM_BUFFER_MAX) room.buf.shift();

    partner.emit('message', { id, text: clean });
    adminNs.to('watch:' + room.id).emit('room-msg', {
      roomId: room.id,
      msg: { id, from: r.side, text: clean, t: Date.now() }
    });
    ack({ ok: true, id, text: clean });
  });

  socket.on('react', (p) => {
    const r = roomOf.get(socket.id);
    if (!r || !p || typeof p !== 'object') return;
    if (!windowAllowed(socket, 'reactTimes', REACT_WINDOW_MS, REACT_MAX_IN_WINDOW)) return;
    const id = p.id;
    if (!Number.isInteger(id) || id < 1 || id > r.room.count) return;
    const emoji = p.emoji === null ? null : p.emoji;
    if (emoji !== null && !REACTIONS.includes(emoji)) return;
    const partner = partnerOf(socket);
    if (partner) partner.emit('react', { id, emoji });
  });

  socket.on('typing', (v) => {
    const now = Date.now();
    if (now - socket.data.lastTyping < 120) return;
    socket.data.lastTyping = now;
    const partner = partnerOf(socket);
    if (partner) partner.emit('typing', v === true);
  });

  socket.on('disconnect', () => {
    endChat(socket);
    sidDisconnect(socket.data.sid);
    const c = (ipCount.get(ip) || 1) - 1;
    if (c <= 0) ipCount.delete(ip);
    else ipCount.set(ip, c);
  });
});

/* ------------------------- Periodic jobs ------------------------- */
// Public live online counter (only when it changes)
let lastOnline = -1;
setInterval(() => {
  const n = io.of('/').sockets.size;
  if (n !== lastOnline) {
    lastOnline = n;
    io.emit('online', n);
  }
}, 2000);

// Admin live state (every second, only if an admin is connected)
setInterval(() => {
  if (adminNs.sockets.size === 0) return;
  adminNs.sockets.forEach((s) => {
    if (!tokenValid(s.data.token)) s.disconnect(true);
  });
  adminNs.emit('state', snapshot());
}, 1000);

// Housekeeping
setInterval(() => {
  const now = Date.now();
  adminTokens.forEach((exp, t) => {
    if (now > exp) adminTokens.delete(t);
  });
  loginFails.forEach((f, ip) => {
    if (now > f.resetAt) loginFails.delete(ip);
  });
}, 60 * 1000);

// Self-ping so Render's free tier stays awake
setInterval(async () => {
  if (typeof fetch !== 'function') return;
  try {
    await fetch(SELF_URL + '/health', { signal: AbortSignal.timeout(15000) });
  } catch (e) {
    /* ignore */
  }
}, SELF_PING_MS);

/* ------------------------------ Errors & start ------------------------------ */
app.use((err, req, res, next) => {
  res.status(400).json({ ok: false });
});

server.listen(PORT, () => {
  console.log('RU Strangers running on port ' + PORT);
});

process.on('SIGTERM', () => {
  io.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
});