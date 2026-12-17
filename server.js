'use strict';

const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;

/* ------------------------------ Settings ------------------------------ */
const MAX_LEN = 1000;                 // max characters per message
const MSG_WINDOW_MS = 3000;           // rate-limit window
const MSG_MAX_IN_WINDOW = 4;          // max messages per window
const STRIKES_BEFORE_MUTE = 4;        // rate-limit violations before temp mute
const MUTE_MS = 15000;                // temp mute duration
const ACTION_WINDOW_MS = 5000;        // find/next/block limiter window
const ACTION_MAX_IN_WINDOW = 6;
const MAX_CONN_PER_IP = 6;            // concurrent sockets per IP
const BLOCK_TTL_MS = 10 * 60 * 1000;  // keep a user's block list this long after they leave
const SID_RE = /^[a-zA-Z0-9_-]{16,64}$/;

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
    "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; " +
      "connect-src 'self' ws: wss:; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
  );
  next();
});

app.get('/healthz', (req, res) => res.type('text').send('ok'));
app.use(express.static(path.join(__dirname, 'public'), { maxAge: '1h' }));

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 8 * 1024, // tiny payloads only
  pingInterval: 20000,
  pingTimeout: 25000
});

/* ------------------------- In-memory state (RAM only) ------------------------- */
const queue = [];                 // sockets waiting for a partner
const partners = new Map();       // socket.id -> partner socket
const blocks = new Map();         // sid -> Set(blocked sids)
const blockTimers = new Map();    // sid -> cleanup timer
const sidConn = new Map();        // sid -> number of live sockets
const ipCount = new Map();        // ip -> number of live sockets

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
  return a.id !== b.id && a.data.sid !== b.data.sid && !isBlocked(a, b) && !isBlocked(b, a);
}

function removeFromQueue(socket) {
  const i = queue.indexOf(socket);
  if (i !== -1) queue.splice(i, 1);
}

function enqueue(socket) {
  if (partners.has(socket.id)) return;
  removeFromQueue(socket);
  const idx = queue.findIndex((q) => q.connected && canMatch(socket, q));
  if (idx !== -1) {
    const other = queue.splice(idx, 1)[0];
    partners.set(socket.id, other);
    partners.set(other.id, socket);
    socket.emit('matched');
    other.emit('matched');
  } else {
    queue.push(socket);
    socket.emit('waiting');
  }
}

function endChat(socket) {
  removeFromQueue(socket);
  const p = partners.get(socket.id);
  if (p) {
    partners.delete(socket.id);
    partners.delete(p.id);
    p.emit('partner-left');
  }
}

function actionAllowed(socket) {
  const now = Date.now();
  socket.data.actTimes = socket.data.actTimes.filter((t) => now - t < ACTION_WINDOW_MS);
  if (socket.data.actTimes.length >= ACTION_MAX_IN_WINDOW) return false;
  socket.data.actTimes.push(now);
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

/* ------------------------------ Socket events ------------------------------ */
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
  socket.data.msgTimes = [];
  socket.data.actTimes = [];
  socket.data.strikes = 0;
  socket.data.mutedUntil = 0;
  socket.data.lastTyping = 0;
  sidConnect(socket.data.sid);

  socket.emit('online', io.engine.clientsCount);

  socket.on('find', (p) => {
    if (!p || p.agreed !== true) return;
    socket.data.agreed = true;
    endChat(socket);
    if (!actionAllowed(socket)) return socket.emit('notice', { code: 'slow' });
    enqueue(socket);
  });

  socket.on('next', () => {
    if (!socket.data.agreed) return;
    endChat(socket);
    if (!actionAllowed(socket)) return socket.emit('notice', { code: 'slow' });
    enqueue(socket);
  });

  socket.on('block', () => {
    if (!socket.data.agreed) return;
    const p = partners.get(socket.id);
    if (p) addBlock(socket.data.sid, p.data.sid);
    endChat(socket);
    if (!actionAllowed(socket)) return socket.emit('notice', { code: 'slow' });
    enqueue(socket);
  });

  socket.on('stop', () => {
    endChat(socket);
    removeFromQueue(socket);
  });

  socket.on('message', (payload, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const partner = partners.get(socket.id);
    if (!partner) return ack({ ok: false, reason: 'no_partner' });

    const rate = checkMsgRate(socket);
    if (rate) return ack({ ok: false, reason: rate });

    let text = payload && typeof payload === 'object' ? payload.text : payload;
    if (typeof text !== 'string') return ack({ ok: false, reason: 'invalid' });
    text = text.trim();
    if (!text) return ack({ ok: false, reason: 'empty' });
    if (text.length > MAX_LEN) return ack({ ok: false, reason: 'too_long' });

    const clean = cleanText(text);
    partner.emit('message', { text: clean });
    ack({ ok: true, text: clean });
  });

  socket.on('typing', (v) => {
    const now = Date.now();
    if (now - socket.data.lastTyping < 120) return;
    socket.data.lastTyping = now;
    const partner = partners.get(socket.id);
    if (partner) partner.emit('typing', v === true);
  });

  socket.on('disconnect', () => {
    endChat(socket);
    removeFromQueue(socket);
    sidDisconnect(socket.data.sid);
    const c = (ipCount.get(ip) || 1) - 1;
    if (c <= 0) ipCount.delete(ip);
    else ipCount.set(ip, c);
  });
});

/* ------------------------- Live online counter ------------------------- */
let lastOnline = -1;
setInterval(() => {
  const n = io.engine.clientsCount;
  if (n !== lastOnline) {
    lastOnline = n;
    io.emit('online', n);
  }
}, 2000);

/* ------------------------------ Start ------------------------------ */
server.listen(PORT, () => {
  console.log('RU Strangers running on port ' + PORT);
});

process.on('SIGTERM', () => {
  io.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
});
