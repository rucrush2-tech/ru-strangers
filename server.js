'use strict';

const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');
let webPush = null;
try { webPush = require('web-push'); } catch (e) { /* optional until dependencies are installed */ }

// MongoDB is optional at runtime: if the package or the connection is missing, the random chat still works.
let MongoClient = null, ObjectId = null;
try {
  ({ MongoClient, ObjectId } = require('mongodb'));
} catch (e) {
  console.warn('[db] "mongodb" package is not installed. Run npm install. Continuing without a database.');
}

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const SELF_URL = (process.env.RENDER_EXTERNAL_URL || 'https://ru-strangers.onrender.com').replace(/\/+$/, '');
const VAPID_PUBLIC_KEY = (process.env.VAPID_PUBLIC_KEY || '').trim();
let PUSH_ENABLED = false;
if (webPush && VAPID_PUBLIC_KEY && process.env.VAPID_PRIVATE_KEY) {
  try {
    webPush.setVapidDetails(process.env.VAPID_SUBJECT || SELF_URL, VAPID_PUBLIC_KEY, process.env.VAPID_PRIVATE_KEY);
    PUSH_ENABLED = true;
  } catch (e) {
    console.warn('[push] VAPID settings are invalid; web push is disabled.');
  }
}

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
const REPORT_WINDOW_MS = 60 * 1000;   // report limiter window
const REPORT_MAX_IN_WINDOW = 3;
const MAX_CONN_PER_IP = 6;            // concurrent sockets per IP
const BLOCK_TTL_MS = 10 * 60 * 1000;  // keep block list this long after a user leaves
const ROOM_BUFFER_MAX = 100;          // RAM-only messages kept per room (admin viewer + reconnect resume)
const GRACE_MS = 12000;               // how long a room survives after one side drops
const BAN_MS = 24 * 60 * 60 * 1000;   // temp ban length
const REPLY_SNIPPET_MAX = 120;        // characters kept in a quoted reply preview
const DUP_WINDOW_MS = 20000;          // same text repeated inside this window counts as flooding
const DUP_MAX = 4;                    // the 4th identical message in a row is rejected
const LINK_STRIKES_BEFORE_MUTE = 3;   // link / contact attempts before a temporary mute
const LINK_MUTE_MS = 30000;           // mute length after repeated link attempts
const GUARD_LOG_MAX = 50;             // RAM-only flood / link alert feed size for /admin
const GUARD_MERGE_MS = 8000;          // repeated alerts of one kind from one user merge inside this window
const GUARD_SAMPLE_MAX = 80;          // characters of the offending text kept in an alert
const BAN_REASON_MAX = 140;           // max characters in a ban / warning reason shown to the user
const REPORTS_MAX = 100;              // live report window; archived cases remain in MongoDB
const REPORT_TTL_MS = 24 * 60 * 60 * 1000; // reports auto-expire after this long
const REPORT_SNAPSHOT_MAX = 30;       // recent messages copied into a report
const UA_MAX = 300;                   // max characters kept from the User-Agent header
const BROADCAST_MAX = 240;            // max characters in an admin announcement
const BROADCAST_TTL_MS = 30 * 60 * 1000; // announcement auto-expires after this long
const ADMIN_TOKEN_TTL_MS = 8 * 60 * 60 * 1000;
const LOGIN_MAX_FAILS = 5;
const LOGIN_LOCK_MS = 10 * 60 * 1000;
const SELF_PING_MS = 10 * 60 * 1000;
const SID_RE = /^[a-zA-Z0-9_-]{16,64}$/;
const REACTIONS = ['❤️', '😂', '😮', '😢', '👍'];
// Disconnect reasons that start the 12s grace period (network drop / screen lock / tab closed).
// Deliberate leaves ("client namespace disconnect") still end the chat immediately.
const GRACE_REASONS = new Set(['ping timeout', 'transport close', 'transport error']);

/* ---- Optional Google Sheets chat archive (Apps Script webhook) ---- */
const SHEET_WEBHOOK_URL = (process.env.SHEET_WEBHOOK_URL || '').trim();   // empty = archive disabled
const SHEET_WEBHOOK_SECRET = process.env.SHEET_WEBHOOK_SECRET || '';      // optional shared secret
const SHEET_ONLY_REPORTED = process.env.SHEET_ONLY_REPORTED === '1';      // 1 = archive only reported/banned rooms
const ARCHIVE_MSG_MAX = 500;          // max messages kept per room for the archive
const ARCHIVE_TIMEOUT_MS = 10000;     // webhook request timeout

/* ---- MongoDB Atlas ---- */
const MONGODB_URI = (process.env.MONGODB_URI || '').trim();   // empty = database disabled
const MONGODB_DB = (process.env.MONGODB_DB || 'ru_strangers').trim();
const DB_RETRY_MS = 30 * 1000;        // reconnect attempt interval while the database is unreachable
const STATS_FLUSH_MS = 30 * 1000;

/* ---- Anonymous profile, follow and DM ---- */
// 1 = random chat requires a username + gender first (set in Render only after the new client is deployed).
const REQUIRE_PROFILE = process.env.REQUIRE_PROFILE === '1';
const USERNAME_RE = /^[\p{L}\p{M}\p{N}_.]{3,20}$/u;
const RESERVED_NAMES = new Set(['admin', 'administrator', 'moderator', 'mod', 'support', 'system', 'stranger', 'ru_strangers', 'rustrangers']);
const SOCIAL_WINDOW_MS = 10000;
const SOCIAL_MAX = 12;
const MAX_FOLLOWS = 300;
const FRIENDS_LIST_MAX = 200;
const CLOUD = {
  name: (process.env.CLOUDINARY_CLOUD_NAME || '').trim(),
  key: (process.env.CLOUDINARY_API_KEY || '').trim(),
  secret: (process.env.CLOUDINARY_API_SECRET || '').trim()
};
const VOICE_ON = /^[A-Za-z0-9_-]{2,64}$/.test(CLOUD.name) && !!CLOUD.key && !!CLOUD.secret;
const DM_WINDOW_MS = 3000;
const DM_MAX = 5;
const DM_HISTORY_MAX = 60;


/* ---- Bans ---- */
// IP bans can hit unrelated users on shared mobile-carrier / campus IPs. Set BAN_BY_IP=0 to ban by session only.
const BAN_BY_IP = process.env.BAN_BY_IP !== '0';

if (!process.env.ADMIN_PASSWORD) {
  console.warn('[admin] Set ADMIN_PASSWORD to enable admin sign in.');
}
if (SHEET_WEBHOOK_URL) {
  console.log('[archive] Google Sheets chat archive is ENABLED' + (SHEET_ONLY_REPORTED ? ' (reported/banned rooms only)' : ' (all rooms)'));
}
if (!MONGODB_URI) console.warn('[db] MONGODB_URI is not set. Profiles, follow and DM stay disabled (random chat still works).');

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
      "font-src https://fonts.gstatic.com; connect-src 'self' ws: wss: https://api.cloudinary.com; img-src 'self' data: blob: https://res.cloudinary.com; media-src 'self' blob: https://res.cloudinary.com; manifest-src 'self'; base-uri 'none'; " +
      "form-action 'none'; frame-ancestors 'none'"
  );
  next();
});

app.get('/health', (req, res) => res.type('text').send('ok'));

// Lets the client show truthful privacy wording and know which features are live.
app.get('/config', (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.json({ version:'operations-3',archive: !!SHEET_WEBHOOK_URL, db: dbReady(), requireProfile: REQUIRE_PROFILE, images: false, voice: VOICE_ON, pushKey: PUSH_ENABLED ? VAPID_PUBLIC_KEY : '' });
});

app.get('/admin', (req, res) => {
  res.setHeader('X-Robots-Tag', 'noindex, nofollow');
  res.setHeader('Cache-Control', 'no-store');
  res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});

app.use(
  express.static(path.join(__dirname, 'public'), {
    maxAge: 0,
    setHeaders: (res, filePath) => {
      if (filePath.endsWith('manifest.json')) {
        res.setHeader('Content-Type', 'application/manifest+json; charset=utf-8');
      }
    }
  })
);

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 8 * 1024,
  pingInterval: 8000,   // detect dropped connections quickly so the 12s grace period starts early
  pingTimeout: 6000
});
const adminNs = io.of('/admin');
const features=require('./features');
features.recovery(io,()=>col);

/* ------------------------- In-memory state (RAM only) ------------------------- */
const queue = [];                 // sockets waiting for a partner
const rooms = new Map();          // roomId -> room
const roomOf = new Map();         // socket.id -> { room, side: 'A' | 'B' }
const ticGames = new Map();
const ticQueue = [];
function ticForSid(sid){return [...ticGames.values()].find(g=>g.sids.includes(sid));}
function ticProfile(s){
  const p=s.data.profile||{};
  return {username:p.username||guestName(s.data.sid),hasProfile:!!p.username,gender:p.gender||'',avatar:p.avatar||0,bio:p.bio||'',mood:p.mood||'',interests:Array.isArray(p.interests)?p.interests.slice(0,3):[],verified:p.verified===true};
}
function ticState(g){
  return {id:g.id,players:g.profiles,board:g.board,turn:g.turn,status:g.status,winner:g.winner||''};
}
function ticBroadcast(g){
  for(let i=0;i<g.sids.length;i++){
    const payload={...ticState(g),mine:i},primary=g.sockets[i];
    if(primary?.connected)primary.emit('tic-state',payload);
    for(const s of sidSockets.get(g.sids[i])||[])if(s!==primary)s.emit('tic-state',payload);
  }
}
function removeTicQueued(socket){const i=ticQueue.indexOf(socket);if(i>=0)ticQueue.splice(i,1);}
function dropTic(socket,reason='left'){
  removeTicQueued(socket);
  const g=ticForSid(socket.data.sid);if(!g)return;
  ticGames.delete(g.id);
  for(let i=0;i<g.sids.length;i++)if(g.sids[i]!==socket.data.sid){g.sockets[i]?.emit('tic-ended',{reason});for(const s of sidSockets.get(g.sids[i])||[])if(s!==g.sockets[i])s.emit('tic-ended',{reason});}
}
const resumeIndex = new Map();    // resume token -> { room, side }
const blocks = new Map();         // sid -> Set(blocked sids)
const blockTimers = new Map();    // sid -> cleanup timer
const sidConn = new Map();        // sid -> live socket count
const sidSockets = new Map();     // sid -> Set(live sockets of that session)
const profileCache = new Map();   // sid -> { username, gender } while the session is online
const ipCount = new Map();        // ip -> live socket count
const banIp = new Map();          // ip  -> { exp, reason, grp, name } (24h temp ban)
const banSid = new Map();         // sid -> { exp, reason, grp, name } (24h temp ban)
const reports = new Map();        // report id -> cached report
const muteSid = new Map();        // sid -> mutedUntil (so a reload does not lift a spam mute)
const warnCount = new Map();      // sid -> number of admin warnings sent
const pendingWarn = new Map();    // sid -> warning waiting for the user to come back online
let guardLog = [];                // newest-last flood / link alerts for /admin (RAM only, capped)
const adminTokens = new Map();    // token -> expiresAt
const loginFails = new Map();     // ip -> { count, resetAt }
const inflight = new Set();       // pending webhook / flush requests
let broadcast = null;             // { id, text, at } active announcement
const stats = { peak: 0, totalRooms: 0, sessionRooms: 0, pendingRooms: 0, peakDirty: false };

// Pseudo room used so DM abuse can use the same flood / link guard and show up in /admin.
const DM_PSEUDO = { id: 'DM', dm: true, flags: { flood: 0, link: 0 }, buf: [], startedAt: 0, count: 0 };

/* ------------------------------ MongoDB (optional) ------------------------------ */
const DB_STORAGE_LIMIT_MB = Math.min(440, Math.max(50, Number(process.env.DB_MAX_MB) || 440));   // trigger prune before Atlas 500MB cap
const DB_STORAGE_TARGET_MB = Math.max(30, DB_STORAGE_LIMIT_MB - 50);              // prune down to ~390MB
const DB_PRUNE_INTERVAL_MS = 60 * 1000;
let mongo = null;
let mongoDb = null;
let col = null; // { users, follows, dms, chats, bans, stats } once connected
const dbStorage = { usedMb: 0, limitMb: 500, pruned: 0, lastCheck: 0 };

function dbReady() {
  return !!col;
}

function userMeta(s) {
  const prof = s && s.data ? s.data.profile : null;
  return {
    sid: s && s.data ? s.data.sid : '',
    username: prof ? prof.username : '',
    gender: prof ? prof.gender : '',
    ip: s && s.data ? s.data.ip || 'unknown' : 'unknown'
  };
}

async function connectDb() {
  if (!MONGODB_URI || !MongoClient || col) return;
  try {
    mongo = new MongoClient(MONGODB_URI, {
      serverSelectionTimeoutMS: 8000,
      socketTimeoutMS: 20000,
      maxPoolSize: 10
    });
    mongo.on('error', (e) => console.warn('[db] client error: ' + (e && e.message ? e.message : e)));
    await mongo.connect();
    const d = mongo.db(MONGODB_DB);
    mongoDb = d;
    const c = {
      cases:d.collection('moderation_cases'),actions:d.collection('admin_actions'),appeals:d.collection('appeals'),metrics:d.collection('daily_metrics'),visits:d.collection('daily_visitors'),
      users: d.collection('users'),
      follows: d.collection('follows'),
      dms: d.collection('dms'),
      supportMessages: d.collection('support_messages'),
      pushSubscriptions: d.collection('push_subscriptions'),
      dmImageAlerts: d.collection('dm_image_alerts'),
      chats: d.collection('chats'),
      bans: d.collection('bans'),
      stats: d.collection('stats')
    };
    // Drop old TTL index on dms.at if present so messages are retained until the 500MB storage limit is approached.
    const indexes = await c.dms.listIndexes().toArray().catch(e => {
      if (e.code === 26) return []; // collection not created yet
      throw e;
    });
    for (const index of indexes) {
      if (index.key.at && index.expireAfterSeconds != null) await c.dms.dropIndex(index.name);
    }
    await Promise.all([
      c.users.createIndex({recoveryHash:1},{sparse:true}),
      c.users.createIndex({devices:1},{sparse:true}),
      c.users.createIndex({ sid: 1 }, { unique: true }),
      c.users.createIndex({ unameLower: 1 }, { unique: true }),
      c.follows.createIndex({ from: 1, to: 1 }, { unique: true }),
      c.follows.createIndex({ to: 1 }),
      c.follows.createIndex({ from: 1, toKey: 1 }),
      c.dms.createIndex({ pair: 1, at: -1 }),
      c.dms.createIndex({ to: 1, seen: 1 }),
      c.dms.createIndex({ at: 1 }),
      c.supportMessages.createIndex({ sid: 1, at: -1 }),
      c.supportMessages.createIndex({ reportId: 1 }),
      c.supportMessages.createIndex({ at: 1 }, { expireAfterSeconds: 90 * 24 * 60 * 60 }),
      c.pushSubscriptions.createIndex({ endpoint: 1 }, { unique: true }),
      c.pushSubscriptions.createIndex({ sid: 1 }),
      c.dmImageAlerts.createIndex({ at: 1 }, { expireAfterSeconds: 90 * 24 * 60 * 60 }),
      c.chats.createIndex({ updatedAt: -1 }),
      c.chats.createIndex({ 'userA.sid': 1, updatedAt: -1 }),
      c.chats.createIndex({ 'userB.sid': 1, updatedAt: -1 }),
      c.chats.createIndex({ status: 1, updatedAt: 1 }),
      c.bans.createIndex({ expAt: 1 }, { expireAfterSeconds: 0 })
    ]);
    // Rooms only live in this process; close leftovers from an interrupted restart.
    await c.chats.updateMany({ status: 'active', _id: { $nin: Array.from(rooms.values(), r => r.dbId) } },
      { $set: { status: 'ended', endedAt: new Date(), endReason: 'server_restart' } });
    col = c;
    await initOps(c);
    await loadBansFromDb();
    await loadStatsFromDb();
    pruneStorageIfNeeded().catch(() => {});
    console.log('[db] MongoDB connected (' + MONGODB_DB + ')');
  } catch (e) {
    col = null;
    mongoDb = null;
    console.warn('[db] connection failed, retrying in ' + DB_RETRY_MS / 1000 + 's: ' + (e && e.message ? e.message : e));
    try {
      if (mongo) await mongo.close();
    } catch (e2) {
      /* ignore */
    }
    mongo = null;
    const t = setTimeout(connectDb, DB_RETRY_MS);
    if (t.unref) t.unref();
  }
}

// Automatically prune oldest ended chats & oldest DMs when MongoDB usage nears the 500MB Atlas limit.
let pruning = false;
async function pruneStorageIfNeeded() {
  if (!col || !mongoDb || pruning) return;
  pruning = true;
  try {
    const readMb = async () => {
      const st = await mongoDb.command({ dbStats: 1 });
      const bytes = (Number(st.dataSize) || 0) + (Number(st.indexSize) || 0);
      return Math.round((bytes / (1024 * 1024)) * 100) / 100;
    };
    let used = await readMb();
    dbStorage.usedMb = used;
    dbStorage.lastCheck = Date.now();
    if (used < DB_STORAGE_LIMIT_MB && !dbStorage.cleaning) return;
    dbStorage.cleaning = true;
    let deletedTotal = 0;
    // Merge chronological batches. Never delete a newer DM just because the oldest chat was removed.
    for (let round = 0; round < 24 && used > DB_STORAGE_TARGET_MB; round++) {
      const batch = 500;
      const oldest = (collection, match, field, kind) => collection.aggregate([
        { $match: match }, { $sort: { [field]: 1 } }, { $limit: batch },
        { $project: { date: '$' + field, bytes: { $bsonSize: '$$ROOT' }, kind: { $literal: kind } } }
      ]).toArray();
      const [chats, dms] = await Promise.all([
        oldest(col.chats, { status: 'ended' }, 'updatedAt', 'chat'), oldest(col.dms, {}, 'at', 'dm')
      ]);
      const rows = chats.concat(dms).sort((a, b) => a.date - b.date).slice(0, batch);
      if (!rows.length) break;
      const ids = { chat: [], dm: [] };
      let remaining = (used - DB_STORAGE_TARGET_MB) * 1024 * 1024;
      for (const row of rows) {
        ids[row.kind].push(row._id);
        remaining -= row.bytes;
        if (remaining <= 0) break;
      }
      if (ids.chat.length) deletedTotal += (await col.chats.deleteMany({ status: 'ended', _id: { $in: ids.chat } })).deletedCount;
      if (ids.dm.length) deletedTotal += (await col.dms.deleteMany({ _id: { $in: ids.dm } })).deletedCount;
      used = await readMb();
      dbStorage.usedMb = used;
    }
    dbStorage.cleaning = used > DB_STORAGE_TARGET_MB;
    if (deletedTotal > 0) {
      dbStorage.pruned += deletedTotal;
      console.log('[db] storage auto-prune removed ' + deletedTotal + ' oldest record(s); usage now ~' + used + ' MB');
    }
  } catch (e) {
    console.warn('[db] storage check/prune failed: ' + (e && e.message ? e.message : e));
  } finally {
    pruning = false;
  }
}

async function loadBansFromDb() {
  const docs = await col.bans.find({ expAt: { $gt: new Date() } }).toArray();
  const groups = new Map();
  docs.forEach((d) => {
    let e = groups.get(d.grp);
    if (!e) {
      e = { exp: d.expAt.getTime(), reason: d.reason || '', grp: d.grp, name: d.name || '' };
      groups.set(d.grp, e);
    }
    if (d.kind === 'sid') banSid.set(d.key, e);
    else if (d.kind === 'ip' && BAN_BY_IP) banIp.set(d.key, e);
  });
  if (docs.length) console.log('[db] restored ' + groups.size + ' active ban(s)');
}

async function loadStatsFromDb() {
  const doc = await col.stats.findOne({ _id: 'global' });
  if (doc) {
    stats.peak = Math.max(stats.peak, doc.peak || 0);
    stats.totalRooms = (doc.totalRooms || 0) + stats.sessionRooms;
  }
}

function flushStats() {
  if (!col || (!stats.pendingRooms && !stats.peakDirty)) return null;
  const add = stats.pendingRooms;
  stats.pendingRooms = 0;
  stats.peakDirty = false;
  return col.stats
    .updateOne({ _id: 'global' }, { $max: { peak: stats.peak }, $inc: { totalRooms: add } }, { upsert: true })
    .catch((e) => {
      stats.pendingRooms += add;
      stats.peakDirty = true;
      console.warn('[db] stats flush failed: ' + (e && e.message ? e.message : e));
    });
}

function notePeak() {
  const n = io.of('/').sockets.size;
  if (n > stats.peak) {
    stats.peak = n;
    stats.peakDirty = true;
  }
}

function persistBan(entry, sid, ip) {
  if (!col) return;
  const base = { grp: entry.grp, reason: entry.reason, name: entry.name, expAt: new Date(entry.exp), at: new Date() };
  const ops = [col.bans.updateOne({ _id: 'sid:' + sid }, { $set: Object.assign({ kind: 'sid', key: sid }, base) }, { upsert: true })];
  if (ip) ops.push(col.bans.updateOne({ _id: 'ip:' + ip }, { $set: Object.assign({ kind: 'ip', key: ip }, base) }, { upsert: true }));
  Promise.all(ops).catch((e) => console.warn('[db] ban save failed: ' + (e && e.message ? e.message : e)));
}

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
const PHONE_RE = /(?:\+?88[\s.,\-_/\\*|~:;()]*?)?0[\s.,\-_/\\*|~:;()]*1[\s.,\-_/\\*|~:;()]*[3-9](?:[\s.,\-_/\\*|~:;()]*\d){8}/g;
const NUMBER_WORDS = 'zero|oh|one|two|three|four|five|six|seven|eight|nine';
const NUMBER_WORD_MAP = { zero:'0', oh:'0', one:'1', two:'2', three:'3', four:'4', five:'5', six:'6', seven:'7', eight:'8', nine:'9' };
const NUMBER_SEQUENCE_RE = new RegExp('(?:\\b(?:' + NUMBER_WORDS + ')\\b|[0-9০-৯])(?:[\\s.,\\-_/\\\\*|~:;()]*?(?:\\b(?:' + NUMBER_WORDS + ')\\b|[0-9০-৯])){4,}', 'giu');
const NUMBER_WORD_RE = new RegExp('\\b(' + NUMBER_WORDS + ')\\b', 'gi');
const SOCIAL_HANDLE_RE = /(?:\b(?:instagram|insta|ig)\s*[:=]?\s*)?@[\p{L}\p{N}][\p{L}\p{N}._]{0,28}|\b[\p{L}\p{N}]+(?:_[\p{L}\p{N}]+)+\b/giu;
const SOCIAL_PREFIX_RE = /\b(?:instagram|insta|ig|facebook|fb|whatsapp|whats\s*app|wa|wp)\s*(?:[:=@]\s*|\s+)[\p{L}\p{N}][\p{L}\p{N}._-]{2,30}/giu;

// Strict "take it off-platform" detection: platform names, "send me your ID", "I'll send it as a photo".
const PLATFORM_SRC = '(?:\\b(?:face\\s*book|fb|insta(?:gram)?|ig|whats\\s*app|wa|telegram|tg|messenger|snap\\s*chat|imo|tik\\s*tok|discord|viber|twitter|linkedin|gmail)\\b|ফেস\\s*বুক|ফেইস\\s*বুক|ইন্সটা\\S*|ইনস্টা\\S*|ইনষ্টা\\S*|হোয়াটস\\s*\\S*|হোয়াটসঅ্যাপ|ওয়াটস\\S*|টেলিগ্রাম|মেসেঞ্জার|স্ন্যাপচ্যাট|ইমো|টিকটক|ডিসকর্ড)';
const PLATFORM_RE = new RegExp(PLATFORM_SRC + '(?:\\s*(?:id|আইডি|আই\\s*ডি|account|একাউন্ট|অ্যাকাউন্ট|profile|প্রোফাইল|link|লিংক|no|number|নাম্বার|নম্বর))?', 'giu');
const CONTACT_WORD_RE = /(?:\b(?:id|i\.d|userid|user\s*name|num(?:ber)?|nmbr|account)\b|আইডি|আই\s*ডি|ইউজারনেম|নাম্বার|নম্বর|নাম্বর|একাউন্ট|অ্যাকাউন্ট)/iu;
const ASK_VERB_RE = /(?:\b(?:den|dan|dao|daw|dibo|dibi|dis|dite|send|share|pathao|pathabo|pathai|pathacchi|pathachhi|pathiye|pathan|bolo|bolen|drop|dm)\b|দেন|দাও|দিন|দিবা|দিবি|দিতে|দে\b|পাঠা\S*|শেয়ার|বলেন|বলো|ড্রপ)/iu;
const IMG_HIDE_RE = /(?:ছবি|ছবিতে|পিক|ফটো|স্ক্রিনশট|\b(?:photo|pic|image|screenshot|chobi|chhobi|ss)\b)\s*(?:হিসে?বে|হিসাবে|দিয়ে|আকারে|\b(?:hisebe|hishebe|hisabe|diye|akare|akhane|e|te)\b)/giu;

function mask(m) {
  return '*'.repeat(m.length);
}

function digitsInSequence(value) {
  return value
    .replace(NUMBER_WORD_RE, (word) => NUMBER_WORD_MAP[word.toLowerCase()] || word)
    .replace(/[০-৯]/g, (digit) => String('০১২৩৪৫৬৭৮৯'.indexOf(digit)))
    .replace(/[^0-9]/g, '');
}

function findNumberSequence(text) {
  NUMBER_SEQUENCE_RE.lastIndex = 0;
  let match;
  while ((match = NUMBER_SEQUENCE_RE.exec(text))) {
    if (digitsInSequence(match[0]).length >= 5) return match[0];
  }
  return '';
}

function cleanText(t) {
  let clean = t
    .replace(/[\u0000-\u001F\u007F\u200B\uFEFF]/g, ' ')
    .replace(EMAIL_RE, '[removed]')
    .replace(URL_RE, '[link removed]')
    .replace(PHONE_RE, '[number removed]')
    .replace(latinRe, mask)
    .replace(banglaRe, mask);
  clean = clean.replace(NUMBER_SEQUENCE_RE, (sequence) =>
    digitsInSequence(sequence).length >= 5 ? '[number removed]' : sequence
  );
  return clean
    .replace(SOCIAL_PREFIX_RE, '[ID removed]')
    .replace(SOCIAL_HANDLE_RE, '[ID removed]')
    .replace(PLATFORM_RE, '[ID removed]')
    .replace(IMG_HIDE_RE, '[removed]');
}

// Link shorteners, IP grabbers and "move to another app" invites: the usual scam / doxxing bait.
const RISKY_RE = /(bit\.ly|tinyurl|cutt\.ly|is\.gd|rb\.gy|shorturl|t\.co\/|grabify|iplogger|2no\.co|t\.me\/|telegram\.me|wa\.me|discord\.gg|chat\.whatsapp)/i;

// Smart link guard: what a message tried to share before cleanText() strips it.
function inspectText(t) {
  const hit = (re) => {
    re.lastIndex = 0;
    const m = re.exec(t);
    re.lastIndex = 0;
    return m ? m[0] : '';
  };
  const mail = hit(EMAIL_RE);
  const url = hit(URL_RE);
  const phone = hit(PHONE_RE);
  const numberSequence = findNumberSequence(t);
  SOCIAL_PREFIX_RE.lastIndex = 0;
  SOCIAL_HANDLE_RE.lastIndex = 0;
  PLATFORM_RE.lastIndex = 0; IMG_HIDE_RE.lastIndex = 0;
  const intent = PLATFORM_RE.test(t) || IMG_HIDE_RE.test(t) || (CONTACT_WORD_RE.test(t) && ASK_VERB_RE.test(t));
  PLATFORM_RE.lastIndex = 0; IMG_HIDE_RE.lastIndex = 0;
  const social = SOCIAL_PREFIX_RE.test(t) || SOCIAL_HANDLE_RE.test(t) || intent;
  if (!mail && !url && !phone && !numberSequence && !social) return null;
  const sample = Array.from(url || (phone || numberSequence ? '[number removed]' : social ? cleanText(t).trim() : mail)).slice(0, GUARD_SAMPLE_MAX).join('');
  if (url && RISKY_RE.test(url)) return { detail: 'risky', sample };
  if (url) return { detail: 'link', sample };
  return { detail: social && !mail && !phone && !numberSequence ? 'social' : 'contact', sample };
}

function snippet(t) {
  const chars = Array.from(t);
  return chars.length > REPLY_SNIPPET_MAX ? chars.slice(0, REPLY_SNIPPET_MAX).join('') + '…' : t;
}

/* ------------------------------ Helpers ------------------------------ */
function getIp(socket) {
  const xff = socket.handshake.headers['x-forwarded-for'];
  if (typeof xff === 'string' && xff.length) return xff.split(',')[0].trim();
  return socket.handshake.address || 'unknown';
}

function sidConnect(sid, socket) {
  sidConn.set(sid, (sidConn.get(sid) || 0) + 1);
  if (!sidSockets.has(sid)) sidSockets.set(sid, new Set());
  sidSockets.get(sid).add(socket);
  const t = blockTimers.get(sid);
  if (t) {
    clearTimeout(t);
    blockTimers.delete(sid);
  }
}

function sidDisconnect(sid, socket) {
  const set = sidSockets.get(sid);
  if (set) {
    set.delete(socket);
    if (!set.size) sidSockets.delete(sid);
  }
  const c = (sidConn.get(sid) || 1) - 1;
  if (c > 0) {
    sidConn.set(sid, c);
    return;
  }
  sidConn.delete(sid);
  profileCache.delete(sid);
  if (blocks.has(sid)) {
    const t = setTimeout(() => {
      blocks.delete(sid);blockNames.delete(sid);
      blockTimers.delete(sid);
    }, BLOCK_TTL_MS);
    if (t.unref) t.unref();
    blockTimers.set(sid, t);
  }
}

// Sends an event to every open tab of one session. Returns how many sockets got it.
function emitToSid(sid, event, data, except) {
  const set = sidSockets.get(sid);
  if (!set) return 0;
  let n = 0;
  set.forEach((s) => {
    if (s === except) return;
    s.emit(event, data);
    n += 1;
  });
  return n;
}

function validPushEndpoint(value) {
  try {
    const u = new URL(value);
    if (u.protocol !== 'https:' || u.username || u.password || u.port) return false;
    const h = u.hostname.toLowerCase();
    return h === 'fcm.googleapis.com' || h.endsWith('.push.services.mozilla.com') ||
      h === 'web.push.apple.com' || h.endsWith('.push.apple.com') ||
      h.endsWith('.notify.windows.com');
  } catch (e) { return false; }
}

async function pushToSid(sid, payload) {
  if (!PUSH_ENABLED || !col || !sid) return;
  const subs = await col.pushSubscriptions.find({ sid }).toArray();
  await Promise.all(subs.map(async row => {
    try {
      await webPush.sendNotification(row.subscription, JSON.stringify(payload), { TTL: 24 * 60 * 60, urgency: 'high' });
    } catch (e) {
      if (e && (e.statusCode === 404 || e.statusCode === 410)) {
        await col.pushSubscriptions.deleteOne({ endpoint: row.endpoint }).catch(() => {});
      }
    }
  }));
}

function addBlock(blockerSid, blockedSid) {
  if (!blocks.has(blockerSid)) blocks.set(blockerSid, new Set());
  blocks.get(blockerSid).add(blockedSid);
}

function blockedSids(a, b) {
  const x = blocks.get(a);
  const y = blocks.get(b);
  return !!((x && x.has(b)) || (y && y.has(a)));
}

function isBlocked(a, b) {
  const set = blocks.get(a.data.sid);
  return !!(set && set.has(b.data.sid));
}

// Instant random matching: anyone can match anyone, except yourself and blocked users.
function canMatch(a, b) {
  return (
    a.id !== b.id &&
    a.data.sid !== b.data.sid &&
    !isBlocked(a, b) &&
    !isBlocked(b, a)
  );
}

function removeFromQueue(socket) {
  clearTimeout(socket.data.preferenceTimer);
  const i = queue.indexOf(socket);
  if (i !== -1) queue.splice(i, 1);
}

function partnerOf(socket) {
  const r = roomOf.get(socket.id);
  if (!r) return null;
  return r.side === 'A' ? r.room.b : r.room.a;
}

function otherSide(side) {
  return side === 'A' ? 'B' : 'A';
}

function partnerView(s) {
  const prof = s && s.data ? s.data.profile : null;
  return {
    gender: prof ? prof.gender : '',
    username: prof ? prof.username : '',
    guest: guestName(s.data.sid),
    verified:!!prof?.verified,voiceAllowed:s.data.prefs?.receive===true,avatar:prof?.avatar||0, bio:prof?.bio||'', mood:prof?.mood||'', interests:prof?.interests||[]
  };
}

// Deliver relationship changes only to the two participants of the same active room.
async function syncPartners(room) {
  if (!room || !rooms.has(room.id)) return;
  const { a, b } = room;
  const revision = room.revision = (room.revision || 0) + 1;
  a.emit('partner-profile', partnerView(b));
  b.emit('partner-profile', partnerView(a));
  if (!col || !a.data.profile || !b.data.profile) return;
  try {
    const left = a.data.sid, right = b.data.sid;
    const links = await col.follows.find({ $or: [{ from: left, to: right }, { from: right, to: left }] },
      { projection: { from: 1 } }).toArray();
    if (room.revision !== revision || rooms.get(room.id) !== room) return;
    const following = new Set(links.map(link => link.from));
    for (const [viewer, partner] of [[a, b], [b, a]]) {
      const mine = following.has(viewer.data.sid), theirs = following.has(partner.data.sid);
      viewer.emit('partner-follow', {
        username: partner.data.profile.username,
        state: mine ? (theirs ? 'mutual' : 'pending') : (theirs ? 'incoming' : 'none')
      });
    }
  } catch (err) { console.warn('[db] follow state unavailable'); }
}

function refreshPair(sid, other) {
  sidSockets.get(sid)?.forEach(s => {
    if (partnerOf(s)?.data.sid === other) syncPartners(roomOf.get(s.id).room);
  });
}

function iso(t) {
  return t ? new Date(t).toISOString() : null;
}

/* ------------------------------ Temp bans ------------------------------ */
// Returns { ms, reason } for the longest active ban (ms 0 = not banned). Expired entries are dropped.
function banRemaining(ip, sid) {
  const now = Date.now();
  let ms = 0;
  let reason = '';
  const a = banIp.get(ip);
  if (a) {
    if (a.exp > now) { ms = a.exp - now; reason = a.reason; }
    else banIp.delete(ip);
  }
  const b = banSid.get(sid);
  if (b) {
    if (b.exp > now) {
      if (b.exp - now >= ms) { ms = b.exp - now; reason = b.reason || reason; }
    } else banSid.delete(sid);
  }
  return { ms, reason };
}

function kickBanned(s, ms, reason) {
  s.data.banned = true; // socket.use() middleware below drops every further packet from it
  s.emit('banned', { ms, reason: reason || '' });
  const t = setTimeout(() => s.disconnect(true), 300);
  if (t.unref) t.unref();
}

function cleanReason(v) {
  let t = typeof v === 'string' ? v : '';
  t = t.replace(/[\u0000-\u001F\u007F\u200B\uFEFF]/g, ' ').trim();
  const chars = Array.from(t);
  return chars.length > BAN_REASON_MAX ? chars.slice(0, BAN_REASON_MAX).join('') : t;
}

// Active bans for the admin panel (one row per banned session).
function banList() {
  const now = Date.now();
  const out = [];
  banSid.forEach((e, sid) => {
    if (e.exp <= now) return;
    let ip = '';
    banIp.forEach((x, k) => {
      if (x === e) ip = k;
    });
    out.push({ sid, ip, name: e.name || '', reason: e.reason || '', ms: e.exp - now });
  });
  return out.sort((a, b) => b.ms - a.ms);
}

function pushBans() {
  adminNs.emit('bans', banList());
}

// 24h ban for a session (+ its IP when BAN_BY_IP is on). Ends its live chat and kicks every open tab.
function applyBan(sid, ip, reason, duration=BAN_MS, permanent=false) {
  const prof = profileCache.get(sid);
  const entry = {
    exp: permanent?forever:Date.now()+duration,
    reason,
    grp: crypto.randomBytes(6).toString('hex'),
    name: prof ? prof.username : ''
  };
  const useIp = BAN_BY_IP && ip && ip !== 'unknown' ? ip : '';
  if (useIp) banIp.set(useIp, entry);
  banSid.set(sid, entry);
  persistBan(entry, sid, useIp);
  io.of('/').sockets.forEach((s) => {
    if (s.data.sid !== sid) return;
    removeFromQueue(s);
    const r = roomOf.get(s.id);
    if (r) endRoom(r.room, 'banned', s); // partner gets "partner-left"
    kickBanned(s, duration, reason);
  });
  // A banned user who is mid-reconnect (grace period) still holds a seat: close that room too.
  rooms.forEach((room) => {
    if (room.a.data.sid === sid) endRoom(room, 'banned', room.a);
    else if (room.b.data.sid === sid) endRoom(room, 'banned', room.b);
  });
  pushBans();
}

// Lifts one ban (session + the IP entry created with it) from RAM and from the database.
function removeBan(sid) {
  const e = banSid.get(sid);
  if (!e) return false;
  banSid.delete(sid);
  banIp.forEach((x, k) => {
    if (x === e) banIp.delete(k);
  });
  muteSid.delete(sid);
  if (col) {
    col.bans.deleteMany({ grp: e.grp }).catch((err) => console.warn('[db] unban failed: ' + (err && err.message ? err.message : err)));
  }
  let touched = false;
  reports.forEach((rp) => {
    if (rp.reported.sid === sid && rp.banned) {
      rp.banned = false;persistCase(rp).catch(failOps);
      touched = true;
    }
  });
  if (touched) pushReports();
  pushBans();
  return true;
}

/* ------------------------------ Flood & link guard ------------------------------ */
function mutedUntil(socket) {
  return Math.max(socket.data.mutedUntil || 0, muteSid.get(socket.data.sid) || 0);
}

function muteFor(socket, ms) {
  const until = Date.now() + ms;
  socket.data.mutedUntil = until;
  muteSid.set(socket.data.sid, until);
}

// Flags a room for moderators. kind: 'flood' | 'link'. Repeats from the same user merge into one alert.
function guardFlag(room, side, kind, detail, sample, who, meta) {
  const now = Date.now();
  room.flags[kind] += 1;
  const last = guardLog[guardLog.length - 1];
  if (last && last.roomId === room.id && last.side === side && last.kind === kind && (!meta || last.pair === meta.pair) && now - last.at < GUARD_MERGE_MS) {
    last.n += 1;
    last.at = now;
    last.detail = detail;
    if (sample) last.sample = sample;
    if (meta) last.msgAt = meta.msgAt || now;
    adminNs.emit('guard', { entry: last, fresh: false });
    return;
  }
  const entry = { id: crypto.randomBytes(4).toString('hex'), roomId: room.id, side, kind, detail, sample: sample || '', at: now, n: 1 };
  if (meta) { entry.pair = meta.pair; entry.from = meta.from; entry.to = meta.to; entry.msgAt = meta.msgAt || now; }
  else if (who && who.data && who.data.profile) entry.from = who.data.profile.username;
  guardLog.push(entry);
  if (guardLog.length > GUARD_LOG_MAX) guardLog.shift();
  adminNs.emit('guard', { entry, fresh: true });
}

/* ------------------------------ Reports (RAM only) ------------------------------ */
// Connection facts of one chat participant, taken from the live socket session.
function sessionInfo(s, side) {
  return {
    side,
    socketId: s.id,
    sid: s.data.sid,
    username: s.data.profile ? s.data.profile.username : '',
    gender: s.data.profile ? s.data.profile.gender : '',
    ip: s.data.ip || 'unknown',
    xff: s.data.xff || '',
    ua: s.data.ua || '',
    joinedAt: s.data.joinedAt || null,
    connected: !!s.connected
  };
}

function cleanNote(v){
  const t=(typeof v==='string'?v:'').replace(/[\u0000-\u001F\u007F\u200B\uFEFF]/g,' ').replace(/ {2,}/g,' ').trim();
  return Array.from(t).slice(0,300).join('');
}
function createReport(room, reporterSide, category, note='') {
  const reportedSide = otherSide(reporterSide);
  const target = reportedSide === 'A' ? room.a : room.b;
  const reporter = reporterSide === 'A' ? room.a : room.b;
  const now = Date.now();
  const report = {
    id: crypto.randomBytes(5).toString('hex'),
    roomId: room.id,
    at: now,
    category, note, reporterSide,
    reporter: reporter ? sessionInfo(reporter, reporterSide) : null,
    reported: sessionInfo(target, reportedSide),
    roomStartedAt: room.startedAt,
    msgCount: room.count,
    messages: room.buf.slice(-REPORT_SNAPSHOT_MAX).map((m) => ({
      id: m.id,
      from: m.from,
      text: m.text,
      image: m.image || null,
      voice: m.voice || null,
      t: m.t,
      reply: m.reply ? { id: m.reply.id, text: m.reply.text, from: m.reply.from } : null
    })),
    reviewed: false,
    banned: false,
    banReason: '',
    warned: warnCount.get(target.data.sid) || 0
  };
  reports.set(report.id, report);
  while (reports.size > REPORTS_MAX) reports.delete(reports.keys().next().value);
  return report;
}

function reportList() {
  return Array.from(reports.values()).reverse(); // newest first
}

function pushReports() {
  adminNs.emit('reports', reportList());
}

async function getSupportThreads() {
  if (!col) return [];
  const rows = await col.supportMessages.aggregate([
    { $sort: { at: -1 } },
    { $group: {
      _id: '$sid',
      last: { $first: '$$ROOT' },
      count: { $sum: 1 },
      unread: { $sum: { $cond: [{ $and: [{ $eq: ['$from', 'user'] }, { $ne: ['$seen', true] }] }, 1, 0] } }
    } },
    { $sort: { 'last.at': -1 } },
    { $limit: 100 }
  ]).toArray();
  const sids = rows.map(r => r._id);
  const users = await col.users.find({ sid: { $in: sids } }, { projection: { sid: 1, username: 1 } }).toArray();
  const names = new Map(users.map(u => [u.sid, u.username || '']));
  return rows.map(r => ({
    sid: r._id, username: names.get(r._id) || r.last.username || '',
    lastText: r.last.text || '', lastAt: r.last.at ? r.last.at.getTime() : 0,
    count: r.count || 0, unread: r.unread || 0
  }));
}

/* ------------------------------ Chat archive (optional) ------------------------------ */
// Fire-and-forget POST of the finished room's transcript to a Google Apps Script web app.
// Never awaited by chat logic and wrapped in try/catch, so it can never break or crash the server.
function archiveRoom(room, reason) {
  try {
    if (!SHEET_WEBHOOK_URL || room.archived) return;
    room.archived = true;
    if (!room.log || !room.log.length) return;
    if (SHEET_ONLY_REPORTED && room.reports.size === 0 && reason !== 'banned') return;
    if (typeof fetch !== 'function') return;

    const now = Date.now();
    const payload = {
      secret: SHEET_WEBHOOK_SECRET || undefined,
      roomId: room.id,
      timestamp: new Date(now).toISOString(),
      startedAt: new Date(room.startedAt).toISOString(),
      durationSec: Math.round((now - room.startedAt) / 1000),
      endReason: reason,
      reported: room.reports.size > 0,
      messageCount: room.count,
      truncated: room.count > room.log.length,
      messages: room.log.map((m) => ({
        n: m.id,
        from: m.from,
        t: new Date(m.t).toISOString(),
        text: m.text,
        replyTo: m.reply ? m.reply.id : null
      }))
    };

    const p = fetch(SHEET_WEBHOOK_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      redirect: 'follow',
      signal: AbortSignal.timeout(ARCHIVE_TIMEOUT_MS)
    })
      .then((res) => res.text().catch(() => ''))
      .catch((e) => {
        console.warn('[archive] webhook failed: ' + (e && e.message ? e.message : e));
      })
      .finally(() => inflight.delete(p));
    inflight.add(p);
  } catch (e) {
    /* archive must never crash the server */
  }
}

/* ------------------------------ Rooms ------------------------------ */
function newToken() {
  return crypto.randomBytes(12).toString('hex');
}

// Preserve insert, message and end order even when the connection pool is busy.
function chatStore(room) {
  function enqueueWrite(write) {
    const task = (room.pendingWrite || Promise.resolve()).then(write);
    room.pendingWrite = task.catch(() => {});
    inflight.add(task);
    room.pendingWrite.then(() => inflight.delete(task));
    return task;
  }
  return {
    insertOne: doc => enqueueWrite(() => col.chats.insertOne(doc)),
    updateOne: (filter, change, options) => enqueueWrite(() => col.chats.updateOne(filter, change, options))
  };
}

function createRoom(a, b) {
  a.data.previous=b.data.sid;b.data.previous=a.data.sid;
  let id;
  do {
    id = crypto.randomBytes(3).toString('hex').toUpperCase();
  } while (rooms.has(id));
  const tokens = { A: newToken(), B: newToken() };
  const startedAt = Date.now();
  const dbId = id + '_' + startedAt;
  const room = {
    id,
    dbId,
    a,
    b,
    startedAt,
    count: 0,
    buf: [],
    log: [],                     // archive transcript (only filled when SHEET_WEBHOOK_URL is set)
    archived: false,
    reports: new Set(),          // sides that reported this room
    seen: { A: 0, B: 0 },        // highest message id each side has seen (read receipts, RAM only)
    flags: { flood: 0, link: 0 }, // flood / link guard hits in this room
    away: { A: null, B: null },  // grace timers while a side is disconnected
    tokens
  };
  tallyMatch(room);rooms.set(id, room);
  roomOf.set(a.id, { room, side: 'A' });
  roomOf.set(b.id, { room, side: 'B' });
  resumeIndex.set(tokens.A, { room, side: 'A' });
  resumeIndex.set(tokens.B, { room, side: 'B' });
  stats.totalRooms += 1;
  stats.sessionRooms += 1;
  stats.pendingRooms += 1;
  if (col) {
    chatStore(room)
      .insertOne({
        _id: dbId,
        roomId: id,
        type: 'random',
        status: 'active',
        startedAt: new Date(startedAt),
        endedAt: null,
        endReason: '',
        userA: userMeta(a),
        userB: userMeta(b),
        count: 0,
        reported: false,
        flags: { flood: 0, link: 0 },
        messages: [],
        updatedAt: new Date(startedAt)
      })
      .catch((e) => console.warn('[db] chat create failed: ' + (e && e.message ? e.message : e)));
  }
  a.data.canRate=b.data.canRate=false;
  a.emit('matched', { startedAt,rt: tokens.A, partner: partnerView(b) });
  b.emit('matched', { startedAt,rt: tokens.B, partner: partnerView(a) });
  syncPartners(room);
}

function endRoom(room, reason, initiator) {
  if (!rooms.has(room.id)) return;
  metric('ended');metric('duration',Date.now()-room.startedAt);if(room.count>0)metric('started');if(reason==='next'&&Date.now()-room.startedAt<15000)metric('skips');
  rooms.delete(room.id);
  roomOf.delete(room.a.id);
  roomOf.delete(room.b.id);
  archiveRoom(room, reason); // non-blocking; builds its payload before the buffers are cleared below
  if (col && room.dbId) {
    const now = new Date();
    chatStore(room)
      .updateOne(
        { _id: room.dbId },
        {
          $set: {
            status: 'ended',
            endedAt: now,
            endReason: reason || 'left',
            reported: room.reports.size > 0,
            flags: { flood: room.flags.flood, link: room.flags.link },
            userA: userMeta(room.a),
            userB: userMeta(room.b),
            count: room.count,
            updatedAt: now
          }
        }
      )
      .catch((e) => console.warn('[db] chat end update failed: ' + (e && e.message ? e.message : e)));
  }
  ['A', 'B'].forEach((sd) => {
    if (room.away[sd]) {
      clearTimeout(room.away[sd]);
      room.away[sd] = null;
    }
    resumeIndex.delete(room.tokens[sd]);
  });
  [room.a, room.b].forEach((s) => {
    if (s === initiator) return;
    s.data.canRate=true;
    if (reason === 'admin') s.emit('admin-ended');
    else s.emit('partner-left', { reason }); // reason: left | timeout | banned
  });
  adminNs.to('watch:' + room.id).emit('room-ended', { roomId: room.id, reason });
  room.buf = [];
  room.log = [];
}

function endChat(socket) {
  removeFromQueue(socket);
  const r = roomOf.get(socket.id);
  if (r) endRoom(r.room, 'left', socket);
}

// One side dropped (network / screen lock): keep the room alive for GRACE_MS.
function startGrace(socket, r) {
  const { room, side } = r;
  if (room.away[side]) return;
  room.away[side] = setTimeout(() => {
    room.away[side] = null;
    endRoom(room, 'timeout', null);
  }, controls.grace*1000);
  const partner = side === 'A' ? room.b : room.a;
  partner.emit('partner-away', { ms: controls.grace*1000 });
}

// A returning user takes over their old seat in the room.
function resumeRoom(socket, ref) {
  const { room, side } = ref;
  const other = otherSide(side);
  const old = side === 'A' ? room.a : room.b;
  const partner = side === 'A' ? room.b : room.a;

  if (room.away[side]) {
    clearTimeout(room.away[side]);
    room.away[side] = null;
  }
  if (old && old.id !== socket.id) {
    roomOf.delete(old.id);
    old.data.superseded = true; // its disconnect handler must not end the room
    old.disconnect(true);
  }
  if (side === 'A') room.a = socket;
  else room.b = socket;
  roomOf.set(socket.id, { room, side });
  socket.data.agreed = true;

  socket.emit('resumed', {
    startedAt:room.startedAt,
    count: room.count,
    seen: room.seen[other],
    partnerAway: !!room.away[other],
    partner: partnerView(partner),
    buf: room.buf.map((m) => ({
      id: m.id,
      mine: m.from === side,deleted:m.deleted,edited:m.edited,
      text: m.text,
      image: m.image || null,
      voice: m.voice || null,
      t: m.t,
      reply: m.reply ? { id: m.reply.id, text: m.reply.text, mine: m.reply.from === side } : null
    }))
  });
  partner.emit('partner-back');
  syncPartners(room);
}

function enqueue(socket, fallback=false) {
  if (roomOf.has(socket.id)) return;
  if(!controls.random||controls.maintenance)return socket.emit('paused');
  if(!fallback)socket.data.searchAt=Date.now();
  removeFromQueue(socket);
  // Prefer shared interests among available people, retaining queue order for ties.
  let idx=-1, best=-1;
  queue.forEach((q,i)=>{
    if(!q.connected || !canMatch(socket,q))return;
    const repeat=socket.data.previous===q.data.sid||q.data.previous===socket.data.sid;
    const common=affinity(socket,q)+features.score(socket.data.prefs,q.data.prefs);
    const age=Date.now()-q.data.queuedAt;
    // Give a preference match a brief chance, then relax it without stranding users.
    if(!fallback && age<3200 && (repeat||(!common&&(hasPreferences(socket)||hasPreferences(q)))))return;
    const score=(repeat?0:1+common)+Math.floor(age/15000);
    if(score>best){idx=i;best=score;}
  });
  if (idx !== -1) {
    const other = queue.splice(idx, 1)[0];
    clearTimeout(other.data.preferenceTimer);
    createRoom(socket, other);
  } else {
    if(!fallback)socket.data.queuedAt=Date.now();
    if(!fallback)socket.data.preferenceTimer=setTimeout(()=>{
      if(socket.connected && queue.includes(socket))enqueue(socket,true);
    },3250);
    queue.push(socket);
    socket.emit('waiting');
  }
}

// Community features. Publish only explicitly selected profile fields.
function profileFields(p = {}) {
  return {
    username:p.username, gender:p.gender, verified:p.verified===true,
    avatar:Number.isInteger(p.avatar) && p.avatar>=0 && p.avatar<30 ? p.avatar : 0,
    bio:typeof p.bio==='string' ? p.bio.trim().slice(0,80) : '',
    mood:['chat','friends','study','listen'].includes(p.mood) ? p.mood : '',
    interests:Array.isArray(p.interests) ? [...new Set(p.interests.filter(k=>['music','books','film','sport','campus','games'].includes(k)))].slice(0,3) : [],
    invisible:p.invisible===true
  };
}
function hasPreferences(s){return s.data.prefs?.dept||s.data.prefs?.batch||s.data.prefs?.mode|| controls.moods&&s.data.profile?.mood || controls.interests&&s.data.profile?.interests?.length;}
function affinity(a,b) {
  const x=a.data.profile, y=b.data.profile;
  if(!x || !y) return 0;
  return (controls.moods && x.mood && x.mood===y.mood ? 2 : 0) + (controls.interests&&x.interests||[]).filter(k=>y.interests?.includes(k)).length;
}
const ratings=[0,0,0,0];
const blockNames=new Map();
const reportTypes=['abuse','sexual','spam','fraud','other'];
function blockRows(sid){
  return [...(blocks.get(sid)||[])].map(target=>({id:sha(sid+':'+target).toString('hex'),name:blockNames.get(sid)?.get(target)||''}));
}
function rememberBlock(sid,target,name){
  addBlock(sid,target);
  if(!blockNames.has(sid)) blockNames.set(sid,new Map());
  blockNames.get(sid).set(target,name);
}
function communityUser(socket){
  const sid=socket.data.sid;
  socket.data.communityTimes=[];
  function command(event,fn){
    socket.on(event,async(p,ack)=>{
      if(typeof ack!=='function')return;
      if(!windowAllowed(socket,'communityTimes',60000,50))return ack({ok:false});
      try{ack(await fn(p||{}));}catch{ack({ok:false});}
    });
  }
  socket.data.recoveryTimes=[];
  command('recovery',async p=>{
    if(!windowAllowed(socket,'recoveryTimes',60000,4)||roomOf.has(socket.id)||queue.includes(socket))return {ok:false};
    return features.recover(col?.users,sid,socket.data.profile,p);
  });
  command('preferences',async p=>{socket.data.prefs=features.preferences(p);syncPartners(roomOf.get(socket.id)?.room);return {ok:true};});
  command('recording',async p=>{
    if(!controls.voice)return {ok:false};
    if(p.scope==='room'){
      const room=roomOf.get(socket.id)?.room,peer=partnerOf(socket);
      if(room?.startedAt!==p.started||!features.canTalk(socket,peer,room))return {ok:false};
      peer.emit('recording',{on:!!p.on,started:room.startedAt});
    }else{
      const peer=controls.dm&&await resolveFriend(sid,p.username);
      if(!peer||!socket.data.profile||blockedSids(sid,peer.sid))return {ok:false};
      emitToSid(peer.sid,'recording',{with:socket.data.profile.username,on:!!p.on});
    }return {ok:true};
  });
  command('dm-tools',async p=>{
    const me=socket.data.profile,friend=me&&col&&await resolveFriend(sid,p.username);
    if(!friend||blockedSids(sid,friend.sid))return {ok:false};
    const target=friend.sid,pair=pairKey(sid,target);
    if(p.op==='block'){
      await col.users.updateOne({sid},{$addToSet:{blocked:{target,name:friend.username}}});
      rememberBlock(sid,target,friend.username);
      for(const s of sidSockets.get(sid)||[])if(partnerOf(s)?.data.sid===target)endChat(s);
      await col.follows.deleteMany({$or:[{from:sid,to:target},{from:target,to:sid}]});
      for(const id of [sid,target])emitToSid(id,'social-changed',{});
      return {ok:true};
    }
    if(!controls.dm)return {ok:false};
    if(p.op==='search'){
      const term=typeof p.text==='string'?p.text.trim().slice(0,80):'';if(!term)return {ok:false};
      const docs=await col.dms.find({pair,text:{$regex:term.replace(/[.*+?^${}()|[\]\\]/g,'\\$&'),$options:'i'}},{projection:{text:1,at:1,from:1}}).sort({at:-1}).limit(40).toArray();
      return {ok:true,items:docs.map(m=>({mine:m.from===sid,text:m.text,at:m.at}))};
    }
    if(typeof p.id!=='string'||!/^[0-9a-f]{24}$/.test(p.id))return {ok:false};
    const _id=new ObjectId(p.id);
    if(p.op==='report'){
      if(!windowAllowed(socket,'reportTimes',REPORT_WINDOW_MS,REPORT_MAX_IN_WINDOW))return {ok:false};
      const m=await col.dms.findOne({_id,pair,from:target});if(!m)return {ok:false};
      const b=sidSockets.get(target)?.values().next().value||{data:{sid:target,profile:friend}};
      const report=createReport({id:'DM',a:socket,b,startedAt:+m.at,count:1,buf:[{...m,id:p.id,from:'B',t:+m.at}]},'A',reportTypes.includes(p.category)?p.category:'other',cleanNote(p.note));
      report.focus=p.id;if(!b.connected)report.reported.ip='';
      try{await persistCase(report);}catch(e){reports.delete(report.id);throw e;}pushReports();return {ok:true};
    }
    const text=features.editText(p,cleanText,inspectText,controls.length);
    if(!text||Date.now()<mutedUntil(socket))return {ok:false};
    const query={_id,pair,from:sid,deleted:{$ne:true}};
    if(p.op==='edit')Object.assign(query,{at:{$gt:new Date(Date.now()-300000)},text:{$ne:''}});
    const deleted=p.op==='delete';
    const result=await col.dms.updateOne(query,deleted?{$set:{text,deleted},$unset:{voice:'',image:'',reactions:''}}:{$set:{text,edited:true}});
    if(!result.matchedCount)return {ok:false};
    for(const [id,name] of [[sid,friend.username],[target,me.username]])emitToSid(id,'dm-change',{with:name,id:p.id,text,deleted});
    return {ok:true};
  });
  command('room-change',async p=>{
    const r=roomOf.get(socket.id),room=r?.room;
    if(!room||room.startedAt!==p.started||Date.now()<mutedUntil(socket))return {ok:false};
    const m=room.buf.find(x=>x.id===p.id&&x.from===r.side&&!x.deleted);
    const text=features.editText(p,cleanText,inspectText,controls.length);
    if(!m||!text||(p.op==='edit'&&(m.voice||Date.now()-m.t>300000)))return {ok:false};
    const deleted=p.op==='delete';Object.assign(m,{text,deleted,edited:!deleted});if(deleted)delete m.voice;
    for(const x of room.buf)if(x.reply?.id===m.id)x.reply.text=snippet(text);
    if(col){
      chatStore(room).updateOne({_id:room.dbId,'messages.id':m.id},{$set:{'messages.$':{...m}}}).catch(failOps);
      chatStore(room).updateOne({_id:room.dbId},{$set:{'messages.$[quote].reply.text':snippet(text)}},{arrayFilters:[{'quote.reply.id':m.id}]}).catch(failOps);
    }
    for(const peer of [room.a,room.b])peer.emit('room-change',{started:p.started,id:m.id,text,deleted});
    return {ok:true};
  });
  command('blocked-list',async()=>({ok:true,items:blockRows(sid)}));
  command('unblock-user',async p=>{
    const target=[...(blocks.get(sid)||[])].find(k=>sha(sid+':'+k).toString('hex')===p.id);
    if(!target)return {ok:false};
    if(col)await col.users.updateOne({sid},{$pull:{blocked:{target}}});
    blocks.get(sid).delete(target);blockNames.get(sid)?.delete(target);return {ok:true};
  });
  command('privacy-mode',async p=>{
    const profile=socket.data.profile;
    if(!profile)return {ok:false};
    const invisible=p.hidden===true;
    if(col)await col.users.updateOne({sid},{$set:{invisible}});
    setProfile(socket,{...profile,invisible});return {ok:true};
  });
  command('rate-chat',async p=>{
    if(!socket.data.canRate||![1,2,3,4].includes(p.value))return {ok:false};
    socket.data.canRate=false;ratings[p.value-1]++;metric('rating'+p.value);adminNs.emit('chat-ratings',ratings);return {ok:true};
  });
  command('delete-account',async p=>{
    if(!socket.data.profile || p.confirm!==true || [...(sidSockets.get(sid)||[])].some(s=>roomOf.has(s.id)))return {ok:false};
    if(col){
      const pair={$or:[{from:sid},{to:sid}]};
      await Promise.all([col.follows.deleteMany(pair),col.dms.deleteMany(pair),col.pushSubscriptions.deleteMany({sid})]);
      await col.users.deleteOne({sid});
    }
    profileCache.delete(sid);blocks.delete(sid);blockNames.delete(sid);
    for(const s of sidSockets.get(sid)||[]){removeFromQueue(s);s.data.profile=null;if(s!==socket)s.emit('profile-deleted');}
    return {ok:true};
  });
  socket.on('received',id=>{
    const r=roomOf.get(socket.id);
    if(r && r.room.buf.some(m=>m.id===id&&m.from!==r.side) && id>(r.delivered||0)){
      r.delivered=id;partnerOf(socket)?.emit('delivered',id);
    }
  });
}

// When REQUIRE_PROFILE=1 nobody enters the random queue without a username + gender.
function profileOk(socket) {
  if (!REQUIRE_PROFILE || socket.data.profile) return true;
  socket.emit('need-profile');
  return false;
}

function windowAllowed(socket, key, windowMs, max) {
  const now = Date.now();
  socket.data[key] = socket.data[key].filter((t) => now - t < windowMs);
  if (socket.data[key].length >= max) return false;
  socket.data[key].push(now);
  return true;
}

// Returns null (ok), 'rate', 'muted' or 'muted_now' (this message triggered the mute).
function checkMsgRate(socket) {
  const now = Date.now();
  if (now < mutedUntil(socket)) return 'muted';
  socket.data.msgTimes = socket.data.msgTimes.filter((t) => now - t < MSG_WINDOW_MS);
  if (socket.data.msgTimes.length >= MSG_MAX_IN_WINDOW) {
    socket.data.strikes += 1;
    if (socket.data.strikes >= STRIKES_BEFORE_MUTE) {
      muteFor(socket, MUTE_MS);
      socket.data.strikes = 0;
      return 'muted_now';
    }
    return 'rate';
  }
  socket.data.msgTimes.push(now);
  return null;
}

function snapshot() {
  const now = Date.now();
  const list = Array.from(rooms.values())
    .map((r) => ({
      id: r.id,
      dbId: r.dbId,
      age: now - r.startedAt,
      count: r.count,
      reports: r.reports.size,
      reported: r.reports.size > 0,
      flood: r.flags.flood,
      link: r.flags.link,
      away: !!(r.away.A || r.away.B),
      userA: userMeta(r.a),
      userB: userMeta(r.b)
    }))
    .sort((x, y) => y.age - x.age);
  return {
    online: sidSockets.size,
    activity: activityCounts(),
    identified: profileCache.size,
    rooms: rooms.size,
    waiting: queue.length,
    peak: stats.peak,
    totalRooms: stats.totalRooms,
    sessionRooms: stats.sessionRooms,
    banned: banSid.size,
    reportsOpen: Array.from(reports.values()).filter((x) => !x.reviewed).length,
    db: dbReady(),
    dbUsageMb: dbStorage.lastCheck ? dbStorage.usedMb : null,
    dbTriggerMb: DB_STORAGE_LIMIT_MB,
    dbTargetMb: DB_STORAGE_TARGET_MB,
    dbLimitMb: dbStorage.limitMb,
    broadcast: broadcast ? { text: broadcast.text, at: broadcast.at } : null,
    list
  };
}

function activityCounts() {
  const n = { room: 0, wait: 0, dm: 0, sup: 0, idle: 0 };
  sidSockets.forEach((socks) => {
    let room = false, wait = false, dm = '';
    socks.forEach((s) => {
      if (roomOf.has(s.id)) room = true;
      else if (queue.includes(s)) wait = true;
      if (s.data && s.data.dmWith && !dm) dm = s.data.dmWith;
    });
    if (room) n.room++; else if (wait) n.wait++; else if (dm === '__support__') n.sup++; else if (dm) n.dm++; else n.idle++;
  });
  return n;
}

/* ------------------------------ Profiles, follow & DM ------------------------------ */
function validUsername(v) {
  if (typeof v !== 'string') return '';
  const t = v.normalize('NFC').trim();
  return USERNAME_RE.test(t) ? t : '';
}

// Usernames may contain "_" and digits (e.g. ru_owl24), so they skip the chat-text ID / number masking.
// Only profanity and link / phone lookalikes are refused.
function usernameAllowed(name) {
  // "_" counts as a word character, so check each part of the name separately too.
  for (const part of [name, ...name.split(/[_.]+/)]) {
    if (part.replace(latinRe, mask).replace(banglaRe, mask) !== part) return false;
  }
  return !hitsPattern(URL_RE, name) && !hitsPattern(PHONE_RE, name);
}
function hitsPattern(re, text) {
  re.lastIndex = 0;
  const found = re.test(text);
  re.lastIndex = 0;
  return found;
}

function nameKey(v) {
  return typeof v === 'string' ? v.normalize('NFC').trim().toLowerCase() : '';
}

function usernameTakenLive(key, exceptSid) {
  let taken = false;
  profileCache.forEach((p, sid) => {
    if (sid !== exceptSid && p.username.toLowerCase() === key) taken = true;
  });
  return taken;
}

function setProfile(socket, prof) {
  if (socket.connected) profileCache.set(socket.data.sid, prof);
  const set = sidSockets.get(socket.data.sid);
  if (set) set.forEach((s) => { s.data.profile = prof; });
  socket.data.profile = prof;
  emitToSid(socket.data.sid, 'profile', prof);
  if (set) set.forEach(s => syncPartners(roomOf.get(s.id)?.room));
}

async function loadProfile(socket) {
  try {
    if (!col) return;
    const doc = await col.users.findOne({ sid: socket.data.sid });
    if (!doc || !socket.connected) return;
    for(const row of doc.blocked||[]) rememberBlock(doc.sid,row.target,row.name);
    setProfile(socket, profileFields(doc));
  } catch (e) {
    console.warn('[db] profile load failed: ' + (e && e.message ? e.message : e));
  }
}

// A friend = both sides follow each other. Returns { sid, username, gender } or null.
async function resolveFriend(mySid, uname) {
  const key = nameKey(uname);
  if (!key || !col) return null;
  const f = await col.follows.findOne({ from: mySid, toKey: key });
  if (!f) return null;
  const back = await col.follows.findOne({ from: f.to, to: mySid }, { projection: { _id: 1 } });
  if (!back) return null;
  return { sid: f.to, username: f.toName, gender: f.toGender };
}

// What one side of a DM sees as reactions on a message: { me, them }.
function rxView(doc, viewerSid) {
  const mine = doc.from === viewerSid;
  return { me: (mine ? doc.reactFrom : doc.reactTo) || '', them: (mine ? doc.reactTo : doc.reactFrom) || '' };
}

function pairKey(a, b) {
  return a < b ? a + '|' + b : b + '|' + a;
}

/* ------------------------------ Admin auth ------------------------------ */
function sha(s) {
  return crypto.createHash('sha256').update(String(s)).digest();
}
function safeEqual(a, b) {
  return crypto.timingSafeEqual(sha(a), sha(b));
}
// Operations console: the dashboard uses Dhaka calendar days, never message text.
const flags={random:true,follow:true,dm:true,reactions:true,images:false,voice:true,edit:true,moods:true,interests:true,signup:true,maintenance:false};
const limits={length:[20,1000],grace:[5,60],friends:[1,300],rename:[0,365]};
const copyKeys=['description','rules','privacy','terms','search','questions'];
const defaults={...flags,length:1000,grace:12,friends:300,rename:0,theme:'dark',lang:'bn',brand:'',logo:'',color:'',credit:'',facebook:'',revision:0};
for(const key of copyKeys)for(const lang of ['bn','en'])defaults[key+lang]='';
let controls={...defaults}, scheduled=null, shown='', staff={}, opsErrors=0;
const dayMs=86400000, localDay=t=>new Date(t+21600000).toISOString().slice(0,10);
const appealDone=new Map(), days=new Map(), activity=[], appeals=new Map(), identities=new Map(), renameTime=new Map();
const forever=253402300799000;
function failOps(){opsErrors++;}
function metric(key,n=1){
  const date=localDay(Date.now());let d=days.get(date);
  if(!d){d={date};days.set(date,d);while(days.size>32)days.delete(days.keys().next().value);}
  d[key]=(d[key]||0)+n;
  if(col)col.metrics.updateOne({_id:date},{$inc:{[key]:n}},{upsert:true}).catch(failOps);
}
const dailyVisitors=new Map();
function visit(sid){
  const day=localDay(Date.now()), id=sha(sid).toString('hex');
  if(dailyVisitors.get(id)===day)return;
  const known=dailyVisitors.has(id);dailyVisitors.set(id,day);
  if(dailyVisitors.size>50000)dailyVisitors.delete(dailyVisitors.keys().next().value);
  if(col)col.visits.updateOne({_id:id},{$setOnInsert:{first:day},$addToSet:{dates:day}},{upsert:true}).catch(failOps);
  else metric(known?'returning':'newUsers');
}
function tallyMatch(room){
  metric('matches');metric('hour'+new Date(Date.now()+21600000).getUTCHours());
  for(const s of [room.a,room.b]){
    metric('wait',Math.max(0,Date.now()-(s.data.searchAt||Date.now())));visit(s.data.sid);
    const p=s.data.profile;if(p?.mood)metric('mood_'+p.mood);
    for(const k of p?.interests||[])metric('topic_'+k);
  }
}
async function socialStats(){
  const live={online:io.of('/').sockets.size,rooms:rooms.size,waiting:queue.length};
  if(!col)return {live,db:false};
  const since=new Date(Date.now()-864e5);
  const [users,follows,dms,dm24,img24,voice24,react24,support,pushSubs]=await Promise.all([
    col.users.estimatedDocumentCount(),col.follows.estimatedDocumentCount(),col.dms.estimatedDocumentCount(),
    col.dms.countDocuments({at:{$gte:since}}),col.dms.countDocuments({at:{$gte:since},'image.url':{$exists:true}}),
    col.dms.countDocuments({at:{$gte:since},'voice.url':{$exists:true}}),
    col.dms.countDocuments({at:{$gte:since},$or:[{reactFrom:{$exists:true}},{reactTo:{$exists:true}}]}),
    col.supportMessages.countDocuments({from:{$ne:'admin'},seen:false}).catch(()=>0),
    col.pushSubscriptions.estimatedDocumentCount().catch(()=>0)
  ]);
  return {live,db:true,users,follows,dms,dm24,img24,voice24,react24,support,pushSubs};
}
async function analytics(period){
  const now=Date.now(),end=localDay(now-(period==='yesterday'?dayMs:0));
  const start=localDay(now-({yesterday:1,week:6,month:29}[period]||0)*dayMs);
  const range={$gte:start,$lte:end};
  const rows=col?await col.metrics.find({_id:range}).toArray():[...days.values()].filter(d=>d.date>=start&&d.date<=end);
  const sums={};for(const d of rows)for(const [k,n] of Object.entries(d))if(typeof n==='number')sums[k]=(sums[k]||0)+n;
  if(col){const query={dates:{$elemMatch:range}};
    const [users,fresh]=await Promise.all([col.visits.countDocuments(query),col.visits.countDocuments({...query,first:range})]);
    if(users||rows.length){sums.newUsers=fresh;sums.returning=users-fresh;}
  }
  if(col){const since=localDay(Date.parse(start)-({week:7,month:30}[period]||1)*dayMs);
    const prev=await col.visits.countDocuments({first:{$gte:since,$lt:start}});
    sums.previousNew=prev;sums.netNewChange=(sums.newUsers||0)-prev;}
  return {start,end,sums,persistent:!!col};
}
function audit(socket,action,target='',detail=''){
  const entry={at:Date.now(),actor:socket.data.actor,role:socket.data.role,action,target,detail};
  activity.unshift(entry);if(activity.length>500)activity.pop();
  if(col)col.actions.insertOne({...entry}).catch(failOps);
}
function persistCase(r){
  if(!col)return Promise.resolve();
  const {_id,...data}=r;
  return col.cases.replaceOne({_id:r.id},data,{upsert:true});
}
async function initOps(db){
  await Promise.all([db.actions.createIndex({at:-1}),db.actions.createIndex({target:1,at:-1}),db.cases.createIndex({at:-1}),db.visits.createIndex({dates:1})]);
  const [cfg,roster,notice,items,review]=await Promise.all([db.stats.findOne({_id:'site'}),db.stats.findOne({_id:'staff'}),db.stats.findOne({_id:'notice'}),db.cases.find().sort({at:-1}).limit(100).toArray(),db.appeals.find({status:'pending'}).toArray()]);
  controls={...defaults,...cfg?.value};staff=roster?.value||{};scheduled=notice?.value||null;
  for(const r of items.reverse())reports.set(r.id,r);
  for(const a of review)appeals.set(a.id,a);
  for(const r of reports.values())if(!r._id)await persistCase(r);
  io.emit('site',controls);noticeTick();
}
async function saveOps(key,value){if(col)await col.stats.updateOne({_id:key},{$set:{value}},{upsert:true});}
function sanitizeSite(p){
  const c={...controls};
  for(const key of Object.keys(defaults)){
    if(!Object.hasOwn(p,key)||key==='revision')continue;
    const v=p[key];
    if(Object.hasOwn(flags,key)){if(typeof v!=='boolean')throw Error();}
    else if(Object.hasOwn(limits,key)){const [min,max]=limits[key];if(!Number.isInteger(v)||v<min||v>max)throw Error();}
    else if(typeof v!=='string'||v.length>1600)throw Error();
    c[key]=typeof v==='string'?v.trim():v;
  }
  if(!['bn','en'].includes(c.lang)||!['light','dark','system'].includes(c.theme)||c.brand.length>42||c.credit.length>80)throw Error();
  if(c.color&&!/^#[a-f0-9]{6}$/i.test(c.color))throw Error();
  if(c.logo&&!/^https:\/\//i.test(c.logo))throw Error();
  if(c.facebook&&!/^https:\/\/(?:www\.|m\.)?facebook\.com\//i.test(c.facebook))throw Error();
  if(['rulesbn','rulesen','termsbn','termsen','privacybn','privacyen'].some(k=>c[k]!==controls[k]))c.revision=Date.now();
  return c;
}
function noticeTick(){
  const now=Date.now(),active=scheduled&&scheduled.start<=now&&now<scheduled.end?scheduled:null;
  if((active?.id||'')===shown)return;
  shown=active?.id||'';io.emit('site-notice',active);
}
setInterval(noticeTick,1000).unref();
function roleFor(name,pw){
  if(typeof pw!=='string')return null;
  if(name==='owner')return ADMIN_PASSWORD&&safeEqual(pw,ADMIN_PASSWORD)?'owner':null;
  const seat=staff[name];if(!seat||!seat.enabled||!/^staff[1-9]$/.test(name))return null;
  const secret=process.env['ADMIN_'+name.toUpperCase()+'_PASSWORD'];
  return secret&&safeEqual(secret,pw)?seat.role:null;
}
function guardAdmin(socket){
  const {actor,role}=socket.data;
  socket.emit('identity',{actor,role});
  socket.use(([event,...args],next)=>{
    const ownerOnly=['guard-clear','clear-bans','report-clear'];
    const moderatorEvents=['warn-user','report-review','support-list','support-history','support-reply','dm-image-seen','ops','unwatch'];
    if(!tokenValid(socket.data.token)||(role!=='owner'&&ownerOnly.includes(event))||(role==='moderator'&&!moderatorEvents.includes(event))){
      const ack=args.at(-1);if(typeof ack==='function')ack({ok:false,reason:'denied'});return;
    }
    if(['warn-user','unban','guard-clear','clear-bans','report-clear','report-review','support-reply','dm-image-seen','broadcast','clear-broadcast','end-room'].includes(event)){
      const p=args[0];const sid=p?.sid||reports.get(p?.reportId||p?.id)?.reported?.sid||'';
      audit(socket,event,typeof sid==='string'?sid.slice(0,64):'',cleanReason(p?.text||p?.reason));
    }
    next();
  });
  socket.on('ops',async(p,cb)=>{
    if(typeof cb!=='function')return;
    try{const result=await operate(socket,p||{});cb(result?{ok:true,...result}:{ok:false});}catch{failOps();cb({ok:false});}
  });
}
async function operate(socket,p){
  const role=socket.data.role, owner=role==='owner',mod=role==='moderator';
  const sid=typeof p.sid==='string'&&SID_RE.test(p.sid)?p.sid:'';
  if(p.op==='storage'&&!mod&&VOICE_ON){
    const response=await fetch('https://api.cloudinary.com/v1_1/'+CLOUD.name+'/usage',{headers:{Authorization:'Basic '+Buffer.from(CLOUD.key+':'+CLOUD.secret).toString('base64')},redirect:'error',signal:AbortSignal.timeout(6000)});
    if(!response.ok)return;
    const result=await response.json();if(!Number.isFinite(result.storage?.usage))return;
    return {bytes:result.storage.usage};
  }
  if(p.op==='analytics')return analytics(p.period);
  if(p.op==='social')return socialStats();
  if(p.op==='media'){
    if(mod||!col)return;
    const kinds={image:[{'image.url':{$exists:true}}],voice:[{'voice.url':{$exists:true}}],text:[{text:{$nin:['',null]}}]};
    const kind=kinds[p.kind]?p.kind:'media';
    const q=kind==='media'?{$or:[{'image.url':{$exists:true}},{'voice.url':{$exists:true}}]}:{$or:kinds[kind]};
    const before=Number(p.before);if(Number.isFinite(before)&&before>0)q.at={$lt:new Date(before)};
    const limit=Math.min(60,Math.max(1,Number(p.limit)||30));
    const docs=await col.dms.find(q).sort({at:-1}).limit(limit+1).toArray();
    let items=docs.slice(0,limit).map(d=>({id:String(d._id),pair:d.pair,at:d.at?d.at.getTime():0,from:d.fromName||'',to:d.toName||'',fromGender:d.fromGender||'',
      kind:d.image?.url?'image':d.voice?.url?'voice':'text',url:d.image?.url||d.voice?.url||'',dur:d.voice?.dur||0,text:String(d.text||'').slice(0,160),
      rx:[d.reactFrom,d.reactTo].filter(Boolean)}));
    let more=docs.length>limit;
    if(kind==='media'||kind==='voice'){
      const cq={'messages.voice.url':{$exists:true}};
      if(Number.isFinite(before)&&before>0)cq.updatedAt={$lt:new Date(before)};
      const chats=await col.chats.find(cq,{projection:{_id:1,roomId:1,userA:1,userB:1,messages:1}}).sort({updatedAt:-1}).limit(limit).toArray();
      for(const c of chats){
        const nameA=c.userA?.username||'Guest A',nameB=c.userB?.username||'Guest B';
        for(const m of c.messages||[]){
          if(!m.voice?.url)continue;
          const t=m.t instanceof Date?m.t.getTime():Number(m.t)||0;
          if(Number.isFinite(before)&&before>0&&t>=before)continue;
          items.push({id:c._id+':'+m.id,pair:'room:'+c.roomId,roomId:c._id,at:t,from:m.from==='A'?nameA:nameB,to:m.from==='A'?nameB:nameA,fromGender:'',
            kind:'voice',url:m.voice.url,dur:m.voice.dur||0,text:'',rx:[]});
        }
      }
      items.sort((a,b)=>b.at-a.at);
      if(items.length>limit){more=true;items=items.slice(0,limit);}
    }
    return {more,items};
  }
  if(p.op==='cases'){
    const list=col?await col.cases.find({}).sort({at:-1}).skip(Math.min(100000,Math.max(0,Number(p.skip)||0))).limit(100).toArray():reportList();
    return {list};
  }
  if(p.op==='case'&&typeof p.id==='string'&&['pending','reviewing','resolved','dismissed'].includes(p.status)){
    const r=reports.get(p.id)||await col?.cases.findOne({_id:p.id});if(!r)return;
    const item={...r,status:p.status,note:String(p.note||'').slice(0,800),by:socket.data.actor,reviewed:['dismissed','resolved'].includes(p.status)};
    await persistCase(item);if(reports.has(r.id))reports.set(r.id,item);pushReports();audit(socket,'case:'+p.status,r.reported.sid);return {};
  }
  if(p.op==='appeals')return {items:[...appeals.values()].map(a=>({...a,name:banSid.get(a.sid)?.name||profileCache.get(a.sid)?.username||'',left:Math.max(0,(banSid.get(a.sid)?.exp||0)-Date.now())})).sort((x,y)=>y.at-x.at)};
  if(p.op==='decision'&&!mod){const a=appeals.get(p.id);if(!a)return;
    if(p.accept && banSid.get(a.sid)?.grp===a.id){removeBan(a.sid);}
    if(col)await col.appeals.updateOne({_id:a.id},{$set:{status:p.accept?'accepted':'declined'}});
    appealDone.set(a.sid,{status:p.accept?'accepted':'declined',at:Date.now()});appeals.delete(a.id);adminNs.emit('appeals-changed');audit(socket,p.accept?'appeal accepted':'appeal declined',a.sid);return {};
  }
  if(p.op==='sanction'&&sid){
    const reason=cleanReason(p.reason);if(!reason)return;
    const minutes=Number(p.minutes);if(!Number.isInteger(minutes))return;
    if(minutes===-1){if(banSid.has(sid))return;muteSid.set(sid,Date.now()+300000);emitToSid(sid,'warning',{text:reason+' · 5 min mute',n:warnCount.get(sid)||0});}
    else if(minutes===-2){muteSid.delete(sid);for(const s of sidSockets.get(sid)||[])s.data.mutedUntil=0;}
    else {
      if((minutes===0&&mod)||minutes<0||minutes>(mod?10080:525600)||banSid.has(sid))return;
      applyBan(sid,'',reason,minutes===0?forever-Date.now():minutes*60000,minutes===0);
      for(const r of reports.values())if(r.reported.sid===sid){r.banned=true;r.banReason=reason;persistCase(r).catch(failOps);}pushReports();
    }
    audit(socket,minutes===-2?'unmute':minutes===-1?'mute 5m':minutes?'ban '+minutes+'m':'permanent ban',sid,reason);return {};
  }
  if(mod)return;
  if(p.op==='site')return {site:controls,notice:scheduled};
  if(p.op==='save-site'){
    const c=sanitizeSite(p.changes);await saveOps('site',c);controls=c;io.emit('site',controls);
    if(!c.random||c.maintenance)for(const s of [...queue]){removeFromQueue(s);s.emit('paused');}
    audit(socket,'site', '',Object.keys(p.changes).join(', '));return {site:c};
  }
  if(p.op==='publish'){
    let n=null;
    if(!p.cancel){n={id:crypto.randomUUID(),start:Number(p.start),end:Number(p.end),online:!!p.online,place:p.place};
      if(!Number.isFinite(n.start)||!Number.isFinite(n.end)||n.end<=Math.max(Date.now(),n.start)||!['landing','chat','both'].includes(n.place))return;
      for(const k of ['titlebn','titleen','bn','en'])n[k]=String(p[k]||'').trim().slice(0,500);
      if(!n.bn&&!n.en)return;}
    await saveOps('notice',n);scheduled=n;noticeTick();audit(socket,n?'schedule notice':'cancel notice');return {};
  }
  if(p.op==='health'){
    let db=false;if(col)try{await mongoDb.command({ping:1});db=true;}catch{failOps();}
    return {db,mb:dbStorage.usedMb,limit:dbStorage.limitMb,threshold:DB_STORAGE_LIMIT_MB,checked:dbStorage.lastCheck,uptime:Math.floor(process.uptime()),memory:Math.round(process.memoryUsage().rss/1048576),connections:io.of('/').sockets.size,errors:opsErrors,backup:process.env.LAST_BACKUP_AT&&Date.parse(process.env.LAST_BACKUP_AT)||null};
  }
  if(p.op==='users'){
    const q=String(p.search||'').normalize('NFC').toLowerCase().slice(0,20);if(q&&!USERNAME_RE.test(q.padEnd(3,'_')))return;
    const items=col?await col.users.find(q?{unameLower:{$gte:q,$lt:q+'\uffff'}}:{},{projection:{sid:1,username:1}}).sort({createdAt:-1}).limit(50).toArray():[...profileCache].filter(([,v])=>v.username.toLowerCase().startsWith(q)).slice(0,50).map(([sid,v])=>({sid,username:v.username}));return {items};
  }
  if(p.op==='verify'&&owner&&sid&&col&&typeof p.value==='boolean'){
    const doc=await col.users.findOneAndUpdate({sid},{$set:{verified:p.value}},{returnDocument:'after'});
    if(!doc)return;
    const live=sidSockets.get(sid)?.values().next().value;
    if(live)setProfile(live,profileFields(doc));else profileCache.delete(sid);
    audit(socket,p.value?'student verified':'verification removed',sid);return {};
  }
  if(p.op==='person'&&sid){
    const doc=await col?.users.findOne({sid})||profileCache.get(sid)||{};
    const match={$or:[{'userA.sid':sid},{'userB.sid':sid}]};
    const result=col?await col.chats.aggregate([{$match:match},{$group:{_id:null,count:{$sum:1},duration:{$avg:{$subtract:['$endedAt','$startedAt']}}}}]).toArray():[];
    const history=col?await col.actions.find({target:sid}).sort({at:-1}).limit(25).toArray():activity.filter(a=>a.target===sid).slice(0,25);
    return {user:profileFields(doc),created:doc.createdAt,last:doc.lastSeen,online:sidSockets.has(sid),muted:muteSid.get(sid)>Date.now(),banned:banSid.has(sid),chats:result[0]||{},count:col?await col.cases.countDocuments({'reported.sid':sid}):reportList().filter(r=>r.reported.sid===sid).length,history};
  }
  if(p.op==='reset'&&sid&&['bio','username'].includes(p.field)){
    const doc=await col?.users.findOne({sid})||profileCache.get(sid);if(!doc)return;
    const changes=p.field==='bio'?{bio:''}:{username:'guest_'+crypto.randomBytes(5).toString('hex')};
    if(changes.username)changes.unameLower=changes.username;
    if(col){await col.users.updateOne({sid},{$set:changes});if(changes.username)await updateNames(sid,changes.username,doc.gender);}
    const online=sidSockets.get(sid)?.values().next().value;if(online)setProfile(online,profileFields({...doc,...changes}));audit(socket,'reset '+p.field,sid);return {};
  }
  if(p.op==='log')return {items:col?await col.actions.find({}).sort({at:-1}).limit(100).toArray():activity.slice(0,100)};
  if(!owner)return;
  if(p.op==='team')return {items:Array.from({length:9},(_,i)=>{const id='staff'+(i+1);return {id,...staff[id],configured:!!process.env['ADMIN_'+id.toUpperCase()+'_PASSWORD']};})};
  if(p.op==='staff'&&/^staff[1-9]$/.test(p.id)&&['admin','moderator','off'].includes(p.role)){
    const team={...staff,[p.id]:{role:p.role,enabled:p.role!=='off',label:String(p.label||'').slice(0,40)}};await saveOps('staff',team);staff=team;
    for(const [token,x]of identities)if(x.actor===p.id){identities.delete(token);adminTokens.delete(token);}
    for(const s of adminNs.sockets.values())if(s.data.actor===p.id)s.disconnect(true);
    audit(socket,'role '+p.role,p.id);return {};
  }
}
async function updateNames(sid,username,gender){
  const key=username.toLowerCase();
  await Promise.all([col.follows.updateMany({from:sid},{$set:{fromName:username,fromKey:key,fromGender:gender}}),col.follows.updateMany({to:sid},{$set:{toName:username,toKey:key,toGender:gender}})]);
}
app.post('/appeal', express.json({limit:'4kb'}),async(req,res)=>{
  const sid=req.body?.sid,ban=banSid.get(sid),text=typeof req.body?.text==='string'?req.body.text.trim().slice(0,600):'';
  if(!ban||ban.exp<Date.now()||!text||appeals.has(ban.grp))return res.status(400).json({ok:false});
  const item={id:ban.grp,sid,text,status:'pending',at:Date.now(),reason:ban.reason};appeals.set(item.id,item);appealDone.delete(sid);
  try{if(col)await col.appeals.insertOne({_id:item.id,...item});res.json({ok:true});adminNs.emit('appeals-changed');adminNs.emit('appeal-new',{name:ban.name||'',text:text.slice(0,80)});}catch{appeals.delete(item.id);res.status(409).json({ok:false});}
});
app.get('/appeal-status',(req,res)=>{
  const sid=String(req.query.sid||''),ban=banSid.get(sid);
  if(!ban||ban.exp<Date.now()){const d=appealDone.get(sid);return res.json({ban:false,status:d?d.status:'none'});}
  const a=appeals.get(ban.grp);res.json({ban:true,ms:ban.exp-Date.now(),status:a?a.status:(appealDone.get(sid)?.status||'none')});
});
function featureGuard(socket){
  socket.emit('site',controls);
  if(shown&&scheduled&&!scheduled.online)socket.emit('site-notice',scheduled);
  socket.use(([event,...args],next)=>{
    const key={follow:'follow','dm-send':'dm','dm-history':'dm','dm-read':'dm','img-sign':'images','img-send':'images','voice-sign':'voice','voice-send':'voice',react:'reactions'}[event];
    if((controls.maintenance&&!['campus:leave','stop','report','block','unfollow','delete-account'].includes(event))||controls[key]===false||(!controls.random&&event==='find')){
      const cb=args.at(-1);if(typeof cb==='function')cb({ok:false,reason:'disabled'});
      if(['find','next'].includes(event))socket.emit('paused');return;
    }next();
  });
}

function tokenValid(t) {
  if (typeof t !== 'string'||!identities.has(t)) return false;
  const exp = adminTokens.get(t);
  if (!exp) return false;
  if (Date.now() > exp) {
    adminTokens.delete(t);identities.delete(t);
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
  const actor=String(req.body?.actor||'owner');const role=roleFor(actor,pw);
  if(role){
    loginFails.delete(ip);
    const token = crypto.randomBytes(24).toString('hex');
    identities.set(token,{actor,role});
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
    adminTokens.delete(token); identities.delete(token);
    adminNs.sockets.forEach((s) => {
      if (s.data.token === token) s.disconnect(true);
    });
  }
  res.json({ ok: true });
});

adminNs.use((socket, next) => {
  const t = socket.handshake.auth && socket.handshake.auth.token;
  if (tokenValid(t)) {
    socket.data.token = t; Object.assign(socket.data,identities.get(t));
    return next();
  }
  next(new Error('unauthorized'));
});

adminNs.on('connection', (socket) => {
  guardAdmin(socket);
  socket.emit('chat-ratings', ratings);
  socket.emit('state', snapshot());
  socket.emit('reports', reportList());
  socket.emit('guard-log', guardLog);
  socket.emit('bans', banList());
  if (col) {
    getSupportThreads().then(list => socket.emit('support-inbox', list)).catch(() => {});
    col.dmImageAlerts.find({ opened: false }).sort({ at: -1 }).limit(30).toArray()
      .then(list => socket.emit('dm-image-alerts', list.map(a => ({ ...a, at: a.at ? a.at.getTime() : 0 }))))
      .catch(() => {});
  }

  socket.on('support-list', async (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try { ack({ ok: true, threads: await getSupportThreads() }); }
    catch (e) { ack({ ok: false, threads: [] }); }
  });

  socket.on('support-history', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const sid = p && typeof p.sid === 'string' && SID_RE.test(p.sid) ? p.sid : '';
      if (!sid || !col) return ack({ ok: false });
      const rows = await col.supportMessages.find({ sid }).sort({ at: -1 }).limit(100).toArray();
      await col.supportMessages.updateMany({ sid, from: 'user', seen: { $ne: true } }, { $set: { seen: true } });
      ack({ ok: true, messages: rows.reverse().map(m => ({
        id: m._id, from: m.from, text: m.text, at: m.at ? m.at.getTime() : 0, reportId: m.reportId || ''
      })) });
      adminNs.emit('support-inbox-updated', { sid, read: true });
    } catch (e) { ack({ ok: false }); }
  });

  socket.on('support-reply', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col || !p || typeof p.text !== 'string') return ack({ ok: false });
      const text = cleanText(p.text.trim()).slice(0, MAX_LEN);
      if (!text || text.length > MAX_LEN) return ack({ ok: false });
      let sid = typeof p.sid === 'string' && SID_RE.test(p.sid) ? p.sid : '';
      let reportId = typeof p.reportId === 'string' ? p.reportId.slice(0, 80) : '';
      if (reportId) {
        const report = reports.get(reportId) || await col.cases.findOne({ _id: reportId });
        sid = report && report.reporter && report.reporter.sid || '';
      }
      if (!sid) return ack({ ok: false, reason: 'no_reporter' });
      const at = new Date();
      const id = crypto.randomUUID();
      const entry = { _id: id, sid, from: 'admin', text, at, seen: false, reportId, actor: socket.data.actor || '' };
      await col.supportMessages.insertOne(entry);
      emitToSid(sid, 'support-message', { id, from: 'admin', mine: false, text, at: at.getTime(), reportId });
      pushToSid(sid, { title: 'RU Strangers', body: 'আপনার রিপোর্টের বিষয়ে admin উত্তর দিয়েছেন', url: '/', tag: 'support-' + id }).catch(() => {});
      adminNs.emit('support-inbox-updated', { sid });
      audit(socket, 'support reply', sid, reportId);
      ack({ ok: true, id, at: at.getTime() });
    } catch (e) {
      console.warn('[support] admin reply failed');
      ack({ ok: false });
    }
  });

  socket.on('dm-image-seen', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const id = p && typeof p.id === 'string' ? p.id.slice(0, 80) : '';
    if (!id || !col) return ack({ ok: false });
    await col.dmImageAlerts.updateOne({ _id: id }, { $set: { opened: true, openedAt: new Date() } }).catch(() => {});
    ack({ ok: true });
  });

  socket.on('guard-clear', (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const n = guardLog.length;
    guardLog = [];
    adminNs.emit('guard-log', guardLog);
    ack({ ok: true, cleared: n });
  });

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
      info: {
        id: room.id,
        age: Date.now() - room.startedAt,
        count: room.count,
        reports: room.reports.size,
        away: !!(room.away.A || room.away.B)
      },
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

  // Warning before a ban: sent to a user by p.sid, one side of a live room (p.roomId + p.side), or a reported user (p.reportId).
  // If that user is offline the warning waits and is shown the next time they connect.
  socket.on('warn-user', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    let sid = '';
    if (p && typeof p.sid === 'string' && p.sid.trim()) {
      sid = p.sid.trim();
    } else if (p && typeof p.reportId === 'string') {
      const rp = reports.get(p.reportId);
      if (rp) sid = rp.reported.sid;
    } else if (p && typeof p.roomId === 'string' && (p.side === 'A' || p.side === 'B')) {
      const room = rooms.get(p.roomId);
      if (room) sid = (p.side === 'A' ? room.a : room.b).data.sid;
    }
    if (!sid) return ack({ ok: false });
    const n = (warnCount.get(sid) || 0) + 1;
    warnCount.set(sid, n);
    const msg = { text: cleanReason(p.text), n };
    const delivered = emitToSid(sid, 'warning', msg) > 0;
    if (!delivered) {
      if (pendingWarn.size > 2000) pendingWarn.delete(pendingWarn.keys().next().value);
      pendingWarn.set(sid, msg);
    }
    reports.forEach((x) => {
      if (x.reported.sid === sid){x.warned=n;persistCase(x).catch(failOps);}
    });
    pushReports();
    console.log('[admin] warned a user (warning #' + n + ')' + (delivered ? '' : ' (offline, queued)'));
    ack({ ok: true, n, delivered });
  });

  // Ban any user by sid (from Online Users or Total Chats views) for 24h.
  socket.on('ban-sid', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const sid = p && typeof p.sid === 'string' ? p.sid.trim() : '';
    if (!sid) return ack({ ok: false });
    let ip = p && typeof p.ip === 'string' ? p.ip.trim() : '';
    if (!ip || ip === 'unknown') {
      const socks = sidSockets.get(sid);
      if (socks) {
        socks.forEach((s) => {
          if (!ip || ip === 'unknown') ip = s.data.ip || '';
        });
      }
    }
    const reason = cleanReason(p.reason);
    console.log('[admin] banned user ' + sid.slice(0, 8) + ' for 24h (from admin panel)');
    applyBan(sid, ip, reason);
    let touched = false;
    reports.forEach((rp) => {
      if (rp.reported.sid === sid && !rp.banned) {
        rp.banned = true;
        rp.banReason = reason;
        rp.reviewed = true;rp.status='resolved';persistCase(rp).catch(failOps);
        touched = true;
      }
    });
    if (touched) pushReports();
    ack({ ok: true, ms: BAN_MS });
  });

  // List all currently online users (grouped by session sid) for the "Total Online" section.
  socket.on('online-users', (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const bySid = new Map();
    io.of('/').sockets.forEach((s) => {
      const sid = s.data.sid;
      if (!sid) return;
      const r = roomOf.get(s.id);
      const partner = r ? (r.side === 'A' ? r.room.b : r.room.a) : null;
      const waiting = queue.includes(s);
      const prof = s.data.profile || profileCache.get(sid) || null;
      let cur = bySid.get(sid);
      if (!cur) {
        cur = {
          sid,
          username: prof ? prof.username : '',
          gender: prof ? prof.gender : '',
          ip: s.data.ip || 'unknown',
          joinedAt: s.data.joinedAt || Date.now(),
          tabCount: 0,
          status: 'idle',
          roomId: '',
          partnerName: '',
          partnerGender: '',
          warned: warnCount.get(sid) || 0,
          banned: banSid.has(sid),
          dmWith: ''
        };
        bySid.set(sid, cur);
      }
      cur.tabCount += 1;
      if (s.data.dmWith && !cur.dmWith) cur.dmWith = s.data.dmWith;
      if (prof && !cur.username) { cur.username = prof.username; cur.gender = prof.gender; }
      if (r) {
        cur.status = 'chatting';
        cur.roomId = r.room.id;
        const pProf = partner && partner.data ? partner.data.profile : null;
        cur.partnerName = pProf ? pProf.username : '';
        cur.partnerGender = pProf ? pProf.gender : '';
      } else if (waiting && cur.status !== 'chatting') {
        cur.status = 'waiting';
      }
    });
    bySid.forEach((u) => {
      if (u.status === 'idle' && u.dmWith) {
        if (u.dmWith === '__support__') u.status = 'support';
        else { u.status = 'dm'; u.partnerName = u.dmWith; }
      }
    });
    const list = Array.from(bySid.values()).sort((a, b) => {
      const rank = (x) => (x.status === 'chatting' ? 2 : x.status === 'waiting' ? 1 : 0);
      return rank(b) - rank(a) || b.joinedAt - a.joinedAt;
    });
    ack({ ok: true, users: list });
  });

  // Detailed activity for one online user: live room messages + recent saved random chats & DMs.
  socket.on('user-activity', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const sid = p && typeof p.sid === 'string' ? p.sid.trim() : '';
      if (!sid) return ack({ ok: false });
      const socks = sidSockets.get(sid);
      let liveRoom = null;
      let user = { sid, username: '', gender: '', ip: 'unknown', online: !!(socks && socks.size), warned: warnCount.get(sid) || 0, banned: banSid.has(sid) };
      const cached = profileCache.get(sid);
      if (cached) { user.username = cached.username; user.gender = cached.gender; }
      if (socks) {
        socks.forEach((s) => {
          if (s.data.ip && user.ip === 'unknown') user.ip = s.data.ip;
          if (s.data.profile && !user.username) { user.username = s.data.profile.username; user.gender = s.data.profile.gender; }
          const r = roomOf.get(s.id);
          if (r && !liveRoom) {
            liveRoom = {
              id: r.room.id,
              dbId: r.room.dbId,
              side: r.side,
              startedAt: r.room.startedAt,
              count: r.room.count,
              reported: r.room.reports.size > 0,
              userA: userMeta(r.room.a),
              userB: userMeta(r.room.b),
              messages: r.room.buf
            };
          }
        });
      }
      let recentChats = [];
      let recentDms = [];
      if (col) {
        if (!user.username) {
          const uDoc = await col.users.findOne({ sid });
          if (uDoc) { user.username = uDoc.username; user.gender = uDoc.gender; }
        }
        const cDocs = await col.chats
          .find({ $or: [{ 'userA.sid': sid }, { 'userB.sid': sid }] }, { projection: { messages: { $slice: -1 } } })
          .sort({ updatedAt: -1 })
          .limit(20)
          .toArray();
        recentChats = cDocs.map((c) => ({
          id: String(c._id),
          roomId: c.roomId,
          status: rooms.has(c.roomId) ? 'active' : c.status,
          startedAt: c.startedAt ? c.startedAt.getTime() : 0,
          updatedAt: c.updatedAt ? c.updatedAt.getTime() : 0,
          userA: c.userA || {},
          userB: c.userB || {},
          count: c.count || 0,
          reported: !!c.reported,
          lastText: c.messages && c.messages[0] ? c.messages[0].text : ''
        }));
        const dDocs = await col.dms
          .aggregate([
            { $match: { $or: [{ from: sid }, { to: sid }] } },
            { $sort: { at: -1 } },
            { $group: { _id: '$pair', lastAt: { $first: '$at' }, lastText: { $first: '$text' }, lastImage: { $first: '$image.url' }, lastVoice: { $first: '$voice.url' }, count: { $sum: 1 }, from: { $first: '$from' }, to: { $first: '$to' }, fromName: { $first: '$fromName' }, toName: { $first: '$toName' } } },
            { $sort: { lastAt: -1 } },
            { $limit: 15 }
          ])
          .toArray();
        recentDms = dDocs.map((d) => ({
          id: d._id,
          lastAt: d.lastAt ? d.lastAt.getTime() : 0,
          lastText: d.lastText || (d.lastImage ? '📷 ছবি' : d.lastVoice ? '🎤 ভয়েস' : ''),
          count: d.count || 0,
          fromName: d.fromName || '',
          toName: d.toName || ''
        }));
      }
      ack({ ok: true, user, liveRoom, recentChats, recentDms });
    } catch (e) {
      console.warn('[admin] user-activity failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false });
    }
  });

  // "Total Chats" list: combines live rooms + MongoDB saved random chats + MongoDB DM threads.
  socket.on('all-chats', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const filter = p && typeof p.filter === 'string' ? p.filter : 'all'; // all | active | reported | dm
      const q = p && typeof p.q === 'string' ? p.q.trim().toLowerCase() : '';
      const limit = Math.min(100, Math.max(10, Number(p && p.limit) || 60));
      const offset = Number.isSafeInteger(p?.offset) && p.offset > 0 ? p.offset : 0;
      const take = offset + limit + 1;
      const term = q.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      const matches = fields => ({ $or: fields.map(key => ({ [key]: { $regex: term, $options: 'i' } })) });
      const items = [];
      const liveDbIds = new Set();

      if (filter !== 'dm') {
        rooms.forEach((r) => {
          liveDbIds.add(r.dbId);
          if (filter === 'reported' && r.reports.size === 0) return;
          const last = r.buf.length ? r.buf[r.buf.length - 1] : null;
          items.push({
            kind: 'random',
            id: r.dbId,
            roomId: r.id,
            status: 'active',
            startedAt: r.startedAt,
            updatedAt: last ? last.t : r.startedAt,
            userA: userMeta(r.a),
            userB: userMeta(r.b),
            count: r.count,
            reported: r.reports.size > 0,
            flood: r.flags.flood,
            link: r.flags.link,
            lastText: last ? last.text : ''
          });
        });
      }

      if (col) {
        if (filter !== 'dm' && filter !== 'active') {
          const query = filter === 'reported' ? { reported: true } : {};
          const cDocs = await col.chats
            .find({ ...query, _id: { $nin: [...liveDbIds] },
              ...(q ? matches(['roomId', 'userA.username', 'userB.username', 'messages.text']) : {}) },
              { projection: { messages: { $slice: -1 } } })
            .sort({ updatedAt: -1, _id: -1 })
            .limit(take)
            .toArray();
          cDocs.forEach((c) => {
            if (liveDbIds.has(String(c._id))) return;
            items.push({
              kind: 'random',
              id: String(c._id),
              roomId: c.roomId,
              status: 'ended',
              startedAt: c.startedAt ? c.startedAt.getTime() : 0,
              updatedAt: c.updatedAt ? c.updatedAt.getTime() : 0,
              userA: c.userA || {},
              userB: c.userB || {},
              count: c.count || 0,
              reported: !!c.reported,
              flood: c.flags ? c.flags.flood || 0 : 0,
              link: c.flags ? c.flags.link || 0 : 0,
              lastText: c.messages && c.messages[0] ? c.messages[0].text : ''
            });
          });
        }
        if (filter === 'all' || filter === 'dm') {
          const dmThreads = await col.dms
            .aggregate([
              { $sort: { at: -1 } },
              {
                $group: {
                  _id: '$pair',
                  lastAt: { $first: '$at' },
                  firstAt: { $last: '$at' },
                  lastText: { $first: '$text' },
                  lastImage: { $first: '$image.url' },
                  lastVoice: { $first: '$voice.url' },
                  count: { $sum: 1 },
                  from: { $first: '$from' },
                  to: { $first: '$to' },
                  fromName: { $first: '$fromName' },
                  toName: { $first: '$toName' },
                  fromGender: { $first: '$fromGender' },
                  toGender: { $first: '$toGender' }
                }
              },
              ...(q ? [{ $match: matches(['fromName', 'toName', 'lastText']) }] : []),
              { $sort: { lastAt: -1, _id: -1 } },
              { $limit: take }
            ])
            .toArray();
          dmThreads.forEach((d) => {
            items.push({
              kind: 'dm',
              id: String(d._id),
              roomId: 'DM',
              status: 'dm',
              startedAt: d.firstAt ? d.firstAt.getTime() : 0,
              updatedAt: d.lastAt ? d.lastAt.getTime() : 0,
              userA: { sid: d.from || '', username: d.fromName || '', gender: d.fromGender || '' },
              userB: { sid: d.to || '', username: d.toName || '', gender: d.toGender || '' },
              count: d.count || 0,
              reported: false,
              flood: 0,
              link: 0,
              lastText: d.lastText || (d.lastImage ? '📷 ছবি' : d.lastVoice ? '🎤 ভয়েস' : '')
            });
          });
        }
      }

      const filtered = q
        ? items.filter((it) => {
            if (it.status !== 'active') return true;
            const hay = [it.roomId, it.userA && it.userA.username, it.userB && it.userB.username, it.lastText].join(' ').toLowerCase();
            return hay.includes(q);
          })
        : items;
      filtered.sort((a, b) => (b.status === 'active' ? 1 : 0) - (a.status === 'active' ? 1 : 0) || b.updatedAt - a.updatedAt);
      ack({ ok: true, chats: filtered.slice(offset, offset + limit), more: filtered.length > offset + limit, db: dbReady() });
    } catch (e) {
      console.warn('[admin] all-chats failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false });
    }
  });

  // Full message history + user metadata for one chat (random room or DM thread).
  socket.on('chat-detail', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const kind = p && p.kind === 'dm' ? 'dm' : 'random';
      const id = p && typeof p.id === 'string' ? p.id.trim() : '';
      if (!id) return ack({ ok: false });

      if (kind === 'dm') {
        if (!col) return ack({ ok: false });
        const around = Number.isFinite(Number(p.at)) && Number(p.at) > 0 ? await col.dms.countDocuments({ pair: id, at: { $lte: new Date(Number(p.at)) } }) + 15 : 0;
        const total = await col.dms.countDocuments({ pair: id });
        const before = Number.isSafeInteger(p.before) ? p.before : Math.min(total, around || total);
        const start = Math.max(0, before - 100);
        const docs = await col.dms.find({ pair: id }).sort({ at: 1, _id: 1 }).skip(start).limit(before - start || 100).toArray();
        const parts = id.split('|');
        const uDocs = await col.users.find({ sid: { $in: parts } }).toArray();
        const uMap = new Map(uDocs.map((u) => [u.sid, u]));
        const uA = uMap.get(parts[0]) || {};
        const uB = uMap.get(parts[1]) || {};
        return ack({
          ok: true,
          chat: {
            kind: 'dm',
            id,
            roomId: 'DM',
            status: 'dm',
            userA: { sid: parts[0] || '', username: uA.username || '', gender: uA.gender || '', ip: '' },
            userB: { sid: parts[1] || '', username: uB.username || '', gender: uB.gender || '', ip: '' },
            count: total, older: start,
            reported: false,
            messages: docs.map((m, idx) => ({
              id: start + idx + 1,
              from: m.from === parts[0] ? 'A' : 'B',
              username: m.fromName || (m.from === parts[0] ? uA.username : uB.username) || '',
              text: m.text,
              image: m.image || null,
              voice: m.voice || null,
              rx: [m.reactFrom ? { from: m.from === parts[0] ? 'A' : 'B', emoji: m.reactFrom } : null, m.reactTo ? { from: m.from === parts[0] ? 'B' : 'A', emoji: m.reactTo } : null].filter(Boolean),
              t: m.at ? m.at.getTime() : 0,
              reply: null
            }))
          }
        });
      }

      // Check live rooms first (by dbId or roomId)
      let live = rooms.get(id);
      if (!live) {
        rooms.forEach((r) => {
          if (r.dbId === id) live = r;
        });
      }
      if (live && !p.before) {
        return ack({
          ok: true,
          chat: {
            kind: 'random',
            id: live.dbId,
            roomId: live.id,
            status: 'active',
            startedAt: live.startedAt,
            userA: userMeta(live.a),
            userB: userMeta(live.b),
            count: live.count,
            reported: live.reports.size > 0,
            older: col ? Math.max(0, live.count - live.buf.length) : 0,
            messages: live.buf
          }
        });
      }

      if (!col) return ack({ ok: false });
      const doc = await col.chats.findOne({ $or: [{ _id: id }, { roomId: id }] }, { sort: { updatedAt: -1 } });
      if (!doc) return ack({ ok: false });
      const before = Number.isSafeInteger(p.before) ? p.before : doc.messages.length;
      const start = Math.max(0, before - 100);
      ack({
        ok: true,
        chat: {
          older: start,
          kind: 'random',
          id: String(doc._id),
          roomId: doc.roomId,
          status: doc.status || 'ended',
          startedAt: doc.startedAt ? doc.startedAt.getTime() : 0,
          endedAt: doc.endedAt ? doc.endedAt.getTime() : 0,
          endReason: doc.endReason || '',
          userA: doc.userA || {},
          userB: doc.userB || {},
          count: doc.count || 0,
          reported: !!doc.reported,
          messages: (doc.messages || []).slice(start, before).map((m) => ({
            id: m.id,
            from: m.from,
            username: m.username || '',
            text: m.text,
            image: m.image || null,
            voice: m.voice || null,
            t: m.t instanceof Date ? m.t.getTime() : m.t,
            reply: m.reply || null
          }))
        }
      });
    } catch (e) {
      console.warn('[admin] chat-detail failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false });
    }
  });

  // Ban one side of a live room for 24h, with an optional reason (IP + session kept in RAM only).
  socket.on('ban-user', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const room = p && typeof p.roomId === 'string' ? rooms.get(p.roomId) : null;
    const side = p && p.side;
    if (!room || (side !== 'A' && side !== 'B')) return ack({ ok: false });

    const target = side === 'A' ? room.a : room.b;
    const reason = cleanReason(p.reason);
    const sid = target.data.sid;
    console.log('[admin] banned user ' + side + ' of room ' + room.id + ' for 24h' + (BAN_BY_IP ? ' (ip + session)' : ' (session only)'));
    applyBan(sid, target.data.ip, reason);

    let touched = false;
    reports.forEach((rp) => {
      if (rp.reported.sid === sid && !rp.banned) {
        rp.banned = true;
        rp.banReason = reason;
        rp.reviewed = true;rp.status='resolved';persistCase(rp).catch(failOps);
        touched = true;
      }
    });
    if (touched) pushReports();
    ack({ ok: true, ms: BAN_MS });
  });

  // Ban the reported user straight from a report. Works even after the room has ended,
  // because the report keeps the session and IP it captured from the live socket.
  socket.on('campus:delete',(id,ack)=>{
    if(typeof ack!=='function')return;
    const r=reports.get(id);
    if(!r?.campusId||!['owner','admin'].includes(socket.data.role))return ack({ok:false});
    campus.remove(r.campusId,ack);
  });
  socket.on('report-ban', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const rp = p && typeof p.id === 'string' ? reports.get(p.id) : null;
    if (!rp) return ack({ ok: false });
    const reason = cleanReason(p.reason);
    const sid = rp.reported.sid;
    console.log('[admin] banned reported user ' + rp.reported.side + ' of room ' + rp.roomId + ' for 24h (from report)');
    applyBan(sid, rp.reported.ip, reason);
    reports.forEach((x) => {
      if (x.reported.sid === sid) {
        x.banned = true;
        x.banReason = reason;
        x.reviewed = true;x.status='resolved';persistCase(x).catch(failOps);
      }
    });
    pushReports();
    ack({ ok: true, ms: BAN_MS });
  });

  // Lift one ban (p.sid, from the "bans" list).
  socket.on('unban', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    if (!p || typeof p.sid !== 'string') return ack({ ok: false });
    if(banSid.get(p.sid)?.exp===forever && socket.data.role!=='owner')return ack({ok:false});
    const ok = removeBan(p.sid);
    if (ok) console.log('[admin] lifted a ban');
    ack({ ok });
  });

  socket.on('report-review', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const rp = p && typeof p.id === 'string' ? reports.get(p.id) : null;
    if (!rp) return ack({ ok: false });
    rp.reviewed = p.reviewed !== false;rp.status=rp.reviewed?'resolved':'pending';persistCase(rp).catch(failOps);
    pushReports();
    ack({ ok: true, reviewed: rp.reviewed });
  });

  // Clear one report (p.id), every reviewed report (p.scope === 'reviewed') or all of them (p.scope === 'all').
  socket.on('report-clear', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    let n = 0;
    if (p && typeof p.id === 'string') {
      if (reports.delete(p.id)) n = 1;
    } else if (p && p.scope === 'all') {
      n = reports.size;
      reports.clear();
    } else if (p && p.scope === 'reviewed') {
      reports.forEach((rp, id) => {
        if (rp.reviewed) {
          reports.delete(id);
          n += 1;
        }
      });
    } else {
      return ack({ ok: false });
    }
    pushReports();
    if(col)col.cases.deleteMany(p.id?{_id:p.id}:p.scope==='all'?{}:{reviewed:true}).catch(failOps);
    ack({ ok: true, cleared: n });
  });

  socket.on('clear-bans', (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const n = banSid.size;
    banIp.clear();
    banSid.clear();
    muteSid.clear();
    if (col) col.bans.deleteMany({}).catch(() => {});
    reports.forEach((rp) => {
      rp.banned = false;persistCase(rp).catch(failOps);
    });
    pushReports();
    pushBans();
    console.log('[admin] cleared all temp bans');
    ack({ ok: true, cleared: n });
  });

  // Live announcement banner for everyone online.
  socket.on('broadcast', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    let text = p && typeof p.text === 'string' ? p.text : '';
    text = text.replace(/[\u0000-\u001F\u007F\u200B\uFEFF]/g, ' ').trim();
    if (Array.from(text).length > BROADCAST_MAX) text = Array.from(text).slice(0, BROADCAST_MAX).join('');
    if (!text) return ack({ ok: false, reason: 'empty' });
    broadcast = { id: crypto.randomBytes(4).toString('hex'), text, at: Date.now() };
    io.emit('announcement', { id: broadcast.id, text: broadcast.text });
    ack({ ok: true, delivered: io.of('/').sockets.size });
  });

  socket.on('clear-broadcast', (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    broadcast = null;
    io.emit('announcement-clear');
    ack({ ok: true });
  });
});

/* ------------------------------ User sockets ------------------------------ */
function guestName(sid){
  return 'Guest '+(10000+parseInt(crypto.createHash('sha256').update('guest:'+sid).digest('hex').slice(0,8),16)%90000);
}
const campus=require('./campus')({io,guest:guestName,config:()=>controls,store:()=>mongoDb?.collection('campus'),
  rate:checkMsgRate,allowed:windowAllowed,clean:cleanText,inspect:inspectText,blocked:blockedSids,fail:failOps,
  async report(m){
    const target=[...io.sockets.sockets.values()].find(s=>s.data.sid===m.sid)||{data:{sid:m.sid,ip:''},connected:false};
    const r=createReport({id:'Campus',b:target,startedAt:m.t,count:1,buf:[{...m,reply:null,from:'B'}]},'A','other');
    r.campusId=m.id;r.reported.username=m.name;r.status='pending';
    if(!target.connected)r.reported.ip='';
    try{await persistCase(r);}catch(e){reports.delete(r.id);throw e;}
    pushReports();
  }
});
io.on('connection', (socket) => {
  const ip = getIp(socket);
  const rawSid = socket.data.restored || socket.handshake.auth?.sid;
  socket.data.prefs=features.preferences(socket.handshake.auth?.prefs);
  socket.emit('departments',features.departments);
  socket.data.sid = typeof rawSid === 'string' && SID_RE.test(rawSid) ? rawSid : crypto.randomUUID();
  socket.data.ip = ip;
  // Connection facts shown to moderators when this user is reported (kept in RAM with the socket only).
  const rawXff = socket.handshake.headers['x-forwarded-for'];
  const rawUa = socket.handshake.headers['user-agent'];
  socket.data.xff = typeof rawXff === 'string' ? rawXff.slice(0, 200) : '';
  socket.data.ua = typeof rawUa === 'string' ? rawUa.slice(0, UA_MAX) : '';
  socket.data.joinedAt = Date.now();
  socket.data.profile = null;

  // Banned users only ever see the ban screen.
  const ban = banRemaining(ip, socket.data.sid);
  if (ban.ms > 0) {
    socket.emit('banned', { ms: ban.ms, reason: ban.reason });
    const t = setTimeout(() => socket.disconnect(true), 300);
    if (t.unref) t.unref();
    return;
  }

  const current = ipCount.get(ip) || 0;
  if (current >= MAX_CONN_PER_IP) {
    socket.emit('notice', { code: 'too_many' });
    socket.disconnect(true);
    return;
  }
  ipCount.set(ip, current + 1);

  socket.data.agreed = false;
  socket.data.banned = false;
  socket.data.superseded = false;
  socket.data.msgTimes = [];
  socket.data.actTimes = [];
  socket.data.reactTimes = [];
  socket.data.reportTimes = [];
  socket.data.socialTimes = [];
  socket.data.dmTimes = [];
  socket.data.voiceTimes = [];
  socket.data.typingTimes = [];
  socket.data.dmReactTimes = [];
  socket.data.supportTimes = [];
  socket.data.strikes = 0;
  socket.data.mutedUntil = 0;
  socket.data.lastText = '';
  socket.data.lastTextAt = 0;
  socket.data.dupCount = 0;
  socket.data.linkStrikes = 0;
  socket.data.lastTyping = 0;
  sidConnect(socket.data.sid, socket);
  notePeak();

  // A just-banned socket (waiting for its 300ms disconnect) can't do anything.
  socket.use((packet, next) => (socket.data.banned ? next(new Error('banned')) : next()));
  socket.on('error', () => {});

  // Reuse the profile of another open tab of the same session, otherwise load it from the database.
  featureGuard(socket);visit(socket.data.sid);
  communityUser(socket);campus.attach(socket);socket.emit('guest',guestName(socket.data.sid));
  const cached = profileCache.get(socket.data.sid);
  if (cached) {
    socket.data.profile = cached;
    socket.emit('profile', cached);
  } else {
    const ready=loadProfile(socket);
    socket.use((_,next)=>ready.then(()=>next(),next));
  }

  socket.emit('online', io.of('/').sockets.size);
  if (broadcast) socket.emit('announcement', { id: broadcast.id, text: broadcast.text });
  const pw = pendingWarn.get(socket.data.sid);
  if (pw) {
    pendingWarn.delete(socket.data.sid);
    socket.emit('warning', pw);
  }

  socket.on('find', (p) => {
    if (!p || p.agreed !== true) return;
    dropTic(socket,'chat');
    // A buffered/retried search must never terminate an existing conversation.
    if (roomOf.has(socket.id)) return;
    socket.data.agreed = true;
    if (!windowAllowed(socket, 'actTimes', ACTION_WINDOW_MS, ACTION_MAX_IN_WINDOW)) {
      return socket.emit('notice', { code: 'slow' });
    }
    if (!profileOk(socket)) return;
    enqueue(socket);
  });

  socket.on('next', () => {
    if (!socket.data.agreed) return;
    const live=roomOf.get(socket.id);if(live)endRoom(live.room,'next',socket);else removeFromQueue(socket);
    if (!windowAllowed(socket, 'actTimes', ACTION_WINDOW_MS, ACTION_MAX_IN_WINDOW)) {
      return socket.emit('notice', { code: 'slow' });
    }
    if (!profileOk(socket)) return;
    enqueue(socket);
  });

  socket.on('block', () => {
    if (!socket.data.agreed) return;
    const p = partnerOf(socket);
    if (p) {
      const target=p.data.sid, name=p.data.profile?.username||'';
      rememberBlock(socket.data.sid,target,name);
      if(col)col.users.updateOne({sid:socket.data.sid},{$addToSet:{blocked:{target,name}}}).catch(()=>socket.emit('block-error'));
      // Blocking also removes any follow between the two.
      if (col) {
        const a = socket.data.sid;
        const b = p.data.sid;
        col.follows.deleteMany({ $or: [{ from: a, to: b }, { from: b, to: a }] }).catch(() => {});
        emitToSid(a, 'social-changed', {});
        emitToSid(b, 'social-changed', {});
      }
    }
    endChat(socket);
    if (!windowAllowed(socket, 'actTimes', ACTION_WINDOW_MS, ACTION_MAX_IN_WINDOW)) {
      return socket.emit('notice', { code: 'slow' });
    }
    if (!profileOk(socket)) return;
    enqueue(socket);
  });

  socket.on('stop', () => {
    endChat(socket);
  });

  socket.on('ttt:join', (p, cb) => {
    const ack=typeof cb==='function'?cb:()=>{};
    if(socket.data.banned||controls.maintenance||!controls.random||Date.now()<mutedUntil(socket)||roomOf.has(socket.id)||socket.data.dmWith)return ack({ok:false});
    for(const [id,g] of ticGames)if(g.exp<Date.now()){ticGames.delete(id);for(const sid of g.sids)for(const s of sidSockets.get(sid)||[])s.emit('tic-ended',{reason:'expired'});}
    const active=ticForSid(socket.data.sid);if(active){ticBroadcast(active);return ack({ok:true,matched:true});}
    if(ticQueue.includes(socket))return ack({ok:true,waiting:true});
    let other=null;
    for(let i=ticQueue.length-1;i>=0;i--){
      const candidate=ticQueue[i];
      if(!candidate.connected||roomOf.has(candidate.id)||candidate.data.dmWith||candidate.data.sid===socket.data.sid){ticQueue.splice(i,1);continue;}
      other=candidate;ticQueue.splice(i,1);break;
    }
    if(!other){ticQueue.push(socket);socket.emit('tic-waiting');return ack({ok:true,waiting:true});}
    const g={id:crypto.randomUUID(),sids:[socket.data.sid,other.data.sid],sockets:[socket,other],profiles:[ticProfile(socket),ticProfile(other)],board:Array(9).fill(''),turn:0,status:'playing',winner:'',exp:Date.now()+10*60*1000};
    ticGames.set(g.id,g);ticBroadcast(g);ack({ok:true,matched:true});
  });
  socket.on('ttt:move',async(p,cb)=>{
    const ack=typeof cb==='function'?cb:()=>{};
    try{
      if(socket.data.banned||controls.maintenance||!controls.random||Date.now()<mutedUntil(socket))return ack({ok:false});
      const g=[...ticGames.values()].find(x=>x.id===p?.id),index=Number(p?.index),mine=g?.sids.indexOf(socket.data.sid);
      if(!g||g.exp<Date.now()||mine<0||g.status!=='playing'||g.turn!==mine||!Number.isInteger(index)||index<0||index>8||g.board[index])return ack({ok:false});
      g.board[index]=mine?'O':'X';
      const wins=[[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]];
      const line=wins.find(a=>a.every(i=>g.board[i]===g.board[index]));
      if(line){g.status='won';g.winner=g.board[index];g.exp=Date.now()+120000;}
      else if(g.board.every(Boolean)){g.status='draw';g.exp=Date.now()+120000;}
      else g.turn=1-mine;
      ticBroadcast(g);ack({ok:true});
    }catch{ack({ok:false});}
  });
  socket.on('ttt:leave',(p,cb)=>{dropTic(socket);socket.emit('tic-left');if(typeof cb==='function')cb({ok:true});});

  socket.on('message', (payload, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    const r = roomOf.get(socket.id);
    const partner = partnerOf(socket);
    if (!r || !partner || (payload?.started&&payload.started!==r.room.startedAt)) return ack({ ok: false, reason: 'no_partner' });

    const rate = checkMsgRate(socket);
    if (rate) {
      // Flood guard: tell moderators the moment someone hits the limiter or gets muted.
      if (rate !== 'muted') guardFlag(r.room, r.side, 'flood', rate === 'muted_now' ? 'muted' : 'rate', '', socket);
      return ack({ ok: false, reason: rate === 'muted_now' ? 'muted' : rate });
    }

    let text = payload && typeof payload === 'object' ? payload.text : payload;
    if (typeof text !== 'string') return ack({ ok: false, reason: 'invalid' });
    text = text.trim();
    if (!text) return ack({ ok: false, reason: 'empty' });
    if (text.length > controls.length) return ack({ ok: false, reason: 'too_long' });

    const clean = cleanText(text);
    const room = r.room;

    // Flood guard: the same text sent again and again is rejected.
    const now = Date.now();
    const key = clean.toLowerCase();
    if (key === socket.data.lastText && now - socket.data.lastTextAt < DUP_WINDOW_MS) socket.data.dupCount += 1;
    else socket.data.dupCount = 1;
    socket.data.lastText = key;
    socket.data.lastTextAt = now;
    if (socket.data.dupCount >= DUP_MAX) {
      guardFlag(room, r.side, 'flood', 'dup', snippet(clean).slice(0, GUARD_SAMPLE_MAX), socket);
      return ack({ ok: false, reason: 'dup' });
    }

    // Smart link guard: links / numbers / emails are stripped by cleanText(); warn the sender,
    // flag the room for moderators and mute repeat offenders for a short while.
    let warn;
    const found = inspectText(text);
    if (found) {
      socket.data.linkStrikes += 1;
      const privacyHit = found.detail === 'contact' || found.detail === 'social';
      warn = privacyHit ? 'privacy' : 'link';
      if (socket.data.linkStrikes >= LINK_STRIKES_BEFORE_MUTE) {
        socket.data.linkStrikes = 0;
        muteFor(socket, LINK_MUTE_MS);
        warn = privacyHit ? 'privacy_muted' : 'link_muted';
      }
      if (privacyHit) socket.data.socialAt = Date.now();
      guardFlag(room, r.side, 'link', warn.endsWith('_muted') ? found.detail + '_muted' : found.detail, found.sample, socket);
    }

    // Quoted reply: the preview text always comes from the server's own copy of the message.
    let replyRef = null;
    const replyTo = payload && typeof payload === 'object' ? payload.replyTo : null;
    if (Number.isInteger(replyTo)) {
      const target = room.buf.find((m) => m.id === replyTo);
      if (target) replyRef = { id: target.id, text: target.voice?'🎙':snippet(target.text), from: target.from };
    }

    metric('messages');visit(socket.data.sid);room.count += 1;
    const id = room.count;
    const msgTime = Date.now();
    const senderName = socket.data.profile ? socket.data.profile.username : '';
    const entry = { id, from: r.side, sid: socket.data.sid, username: senderName, text: clean, t: msgTime, reply: replyRef };
    room.buf.push(entry);
    if (room.buf.length > ROOM_BUFFER_MAX) room.buf.shift();
    if (SHEET_WEBHOOK_URL && room.log.length < ARCHIVE_MSG_MAX) room.log.push(entry);
    if (col && room.dbId) {
      chatStore(room)
        .updateOne(
          { _id: room.dbId },
          {
            $push: { messages: entry },
            $set: {
              count: room.count,
              userA: userMeta(room.a),
              userB: userMeta(room.b),
              updatedAt: new Date(msgTime)
            }
          }
        )
        .catch((e) => console.warn('[db] chat msg save failed: ' + (e && e.message ? e.message : e)));
    }

    const view = (viewerSide) =>
      replyRef ? { id: replyRef.id, text: replyRef.text, mine: replyRef.from === viewerSide } : null;

    // If the partner is mid-reconnect this emit is dropped; they get it from room.buf on resume.
    partner.emit('message', { id, t:msgTime, text: clean, reply: view(otherSide(r.side)) });
    adminNs.to('watch:' + room.id).emit('room-msg', { roomId: room.id, msg: entry });
    ack({ ok: true, id, t:msgTime, text: clean, reply: view(r.side), warn });
  });

  // Read receipt: this side has seen the partner's messages up to `id` (kept in RAM with the room only).
  socket.on('seen', (id) => {
    const r = roomOf.get(socket.id);
    if (!r || !Number.isInteger(id)) return;
    const room = r.room;
    if (id < 1 || id > room.count || id <= room.seen[r.side]) return;
    room.seen[r.side] = id;
    const partner = partnerOf(socket);
    if (partner) partner.emit('seen', { id });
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

  // Report the current chat: files a report about the partner in /admin's Reports inbox
  // and highlights the room (chat is not ended automatically).
  socket.on('report', async (a, b) => {
    const ack = typeof a === 'function' ? a : typeof b === 'function' ? b : () => {};
    const r = roomOf.get(socket.id);
    if (!r) return ack({ ok: false, reason: 'no_room' });
    if (!windowAllowed(socket, 'reportTimes', REPORT_WINDOW_MS, REPORT_MAX_IN_WINDOW)) {
      return ack({ ok: false, reason: 'slow' });
    }
    const room = r.room;
    if (room.reports.has(r.side)) return ack({ ok: true, already: true });
    room.reports.add(r.side);
    if (col && room.dbId) {
      chatStore(room).updateOne({ _id: room.dbId }, { $set: { reported: true, updatedAt: new Date() } }).catch(() => {});
    }
    const focus=a?.id&&room.buf.find(m=>m.id===a.id&&m.from!==r.side);
    const report = createReport(room, r.side,reportTypes.includes(a?.category)?a.category:'other',cleanNote(a?.note));
    if(focus){report.focus=focus.id;if(!report.messages.some(x=>x.id===focus.id))report.messages.unshift({id:focus.id,text:focus.text,voice:focus.voice,from:focus.from,t:focus.t});}
    try{await persistCase(report);}catch{failOps();reports.delete(report.id);room.reports.delete(r.side);return ack({ok:false});}
    adminNs.emit('reported', { roomId: room.id, reports: room.reports.size, reportId: report.id, side: report.reported.side });
    pushReports();
    ack({ ok: true });
  });

  /* ---- Anonymous profile (username + gender, no login / password) ---- */
  // Only explicit edits may replace an existing profile; reconnects never overwrite it.
  socket.on('profile-set', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const editing = p?.edit === true;
      if (!editing && socket.data.profile) return ack({ ok: true, exists: true, profile: socket.data.profile, persist: dbReady() });
      if (!windowAllowed(socket, 'socialTimes', SOCIAL_WINDOW_MS, SOCIAL_MAX)) return ack({ ok: false, reason: 'slow' });
      const username = validUsername(p && p.username);
      const gender = p && (p.gender === 'Male' || p.gender === 'Female') ? p.gender : '';
      if (!username) return ack({ ok: false, reason: 'bad_username' });
      if (!gender) return ack({ ok: false, reason: 'bad_gender' });
      const key = username.toLowerCase();
      if (RESERVED_NAMES.has(key) || !usernameAllowed(username)) return ack({ ok: false, reason: 'bad_username' });

      const sid = socket.data.sid;
      const old=socket.data.profile;
      if((!old&&!controls.signup)||(old&&editing&&!controls.edit))return ack({ok:false,reason:'disabled'});
      const renamed=editing&&old&&old.username!==username;
      if(renamed&&controls.rename){const previous=col?await col.users.findOne({sid},{projection:{renamed:1}}):null;
        if(Date.now()-(previous?.renamed||renameTime.get(sid)||0)<controls.rename*dayMs)return ack({ok:false,reason:'cooldown'});}
      const prof = profileFields({...p,username,gender,verified:!!old?.verified});
      if(inspectText(prof.bio)||cleanText(prof.bio)!==prof.bio)return ack({ok:false,reason:'bad_bio'});
      if (!col) {
        // Database is off: the profile lives only while this session stays online.
        if (usernameTakenLive(key, sid)) return ack({ ok: false, reason: 'taken' });
        if(renamed)renameTime.set(sid,Date.now());
        setProfile(socket, prof);
        return ack({ ok: true, profile: prof, persist: false });
      }
      if (editing) {
        try {
          const result = await col.users.updateOne({ sid }, { $set: { ...prof, unameLower: key,...(renamed?{renamed:Date.now()}:{}) } });
          if (result.matchedCount) {
            await updateNames(sid,username,gender);
            setProfile(socket, prof);
            return ack({ ok: true, profile: prof, persist: true });
          }
        } catch (err) {
          if (err.code === 11000) return ack({ ok: false, reason: 'taken' });
          throw err;
        }
      }
      const existing = await col.users.findOne({ $or: [{ unameLower: key }, { sid }] });
      if (existing) {
        if (existing.sid === sid) {
          const own = profileFields(existing);
          setProfile(socket, own);
          return ack({ ok: true, exists: true, profile: own, persist: true });
        }
        return ack({ ok: false, reason: 'taken' });
      }
      try {
        await col.users.insertOne({ sid, ...prof, unameLower: key, createdAt: new Date() });metric('profiles');
      } catch (e) {
        if (e && e.code === 11000) {
          const again = await col.users.findOne({ sid });
          if (again) {
            const own = profileFields(again);
            setProfile(socket, own);
            return ack({ ok: true, exists: true, profile: own, persist: true });
          }
          return ack({ ok: false, reason: 'taken' });
        }
        throw e;
      }
      setProfile(socket, prof);
      ack({ ok: true, profile: prof, persist: true });
    } catch (e) {
      console.warn('[db] profile-set failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false, reason: 'error' });
    }
  });

  /* ---- Follow / Mutual Follow ---- */
  // p.username follows that user; with no username it follows the current chat partner.
  // Following never changes the room or switches either participant to DM.
  socket.on('follow', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      const me = socket.data.profile;
      if (!me) return ack({ ok: false, reason: 'no_profile' });
      if (!windowAllowed(socket, 'socialTimes', SOCIAL_WINDOW_MS, SOCIAL_MAX)) return ack({ ok: false, reason: 'slow' });
      const mySid = socket.data.sid;

      let target = null;
      const wanted = nameKey(p && p.username);
      if (wanted) {
        const doc = await col.users.findOne({ unameLower: wanted });
        if (doc) target = { sid: doc.sid, username: doc.username, gender: doc.gender };
      } else {
        const pt = partnerOf(socket);
        if (pt && pt.data.profile) target = { sid: pt.data.sid, username: pt.data.profile.username, gender: pt.data.profile.gender };
        else return ack({ ok: false, reason: 'no_partner_profile' });
      }
      if (!target || blockedSids(mySid, target.sid)) return ack({ ok: false, reason: 'unavailable' });
      if (target.sid === mySid) return ack({ ok: false, reason: 'self' });

      const had = await col.follows.findOne({ from: mySid, to: target.sid }, { projection: { _id: 1 } });
      if (!had) {
        const n = await col.follows.countDocuments({ from: mySid });
        if (n >= controls.friends) return ack({ ok: false, reason: 'limit' });
        await col.follows.updateOne(
          { from: mySid, to: target.sid },
          {
            $setOnInsert: {
              fromName: me.username,
              fromKey: me.username.toLowerCase(),
              fromGender: me.gender,
              toName: target.username,
              toKey: target.username.toLowerCase(),
              toGender: target.gender,
              at: new Date()
            }
          },
          { upsert: true }
        );
      }
      if(!had)metric('follows');
      const back = await col.follows.findOne({ from: target.sid, to: mySid }, { projection: { _id: 1 } });
      refreshPair(mySid, target.sid);
      if (back) {
        if(!had)metric('mutual');emitToSid(mySid, 'mutual', { username: target.username, gender: target.gender });
        emitToSid(target.sid, 'mutual', { username: me.username, gender: me.gender });
        emitToSid(mySid, 'social-changed', {});
        emitToSid(target.sid, 'social-changed', {});
        return ack({ ok: true, mutual: true, username: target.username, gender: target.gender });
      }
      emitToSid(mySid, 'social-changed', {});
      if (!had) { emitToSid(target.sid, 'social-changed', {});emitToSid(target.sid,'follow-notice',{username:me.username}); }
      ack({ ok: true, mutual: false, pending: true });
    } catch (e) {
      console.warn('[db] follow failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false, reason: 'error' });
    }
  });

  // Stops following a friend (p.username), or the current chat partner when username is omitted. Messaging stops for both sides.
  socket.on('unfollow', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      if (!socket.data.profile) return ack({ ok: false, reason: 'no_profile' });
      const mySid = socket.data.sid;
      const wanted = nameKey(p && p.username);
      let f = null;
      if (wanted) f = await col.follows.findOne({ from: mySid, toKey: wanted });
      else {
        const pt = partnerOf(socket);
        if (pt) f = await col.follows.findOne({ from: mySid, to: pt.data.sid });
      }
      if (!f) return ack({ ok: false, reason: 'not_found' });
      await col.follows.deleteOne({ _id: f._id });
      refreshPair(mySid, f.to);
      emitToSid(mySid, 'social-changed', {});
      emitToSid(f.to, 'social-changed', {});
      ack({ ok: true });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  // Declines a follow request: the follower is removed, nothing is sent to them.
  socket.on('follow-decline', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      if (!socket.data.profile) return ack({ ok: false, reason: 'no_profile' });
      if (!windowAllowed(socket, 'socialTimes', SOCIAL_WINDOW_MS, SOCIAL_MAX)) return ack({ ok: false, reason: 'slow' });
      const mySid = socket.data.sid;
      const key = nameKey(p && p.username);
      if (!key) return ack({ ok: false, reason: 'invalid' });
      const f = await col.follows.findOne({ to: mySid, fromKey: key });
      if (!f) return ack({ ok: false, reason: 'not_found' });
      const mine = await col.follows.findOne({ from: mySid, to: f.from }, { projection: { _id: 1 } });
      if (mine) return ack({ ok: false, reason: 'already_friends' });
      await col.follows.deleteOne({ _id: f._id }); metric('follow_declined');
      refreshPair(mySid, f.from);
      emitToSid(mySid, 'social-changed', {});
      ack({ ok: true });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  // Friends (mutual follows) with online state and unread DM counts.
  socket.on('social-list', async (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      const me = socket.data.profile;
      if (!me) return ack({ ok: false, reason: 'no_profile' });
      const sid = socket.data.sid;
      const [mine, incoming, unread, supportUnread] = await Promise.all([
        col.follows.find({ from: sid }).limit(MAX_FOLLOWS).toArray(),
        col.follows.find({ to: sid }, { projection: { from: 1, fromName: 1, fromGender: 1, at: 1 } }).limit(MAX_FOLLOWS * 2).toArray(),
        col.dms.aggregate([{ $match: { to: sid, seen: false } }, { $group: { _id: '$from', n: { $sum: 1 } } }]).toArray(),
        col.supportMessages.countDocuments({ sid, from: 'admin', seen: false })
      ]);
      const inSet = new Set(incoming.map((x) => x.from));
      const unreadMap = new Map(unread.map((u) => [u._id, u.n]));
      const mineSet = new Set(mine.map((m) => m.to));
      const friendDocs = mine.filter((f) => inSet.has(f.to) && !blockedSids(sid, f.to)).slice(0, FRIENDS_LIST_MAX);
      const reqDocs = incoming.filter((i) => !mineSet.has(i.from) && !blockedSids(sid, i.from) && i.fromName);
      const sentDocs = mine.filter((m) => !inSet.has(m.to) && !blockedSids(sid, m.to));
      // Last message per conversation and avatars, so the inbox can look like a messenger list.
      const pairKeys = friendDocs.map((f) => pairKey(sid, f.to));
      const wantSids = [...new Set([...friendDocs.map((f) => f.to), ...reqDocs.map((r) => r.from)])];
      const [lastDocs, userDocs] = await Promise.all([
        pairKeys.length ? col.dms.aggregate([
          { $match: { pair: { $in: pairKeys } } },
          { $sort: { at: -1 } },
          { $group: { _id: '$pair', text: { $first: '$text' }, image: { $first: '$image.url' }, voice: { $first: '$voice.url' }, from: { $first: '$from' }, at: { $first: '$at' } } }
        ]).toArray() : [],
        wantSids.length ? col.users.find({ sid: { $in: wantSids } }, { projection: { sid: 1, avatar: 1, verified:1, gender: 1 } }).toArray() : []
      ]);
      const lastMap = new Map(lastDocs.map((d) => [d._id, d]));
      const avMap = new Map(userDocs.map((u) => [u.sid, u]));
      const friends = friendDocs.map((f) => {
        const last = lastMap.get(pairKey(sid, f.to));
        return {
          username: f.toName,verified:!!avMap.get(f.to)?.verified,
          gender: f.toGender,
          avatar: (avMap.get(f.to) || {}).avatar || 0,
          online: !!sidSockets.get(f.to) && !profileCache.get(f.to)?.invisible,
          unread: unreadMap.get(f.to) || 0,
          last: last ? { text: String(last.text || '').slice(0, 80), kind: last.image ? 'image' : last.voice ? 'voice' : 'text', mine: last.from === sid, at: last.at ? last.at.getTime() : 0 } : null
        };
      });
      ack({
        ok: true,
        me,
        friends,
        requests: reqDocs.map((i) => i.fromName),
        requestList: reqDocs.map((i) => ({ username: i.fromName, gender: i.fromGender || (avMap.get(i.from) || {}).gender || '', avatar: (avMap.get(i.from) || {}).avatar || 0, at: i.at ? i.at.getTime() : 0 })),
        sent: sentDocs.map((m) => ({ username: m.toName, gender: m.toGender || '' })),
        pending: Math.max(0, mine.length - friends.length),
        followers: Math.max(0, incoming.length - friends.length),
        supportUnread
      });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  /* ---- 1-on-1 messages between mutual followers ---- */
  socket.on('dm-send', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      const me = socket.data.profile;
      if (!me) return ack({ ok: false, reason: 'no_profile' });
      if (!p || typeof p.username !== 'string' || typeof p.text !== 'string') return ack({ ok: false, reason: 'invalid' });
      if (Date.now() < mutedUntil(socket)) return ack({ ok: false, reason: 'muted' });
      if (!windowAllowed(socket, 'dmTimes', DM_WINDOW_MS, DM_MAX)) {
        socket.data.strikes += 1;
        if (socket.data.strikes >= STRIKES_BEFORE_MUTE) {
          muteFor(socket, MUTE_MS);
          socket.data.strikes = 0;
          guardFlag(DM_PSEUDO, 'U', 'flood', 'muted', '', socket);
          return ack({ ok: false, reason: 'muted' });
        }
        guardFlag(DM_PSEUDO, 'U', 'flood', 'rate', '', socket);
        return ack({ ok: false, reason: 'rate' });
      }
      const text = p.text.trim();
      if (!text) return ack({ ok: false, reason: 'empty' });
      if (text.length > controls.length) return ack({ ok: false, reason: 'too_long' });

      const mySid = socket.data.sid;
      const friend = await resolveFriend(mySid, p.username);
      if (!friend || blockedSids(mySid, friend.sid)) return ack({ ok: false, reason: 'not_friends' });

      let warn;
      const found = inspectText(text);
      if (found) {
        socket.data.linkStrikes += 1;
        const privacyHit = found.detail === 'contact' || found.detail === 'social';
        warn = privacyHit ? 'privacy' : 'link';
        if (socket.data.linkStrikes >= LINK_STRIKES_BEFORE_MUTE) {
          socket.data.linkStrikes = 0;
          muteFor(socket, LINK_MUTE_MS);
          warn = privacyHit ? 'privacy_muted' : 'link_muted';
        }
        if (privacyHit) socket.data.socialAt = Date.now();
        guardFlag(DM_PSEUDO, 'U', 'link', warn.endsWith('_muted') ? found.detail + '_muted' : found.detail, found.sample, socket, { pair: pairKey(mySid, friend.sid), from: me.username, to: friend.username, msgAt: Date.now() });
      }

      const clean = cleanText(text);
      const at = new Date();
      const r = await col.dms.insertOne({
        pair: pairKey(mySid, friend.sid),
        from: mySid,
        to: friend.sid,
        fromName: me.username,
        fromGender: me.gender,
        toName: friend.username,
        toGender: friend.gender,
        text: clean,
        at,
        seen: false
      });
      metric('dm');visit(mySid);const id = String(r.insertedId);
      emitToSid(friend.sid, 'dm', { with: me.username, mine: false, id, text: clean, at: at.getTime() });
      emitToSid(mySid, 'dm', { with: friend.username, mine: true, id, text: clean, at: at.getTime() }, socket);
      pushToSid(friend.sid, { title: 'নতুন মেসেজ', body: '@' + me.username + ' আপনাকে মেসেজ পাঠিয়েছেন', url: '/', tag: 'dm-' + mySid }).catch(() => {});
      ack({ ok: true, id, text: clean, at: at.getTime(), warn });
    } catch (e) {
      console.warn('[db] dm-send failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false, reason: 'error' });
    }
  });

  socket.on('support-history', async (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      const sid = socket.data.sid;
      const rows = await col.supportMessages.find({ sid }).sort({ at: -1 }).limit(100).toArray();
      await col.supportMessages.updateMany({ sid, from: 'admin', seen: { $ne: true } }, { $set: { seen: true } });
      ack({ ok: true, messages: rows.reverse().map(m => ({
        id: m._id, from: m.from, mine: m.from === 'user', text: m.text, at: m.at ? m.at.getTime() : 0
      })) });
      emitToSid(sid, 'social-changed', {}, socket);
    } catch (e) { ack({ ok: false, reason: 'error' }); }
  });

  socket.on('support-unread', async (cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, count: 0 });
      const count = await col.supportMessages.countDocuments({ sid: socket.data.sid, from: 'admin', seen: false });
      ack({ ok: true, count });
    } catch (e) { ack({ ok: false, count: 0 }); }
  });

  socket.on('support-send', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      if (!p || typeof p.text !== 'string') return ack({ ok: false, reason: 'invalid' });
      if (!windowAllowed(socket, 'supportTimes', 60000, 6)) return ack({ ok: false, reason: 'rate' });
      const text = cleanText(p.text.trim()).slice(0, MAX_LEN);
      if (!text || text.length > MAX_LEN) return ack({ ok: false, reason: 'empty' });
      const at = new Date(), id = crypto.randomUUID(), sid = socket.data.sid;
      const username = socket.data.profile && socket.data.profile.username || guestName(sid);
      await col.supportMessages.insertOne({ _id: id, sid, username, from: 'user', text, at, seen: false, reportId: '' });
      adminNs.emit('support-inbox-updated', { sid, username, text, at: at.getTime() });
      ack({ ok: true, message: { id, from: 'user', mine: true, text, at: at.getTime() } });
    } catch (e) {
      console.warn('[support] user message failed');
      ack({ ok: false, reason: 'error' });
    }
  });

  socket.on('push-subscribe', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const sub = p && p.subscription;
      const endpoint = sub && typeof sub.endpoint === 'string' ? sub.endpoint : '';
      if (!PUSH_ENABLED || !col || !validPushEndpoint(endpoint) ||
          typeof sub.keys?.p256dh !== 'string' || typeof sub.keys?.auth !== 'string' ||
          sub.keys.p256dh.length > 200 || sub.keys.auth.length > 100) return ack({ ok: false });
      await col.pushSubscriptions.updateOne(
        { endpoint },
        { $set: { sid: socket.data.sid, endpoint, subscription: sub, updatedAt: new Date() } },
        { upsert: true }
      );
      ack({ ok: true });
    } catch (e) { ack({ ok: false }); }
  });

  socket.on('push-unsubscribe', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const endpoint = p && typeof p.endpoint === 'string' ? p.endpoint : '';
      if (!col || !validPushEndpoint(endpoint)) return ack({ ok: false });
      await col.pushSubscriptions.deleteOne({ sid: socket.data.sid, endpoint });
      ack({ ok: true });
    } catch (e) { ack({ ok: false }); }
  });

  /* ---- Photo sending disabled ---- */
  socket.on('img-sign', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    ack({ ok: false, reason: 'disabled' });
  });

  socket.on('img-send', (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    ack({ ok: false, reason: 'disabled' });
  });

  /* ---- Voice notes (mutual-follow DMs & random chat rooms): signed direct-to-Cloudinary flow ---- */

  function voiceUrl(publicId) {
    return 'https://res.cloudinary.com/' + CLOUD.name + '/video/upload/' + publicId + '.mp3';
  }
  socket.on('voice-sign', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    let destination;
    const scope = p && p.scope === 'room' ? 'room' : 'dm';
    if (!VOICE_ON || controls.maintenance || controls.voice === false) return ack({ ok: false, reason: 'disabled' });
    if (Date.now() < mutedUntil(socket)) return ack({ ok: false, reason: 'muted' });
    try {
      if (scope === 'room') {
        const r = roomOf.get(socket.id);
        const partner = partnerOf(socket);
        if(!controls.random||!features.canTalk(socket,partner,r?.room)||r.room.startedAt!==p.started)return ack({ok:false,reason:'no_partner'});
        destination=r.room.dbId;
      } else {
        if (!col || !socket.data.profile || controls.dm === false) return ack({ ok: false, reason: 'no_profile' });
        const friend = await resolveFriend(socket.data.sid, p && p.username);
        if (!friend || blockedSids(socket.data.sid, friend.sid)) return ack({ ok: false, reason: 'not_friends' });
        destination=friend.sid;
      }
      if (!windowAllowed(socket, 'voiceTimes', 60000, 8)) return ack({ ok: false, reason: 'rate' });
      const pending = socket.data.voicePending = socket.data.voicePending || new Map();
      const now = Date.now();
      for (const [k, item] of pending) if ((item && item.exp ? item.exp : item) < now) pending.delete(k);
      if (pending.size >= 5) return ack({ ok: false, reason: 'rate' });
      const publicId = 'ru-strangers/voice/' + crypto.randomBytes(9).toString('hex');
      pending.set(publicId, { exp: now + 10 * 60 * 1000, scope,destination });
      const timestamp = Math.floor(now / 1000);
      const formats = 'webm,ogg,oga,opus,mp4,m4a,mp3,wav,aac,3gp,mka';
      const toSign = 'allowed_formats=' + formats + '&public_id=' + publicId + '&timestamp=' + timestamp;
      const signature = crypto.createHash('sha1').update(toSign + CLOUD.secret).digest('hex');
      ack({ ok: true, cloud: CLOUD.name, apiKey: CLOUD.key, timestamp, publicId, signature, formats });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  socket.on('voice-send', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const pending = socket.data.voicePending;
      const publicId = p && p.publicId;
      const meta = pending && typeof publicId === 'string' ? pending.get(publicId) : null;
      const exp = meta && typeof meta === 'object' ? meta.exp : meta;
      if (!VOICE_ON || controls.maintenance || controls.voice === false || !meta || !(exp > Date.now())) return ack({ ok: false, reason: 'invalid' });
      const scope = meta && typeof meta === 'object' && meta.scope === 'room' ? 'room' : 'dm';
      if (Date.now() < mutedUntil(socket)) return ack({ ok: false, reason: 'muted' });
      pending.delete(publicId);
      if(scope==='room'&&roomOf.get(socket.id)?.room.dbId!==meta.destination)return ack({ok:false,reason:'no_partner'});
      const info=await features.audioInfo(CLOUD,publicId,p.dur);
      if(!info||!socket.connected||socket.data.banned||controls.maintenance||!controls.voice||Date.now()<mutedUntil(socket))return ack({ok:false,reason:'invalid'});
      const voice = { url: voiceUrl(publicId), publicId, ...info };

      if (scope === 'room') {
        const r = roomOf.get(socket.id);
        const partner = partnerOf(socket);
        if(!controls.random||!features.canTalk(socket,partner,r?.room)||r.room.dbId!==meta.destination)return ack({ok:false,reason:'no_partner'});
        const rate = checkMsgRate(socket);
        if (rate) {
          if (rate !== 'muted') guardFlag(r.room, r.side, 'flood', rate === 'muted_now' ? 'muted' : 'rate', '', socket);
          return ack({ ok: false, reason: rate === 'muted_now' ? 'muted' : rate });
        }
        pending.delete(publicId);
        const room = r.room;
        metric('messages'); metric('room_voice');metric('voiceBytes',info.bytes); visit(socket.data.sid); room.count += 1;
        const id = room.count;
        const msgTime = Date.now();
        const senderName = socket.data.profile ? socket.data.profile.username : '';
        const entry = { id, from: r.side, sid: socket.data.sid, username: senderName, text: '', voice, t: msgTime, reply: null };
        room.buf.push(entry);
        if (room.buf.length > ROOM_BUFFER_MAX) room.buf.shift();
        if (SHEET_WEBHOOK_URL && room.log.length < ARCHIVE_MSG_MAX) room.log.push(entry);
        if (col && room.dbId) {
          chatStore(room)
            .updateOne(
              { _id: room.dbId },
              {
                $push: { messages: entry },
                $set: {
                  count: room.count,
                  userA: userMeta(room.a),
                  userB: userMeta(room.b),
                  updatedAt: new Date(msgTime)
                }
              }
            )
            .catch((e) => console.warn('[db] chat voice save failed: ' + (e && e.message ? e.message : e)));
        }
        partner.emit('message', { id, t: msgTime, text: '', voice, reply: null });
        adminNs.to('watch:' + room.id).emit('room-msg', { roomId: room.id, msg: entry });
        adminNs.emit('dm-media', { kind: 'voice', pair: 'room:' + room.id, roomId: room.dbId, from: senderName || guestName(socket.data.sid), to: partner.data.profile ? partner.data.profile.username : guestName(partner.data.sid), at: msgTime });
        return ack({ ok: true, id, t: msgTime, text: '', voice });
      }

      const me = socket.data.profile, mySid = socket.data.sid;
      if (!col || !me || controls.dm === false) return ack({ ok: false, reason: 'no_profile' });
      if (!windowAllowed(socket, 'dmTimes', DM_WINDOW_MS, DM_MAX)) return ack({ ok: false, reason: 'rate' });
      const friend = await resolveFriend(mySid, p.username);
      if (!friend || blockedSids(mySid, friend.sid)) return ack({ ok: false, reason: 'not_friends' });
      if(friend.sid!==meta.destination)return ack({ok:false,reason:'not_friends'});
      const at = new Date();
      const r = await col.dms.insertOne({
        pair: pairKey(mySid, friend.sid), from: mySid, to: friend.sid,
        fromName: me.username, fromGender: me.gender, toName: friend.username, toGender: friend.gender,
        text: '', voice, at, seen: false
      });
      metric('dm'); metric('dm_voice');metric('voiceBytes',info.bytes); visit(mySid);
      adminNs.emit('dm-media', { kind: 'voice', pair: pairKey(mySid, friend.sid), from: me.username, to: friend.username, at: at.getTime() });
      const id = String(r.insertedId);
      emitToSid(friend.sid, 'dm', { with: me.username, mine: false, id, text: '', voice, at: at.getTime() });
      emitToSid(mySid, 'dm', { with: friend.username, mine: true, id, text: '', voice, at: at.getTime() }, socket);
      pushToSid(friend.sid, { title: 'নতুন ভয়েস মেসেজ', body: '@' + me.username + ' আপনাকে ভয়েস মেসেজ পাঠিয়েছেন', url: '/', tag: 'dm-' + mySid }).catch(() => {});
      ack({ ok: true, id, text: '', voice, at: at.getTime() });
    } catch (e) {
      console.warn('[voice] send failed: ' + (e && e.message ? e.message : e));
      ack({ ok: false, reason: 'error' });
    }
  });

  /* ---- Messenger-style extras: typing indicator and message reactions (mutual-follow DMs only) ---- */
  socket.on('dm-presence', (p) => {
    const w = p && typeof p.with === 'string' ? p.with.trim().slice(0, 40) : '';
    socket.data.dmWith = w === '__support__' ? w : w.toLowerCase();
    if(socket.data.dmWith)removeTicQueued(socket);
  });
  socket.on('dm-typing', async (p) => {
    try {
      const me = socket.data.profile;
      if (!col || !me || controls.dm === false || controls.maintenance || !p) return;
      if (!windowAllowed(socket, 'typingTimes', 10000, 8)) return;
      const friend = await resolveFriend(socket.data.sid, p.username);
      if (!friend || blockedSids(socket.data.sid, friend.sid)) return;
      emitToSid(friend.sid, 'dm-typing', { with: me.username, on: !!p.on });
    } catch (e) { /* typing is best effort */ }
  });

  const DM_REACTIONS = ['❤️', '😂', '😮', '😢', '😡', '👍'];
  socket.on('dm-react', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      const me = socket.data.profile, mySid = socket.data.sid;
      if (!col || !ObjectId || !me || controls.dm === false || controls.maintenance) return ack({ ok: false, reason: 'disabled' });
      if (!p || typeof p.id !== 'string' || !/^[a-f0-9]{24}$/.test(p.id)) return ack({ ok: false, reason: 'invalid' });
      const emoji = p.emoji === '' || p.emoji == null ? '' : p.emoji;
      if (emoji !== '' && !DM_REACTIONS.includes(emoji)) return ack({ ok: false, reason: 'invalid' });
      if (!windowAllowed(socket, 'dmReactTimes', 10000, 12)) return ack({ ok: false, reason: 'rate' });
      const friend = await resolveFriend(mySid, p.username);
      if (!friend || blockedSids(mySid, friend.sid)) return ack({ ok: false, reason: 'not_friends' });
      const doc = await col.dms.findOne({ _id: new ObjectId(p.id), pair: pairKey(mySid, friend.sid) });
      if (!doc) return ack({ ok: false, reason: 'invalid' });
      const field = doc.from === mySid ? 'reactFrom' : 'reactTo';
      if (emoji) { metric('dm_react'); await col.dms.updateOne({ _id: doc._id }, { $set: { [field]: emoji } }); }
      else await col.dms.updateOne({ _id: doc._id }, { $unset: { [field]: '' } });
      const upd = { ...doc };
      if (emoji) upd[field] = emoji; else delete upd[field];
      emitToSid(friend.sid, 'dm-react', { with: me.username, id: p.id, rx: rxView(upd, friend.sid) });
      emitToSid(mySid, 'dm-react', { with: friend.username, id: p.id, rx: rxView(upd, mySid) }, socket);
      if (emoji && doc.from !== mySid) {
        pushToSid(friend.sid, { title: 'নতুন রিঅ্যাকশন', body: '@' + me.username + ' আপনার মেসেজে ' + emoji + ' দিয়েছেন', url: '/', tag: 'dm-' + mySid }).catch(() => {});
      }
      ack({ ok: true, rx: rxView(upd, mySid) });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  socket.on('dm-history', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      if (!socket.data.profile) return ack({ ok: false, reason: 'no_profile' });
      const mySid = socket.data.sid;
      const friend = await resolveFriend(mySid, p && p.username);
      if (!friend) return ack({ ok: false, reason: 'not_friends' });
      const docs = await col.dms.find({ pair: pairKey(mySid, friend.sid) }).sort({ at: -1 }).limit(DM_HISTORY_MAX).toArray();
      docs.reverse();
      ack({
        ok: true,
        username: friend.username,
        online: sidSockets.has(friend.sid),
        messages: docs.map((m) => ({ id: String(m._id), mine: m.from === mySid, deleted:m.deleted,edited:m.edited,text: m.text, image: m.image || null, voice: m.voice || null, at: m.at.getTime(), seen: !!m.seen, rx: rxView(m, mySid) }))
      });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  // This user opened the conversation: mark the friend's messages as seen and tell the friend.
  socket.on('dm-read', async (p, cb) => {
    const ack = typeof cb === 'function' ? cb : () => {};
    try {
      if (!col) return ack({ ok: false, reason: 'db_off' });
      const me = socket.data.profile;
      if (!me) return ack({ ok: false, reason: 'no_profile' });
      const mySid = socket.data.sid;
      const friend = await resolveFriend(mySid, p && p.username);
      if (!friend) return ack({ ok: false, reason: 'not_friends' });
      const r = await col.dms.updateMany({ from: friend.sid, to: mySid, seen: false }, { $set: { seen: true } });
      if (r.modifiedCount > 0) emitToSid(friend.sid, 'dm-seen', { with: me.username });
      emitToSid(mySid, 'social-changed', {}, socket);
      ack({ ok: true, marked: r.modifiedCount });
    } catch (e) {
      ack({ ok: false, reason: 'error' });
    }
  });

  socket.on('disconnect', (reason) => {
    removeFromQueue(socket);
    dropTic(socket,'disconnect');
    const r = roomOf.get(socket.id);
    if (r && !socket.data.superseded) {
      if (GRACE_REASONS.has(reason)) startGrace(socket, r); // network drop / screen lock: 12s grace
      else endChat(socket);                                  // deliberate leave: end now
    }
    if(col&&socket.data.profile)col.users.updateOne({sid:socket.data.sid},{$set:{lastSeen:new Date()}}).catch(failOps);
    sidDisconnect(socket.data.sid, socket);
    const c = (ipCount.get(ip) || 1) - 1;
    if (c <= 0) ipCount.delete(ip);
    else ipCount.set(ip, c);
  });

  // Returning after a network drop / screen lock / page reload: take the old seat back.
  const rt = socket.handshake.auth && socket.handshake.auth.rt;
  if (typeof rt === 'string' && rt) {
    const ref = resumeIndex.get(rt);
    if (ref && rooms.has(ref.room.id)&&ref.room[ref.side.toLowerCase()].data.sid===socket.data.sid) resumeRoom(socket, ref);
    else socket.emit('resume-failed');
  }
});

/* ------------------------- Periodic jobs ------------------------- */
// Public live online counter (only when it changes)
let lastOnline = -1;
setInterval(() => {
  const n = io.of('/').sockets.size;
  notePeak();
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

// Save counters (peak online, total rooms created) to MongoDB
setInterval(() => {
  const p = flushStats();
  if (p) {
    inflight.add(p);
    p.finally(() => inflight.delete(p));
  }
}, STATS_FLUSH_MS);

// Check MongoDB Atlas storage usage and auto-prune oldest chats/DMs before reaching 500MB
setInterval(() => {
  pruneStorageIfNeeded().catch(() => {});
}, DB_PRUNE_INTERVAL_MS);

// Housekeeping
setInterval(() => {
  const now = Date.now();
  adminTokens.forEach((exp, t) => {
    if (now > exp) { adminTokens.delete(t);identities.delete(t); }
  });
  loginFails.forEach((f, ip) => {
    if (now > f.resetAt) loginFails.delete(ip);
  });
  banIp.forEach((b, k) => {
    if (now > b.exp) banIp.delete(k);
  });
  let bansDropped = false;
  banSid.forEach((b, k) => {
    if (now > b.exp) {
      banSid.delete(k);
      bansDropped = true;
    }
  });
  if (bansDropped) pushBans();
  muteSid.forEach((until, k) => {
    if (now > until) muteSid.delete(k);
  });
  if (warnCount.size > 5000) warnCount.clear();
  let dropped = false;
  reports.forEach((rp, id) => {
    if (!col && rp.reviewed && now - rp.at > REPORT_TTL_MS) {
      reports.delete(id);
      dropped = true;
    }
  });
  if (dropped) pushReports();
  if (broadcast && now - broadcast.at > BROADCAST_TTL_MS) {
    broadcast = null;
    io.emit('announcement-clear');
  }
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

// A database or webhook hiccup must never take the whole server down.
process.on('unhandledRejection', (e) => {
  console.warn('[unhandledRejection] ' + (e && e.message ? e.message : e));
});
process.on('uncaughtException', (e) => {
  console.error('[uncaughtException] ' + (e && e.stack ? e.stack : e));
});

connectDb().then(() => server.listen(PORT, () => {
  console.log('RU Strangers running on port ' + PORT);
}));

// On restart/redeploy, flush live rooms to the archive (if enabled) before exiting.
let shuttingDown = false;
process.on('SIGTERM', () => {
  if (shuttingDown) return;
  shuttingDown = true;
  rooms.forEach((room) => endRoom(room, 'server_restart'));
  const fp = flushStats();
  if (fp) inflight.add(fp);
  io.close();
  const done = () => process.exit(0);
  Promise.race([
    Promise.allSettled(Array.from(inflight)),
    new Promise((resolve) => setTimeout(resolve, 4500))
  ]).then(done, done);
});