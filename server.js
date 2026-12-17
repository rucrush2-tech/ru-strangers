const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  pingTimeout: 60000,
  pingInterval: 25000
});

app.use(express.static(path.join(__dirname, 'public')));

// হেলথ চেক ও অটো-পিং এন্ডপয়েন্ট
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'alive',
    online: io.engine.clientsCount,
    uptime: Math.floor(process.uptime())
  });
});

// সিম্পল ব্যাড-ওয়ার্ড ফিল্টার (চাইলে আরও শব্দ যোগ করতে পারেন)
const BAD_WORDS = ['mc', 'bc', 'madarchod', 'banchod', 'magi', 'khanki', 'chuda', 'fuck', 'bitch'];
function filterMessage(text) {
  let clean = text;
  BAD_WORDS.forEach((word) => {
    const regex = new RegExp(`\\b${word}\\b`, 'gi');
    clean = clean.replace(regex, '***');
  });
  return clean;
}

// ম্যাচিং কিউ (টপিক অনুযায়ী)
const waitingQueue = [];

function broadcastOnlineCount() {
  io.emit('online_count', io.engine.clientsCount);
}

function removeFromQueue(socketId) {
  const idx = waitingQueue.findIndex((item) => item.socket.id === socketId);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function disconnectPartner(socket) {
  removeFromQueue(socket.id);
  if (socket.partner) {
    const partner = socket.partner;
    partner.partner = null;
    socket.partner = null;
    partner.emit('stranger_disconnected');
  }
}

io.on('connection', (socket) => {
  socket.blockedIds = new Set();
  socket.msgTimestamps = [];
  broadcastOnlineCount();

  socket.on('find_stranger', (topic = 'all') => {
    disconnectPartner(socket);
    const safeTopic = ['all', 'adda', 'study', 'confession'].includes(topic) ? topic : 'all';

    // কিউ থেকে ম্যাচ খোঁজা (ব্লক করা ইউজার বাদে)
    let matchIdx = waitingQueue.findIndex((item) => {
      if (!item.socket.connected || item.socket.id === socket.id) return false;
      if (socket.blockedIds.has(item.socket.id) || item.socket.blockedIds.has(socket.id)) return false;
      if (safeTopic === 'all' || item.topic === 'all') return true;
      return item.topic === safeTopic;
    });

    if (matchIdx !== -1) {
      const match = waitingQueue.splice(matchIdx, 1)[0];
      const partner = match.socket;

      socket.partner = partner;
      partner.partner = socket;

      const commonTopic = safeTopic === partner.topic ? safeTopic : (safeTopic !== 'all' ? safeTopic : match.topic);
      socket.emit('matched', { topic: commonTopic });
      partner.emit('matched', { topic: commonTopic });
    } else {
      waitingQueue.push({ socket, topic: safeTopic });
      socket.emit('waiting');
    }
  });

  socket.on('send_message', ({ id, text }) => {
    if (!socket.partner || typeof text !== 'string') return;

    // স্প্যাম প্রোটেকশন (৩ সেকেন্ডে সর্বোচ্চ ৫টি মেসেজ)
    const now = Date.now();
    socket.msgTimestamps = socket.msgTimestamps.filter((t) => now - t < 3000);
    if (socket.msgTimestamps.length >= 5) {
      socket.emit('system_warning', 'একটু ধীরে মেসেজ পাঠান!');
      return;
    }
    socket.msgTimestamps.push(now);

    const trimmed = text.trim().slice(0, 1000);
    if (!trimmed) return;

    const filtered = filterMessage(trimmed);
    socket.partner.emit('receive_message', {
      id: typeof id === 'string' ? id : String(now),
      text: filtered
    });
  });

  socket.on('react_message', ({ msgId, emoji }) => {
    const allowed = ['❤️', '😂', '😮', '😢', '👍'];
    if (socket.partner && allowed.includes(emoji) && typeof msgId === 'string') {
      socket.partner.emit('receive_reaction', { msgId, emoji });
    }
  });

  socket.on('typing', () => {
    if (socket.partner) socket.partner.emit('stranger_typing');
  });

  socket.on('stop_typing', () => {
    if (socket.partner) socket.partner.emit('stranger_stop_typing');
  });

  socket.on('block_stranger', () => {
    if (socket.partner) {
      socket.blockedIds.add(socket.partner.id);
    }
    disconnectPartner(socket);
  });

  socket.on('leave_chat', () => {
    disconnectPartner(socket);
  });

  socket.on('disconnect', () => {
    disconnectPartner(socket);
    setTimeout(broadcastOnlineCount, 150);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`RU Strangers server running on port ${PORT}`);

  // প্রতি ১০ মিনিট পর পর অটো-পিং (সার্ভার স্লিপ মোড ঠেকাতে)
  const APP_URL = process.env.RENDER_EXTERNAL_URL || 'https://ru-strangers.onrender.com';
  setInterval(async () => {
    try {
      const res = await fetch(`${APP_URL}/health`);
      console.log(`[Auto-Ping] ${new Date().toISOString()} -> Status: ${res.status}`);
    } catch (err) {
      console.log('[Auto-Ping] Failed:', err.message);
    }
  }, 10 * 60 * 1000); // ১০ মিনিট
});