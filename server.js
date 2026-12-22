const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const TWO_DAYS_MS = 48 * 60 * 60 * 1000;
const SESSION_TTL_MS = 12 * 60 * 60 * 1000;
const RECONNECT_GRACE_MS = 60 * 1000; // 60秒以内なら再接続で復帰可能
const MAX_IMAGE_DATAURL_LEN = 1_500_000; // 約1.1MBまで
const MAX_STORED_ROOMS = 500;
const MAX_SEEN_CLIENTS = 2000;

const VALID_REACTIONS = new Set(['like', 'agree', 'god']);
const REACTION_LABELS = {
  like: 'いいね！',
  agree: 'わかるなぁ',
  god: '神でヤバい'
};

const DEFAULT_TOPICS = [
  'デュエマを始めた時期は？',
  '1番長く使ったデッキは？',
  '次の殿堂発表、何がかかると思う？',
  '公式大会での戦績はある？',
  '1番好きな文明',
  'いつも新弾が出たらBOXで買う？シングル？',
  '今まで買ったなかで1番高かったカードは？',
  '好きなデッキ系統は？例:殴って勝つ、ループして勝つ、コントロールして勝つ',
  '好きなデュエマYouTuberは？',
  'オススメしたいデッキは？',
  '好きな種族は？',
  'いつも使ってる、またはオススメのスリーブは？',
  'フォーマットは何が好き？例:オリジナル、アドバンス、デュエパーティーなど',
  '10コスト以上で好きなカードは？',
  'パックで当てた中で1番レアなカードは？',
  '過去1番楽しかった環境は？',
  '初めて組んだデッキは？',
  '過去一番好きではなかったカードは？',
  '好きな文明の組み合わせは？例:火、水、光文明',
  'デュエマの中で1番好きなレアリティは？',
  'デュエマのアニメは見てる？',
  '新枠か旧枠のカードだったらどっちが好き？',
  'もし今新しくデッキを組むなら何を組む？',
  'デュエルマスターズプレイスはしてる？',
  '持っていたデッキが殿堂発表で使えなくなったことはある？',
  '好きなメタカードは？',
  'デュエキング歌える？',
  'もし行けるなら、カードショップで働いてみたい？',
  '好きな3コスト以下のカードはある？',
  '公式から神アートは買ったことある？',
  '1番好きな殿堂、プレ殿入りカードは？',
  '今1番再録して欲しいカードは？',
  'デュエマはいつまで続くと思う？',
  '1番可愛いと思うカードは？',
  '自分をカードに表すとしたら何？',
  '相手が絶ッ対知らないと思うマイナーなカードを1つ挙げてみて',
  'イラストが1番好きなカードは？',
  'シャカパチはする？',
  'デュエマの背景ストーリーはよく見る？',
  'ドラゴンと言えば何のカードを思い浮かべる？',
  'ドラゴン娘になりたくないっ！は見てる？',
  '好きなシールドトリガーは？',
  '普段CSは出てる？',
  '超CSやGPなどの大型大会には出たことはある？',
  '1番最初に剥いたパックは？',
  '過去1番面白くなかった環境はある？',
  '訳もなく暇つぶしにカードショップに行きがち？',
  '相手に出されて1番びっくりしたカードは？',
  '持ってるカードぜんぶでどれくらい？',
  '殿堂解除して欲しいカードは？',
  'デッキは何を参考にして組む？',
  '新弾は初日に買う？それとも落ち着いてから？',
  '今年1番買ってよかったカードは？',
  '昔このカード値段高かったよね…ってカードある？',
  '何をキッカケにデュエマを始めた？',
  '1人回しは結構する？',
  'デッキのカードのバージョンは揃える？バラバラ？',
  '「ガ」から始まる名前で今思い浮かべたカードは？'
];

const DATA_DIR = path.join(__dirname, 'data');
const STORE_PATH = path.join(DATA_DIR, 'store.json');
const ENV_ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 5e6,
  pingInterval: 20000,
  pingTimeout: 25000
});

app.set('trust proxy', 1);
app.use(express.json({ limit: '1mb' }));

// =====================================
// 永続データ読み込み・保存
// =====================================
let store = {
  topics: [],
  rooms: [],
  seenTopics: {}, // clientId -> { ids: string[], updatedAt: number }
  bannedClients: [], // { clientId, nickname, reason, bannedAt }[]
  defaultTopicsSeeded: false,
  adminPasswordHash: null,
  adminPasswordSalt: null
};

function ensureDataDir() {
  if (!fs.existsSync(DATA_DIR)) {
    fs.mkdirSync(DATA_DIR, { recursive: true });
  }
}

function loadStore() {
  try {
    ensureDataDir();
    if (fs.existsSync(STORE_PATH)) {
      const raw = fs.readFileSync(STORE_PATH, 'utf8');
      const parsed = JSON.parse(raw);
      store = {
        topics: Array.isArray(parsed.topics) ? parsed.topics : [],
        rooms: Array.isArray(parsed.rooms) ? parsed.rooms : [],
        seenTopics: parsed.seenTopics && typeof parsed.seenTopics === 'object' ? parsed.seenTopics : {},
        bannedClients: Array.isArray(parsed.bannedClients) ? parsed.bannedClients : [],
        defaultTopicsSeeded: Boolean(parsed.defaultTopicsSeeded),
        adminPasswordHash: parsed.adminPasswordHash || null,
        adminPasswordSalt: parsed.adminPasswordSalt || null
      };
    }
  } catch (err) {
    console.error('Failed to load store.json:', err.message);
  }
}

function seedDefaultTopics() {
  if (store.defaultTopicsSeeded) return;
  const existingTexts = new Set(store.topics.map((t) => t.text));
  const now = Date.now();
  DEFAULT_TOPICS.forEach((text, index) => {
    if (!existingTexts.has(text)) {
      store.topics.push({
        id: 'default_' + String(index + 1).padStart(2, '0'),
        text,
        createdAt: now + index
      });
      existingTexts.add(text);
    }
  });
  store.defaultTopicsSeeded = true;
  scheduleSave();
}

let saveTimer = null;
function scheduleSave() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      ensureDataDir();
      const tmpPath = STORE_PATH + '.tmp';
      fs.writeFileSync(tmpPath, JSON.stringify(store), 'utf8');
      fs.renameSync(tmpPath, STORE_PATH);
    } catch (err) {
      console.error('Failed to save store.json:', err.message);
    }
  }, 400);
}

// 48時間（2日）を過ぎた会話・画像を自動削除
function pruneExpiredRooms() {
  const cutoff = Date.now() - TWO_DAYS_MS;
  let changed = false;

  const nextRooms = [];
  for (const room of store.rooms) {
    const beforeLen = room.messages.length;
    room.messages = room.messages.filter((m) => m.timestamp >= cutoff);
    if (room.messages.length !== beforeLen) changed = true;

    const isActive = activeRooms.has(room.id);
    if (!isActive && room.messages.length === 0 && (room.createdAt || 0) < cutoff) {
      changed = true;
      continue;
    }
    nextRooms.push(room);
  }

  if (nextRooms.length > MAX_STORED_ROOMS) {
    nextRooms.sort((a, b) => (b.lastActivityAt || b.createdAt || 0) - (a.lastActivityAt || a.createdAt || 0));
    nextRooms.length = MAX_STORED_ROOMS;
    changed = true;
  }

  store.rooms = nextRooms;
  if (changed) scheduleSave();
}

// 既出お題履歴の管理（クライアント単位で非重複を維持）
function getClientSeenSet(clientId, validIds) {
  const entry = store.seenTopics[clientId];
  const ids = entry && Array.isArray(entry.ids) ? entry.ids : [];
  const result = new Set();
  for (const id of ids) {
    if (validIds.has(id)) result.add(id);
  }
  return result;
}

function saveClientSeenSet(clientId, seenSet) {
  store.seenTopics[clientId] = {
    ids: Array.from(seenSet),
    updatedAt: Date.now()
  };

  const keys = Object.keys(store.seenTopics);
  if (keys.length > MAX_SEEN_CLIENTS) {
    keys.sort((a, b) => (store.seenTopics[a]?.updatedAt || 0) - (store.seenTopics[b]?.updatedAt || 0));
    const excess = keys.length - MAX_SEEN_CLIENTS;
    for (let i = 0; i < excess; i++) {
      delete store.seenTopics[keys[i]];
    }
  }
  scheduleSave();
}

// =====================================
// 認証・BANユーティリティ
// =====================================
const adminSessions = new Map(); // token -> expiresAt
const loginAttempts = new Map(); // ip -> { count, resetAt }

function hashPassword(password, salt) {
  return crypto.scryptSync(password, salt, 64).toString('hex');
}

function safeEqual(a, b) {
  const bufA = Buffer.from(String(a), 'utf8');
  const bufB = Buffer.from(String(b), 'utf8');
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function verifyAdminPassword(input) {
  if (typeof input !== 'string' || !input) return false;
  if (ENV_ADMIN_PASSWORD) {
    return safeEqual(input, ENV_ADMIN_PASSWORD);
  }
  if (!store.adminPasswordHash || !store.adminPasswordSalt) return false;
  const derived = hashPassword(input, store.adminPasswordSalt);
  return safeEqual(derived, store.adminPasswordHash);
}

function createAdminToken() {
  const token = crypto.randomBytes(32).toString('hex');
  adminSessions.set(token, Date.now() + SESSION_TTL_MS);
  return token;
}

function requireAdmin(req, res, next) {
  const auth = req.headers.authorization || '';
  const match = auth.match(/^Bearer\s+([a-f0-9]+)$/i);
  if (!match) return res.status(401).json({ error: '認証が必要です' });

  const token = match[1];
  const expiresAt = adminSessions.get(token);
  if (!expiresAt || expiresAt < Date.now()) {
    adminSessions.delete(token);
    return res.status(401).json({ error: 'セッションの有効期限が切れました' });
  }
  req.adminToken = token;
  next();
}

function isClientBanned(clientId) {
  if (!clientId) return false;
  return store.bannedClients.some((b) => b.clientId === clientId);
}

function cleanText(val, maxLen, fallback = '') {
  if (typeof val !== 'string') return fallback;
  const trimmed = val.trim().replace(/\r\n/g, '\n');
  if (!trimmed) return fallback;
  return trimmed.slice(0, maxLen);
}

function cleanClientId(val, fallback) {
  if (typeof val === 'string' && /^[a-zA-Z0-9_-]{8,64}$/.test(val)) {
    return val;
  }
  return fallback;
}

function getClientIp(req) {
  return (req.ip || req.socket.remoteAddress || 'unknown').toString();
}

function checkLoginRateLimit(ip) {
  const now = Date.now();
  const entry = loginAttempts.get(ip);
  if (!entry || entry.resetAt < now) return { blocked: false };
  return { blocked: entry.count >= 10 };
}

function recordLoginFailure(ip) {
  const now = Date.now();
  const entry = loginAttempts.get(ip);
  if (!entry || entry.resetAt < now) {
    loginAttempts.set(ip, { count: 1, resetAt: now + 15 * 60 * 1000 });
  } else {
    entry.count += 1;
  }
}

function clearLoginFailure(ip) {
  loginAttempts.delete(ip);
}

// =====================================
// ルーティング & 管理API
// =====================================
app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

app.get(['/admin', '/admin/'], (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});

app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/admin/status', (req, res) => {
  const usesEnvPassword = Boolean(ENV_ADMIN_PASSWORD);
  const needsSetup = !usesEnvPassword && !store.adminPasswordHash;
  res.json({ needsSetup, usesEnvPassword });
});

app.post('/api/admin/setup', (req, res) => {
  if (ENV_ADMIN_PASSWORD) {
    return res.status(400).json({ error: '環境変数 ADMIN_PASSWORD が設定されています' });
  }
  if (store.adminPasswordHash) {
    return res.status(400).json({ error: 'すでにパスワードは設定されています' });
  }
  const password = typeof req.body?.password === 'string' ? req.body.password : '';
  if (password.length < 6) {
    return res.status(400).json({ error: 'パスワードは6文字以上で設定してください' });
  }
  const salt = crypto.randomBytes(16).toString('hex');
  store.adminPasswordSalt = salt;
  store.adminPasswordHash = hashPassword(password, salt);
  scheduleSave();
  const token = createAdminToken();
  res.json({ token });
});

app.post('/api/admin/login', (req, res) => {
  const ip = getClientIp(req);
  if (checkLoginRateLimit(ip).blocked) {
    return res.status(429).json({ error: '試行回数が上限に達しました。15分後にお試しください' });
  }
  const password = typeof req.body?.password === 'string' ? req.body.password : '';
  if (!verifyAdminPassword(password)) {
    recordLoginFailure(ip);
    return res.status(401).json({ error: 'パスワードが違います' });
  }
  clearLoginFailure(ip);
  const token = createAdminToken();
  res.json({ token });
});

app.post('/api/admin/logout', requireAdmin, (req, res) => {
  adminSessions.delete(req.adminToken);
  res.json({ ok: true });
});

app.get('/api/admin/stats', requireAdmin, (req, res) => {
  pruneExpiredRooms();
  res.json({
    onlineCount: io.engine.clientsCount,
    waitingCount: waitingQueue.length,
    activeRooms: activeRooms.size,
    storedRooms: store.rooms.length,
    topicCount: store.topics.length
  });
});

app.get('/api/admin/rooms', requireAdmin, (req, res) => {
  pruneExpiredRooms();
  const list = [...store.rooms]
    .sort((a, b) => (b.lastActivityAt || b.createdAt) - (a.lastActivityAt || a.createdAt))
    .map((r) => ({
      id: r.id,
      createdAt: r.createdAt,
      lastActivityAt: r.lastActivityAt,
      active: activeRooms.has(r.id),
      reported: Boolean(r.reported),
      reportCount: Array.isArray(r.reports) ? r.reports.length : 0,
      participants: r.participants,
      messageCount: r.messages.length,
      imageCount: r.messages.filter((m) => m.type === 'image').length
    }));
  res.json({ rooms: list });
});

app.get('/api/admin/rooms/:id', requireAdmin, (req, res) => {
  pruneExpiredRooms();
  const room = store.rooms.find((r) => r.id === req.params.id);
  if (!room) return res.status(404).json({ error: '履歴が見つかりません' });
  res.json({ room });
});

app.delete('/api/admin/rooms/:id', requireAdmin, (req, res) => {
  const idx = store.rooms.findIndex((r) => r.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: '履歴が見つかりません' });
  store.rooms.splice(idx, 1);
  scheduleSave();
  res.json({ ok: true });
});

app.get('/api/admin/topics', requireAdmin, (req, res) => {
  res.json({ topics: store.topics });
});

app.post('/api/admin/topics', requireAdmin, (req, res) => {
  const text = cleanText(req.body?.text, 120, '');
  if (!text) return res.status(400).json({ error: 'お題を入力してください' });
  const topic = {
    id: crypto.randomUUID(),
    text,
    createdAt: Date.now()
  };
  store.topics.unshift(topic);
  scheduleSave();
  res.json({ topic });
});

app.delete('/api/admin/topics/:id', requireAdmin, (req, res) => {
  const idx = store.topics.findIndex((t) => t.id === req.params.id);
  if (idx === -1) return res.status(404).json({ error: 'お題が見つかりません' });
  store.topics.splice(idx, 1);
  scheduleSave();
  res.json({ ok: true });
});

app.get('/api/admin/bans', requireAdmin, (req, res) => {
  res.json({ bans: store.bannedClients });
});

app.post('/api/admin/bans', requireAdmin, (req, res) => {
  const clientId = cleanClientId(req.body?.clientId, '');
  if (!clientId) return res.status(400).json({ error: '有効な端末IDがありません' });

  if (!isClientBanned(clientId)) {
    const entry = {
      clientId,
      nickname: cleanText(req.body?.nickname, 30, '不明'),
      reason: cleanText(req.body?.reason, 120, '規約違反'),
      bannedAt: Date.now()
    };
    store.bannedClients.unshift(entry);
    scheduleSave();
  }

  // 現在オンラインで待機中・チャット中なら即座に強制退出させる
  for (const [, s] of io.sockets.sockets) {
    if (s.data.clientId === clientId) {
      removeFromQueue(s.id);
      leaveCurrentRoom(s, true);
      s.emit('error_notice', { message: '利用規約違反により利用が停止されました' });
    }
  }

  res.json({ ok: true, bans: store.bannedClients });
});

app.delete('/api/admin/bans/:clientId', requireAdmin, (req, res) => {
  const clientId = req.params.clientId;
  const idx = store.bannedClients.findIndex((b) => b.clientId === clientId);
  if (idx === -1) return res.status(404).json({ error: '対象が見つかりません' });
  store.bannedClients.splice(idx, 1);
  scheduleSave();
  res.json({ ok: true });
});

app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// =====================================
// Socket.IO マッチング（TCG単一）・チャット処理
// =====================================
let waitingQueue = []; // { socketId, joinedAt }[]
const activeRooms = new Map(); // roomId -> { socketIds, clientMap, usedTopicIds, lastTopicId }
const pendingDisconnects = new Map(); // clientId -> { roomId, timer }

function broadcastOnlineCount() {
  io.emit('online_count', { count: io.engine.clientsCount });
}

function removeFromQueue(socketId) {
  waitingQueue = waitingQueue.filter((item) => item.socketId !== socketId);
}

function getRoomRecord(roomId) {
  return store.rooms.find((r) => r.id === roomId) || null;
}

function leaveCurrentRoom(socket, notifyPartner) {
  const roomId = socket.data.roomId;
  if (!roomId) return;

  const clientId = socket.data.clientId;
  if (clientId && pendingDisconnects.has(clientId)) {
    clearTimeout(pendingDisconnects.get(clientId).timer);
    pendingDisconnects.delete(clientId);
  }

  socket.leave(roomId);
  socket.data.roomId = null;

  const active = activeRooms.get(roomId);
  if (active) {
    if (notifyPartner) {
      socket.to(roomId).emit('partner_typing', { isTyping: false });
      socket.to(roomId).emit('partner_left', {
        message: '相手がチャットから退出しました'
      });
    }
    active.socketIds = active.socketIds.filter((id) => id !== socket.id);
    if (active.socketIds.length < 2) {
      activeRooms.delete(roomId);
    }
  }
}

io.on('connection', (socket) => {
  socket.data.roomId = null;
  socket.data.profile = null;
  socket.data.clientId = socket.id;
  socket.data.lastMsgAt = 0;
  socket.data.lastTopicAt = 0;
  socket.data.lastImgAt = 0;
  socket.data.lastReactAt = 0;

  broadcastOnlineCount();

  // スマホのバックグラウンド復帰・一瞬の切断から自動で元の部屋に戻す
  socket.on('resume_room', (payload) => {
    const clientId = cleanClientId(payload?.clientId, '');
    if (!clientId) return;
    socket.data.clientId = clientId;

    const pending = pendingDisconnects.get(clientId);
    if (!pending) return;

    const active = activeRooms.get(pending.roomId);
    if (!active) {
      pendingDisconnects.delete(clientId);
      return;
    }

    clearTimeout(pending.timer);
    pendingDisconnects.delete(clientId);

    // 古い socketId を新しい socket.id に差し替え
    const oldSocketId = Object.keys(active.clientMap).find((sid) => active.clientMap[sid] === clientId);
    if (oldSocketId) {
      delete active.clientMap[oldSocketId];
      active.socketIds = active.socketIds.filter((id) => id !== oldSocketId);
    }
    active.clientMap[socket.id] = clientId;
    active.socketIds.push(socket.id);

    socket.join(pending.roomId);
    socket.data.roomId = pending.roomId;

    const room = getRoomRecord(pending.roomId);
    const me = room?.participants?.find((p) => p.clientId === clientId);
    if (me) {
      socket.data.profile = {
        nickname: me.nickname,
        favoriteCard: me.favoriteCard,
        playstyle: me.playstyle
      };
    }

    socket.emit('room_resumed', { roomId: pending.roomId });
    socket.to(pending.roomId).emit('partner_reconnected', {
      message: '相手が再接続しました'
    });
  });

  socket.on('find_match', (payload) => {
    leaveCurrentRoom(socket, true);
    removeFromQueue(socket.id);

    const clientId = cleanClientId(payload?.clientId, socket.id);
    socket.data.clientId = clientId;

    if (isClientBanned(clientId)) {
      socket.emit('error_notice', { message: '現在この端末は利用停止中です' });
      return;
    }

    const profile = {
      nickname: cleanText(payload?.nickname, 20, '名無しのデュエリスト'),
      favoriteCard: cleanText(payload?.favoriteCard, 40, '秘密'),
      playstyle: payload?.playstyle === 'gachi' ? 'gachi' : 'casual'
    };
    socket.data.profile = profile;

    // 切断済み・参加済みの待機者を掃除しながらマッチング
    while (waitingQueue.length > 0) {
      const candidate = waitingQueue.shift();
      if (candidate.socketId === socket.id) continue;
      const partnerSocket = io.sockets.sockets.get(candidate.socketId);
      if (!partnerSocket || partnerSocket.data.roomId) continue;

      const roomId = crypto.randomUUID();
      const now = Date.now();
      const p1 = { socketId: partnerSocket.id, ...partnerSocket.data.profile };
      const p2 = { socketId: socket.id, ...profile };

      const roomRecord = {
        id: roomId,
        mode: 'tcg',
        createdAt: now,
        lastActivityAt: now,
        reported: false,
        reports: [],
        participants: [
          {
            id: p1.socketId,
            clientId: partnerSocket.data.clientId || p1.socketId,
            nickname: p1.nickname,
            favoriteCard: p1.favoriteCard,
            playstyle: p1.playstyle
          },
          {
            id: p2.socketId,
            clientId,
            nickname: p2.nickname,
            favoriteCard: p2.favoriteCard,
            playstyle: p2.playstyle
          }
        ],
        messages: []
      };

      store.rooms.push(roomRecord);
      scheduleSave();

      const clientMap = {
        [partnerSocket.id]: partnerSocket.data.clientId || partnerSocket.id,
        [socket.id]: clientId
      };

      activeRooms.set(roomId, {
        socketIds: [partnerSocket.id, socket.id],
        clientMap,
        usedTopicIds: new Set(),
        lastTopicId: null
      });

      partnerSocket.join(roomId);
      socket.join(roomId);
      partnerSocket.data.roomId = roomId;
      socket.data.roomId = roomId;

      const validIds = new Set(store.topics.map((t) => t.id));
      const p1Remaining = Math.max(0, validIds.size - getClientSeenSet(clientMap[partnerSocket.id], validIds).size);
      const p2Remaining = Math.max(0, validIds.size - getClientSeenSet(clientMap[socket.id], validIds).size);

      partnerSocket.emit('match_found', {
        roomId,
        partner: {
          nickname: p2.nickname,
          favoriteCard: p2.favoriteCard,
          playstyle: p2.playstyle
        },
        totalTopics: validIds.size,
        remainingTopics: p1Remaining
      });

      socket.emit('match_found', {
        roomId,
        partner: {
          nickname: p1.nickname,
          favoriteCard: p1.favoriteCard,
          playstyle: p1.playstyle
        },
        totalTopics: validIds.size,
        remainingTopics: p2Remaining
      });
      return;
    }

    waitingQueue.push({ socketId: socket.id, joinedAt: Date.now() });
    socket.emit('waiting');
  });

  socket.on('cancel_search', () => {
    removeFromQueue(socket.id);
  });

  socket.on('typing', (payload) => {
    const roomId = socket.data.roomId;
    if (!roomId || !activeRooms.has(roomId)) return;
    socket.to(roomId).emit('partner_typing', {
      isTyping: Boolean(payload?.isTyping)
    });
  });

  socket.on('send_message', (payload) => {
    const roomId = socket.data.roomId;
    if (!roomId || !activeRooms.has(roomId)) return;

    const now = Date.now();
    if (now - socket.data.lastMsgAt < 250) return;
    socket.data.lastMsgAt = now;

    const text = cleanText(payload?.text, 500, '');
    if (!text) return;

    const msg = {
      id: crypto.randomUUID(),
      type: 'text',
      senderId: socket.id,
      senderName: socket.data.profile?.nickname || '名無しのデュエリスト',
      text,
      reactions: { like: [], agree: [], god: [] },
      timestamp: now
    };

    const room = getRoomRecord(roomId);
    if (room) {
      room.messages.push(msg);
      room.lastActivityAt = now;
      scheduleSave();
    }

    io.to(roomId).emit('new_message', msg);
  });

  socket.on('send_image', (payload) => {
    const roomId = socket.data.roomId;
    if (!roomId || !activeRooms.has(roomId)) return;

    const now = Date.now();
    if (now - socket.data.lastImgAt < 1200) {
      socket.emit('error_notice', { message: '画像は少し時間を空けて送信してください' });
      return;
    }
    socket.data.lastImgAt = now;

    const dataUrl = payload?.dataUrl;
    if (
      typeof dataUrl !== 'string' ||
      dataUrl.length > MAX_IMAGE_DATAURL_LEN ||
      !/^data:image\/(jpeg|jpg|png|webp);base64,[A-Za-z0-9+/=]+$/.test(dataUrl)
    ) {
      socket.emit('error_notice', { message: '画像形式またはサイズが無効です' });
      return;
    }

    const msg = {
      id: crypto.randomUUID(),
      type: 'image',
      senderId: socket.id,
      senderName: socket.data.profile?.nickname || '名無しのデュエリスト',
      dataUrl,
      reactions: { like: [], agree: [], god: [] },
      timestamp: now
    };

    const room = getRoomRecord(roomId);
    if (room) {
      room.messages.push(msg);
      room.lastActivityAt = now;
      scheduleSave();
    }

    io.to(roomId).emit('new_message', msg);
  });

  // 相手メッセージへのリアクション切替
  socket.on('toggle_reaction', (payload) => {
    const roomId = socket.data.roomId;
    if (!roomId || !activeRooms.has(roomId)) return;

    const now = Date.now();
    if (now - socket.data.lastReactAt < 100) return;
    socket.data.lastReactAt = now;

    const messageId = payload?.messageId;
    const reaction = payload?.reaction;
    if (typeof messageId !== 'string' || !VALID_REACTIONS.has(reaction)) return;

    const room = getRoomRecord(roomId);
    if (!room) return;
    const msg = room.messages.find((m) => m.id === messageId);
    if (!msg) return;
    if (msg.type !== 'text' && msg.type !== 'image') return;
    if (msg.senderId === socket.id) return;

    if (!msg.reactions || typeof msg.reactions !== 'object') {
      msg.reactions = { like: [], agree: [], god: [] };
    }
    if (!Array.isArray(msg.reactions[reaction])) {
      msg.reactions[reaction] = [];
    }

    const list = msg.reactions[reaction];
    const existingIdx = list.indexOf(socket.id);
    let isNowActive = false;
    if (existingIdx === -1) {
      list.push(socket.id);
      isNowActive = true;
    } else {
      list.splice(existingIdx, 1);
      isNowActive = false;
    }

    room.lastActivityAt = now;
    scheduleSave();

    const activeKeys = ['like', 'agree', 'god'].filter(
      (k) => Array.isArray(msg.reactions[k]) && msg.reactions[k].length > 0
    );

    io.to(roomId).emit('reaction_updated', {
      messageId: msg.id,
      reaction,
      label: REACTION_LABELS[reaction],
      active: isNowActive,
      byId: socket.id,
      byName: socket.data.profile?.nickname || '相手',
      activeKeys
    });
  });

  // 被らないお題ドロー（ルーム内＋過去マッチング横断で非重複）
  socket.on('draw_topic', () => {
    const roomId = socket.data.roomId;
    const active = roomId ? activeRooms.get(roomId) : null;
    if (!roomId || !active) return;

    const now = Date.now();
    if (now - socket.data.lastTopicAt < 1200) return;
    socket.data.lastTopicAt = now;

    if (store.topics.length === 0) {
      socket.emit('topic_empty', { message: '現在お題が登録されていません' });
      return;
    }

    const validIds = new Set(store.topics.map((t) => t.id));
    for (const id of Array.from(active.usedTopicIds)) {
      if (!validIds.has(id)) active.usedTopicIds.delete(id);
    }

    const drawerSocketId = socket.id;
    const partnerSocketId = active.socketIds.find((id) => id !== drawerSocketId) || drawerSocketId;
    const drawerClientId = active.clientMap[drawerSocketId] || socket.data.clientId || drawerSocketId;
    const partnerClientId = active.clientMap[partnerSocketId] || partnerSocketId;

    let seenDrawer = getClientSeenSet(drawerClientId, validIds);
    let seenPartner = drawerClientId === partnerClientId
      ? seenDrawer
      : getClientSeenSet(partnerClientId, validIds);

    let cycled = false;
    if (active.usedTopicIds.size >= validIds.size) {
      active.usedTopicIds.clear();
      cycled = true;
    }

    let notInRoom = store.topics.filter((t) => !active.usedTopicIds.has(t.id));
    if (notInRoom.length > 1 && active.lastTopicId) {
      const noBackToBack = notInRoom.filter((t) => t.id !== active.lastTopicId);
      if (noBackToBack.length > 0) notInRoom = noBackToBack;
    }

    let pool = notInRoom.filter((t) => !seenDrawer.has(t.id) && !seenPartner.has(t.id));
    if (pool.length === 0) {
      pool = notInRoom.filter((t) => !seenDrawer.has(t.id));
    }
    if (pool.length === 0) {
      pool = notInRoom.filter((t) => !seenPartner.has(t.id));
    }
    if (pool.length === 0) {
      cycled = true;
      seenDrawer = new Set(active.usedTopicIds);
      if (drawerClientId !== partnerClientId) {
        seenPartner = new Set(active.usedTopicIds);
      } else {
        seenPartner = seenDrawer;
      }
      pool = notInRoom;
    }

    const chosen = pool[Math.floor(Math.random() * pool.length)];
    active.usedTopicIds.add(chosen.id);
    active.lastTopicId = chosen.id;

    if (drawerClientId === partnerClientId) {
      seenDrawer.add(chosen.id);
      saveClientSeenSet(drawerClientId, seenDrawer);
    } else {
      seenDrawer.add(chosen.id);
      seenPartner.add(chosen.id);
      saveClientSeenSet(drawerClientId, seenDrawer);
      saveClientSeenSet(partnerClientId, seenPartner);
    }

    const msg = {
      id: crypto.randomUUID(),
      type: 'topic',
      senderId: socket.id,
      senderName: socket.data.profile?.nickname || '名無しのデュエリスト',
      text: chosen.text,
      timestamp: now
    };

    const room = getRoomRecord(roomId);
    if (room) {
      room.messages.push(msg);
      room.lastActivityAt = now;
      scheduleSave();
    }

    for (const sid of active.socketIds) {
      const targetSocket = io.sockets.sockets.get(sid);
      if (!targetSocket) continue;
      const cid = active.clientMap[sid] || sid;
      const seenCount = getClientSeenSet(cid, validIds).size;
      const remainingTopics = Math.max(0, validIds.size - seenCount);
      targetSocket.emit('topic_drawn', {
        ...msg,
        totalTopics: validIds.size,
        remainingTopics,
        cycled
      });
    }
  });

  socket.on('report_partner', (payload) => {
    const roomId = socket.data.roomId;
    if (!roomId) return;
    const room = getRoomRecord(roomId);
    if (!room) return;

    room.reported = true;
    room.reports.push({
      by: socket.data.profile?.nickname || '不明',
      reason: cleanText(payload?.reason, 120, 'その他'),
      timestamp: Date.now()
    });
    room.lastActivityAt = Date.now();
    scheduleSave();

    socket.emit('report_sent', { message: '通報を受け付けました' });
  });

  socket.on('leave_chat', () => {
    leaveCurrentRoom(socket, true);
  });

  socket.on('disconnect', () => {
    removeFromQueue(socket.id);

    const roomId = socket.data.roomId;
    const clientId = socket.data.clientId;
    if (roomId && clientId && activeRooms.has(roomId)) {
      socket.to(roomId).emit('partner_typing', { isTyping: false });
      socket.to(roomId).emit('partner_temporarily_away', {
        message: '相手が一時的にオフラインです（再接続待ち...）'
      });

      const existing = pendingDisconnects.get(clientId);
      if (existing) clearTimeout(existing.timer);

      const timer = setTimeout(() => {
        pendingDisconnects.delete(clientId);
        const active = activeRooms.get(roomId);
        if (!active) return;

        io.to(roomId).emit('partner_left', {
          message: '相手がチャットから退出しました'
        });
        activeRooms.delete(roomId);
      }, RECONNECT_GRACE_MS);

      pendingDisconnects.set(clientId, { roomId, timer });
    }

    broadcastOnlineCount();
  });
});

// 起動・初期お題投入・定期クリーニング
loadStore();
seedDefaultTopics();
pruneExpiredRooms();
setInterval(() => {
  pruneExpiredRooms();
  const now = Date.now();
  for (const [token, exp] of adminSessions.entries()) {
    if (exp < now) adminSessions.delete(token);
  }
}, 10 * 60 * 1000);

server.listen(PORT, () => {
  console.log(`DM-CONNECT running on http://localhost:${PORT}`);
});
