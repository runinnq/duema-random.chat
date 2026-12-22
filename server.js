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
  seenTopics: {}, // clientId -> { ids: string[], updatedAt: number
