import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import { synthesizeEdgeNeuralTts } from './edgeTts.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 7860);
const REGION = process.env.SEMCORD_REGION || 'EU-Frankfurt';
const SERVER_VERSION = '1.2.6';
const SERVER_BUILD = 29;
const STORE_PATH = process.env.SEMCORD_STORE_PATH || path.join(__dirname, 'data', 'semcord_store.json');
const MEDIA_DIR = process.env.SEMCORD_MEDIA_DIR || path.join(path.dirname(STORE_PATH), 'media');
const AVATAR_DIR = process.env.SEMCORD_AVATAR_DIR || path.join(path.dirname(STORE_PATH), 'avatars');
const PUBLIC_WEB_DIR = process.env.PUBLIC_WEB_DIR || (fs.existsSync(path.join(__dirname, 'public', 'index.html')) ? path.join(__dirname, 'public') : '');

const DM_VOICE_MAGIC = 0xa1;
const ROOM_VOICE_MAGIC = 0xa2;
const VOICE_HEADER_LEN = 17; // 1B magic + 16B id
const MAX_VOICE_FRAME_BYTES = 2048;
const MAX_HISTORY_PER_ROOM = 200;
const MAX_QUEUE_PER_USER = 250;
const QUEUE_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const MAX_MEMBERS_PER_SERVER = 64;
const MAX_CHANNELS_PER_SERVER = 50;
const MAX_SERVERS_TOTAL = 1000;
const MAX_CIPHERTEXT_LEN = 48 * 1024;
const MAX_RTC_SIGNAL_BYTES = 65536;
const RECONNECT_GRACE_MS = 35_000;
const RING_GRACE_MS = 20_000;
const WS_JSON_RATE_PER_MIN = 360;
const MAX_WS_PER_IP = 40;

const MEDIA_MAX_BYTES = 2 * 1024 * 1024;
const MEDIA_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const MEDIA_TOTAL_CAP_BYTES = 150 * 1024 * 1024;
const MEDIA_CACHE_MAX_BYTES = 12 * 1024 * 1024;
const MEDIA_USER_DAILY_BYTES = 50 * 1024 * 1024;
const MEDIA_ID_RE = /^[a-f0-9]{16,32}$/;
const AVATAR_STATIC_MAX_BYTES = 32 * 1024;
const AVATAR_GIF_MAX_BYTES = 240 * 1024;
const AVATAR_TOTAL_CAP_BYTES = 25 * 1024 * 1024;
const AVATAR_CACHE_MAX_BYTES = 8 * 1024 * 1024;
const FIRESTORE_DOC_LIMIT_BYTES = 750 * 1024;
const FIRESTORE_DAILY_READ_LIMIT = 50_000;
const FIRESTORE_DAILY_WRITE_LIMIT = 20_000;
const RENDER_MONTHLY_HOURS_LIMIT = 750;
const RENDER_MEMORY_LIMIT_BYTES = 512 * 1024 * 1024;
const SUBADMIN_ACTIONS = new Set([
  'ban',
  'unban',
  'kick_voice',
  'kick_chats',
  'admin_server_kick',
  'mute_global',
  'unmute_global',
  'mute_room',
  'unmute_room',
]);

const ADMIN_PASSWORD_HASH = String(process.env.ADMIN_PASSWORD_HASH || '').trim();
const PASSWORD_PRESENT = Boolean(ADMIN_PASSWORD_HASH);
const ADMIN_USER_ID_ENV = String(process.env.ADMIN_USER_ID || '').trim();
const ADMIN_SESSION_MS = 180 * 24 * 60 * 60 * 1000;
const ADMIN_MAX_FAILS = 5;
const ADMIN_LOCK_MS = 15 * 60 * 1000;
const RENDER_MONTHLY_LIMIT_BYTES = 100 * 1024 * 1024 * 1024;
const SERVER_AI_API_KEY = String(process.env.GROQ_API_KEY || process.env.DEFAULT_AI_API_KEY || '').trim();
const PUBLIC_SELF_URL = String(process.env.RENDER_EXTERNAL_URL || '').trim().replace(/\/+$/, '');
const SELF_PING_INTERVAL_MS = 10 * 60 * 1000;

const parseTurnUrls = (raw) =>
  String(raw || '')
    .split(',')
    .map((s) => s.trim())
    .filter((s) => /^turns?:/.test(s));

const EXPRESS_TURN_URLS = parseTurnUrls(process.env.EXPRESS_TURN_URLS);
const EXPRESS_TURN_USERNAME = String(process.env.EXPRESS_TURN_USERNAME || '').trim();
const EXPRESS_TURN_CREDENTIAL = String(process.env.EXPRESS_TURN_CREDENTIAL || '').trim();

const GENERIC_TURN_URLS = parseTurnUrls(process.env.TURN_URLS);
const GENERIC_TURN_USERNAME = String(process.env.TURN_USERNAME || '').trim();
const GENERIC_TURN_CREDENTIAL = String(process.env.TURN_CREDENTIAL || '').trim();

const METERED_APP_DOMAIN = String(process.env.METERED_APP_DOMAIN || '')
  .trim()
  .replace(/^https?:\/\//i, '')
  .replace(/\/.*$/, '');
const METERED_API_KEY = String(process.env.METERED_API_KEY || '').trim();
const DEFAULT_STUN_ICE = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun.cloudflare.com:3478' },
];
const TURN_CACHE_TTL_MS = 10 * 60 * 1000;
const TURN_CACHE_STALE_MS = 60 * 60 * 1000;

const ALLOWED_AI_HOSTS = new Set([
  'api.groq.com',
  'openrouter.ai',
  'api.openai.com',
  'api.deepseek.com',
  'generativelanguage.googleapis.com',
  'api.cerebras.ai',
  'api.together.xyz',
  'api.anthropic.com',
  'api.mistral.ai',
  'api.x.ai',
]);

const AI_DETECT_PROVIDERS = [
  {
    id: 'groq',
    label: 'Groq',
    modelsUrl: 'https://api.groq.com/openai/v1/models',
    chatUrl: 'https://api.groq.com/openai/v1/chat/completions',
    defaultModel: 'llama-3.3-70b-versatile',
    preferred: ['llama-3.3-70b-versatile', 'qwen/qwen3.8-27b', 'openai/gpt-oss-120b', 'openai/gpt-oss-20b', 'llama-3.1-8b-instant', 'qwen/qwen3-32b', 'gemma2-9b-it'],
  },
  {
    id: 'gemini',
    label: 'Google Gemini',
    modelsUrl: 'https://generativelanguage.googleapis.com/v1beta/openai/models',
    chatUrl: 'https://generativelanguage.googleapis.com/v1beta/openai/chat/completions',
    defaultModel: 'gemini-flash-latest',
    preferred: ['gemini-3.5-flash-lite', 'gemini-flash-latest', 'gemini-3-flash-preview', 'gemini-3.1-flash-lite', 'gemini-flash-lite-latest', 'gemini-2.5-flash', 'gemini-2.5-flash-lite'],
  },
  {
    id: 'openrouter',
    label: 'OpenRouter',
    modelsUrl: 'https://openrouter.ai/api/v1/models',
    chatUrl: 'https://openrouter.ai/api/v1/chat/completions',
    defaultModel: 'meta-llama/llama-3.3-70b-instruct:free',
    preferred: ['meta-llama/llama-3.3-70b-instruct:free', 'google/gemini-2.0-flash-exp:free', 'deepseek/deepseek-chat:free', 'openai/gpt-4o-mini'],
  },
  {
    id: 'openai',
    label: 'OpenAI',
    modelsUrl: 'https://api.openai.com/v1/models',
    chatUrl: 'https://api.openai.com/v1/chat/completions',
    defaultModel: 'gpt-4o-mini',
    preferred: ['gpt-4o-mini', 'gpt-4.1-mini', 'gpt-4o', 'gpt-4.1'],
  },
  {
    id: 'deepseek',
    label: 'DeepSeek',
    modelsUrl: 'https://api.deepseek.com/v1/models',
    chatUrl: 'https://api.deepseek.com/v1/chat/completions',
    defaultModel: 'deepseek-chat',
    preferred: ['deepseek-chat', 'deepseek-reasoner'],
  },
  {
    id: 'anthropic',
    label: 'Anthropic Claude',
    modelsUrl: 'https://api.anthropic.com/v1/models',
    chatUrl: 'https://api.anthropic.com/v1/messages',
    defaultModel: 'claude-3-5-haiku-latest',
    preferred: ['claude-3-5-haiku-latest', 'claude-sonnet-4-20250514', 'claude-3-5-sonnet-latest'],
  },
  {
    id: 'cerebras',
    label: 'Cerebras',
    modelsUrl: 'https://api.cerebras.ai/v1/models',
    chatUrl: 'https://api.cerebras.ai/v1/chat/completions',
    defaultModel: 'llama-3.3-70b',
    preferred: ['llama-3.3-70b', 'llama3.1-8b'],
  },
  {
    id: 'xai',
    label: 'xAI Grok',
    modelsUrl: 'https://api.x.ai/v1/models',
    chatUrl: 'https://api.x.ai/v1/chat/completions',
    defaultModel: 'grok-3-mini',
    preferred: ['grok-3-mini', 'grok-3', 'grok-2-latest'],
  },
  {
    id: 'mistral',
    label: 'Mistral AI',
    modelsUrl: 'https://api.mistral.ai/v1/models',
    chatUrl: 'https://api.mistral.ai/v1/chat/completions',
    defaultModel: 'mistral-small-latest',
    preferred: ['mistral-small-latest', 'mistral-medium-latest', 'open-mistral-nemo'],
  },
  {
    id: 'together',
    label: 'Together AI',
    modelsUrl: 'https://api.together.xyz/v1/models',
    chatUrl: 'https://api.together.xyz/v1/chat/completions',
    defaultModel: 'meta-llama/Llama-3.3-70B-Instruct-Turbo',
    preferred: ['meta-llama/Llama-3.3-70B-Instruct-Turbo', 'Qwen/Qwen2.5-72B-Instruct-Turbo'],
  },
];

function guessProviderOrder(apiKey) {
  const k = String(apiKey || '').trim();
  const find = (id) => AI_DETECT_PROVIDERS.find((p) => p.id === id);
  const first = [];
  if (k.startsWith('gsk_')) first.push(find('groq'));
  else if (k.startsWith('AIza') || k.startsWith('AQ.')) first.push(find('gemini'));
  else if (k.startsWith('sk-or-')) first.push(find('openrouter'));
  else if (k.startsWith('sk-ant-')) first.push(find('anthropic'));
  else if (k.startsWith('csk-')) first.push(find('cerebras'));
  else if (k.startsWith('xai-')) first.push(find('xai'));
  else if (k.startsWith('sk-proj-') || k.startsWith('sk-svcacct-')) first.push(find('openai'));
  else if (k.startsWith('sk-')) first.push(find('openai'), find('deepseek'), find('openrouter'));
  else first.push(find('mistral'), find('together'), find('groq'), find('gemini'));
  const seen = new Set(first.filter(Boolean).map((p) => p.id));
  return [...first.filter(Boolean), ...AI_DETECT_PROVIDERS.filter((p) => !seen.has(p.id))];
}

function pickChatModels(provider, rawList) {
  const badRe = /whisper|embed|tts|orpheus|audio|image|imagen|veo|moderation|dall-e|babbage|davinci|realtime|transcribe|rerank|guard|sora|nano-banana/i;
  const ids = rawList
    .map((m) => String(m?.id || m?.name || '').replace(/^models\//, '').trim())
    .filter((id) => id && !badRe.test(id));
  const unique = [...new Set(ids)];
  const preferredHits = provider.preferred.filter((m) => unique.includes(m));
  const picked = preferredHits.length ? preferredHits[0] : (unique[0] || provider.defaultModel);
  const rest = unique.filter((m) => !preferredHits.includes(m)).slice(0, 12);
  const models = [...new Set([picked, ...preferredHits, ...rest])].slice(0, 16);
  return { model: picked, models };
}

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.ico': 'image/x-icon',
  '.woff2': 'font/woff2',
  '.wasm': 'application/wasm',
};

const ED25519_SPKI_PREFIX = Buffer.from('302a300506032b6570032100', 'hex');

// --- Runtime state ---
const clients = new Map();          // userId -> primary/latest active session { ws, sessionId, deviceId, userId, ... }
const userSockets = new Map();      // userId -> Set<session> (multi-device PC + Phone simultaneously!)
const MAX_SESSIONS_PER_USER = 6;
const profiles = new Map();         // userId -> profile
const friendships = new Map();      // pairKey(a,b) -> { a, b, since }
const pendingFriendInvites = new Map(); // inviteId -> { inviteId, from, to, ts }
const pendingServerInvites = new Map(); // inviteId -> { inviteId, serverId, serverName, serverIconColor, from, fromName, to, wrappedKeyCt, wrappedKeyNonce, ts }
const blockedUsers = new Map();     // blockerId -> Set<blockedId>
const inviteRateBuckets = new Map();// userId -> { count, resetAt }
const offlineQueue = new Map();     // userId -> Array<{ id, ts, payload }>
const dmHistory = new Map();        // pairKey "a|b" -> Array<encryptedMsg>
const dmTimers = new Map();         // "${callId}:${userId}" -> Timeout
const voiceTimers = new Map();      // "${roomId}:${userId}" -> Timeout
const activeDmCalls = new Map();    // callId -> { callId, a, b, accepted, createdAt, lastFrameAt }
const servers = new Map();          // serverId -> { serverId, name, iconColor, ownerId, channels, members: [{userId,role,joinedAt}], bannedUserIds, createdAt, updatedAt }
const serverInvites = new Map();    // codeId -> { codeId, serverId, createdBy, createdAt, expiresAt, maxUses, uses }
const channelHistory = new Map();   // `${serverId}:${channelId}` -> Array<encryptedMsg>
const voiceRooms = new Map();       // roomId -> { roomId, serverId, channelId, participants: Map(userId -> state), updatedAt }
const ipWsCounts = new Map();
const aiRateBuckets = new Map();
const lookupRateBuckets = new Map();
const avatarRateBuckets = new Map();
const profileRateBuckets = new Map();
const turnRateBuckets = new Map();
const meteredTurnCache = { servers: [], fetchedAt: 0 };
const USER_ID_RE = /^[a-f0-9]{16}$/;
const ALLOWED_AUDIO_MIMES = new Set(['audio/webm', 'audio/ogg', 'audio/mp4', 'audio/mpeg', 'audio/wav', 'audio/flac', 'audio/x-m4a']);
const SHA256_RE = /^[a-f0-9]{64}$/;
const PENDING_FRIEND_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const PENDING_SERVER_TTL_MS = 14 * 24 * 60 * 60 * 1000;

const mediaIndex = new Map();       // mediaId -> { owner, pending, serverId, isDmVoice, size, createdAt }
const mediaCache = new Map();       // mediaId -> Buffer (LRU)
const mediaQuota = new Map();       // userId -> { dayStart, dayBytes }
let mediaCacheBytes = 0;

const avatarIndex = new Map();      // userId -> { hash, mime, size, updatedAt }
const avatarCache = new Map();      // userId -> Buffer (LRU)
let avatarCacheBytes = 0;

const bannedUsers = new Map();      // userId -> { displayName, at }
const deletedUsers = new Map();     // userId -> { displayName, at }
const fullAdmins = new Map();       // userId -> { grantedBy, at } (owner-level without owner password)
const subAdmins = new Map();        // userId -> { grantedBy, at }
const accountVaults = new Map();    // userId -> { backup, updatedAt } (zero-knowledge encrypted SEMCORD_BACKUP1)
const vaultFetchBuckets = new Map();// `${ip}:${userId}` -> { count, resetAt }
const globalMutedUsers = new Map(); // userId -> { by, at }
const approvedUsers = new Set();
const pendingDevices = new Map();
const adminSessions = new Map();    // hash -> { userId, role, expiresAt, pwdFp }
const adminFails = new Map();
const usage = new Map();            // userId -> { mo, dy, call, chat, media, day }
const serverTraffic = { mo: '', outBytes: 0, inBytes: 0, dy: '', dayOut: 0, monthActiveSec: 0 };
const firestoreStats = { dy: '', reads: 0, writes: 0, docSizes: { core: 0, servers: 0, history: 0, media: 0, admin: 0 } };
let closedMode = false;
let cameraEnabled = false;
let remoteControlEnabled = true;
let latestAnnouncement = null;    // { id, text, level: 'info'|'warning'|'update', at }
let updateManifest = null;        // { version, build, downloadUrl, sha256, sizeBytes, changelog, forceUpdate, publishedAt }
let adminUserId = ADMIN_USER_ID_ENV;
let pingSchedule = { enabled: true, startHour: 10, endHour: 3, tzOffsetHours: 7 };
let lastSelfPingAt = 0;
let lastSelfPingOk = false;
let curMonth = '';
let curDay = '';

const ADMIN_PWD_FP = ADMIN_PASSWORD_HASH
  ? crypto.createHash('sha256').update(ADMIN_PASSWORD_HASH, 'utf8').digest('hex').slice(0, 12)
  : '';

// --- Optional Firestore REST Persistence (separate semcord_state / semcord_media!) ---
let fcmServiceAccount = null;
let googleAccessToken = null;
let googleAccessTokenExp = 0;
let cloudStoreOk = false;
let saveTimer = null;
let saveInFlight = false;
let savePending = false;

function loadServiceAccount() {
  try {
    const rawJson = process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
    const rawB64 = process.env.FIREBASE_SERVICE_ACCOUNT_B64;
    const text = rawJson ? rawJson.trim() : rawB64 ? Buffer.from(rawB64.trim(), 'base64').toString('utf8') : '';
    if (!text) return null;
    const parsed = JSON.parse(text);
    if (parsed?.client_email && parsed?.private_key && parsed?.project_id) {
      return {
        projectId: String(parsed.project_id),
        clientEmail: String(parsed.client_email),
        privateKey: String(parsed.private_key).replace(/\\n/g, '\n'),
      };
    }
  } catch (err) {
    console.error('[Firestore] service account parse error:', err?.message);
  }
  return null;
}

fcmServiceAccount = loadServiceAccount();

function base64UrlEncode(input) {
  const buf = Buffer.isBuffer(input) ? input : Buffer.from(String(input), 'utf8');
  return buf.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/g, '');
}

async function fetchWithTimeout(url, options = {}, timeoutMs = 6000) {
  const ctrl = new AbortController();
  const t = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: ctrl.signal });
  } finally {
    clearTimeout(t);
  }
}

async function getGoogleToken() {
  if (!fcmServiceAccount) return null;
  const nowSec = Math.floor(Date.now() / 1000);
  if (googleAccessToken && nowSec < googleAccessTokenExp - 120) return googleAccessToken;
  try {
    const header = base64UrlEncode(JSON.stringify({ alg: 'RS256', typ: 'JWT' }));
    const claims = base64UrlEncode(JSON.stringify({
      iss: fcmServiceAccount.clientEmail,
      scope: 'https://www.googleapis.com/auth/datastore',
      aud: 'https://oauth2.googleapis.com/token',
      iat: nowSec,
      exp: nowSec + 3600,
    }));
    const signer = crypto.createSign('RSA-SHA256');
    signer.update(`${header}.${claims}`);
    signer.end();
    const jwt = `${header}.${claims}.${base64UrlEncode(signer.sign(fcmServiceAccount.privateKey))}`;
    const resp = await fetchWithTimeout('https://oauth2.googleapis.com/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: `grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=${encodeURIComponent(jwt)}`,
    }, 6000);
    if (!resp.ok) return null;
    const json = await resp.json();
    if (json?.access_token) {
      googleAccessToken = json.access_token;
      googleAccessTokenExp = nowSec + Number(json.expires_in || 3600);
      return googleAccessToken;
    }
  } catch (err) {
    console.error('[Firestore] token error:', err?.message);
  }
  return null;
}

function firestoreDocUrl(docName) {
  return `https://firestore.googleapis.com/v1/projects/${fcmServiceAccount.projectId}/databases/(default)/documents/semcord_state/${docName}`;
}

function firestoreMediaUrl(mediaId) {
  return `https://firestore.googleapis.com/v1/projects/${fcmServiceAccount.projectId}/databases/(default)/documents/semcord_media/${mediaId}`;
}

function firestoreAvatarUrl(userId) {
  return `https://firestore.googleapis.com/v1/projects/${fcmServiceAccount.projectId}/databases/(default)/documents/semcord_avatars/${userId}`;
}

function countFirestoreOp(kind) {
  refreshDateKeys();
  if (firestoreStats.dy !== curDay) {
    firestoreStats.dy = curDay;
    firestoreStats.reads = 0;
    firestoreStats.writes = 0;
  }
  if (kind === 'read') firestoreStats.reads++;
  else firestoreStats.writes++;
}

async function firestoreReadDoc(docName, token) {
  countFirestoreOp('read');
  const resp = await fetchWithTimeout(firestoreDocUrl(docName), {
    headers: { Authorization: `Bearer ${token}` },
  }, 6000);
  if (resp.status === 404) return null;
  if (!resp.ok) throw new Error(`GET ${docName} HTTP ${resp.status}`);
  const doc = await resp.json();
  const str = doc?.fields?.json?.stringValue;
  if (str) firestoreStats.docSizes[docName] = Buffer.byteLength(str, 'utf8');
  return str ? JSON.parse(str) : null;
}

async function firestoreWriteDoc(docName, obj, token) {
  const jsonStr = JSON.stringify(obj);
  const bytes = Buffer.byteLength(jsonStr, 'utf8');
  firestoreStats.docSizes[docName] = bytes;
  if (bytes > FIRESTORE_DOC_LIMIT_BYTES) {
    console.warn(`[Firestore] doc ${docName} skipped (>${Math.round(FIRESTORE_DOC_LIMIT_BYTES / 1024)} KB)`);
    return;
  }
  countFirestoreOp('write');
  const resp = await fetchWithTimeout(firestoreDocUrl(docName), {
    method: 'PATCH',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      fields: {
        json: { stringValue: jsonStr },
        updatedAt: { integerValue: String(Date.now()) },
      },
    }),
  }, 8000);
  if (!resp.ok) throw new Error(`PATCH ${docName} HTTP ${resp.status}`);
}

// --- Crypto Helpers ---
function computeExpectedUserId(x25519PubB64, ed25519PubB64) {
  return crypto.createHash('sha256').update(`${x25519PubB64}:${ed25519PubB64}`, 'utf8').digest('hex').slice(0, 16);
}

function computeUserTag(userId) {
  const d = crypto.createHash('sha256').update(`tag:${userId}`, 'utf8').digest();
  return String(((d[0] << 8) | d[1]) % 9000 + 1000);
}

function verifyEd25519Signature(ed25519PubB64, message, signatureB64) {
  try {
    const rawPub = Buffer.from(ed25519PubB64, 'base64');
    if (rawPub.length !== 32) return false;
    const pubKey = crypto.createPublicKey({
      key: Buffer.concat([ED25519_SPKI_PREFIX, rawPub]),
      format: 'der',
      type: 'spki',
    });
    const sig = Buffer.from(signatureB64, 'base64');
    return crypto.verify(null, Buffer.from(message, 'utf8'), pubKey, sig);
  } catch {
    return false;
  }
}

function verifyUserSignature(userId, message, signatureB64) {
  const edPub = profiles.get(userId)?.ed25519Pub || clients.get(userId)?.ed25519Pub || '';
  if (!edPub || !signatureB64) return false;
  return verifyEd25519Signature(edPub, message, signatureB64);
}

function verifyAdminPassword(password) {
  return new Promise((resolve) => {
    try {
      const parts = ADMIN_PASSWORD_HASH.split('$');
      if (parts.length !== 4 || parts[0] !== 'pbkdf2-sha256') return resolve(false);
      const iter = Number(parts[1]);
      const salt = Buffer.from(parts[2], 'base64');
      const expected = Buffer.from(parts[3], 'base64');
      if (!iter || iter < 10000 || !salt.length || !expected.length) return resolve(false);
      crypto.pbkdf2(String(password || ''), salt, iter, expected.length, 'sha256', (err, derived) => {
        if (err) return resolve(false);
        resolve(derived.length === expected.length && crypto.timingSafeEqual(derived, expected));
      });
    } catch {
      resolve(false);
    }
  });
}

function hashAdminToken(raw) {
  return 'h:' + crypto.createHash('sha256').update(String(raw || ''), 'utf8').digest('hex');
}

function refreshDateKeys(now = Date.now()) {
  const iso = new Date(now).toISOString();
  curMonth = iso.slice(0, 7);
  curDay = iso.slice(0, 10);
  if (serverTraffic.mo !== curMonth) {
    serverTraffic.mo = curMonth;
    serverTraffic.outBytes = 0;
    serverTraffic.inBytes = 0;
    serverTraffic.monthActiveSec = 0;
  }
  if (serverTraffic.dy !== curDay) {
    serverTraffic.dy = curDay;
    serverTraffic.dayOut = 0;
  }
  if (firestoreStats.dy !== curDay) {
    firestoreStats.dy = curDay;
    firestoreStats.reads = 0;
    firestoreStats.writes = 0;
  }
}
refreshDateKeys();

function addUsage(userId, kind, bytes) {
  if (!userId || !bytes) return;
  let u = usage.get(userId);
  if (!u) {
    u = { mo: curMonth, dy: curDay, call: 0, chat: 0, media: 0, day: 0 };
    usage.set(userId, u);
  }
  if (u.mo !== curMonth) { u.mo = curMonth; u.call = 0; u.chat = 0; u.media = 0; }
  if (u.dy !== curDay) { u.dy = curDay; u.day = 0; }
  u[kind] = (u[kind] || 0) + bytes;
  u.day += bytes;
}

function addServerOut(bytes) {
  serverTraffic.outBytes += bytes;
  serverTraffic.dayOut += bytes;
}

function clampHour(v, fb) {
  const n = Math.floor(Number(v));
  return Number.isFinite(n) ? ((n % 24) + 24) % 24 : fb;
}

function isInsidePingWindow(nowMs = Date.now(), sched = pingSchedule) {
  if (!sched?.enabled) return false;
  const tz = Math.max(-12, Math.min(14, Math.floor(Number(sched.tzOffsetHours ?? 7))));
  const start = clampHour(sched.startHour, 10);
  const end = clampHour(sched.endHour, 3);
  if (start === end) return true;
  const localHour = ((new Date(nowMs).getUTCHours() + tz) % 24 + 24) % 24;
  return start < end ? (localHour >= start && localHour < end) : (localHour >= start || localHour < end);
}

function getClientIp(req) {
  const direct = String(req?.headers?.['cf-connecting-ip'] || req?.headers?.['x-render-client-ip'] || '').trim().replace(/^::ffff:/, '').slice(0, 64);
  if (direct) return direct;
  const xff = String(req?.headers?.['x-forwarded-for'] || '');
  if (xff) {
    const first = xff.split(',')[0].trim().replace(/^::ffff:/, '');
    if (first) return first.slice(0, 64);
  }
  return String(req?.socket?.remoteAddress || '').trim().replace(/^::ffff:/, '').slice(0, 64);
}

function isAccessAllowed(userId) {
  if (!userId || bannedUsers.has(userId) || deletedUsers.has(userId)) return false;
  if (!closedMode) return true;
  return userId === adminUserId || approvedUsers.has(userId);
}

function randomHex(byteLen = 8) {
  return crypto.randomBytes(byteLen).toString('hex');
}

function pairKey(a, b) {
  return a <= b ? `${a}|${b}` : `${b}|${a}`;
}

function sendJson(ws, obj) {
  if (!ws || ws.readyState !== 1) return false;
  const str = JSON.stringify(obj);
  ws.send(str);
  addServerOut(Buffer.byteLength(str, 'utf8'));
  return true;
}

function sendHttpJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer',
    'X-Frame-Options': 'DENY',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, PUT, DELETE, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, X-User-Id, X-Ts, X-Signature, X-Admin-Token, X-AI-Api-Key, X-AI-Provider, X-Audio-Mime, X-Media-Id, X-Server-Id, X-To-Peer, X-Dm-Voice',
  });
  res.end(body);
}

function readRawBody(req, maxBytes) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > maxBytes) {
        reject(new Error('Body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

async function readJsonBody(req, maxBytes = 64 * 1024) {
  const raw = await readRawBody(req, maxBytes);
  if (!raw.length) return {};
  return JSON.parse(raw.toString('utf8'));
}

// --- Media Helpers ---
function mediaCachePut(id, buf) {
  if (mediaCache.has(id)) mediaCache.delete(id);
  mediaCache.set(id, buf);
  mediaCacheBytes += buf.length;
  while (mediaCacheBytes > MEDIA_CACHE_MAX_BYTES && mediaCache.size > 0) {
    const [oldId, oldBuf] = mediaCache.entries().next().value;
    mediaCache.delete(oldId);
    mediaCacheBytes -= oldBuf.length;
  }
}

function mediaTotalBytes() {
  let total = 0;
  for (const m of mediaIndex.values()) total += m.size || 0;
  return total;
}

async function storeMediaBlob(mediaId, buf, owner) {
  if (fcmServiceAccount) {
    const token = await getGoogleToken();
    if (token) {
      countFirestoreOp('write');
      const resp = await fetchWithTimeout(firestoreMediaUrl(mediaId), {
        method: 'PATCH',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          fields: {
            data: { bytesValue: buf.toString('base64') },
            owner: { stringValue: owner },
            createdAt: { integerValue: String(Date.now()) },
          },
        }),
      }, 15000);
      if (!resp.ok) throw new Error(`Firestore media PUT HTTP ${resp.status}`);
      mediaCachePut(mediaId, buf);
      return;
    }
  }
  fs.mkdirSync(MEDIA_DIR, { recursive: true });
  fs.writeFileSync(path.join(MEDIA_DIR, mediaId), buf);
  mediaCachePut(mediaId, buf);
}

async function loadMediaBlob(mediaId) {
  const cached = mediaCache.get(mediaId);
  if (cached) {
    mediaCache.delete(mediaId);
    mediaCache.set(mediaId, cached);
    return cached;
  }
  const diskPath = path.join(MEDIA_DIR, mediaId);
  if (fs.existsSync(diskPath)) {
    const buf = fs.readFileSync(diskPath);
    mediaCachePut(mediaId, buf);
    return buf;
  }
  if (fcmServiceAccount) {
    const token = await getGoogleToken();
    if (token) {
      countFirestoreOp('read');
      const resp = await fetchWithTimeout(firestoreMediaUrl(mediaId), {
        headers: { Authorization: `Bearer ${token}` },
      }, 12000);
      if (resp.status === 404) return null;
      if (!resp.ok) throw new Error(`Firestore media GET HTTP ${resp.status}`);
      const doc = await resp.json();
      const b64 = doc?.fields?.data?.bytesValue;
      if (b64) {
        const buf = Buffer.from(b64, 'base64');
        mediaCachePut(mediaId, buf);
        return buf;
      }
    }
  }
  return null;
}

function removeMediaBlob(mediaId) {
  mediaIndex.delete(mediaId);
  const cached = mediaCache.get(mediaId);
  if (cached) {
    mediaCache.delete(mediaId);
    mediaCacheBytes -= cached.length;
  }
  const diskPath = path.join(MEDIA_DIR, mediaId);
  try { if (fs.existsSync(diskPath)) fs.unlinkSync(diskPath); } catch {}
  if (fcmServiceAccount) {
    getGoogleToken()
      .then((tok) => {
        if (!tok) return null;
        countFirestoreOp('write');
        return fetchWithTimeout(firestoreMediaUrl(mediaId), { method: 'DELETE', headers: { Authorization: `Bearer ${tok}` } }, 8000);
      })
      .catch(() => {});
  }
}

// --- Custom Avatars (Static WebP/PNG/JPEG <= 32 KB, Animated GIF <= 240 KB) ---
function detectAvatarMime(buf) {
  if (!buf || buf.length < 12) return null;
  const ascii6 = buf.subarray(0, 6).toString('ascii');
  if (ascii6 === 'GIF87a' || ascii6 === 'GIF89a') return 'image/gif';
  if (buf.subarray(0, 4).toString('ascii') === 'RIFF' && buf.subarray(8, 12).toString('ascii') === 'WEBP') return 'image/webp';
  if (buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) return 'image/png';
  if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return 'image/jpeg';
  return null;
}

function avatarCachePut(userId, buf) {
  const prev = avatarCache.get(userId);
  if (prev) { avatarCache.delete(userId); avatarCacheBytes -= prev.length; }
  avatarCache.set(userId, buf);
  avatarCacheBytes += buf.length;
  while (avatarCacheBytes > AVATAR_CACHE_MAX_BYTES && avatarCache.size > 0) {
    const [oldUid, oldBuf] = avatarCache.entries().next().value;
    avatarCache.delete(oldUid);
    avatarCacheBytes -= oldBuf.length;
  }
}

function avatarTotalBytes() {
  let total = 0;
  for (const a of avatarIndex.values()) total += a.size || 0;
  return total;
}

function removeAvatarBlob(userId, updateProfile = true) {
  avatarIndex.delete(userId);
  const cached = avatarCache.get(userId);
  if (cached) { avatarCache.delete(userId); avatarCacheBytes -= cached.length; }
  const diskPath = path.join(AVATAR_DIR, userId);
  try { if (fs.existsSync(diskPath)) fs.unlinkSync(diskPath); } catch {}
  if (updateProfile) {
    const prof = profiles.get(userId);
    if (prof) { prof.avatarHash = ''; prof.updatedAt = Date.now(); }
    const live = clients.get(userId);
    if (live) live.avatarHash = '';
  }
  if (fcmServiceAccount) {
    getGoogleToken()
      .then((tok) => {
        if (!tok) return null;
        countFirestoreOp('write');
        return fetchWithTimeout(firestoreAvatarUrl(userId), { method: 'DELETE', headers: { Authorization: `Bearer ${tok}` } }, 8000);
      })
      .catch(() => {});
  }
}

function makeRoomForAvatar(newSize, excludeUserId) {
  let total = avatarTotalBytes() - (avatarIndex.get(excludeUserId)?.size || 0);
  if (total + newSize <= AVATAR_TOTAL_CAP_BYTES) return;
  const oldest = Array.from(avatarIndex.entries())
    .filter(([u]) => u !== excludeUserId)
    .sort((a, b) => (a[1].updatedAt || 0) - (b[1].updatedAt || 0));
  for (const [uid, meta] of oldest) {
    if (total + newSize <= AVATAR_TOTAL_CAP_BYTES) break;
    total -= meta.size || 0;
    removeAvatarBlob(uid, true);
  }
}

async function storeAvatarBlob(userId, buf, mime) {
  const hash = crypto.createHash('sha256').update(buf).digest('hex').slice(0, 12);
  makeRoomForAvatar(buf.length, userId);
  if (fcmServiceAccount) {
    const token = await getGoogleToken();
    if (token) {
      countFirestoreOp('write');
      const resp = await fetchWithTimeout(firestoreAvatarUrl(userId), {
        method: 'PATCH',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          fields: {
            data: { bytesValue: buf.toString('base64') },
            mime: { stringValue: mime },
            hash: { stringValue: hash },
            updatedAt: { integerValue: String(Date.now()) },
          },
        }),
      }, 15000);
      if (!resp.ok) throw new Error(`Firestore avatar PUT HTTP ${resp.status}`);
      avatarCachePut(userId, buf);
      avatarIndex.set(userId, { hash, mime, size: buf.length, updatedAt: Date.now() });
      return hash;
    }
  }
  fs.mkdirSync(AVATAR_DIR, { recursive: true });
  fs.writeFileSync(path.join(AVATAR_DIR, userId), buf);
  avatarCachePut(userId, buf);
  avatarIndex.set(userId, { hash, mime, size: buf.length, updatedAt: Date.now() });
  return hash;
}

async function loadAvatarBlob(userId) {
  const meta = avatarIndex.get(userId);
  if (!meta) return null;
  const cached = avatarCache.get(userId);
  if (cached) {
    avatarCache.delete(userId);
    avatarCache.set(userId, cached);
    return { buf: cached, mime: meta.mime, hash: meta.hash };
  }
  const diskPath = path.join(AVATAR_DIR, userId);
  if (fs.existsSync(diskPath)) {
    const buf = fs.readFileSync(diskPath);
    avatarCachePut(userId, buf);
    return { buf, mime: meta.mime, hash: meta.hash };
  }
  if (fcmServiceAccount) {
    const token = await getGoogleToken();
    if (token) {
      countFirestoreOp('read');
      const resp = await fetchWithTimeout(firestoreAvatarUrl(userId), {
        headers: { Authorization: `Bearer ${token}` },
      }, 10000);
      if (resp.status === 404) return null;
      if (!resp.ok) throw new Error(`Firestore avatar GET HTTP ${resp.status}`);
      const doc = await resp.json();
      const b64 = doc?.fields?.data?.bytesValue;
      const mime = doc?.fields?.mime?.stringValue || meta.mime;
      if (b64) {
        const buf = Buffer.from(b64, 'base64');
        avatarCachePut(userId, buf);
        return { buf, mime, hash: meta.hash };
      }
    }
  }
  return null;
}

function makeRoomForMedia(size) {
  let total = mediaTotalBytes();
  if (total + size <= MEDIA_TOTAL_CAP_BYTES) return;
  const oldest = Array.from(mediaIndex.entries()).sort((a, b) => (a[1].createdAt || 0) - (b[1].createdAt || 0));
  for (const [id, meta] of oldest) {
    if (total + size <= MEDIA_TOTAL_CAP_BYTES) break;
    total -= meta.size || 0;
    removeMediaBlob(id);
  }
}

// --- Persistence ---
function exportSnapshot() {
  return {
    profiles: Object.fromEntries(profiles),
    friendships: Object.fromEntries(friendships),
    pendingFriendInvites: Object.fromEntries(pendingFriendInvites),
    pendingServerInvites: Object.fromEntries(pendingServerInvites),
    blockedUsers: Object.fromEntries(Array.from(blockedUsers.entries()).map(([k, s]) => [k, Array.from(s)])),
    offlineQueue: Object.fromEntries(offlineQueue),
    accountVaults: Object.fromEntries(accountVaults),
    dmHistory: Object.fromEntries(dmHistory),
    servers: Object.fromEntries(servers),
    serverInvites: Object.fromEntries(serverInvites),
    channelHistory: Object.fromEntries(channelHistory),
    mediaIndex: Object.fromEntries(mediaIndex),
    avatarIndex: Object.fromEntries(avatarIndex),
    admin: {
      adminUserId,
      closedMode,
      cameraEnabled,
      remoteControlEnabled,
      latestAnnouncement,
      updateManifest,
      bannedUsers: Object.fromEntries(bannedUsers),
      deletedUsers: Object.fromEntries(deletedUsers),
      fullAdmins: Object.fromEntries(fullAdmins),
      subAdmins: Object.fromEntries(subAdmins),
      globalMutedUsers: Object.fromEntries(globalMutedUsers),
      approvedUsers: Array.from(approvedUsers),
      pendingDevices: Object.fromEntries(pendingDevices),
      adminSessions: Object.fromEntries(adminSessions),
      usage: Object.fromEntries(usage),
      serverTraffic,
      firestoreStats: { dy: firestoreStats.dy, reads: firestoreStats.reads, writes: firestoreStats.writes },
      pingSchedule,
    },
  };
}

function applySnapshot(snap) {
  if (!snap || typeof snap !== 'object') return;
  const loadMap = (target, src) => {
    if (!src || typeof src !== 'object') return;
    target.clear();
    for (const [k, v] of Object.entries(src)) target.set(k, v);
  };
  loadMap(profiles, snap.profiles);
  loadMap(friendships, snap.friendships);
  loadMap(pendingFriendInvites, snap.pendingFriendInvites);
  loadMap(pendingServerInvites, snap.pendingServerInvites);
  blockedUsers.clear();
  if (snap.blockedUsers && typeof snap.blockedUsers === 'object') {
    for (const [k, arr] of Object.entries(snap.blockedUsers)) {
      if (Array.isArray(arr) && arr.length) blockedUsers.set(k, new Set(arr.map(String)));
    }
  }
  loadMap(offlineQueue, snap.offlineQueue);
  loadMap(accountVaults, snap.accountVaults);
  loadMap(dmHistory, snap.dmHistory);
  loadMap(servers, snap.servers);
  loadMap(serverInvites, snap.serverInvites);
  loadMap(channelHistory, snap.channelHistory);
  loadMap(mediaIndex, snap.mediaIndex);
  loadMap(avatarIndex, snap.avatarIndex);
  if (snap.admin && typeof snap.admin === 'object') {
    if (!ADMIN_USER_ID_ENV && snap.admin.adminUserId) {
      adminUserId = String(snap.admin.adminUserId);
    }
    closedMode = Boolean(snap.admin.closedMode);
    cameraEnabled = Boolean(snap.admin.cameraEnabled);
    remoteControlEnabled = snap.admin.remoteControlEnabled !== undefined ? Boolean(snap.admin.remoteControlEnabled) : true;
    latestAnnouncement = snap.admin.latestAnnouncement || null;
    const rawUpd = snap.admin.updateManifest || null;
    updateManifest = rawUpd && rawUpd.version && rawUpd.downloadUrl ? rawUpd : null;
    loadMap(bannedUsers, snap.admin.bannedUsers);
    loadMap(deletedUsers, snap.admin.deletedUsers);
    loadMap(fullAdmins, snap.admin.fullAdmins);
    loadMap(subAdmins, snap.admin.subAdmins);
    loadMap(globalMutedUsers, snap.admin.globalMutedUsers);
    approvedUsers.clear();
    for (const u of snap.admin.approvedUsers || []) approvedUsers.add(String(u));
    loadMap(pendingDevices, snap.admin.pendingDevices);
    loadMap(adminSessions, snap.admin.adminSessions);
    loadMap(usage, snap.admin.usage);
    if (snap.admin.serverTraffic && typeof snap.admin.serverTraffic === 'object') {
      const st = snap.admin.serverTraffic;
      if (typeof st.mo === 'string') serverTraffic.mo = st.mo.slice(0, 10);
      if (typeof st.dy === 'string') serverTraffic.dy = st.dy.slice(0, 12);
      if (Number.isFinite(Number(st.outBytes))) serverTraffic.outBytes = Math.max(0, Number(st.outBytes));
      if (Number.isFinite(Number(st.inBytes))) serverTraffic.inBytes = Math.max(0, Number(st.inBytes));
      if (Number.isFinite(Number(st.dayOut))) serverTraffic.dayOut = Math.max(0, Number(st.dayOut));
      if (Number.isFinite(Number(st.monthActiveSec))) serverTraffic.monthActiveSec = Math.max(0, Number(st.monthActiveSec));
    }
    if (snap.admin.firestoreStats && snap.admin.firestoreStats.dy === curDay) {
      firestoreStats.dy = curDay;
      firestoreStats.reads = Math.max(firestoreStats.reads, Number(snap.admin.firestoreStats.reads || 0));
      firestoreStats.writes = Math.max(firestoreStats.writes, Number(snap.admin.firestoreStats.writes || 0));
    }
    if (snap.admin.pingSchedule && typeof snap.admin.pingSchedule === 'object') {
      const ps = snap.admin.pingSchedule;
      if (ps.enabled !== undefined) pingSchedule.enabled = Boolean(ps.enabled);
      if (ps.startHour !== undefined) pingSchedule.startHour = clampHour(ps.startHour, pingSchedule.startHour);
      if (ps.endHour !== undefined) pingSchedule.endHour = clampHour(ps.endHour, pingSchedule.endHour);
      if (ps.tzOffsetHours !== undefined) {
        pingSchedule.tzOffsetHours = Math.max(-12, Math.min(14, Math.floor(Number(ps.tzOffsetHours))));
      }
    }
  }
}

function loadLocalStore() {
  try {
    if (!fs.existsSync(STORE_PATH)) return;
    const raw = fs.readFileSync(STORE_PATH, 'utf8');
    applySnapshot(JSON.parse(raw));
  } catch (err) {
    console.error('[Store] load error:', err?.message);
  }
}

function saveLocalStore() {
  try {
    const dir = path.dirname(STORE_PATH);
    fs.mkdirSync(dir, { recursive: true });
    const tmp = `${STORE_PATH}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(exportSnapshot()), 'utf8');
    fs.renameSync(tmp, STORE_PATH);
  } catch (err) {
    console.error('[Store] save error:', err?.message);
  }
}

async function loadCloudStore() {
  if (!fcmServiceAccount) return;
  const tok = await getGoogleToken();
  if (!tok) return;
  try {
    const [core, srv, hist, med, adm] = await Promise.all([
      firestoreReadDoc('core', tok),
      firestoreReadDoc('servers', tok),
      firestoreReadDoc('history', tok),
      firestoreReadDoc('media', tok),
      firestoreReadDoc('admin', tok),
    ]);
    applySnapshot({
      profiles: core?.profiles,
      friendships: core?.friendships,
      pendingFriendInvites: core?.pendingFriendInvites,
      blockedUsers: core?.blockedUsers,
      offlineQueue: core?.offlineQueue,
      accountVaults: core?.accountVaults,
      servers: srv?.servers,
      serverInvites: srv?.serverInvites,
      pendingServerInvites: srv?.pendingServerInvites,
      dmHistory: hist?.dmHistory,
      channelHistory: hist?.channelHistory,
      mediaIndex: med?.mediaIndex,
      avatarIndex: med?.avatarIndex,
      admin: adm,
    });
    cloudStoreOk = true;
  } catch (err) {
    console.error('[Firestore] load error:', err?.message);
  }
}

async function saveCloudStore() {
  if (!fcmServiceAccount) return;
  if (saveInFlight) { savePending = true; return; }
  saveInFlight = true;
  try {
    const tok = await getGoogleToken();
    if (!tok) return;
    const snap = exportSnapshot();
    await Promise.all([
      firestoreWriteDoc('core', {
        profiles: snap.profiles,
        friendships: snap.friendships,
        pendingFriendInvites: snap.pendingFriendInvites,
        blockedUsers: snap.blockedUsers,
        offlineQueue: snap.offlineQueue,
        accountVaults: snap.accountVaults,
      }, tok),
      firestoreWriteDoc('servers', {
        servers: snap.servers,
        serverInvites: snap.serverInvites,
        pendingServerInvites: snap.pendingServerInvites,
      }, tok),
      firestoreWriteDoc('history', { dmHistory: snap.dmHistory, channelHistory: snap.channelHistory }, tok),
      firestoreWriteDoc('media', { mediaIndex: snap.mediaIndex, avatarIndex: snap.avatarIndex }, tok),
      firestoreWriteDoc('admin', snap.admin, tok),
    ]);
    cloudStoreOk = true;
  } catch (err) {
    console.error('[Firestore] save error:', err?.message);
    cloudStoreOk = false;
  } finally {
    saveInFlight = false;
    if (savePending) {
      savePending = false;
      saveCloudStore();
    }
  }
}

function scheduleSave() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    saveLocalStore();
    if (fcmServiceAccount) saveCloudStore();
  }, 800);
}

// --- Serializers & Presence ---
function getPublicUserStatus(userId) {
  const live = clients.get(userId);
  if (!live || live.ws.readyState !== 1) return 'offline';
  return live.status === 'invisible' ? 'offline' : (live.status || 'online');
}

function serializeMember(m) {
  const prof = profiles.get(m.userId) || {};
  const live = clients.get(m.userId);
  return {
    userId: m.userId,
    displayName: live?.displayName || prof.displayName || 'Участник',
    tag: prof.tag || computeUserTag(m.userId),
    avatarColor: live?.avatarColor || prof.avatarColor || '#5865F2',
    avatarHash: live?.avatarHash ?? prof.avatarHash ?? '',
    role: m.role || 'member',
    status: getPublicUserStatus(m.userId),
    customStatus: live?.customStatus ?? prof.customStatus ?? '',
    lastSeenAt: live ? Date.now() : Number(prof.updatedAt || 0),
    x25519PubB64: prof.x25519Pub || '',
    ed25519PubB64: prof.ed25519Pub || '',
  };
}

function serializeServer(srv) {
  return {
    serverId: srv.serverId,
    name: srv.name,
    iconColor: srv.iconColor || '#5865F2',
    ownerId: srv.ownerId,
    channels: [...srv.channels].sort((a, b) => (a.position || 0) - (b.position || 0)),
    members: srv.members.map(serializeMember),
    bannedUserIds: srv.bannedUserIds || [],
    createdAt: srv.createdAt,
    updatedAt: srv.updatedAt,
  };
}

function serializeVoiceRoom(room) {
  return {
    roomId: room.roomId,
    serverId: room.serverId,
    channelId: room.channelId,
    participants: Array.from(room.participants.values()),
    updatedAt: room.updatedAt,
  };
}

function getUserSessions(userId) {
  const set = userSockets.get(userId);
  if (!set || set.size === 0) {
    const c = clients.get(userId);
    return c && c.ws.readyState === 1 ? [c] : [];
  }
  const out = [];
  for (const s of set) {
    if (s.ws && s.ws.readyState === 1) out.push(s);
  }
  return out;
}

function sendToUserSessions(userId, payload, excludeWs = null) {
  const list = getUserSessions(userId);
  if (!list.length) return 0;
  const str = JSON.stringify(payload);
  const len = Buffer.byteLength(str, 'utf8');
  let sent = 0;
  for (const s of list) {
    if (excludeWs && s.ws === excludeWs) continue;
    try {
      s.ws.send(str);
      addServerOut(len);
      sent++;
    } catch {}
  }
  return sent;
}

function sendToUserSessionById(userId, sessionId, payload) {
  const list = getUserSessions(userId);
  if (!list.length) return false;
  const match = sessionId ? list.find((s) => s.sessionId === sessionId) : null;
  if (match) {
    sendJson(match.ws, payload);
    return true;
  }
  return sendToUserSessions(userId, payload) > 0;
}

function sendBinaryToUserSession(userId, buf, preferredSessionId = null) {
  const list = getUserSessions(userId);
  if (!list.length) return false;
  const target = (preferredSessionId && list.find((s) => s.sessionId === preferredSessionId)) || list[list.length - 1];
  if (!target || target.ws.readyState !== 1) return false;
  try {
    target.ws.send(buf, { binary: true, compress: false });
    addServerOut(buf.length);
    addUsage(userId, 'call', buf.length);
    return true;
  } catch {
    return false;
  }
}

function closeAllUserSessions(userId, code, reason, notifyPayload = null) {
  const set = userSockets.get(userId);
  const list = set ? Array.from(set) : (clients.get(userId) ? [clients.get(userId)] : []);
  for (const s of list) {
    if (!s?.ws) continue;
    if (notifyPayload && s.ws.readyState === 1) sendJson(s.ws, notifyPayload);
    try { s.ws.close(code, reason); } catch {}
  }
}

function registerUserSession(userId, session) {
  let set = userSockets.get(userId);
  if (!set) {
    set = new Set();
    userSockets.set(userId, set);
  }
  // Replace ONLY an older socket from the EXACT same deviceId (never kick another device like PC <-> Phone!)
  for (const old of Array.from(set)) {
    if (!old.ws || old.ws.readyState > 1) {
      set.delete(old);
      continue;
    }
    if (session.deviceId && old.deviceId && old.deviceId === session.deviceId && old.ws !== session.ws) {
      set.delete(old);
      try { old.ws.close(4000, 'Replaced same device'); } catch {}
    }
  }
  while (set.size >= MAX_SESSIONS_PER_USER) {
    const oldest = set.values().next().value;
    if (!oldest) break;
    set.delete(oldest);
    try { oldest.ws.close(4000, 'Session limit'); } catch {}
  }
  set.add(session);
  clients.set(userId, session);
}

function unregisterUserSession(userId, ws) {
  const set = userSockets.get(userId);
  if (set) {
    for (const s of Array.from(set)) {
      if (s.ws === ws || !s.ws || s.ws.readyState > 1) set.delete(s);
    }
    if (set.size === 0) {
      userSockets.delete(userId);
      clients.delete(userId);
      return 0;
    }
    const remaining = Array.from(set);
    clients.set(userId, remaining[remaining.length - 1]);
    return remaining.length;
  }
  const cur = clients.get(userId);
  if (cur && cur.ws === ws) clients.delete(userId);
  return clients.has(userId) ? 1 : 0;
}

function broadcastToServer(serverId, payload, excludeUserId = null) {
  const srv = servers.get(serverId);
  if (!srv) return;
  const str = JSON.stringify(payload);
  const len = Buffer.byteLength(str, 'utf8');
  for (const m of srv.members) {
    if (m.userId === excludeUserId) continue;
    for (const live of getUserSessions(m.userId)) {
      try {
        live.ws.send(str);
        addServerOut(len);
      } catch {}
    }
  }
}

function broadcastGlobal(payload) {
  const str = JSON.stringify(payload);
  const len = Buffer.byteLength(str, 'utf8');
  for (const uid of userSockets.keys()) {
    for (const live of getUserSessions(uid)) {
      try {
        live.ws.send(str);
        addServerOut(len);
      } catch {}
    }
  }
}

function isUserInVoice(userId) {
  for (const room of voiceRooms.values()) {
    if (room.participants.has(userId)) return true;
  }
  for (const s of activeDmCalls.values()) {
    if (s.a === userId || s.b === userId) return true;
  }
  return false;
}

function clearVoiceRoomAndNotify(roomId, reason = 'room_closed') {
  const room = voiceRooms.get(roomId);
  if (!room) return;
  for (const [k, t] of voiceTimers.entries()) {
    if (k.startsWith(`${roomId}:`)) { clearTimeout(t); voiceTimers.delete(k); }
  }
  for (const uid of room.participants.keys()) {
    sendToUserSessions(uid, { type: 'voice_kicked', roomId, reason });
  }
  voiceRooms.delete(roomId);
}

function enqueueOrDeliver(userId, payload, queueIfOffline = false) {
  const sent = sendToUserSessions(userId, payload);
  if (sent > 0) {
    return { deliveredOnline: true };
  }
  if (queueIfOffline) {
    const queueId = randomHex(8);
    const list = offlineQueue.get(userId) || [];
    list.push({ id: queueId, ts: Date.now(), payload });
    if (list.length > MAX_QUEUE_PER_USER) list.splice(0, list.length - MAX_QUEUE_PER_USER);
    offlineQueue.set(userId, list);
    scheduleSave();
    return { deliveredOnline: false, queueId };
  }
  return { deliveredOnline: false };
}

function flushOfflineQueue(userId, ws) {
  const list = offlineQueue.get(userId);
  if (!list?.length) return;
  for (const item of list) {
    sendJson(ws, { ...item.payload, queueId: item.id });
  }
}

function ackQueuedItem(userId, queueId, msgId) {
  const list = offlineQueue.get(userId);
  if (!list?.length) return;
  const next = list.filter((it) => {
    if (queueId && it.id === queueId) return false;
    if (msgId && it.payload?.msgId === msgId) return false;
    return true;
  });
  if (next.length === 0) offlineQueue.delete(userId);
  else offlineQueue.set(userId, next);
  scheduleSave();
}

function appendHistory(map, key, item) {
  const list = map.get(key) || [];
  list.push(item);
  if (list.length > MAX_HISTORY_PER_ROOM) list.splice(0, list.length - MAX_HISTORY_PER_ROOM);
  map.set(key, list);
  scheduleSave();
}

function clearDmTimer(callId, userId) {
  const k = `${callId}:${userId}`;
  const t = dmTimers.get(k);
  if (t) { clearTimeout(t); dmTimers.delete(k); }
}

function clearAllDmTimers(callId) {
  for (const [k, t] of dmTimers.entries()) {
    if (k.startsWith(`${callId}:`)) { clearTimeout(t); dmTimers.delete(k); }
  }
}

function clearVoiceTimer(roomId, userId) {
  const k = `${roomId}:${userId}`;
  const t = voiceTimers.get(k);
  if (t) { clearTimeout(t); voiceTimers.delete(k); }
}

function removeUserFromVoiceRoom(roomId, userId) {
  const room = voiceRooms.get(roomId);
  if (!room || !room.participants.has(userId)) return;
  clearVoiceTimer(roomId, userId);
  room.participants.delete(userId);
  room.updatedAt = Date.now();
  if (room.participants.size === 0) {
    voiceRooms.delete(roomId);
  }
  broadcastToServer(room.serverId, {
    type: 'voice_room_state',
    room: {
      roomId: room.roomId,
      serverId: room.serverId,
      channelId: room.channelId,
      participants: Array.from(room.participants.values()),
      updatedAt: room.updatedAt,
    },
  });
}

function removeUserFromAllVoiceRooms(userId) {
  for (const [roomId, room] of Array.from(voiceRooms.entries())) {
    if (room.participants.has(userId)) removeUserFromVoiceRoom(roomId, userId);
  }
}

function getMemberRole(srv, userId) {
  if (!srv) return null;
  if (srv.ownerId === userId) return 'owner';
  return srv.members.find((m) => m.userId === userId)?.role || null;
}

function canManageServer(role) {
  return role === 'owner' || role === 'admin';
}

function canModerate(role) {
  return role === 'owner' || role === 'admin' || role === 'moderator';
}

function areFriends(a, b) {
  if (!a || !b || a === b) return false;
  return friendships.has(pairKey(a, b));
}

function isBlockedBy(blocker, target) {
  if (!blocker || !target) return false;
  return Boolean(blockedUsers.get(blocker)?.has(target));
}

function isBlockedEither(a, b) {
  return isBlockedBy(a, b) || isBlockedBy(b, a);
}

function checkInviteRate(userId) {
  const now = Date.now();
  const b = inviteRateBuckets.get(userId);
  if (!b || now > b.resetAt) {
    inviteRateBuckets.set(userId, { count: 1, resetAt: now + 3600_000 });
    return true;
  }
  if (b.count >= 25) return false;
  b.count++;
  return true;
}

function serializePeerAsFriend(uid, since = Date.now()) {
  const prof = profiles.get(uid) || {};
  const live = clients.get(uid);
  return {
    userId: uid,
    tag: prof.tag || computeUserTag(uid),
    displayName: live?.displayName || prof.displayName || 'Контакт',
    avatarColor: live?.avatarColor || prof.avatarColor || '#5865F2',
    avatarHash: live?.avatarHash ?? prof.avatarHash ?? '',
    customStatus: live?.customStatus ?? prof.customStatus ?? '',
    x25519PubB64: prof.x25519Pub || live?.x25519Pub || '',
    ed25519PubB64: prof.ed25519Pub || live?.ed25519Pub || '',
    status: getPublicUserStatus(uid),
    lastSeenAt: live ? Date.now() : Number(prof.updatedAt || 0),
    addedAt: Number(since || Date.now()),
  };
}

function getUserFriends(userId) {
  const list = [];
  for (const f of friendships.values()) {
    if (f.a !== userId && f.b !== userId) continue;
    const peerId = f.a === userId ? f.b : f.a;
    if (!profiles.has(peerId)) continue;
    list.push(serializePeerAsFriend(peerId, f.since));
  }
  return list;
}

function getIncomingFriendInvites(userId) {
  const list = [];
  for (const inv of pendingFriendInvites.values()) {
    if (inv.to !== userId) continue;
    const prof = profiles.get(inv.from);
    if (!prof) continue;
    const live = clients.get(inv.from);
    list.push({
      inviteId: inv.inviteId,
      from: inv.from,
      fromName: live?.displayName || prof.displayName || 'Пользователь',
      fromTag: prof.tag || computeUserTag(inv.from),
      fromAvatarColor: live?.avatarColor || prof.avatarColor || '#5865F2',
      fromAvatarHash: live?.avatarHash ?? prof.avatarHash ?? '',
      fromX25519Pub: prof.x25519Pub || '',
      fromEd25519Pub: prof.ed25519Pub || '',
      ts: inv.ts,
    });
  }
  return list;
}

function getOutgoingFriendInvites(userId) {
  const list = [];
  for (const inv of pendingFriendInvites.values()) {
    if (inv.from !== userId) continue;
    const prof = profiles.get(inv.to);
    if (!prof) continue;
    const live = clients.get(inv.to);
    list.push({
      inviteId: inv.inviteId,
      to: inv.to,
      toName: live?.displayName || prof.displayName || 'Пользователь',
      toTag: prof.tag || computeUserTag(inv.to),
      toAvatarColor: live?.avatarColor || prof.avatarColor || '#5865F2',
      toAvatarHash: live?.avatarHash ?? prof.avatarHash ?? '',
      ts: inv.ts,
    });
  }
  return list;
}

function getPendingServerInvitesFor(userId) {
  const list = [];
  for (const inv of pendingServerInvites.values()) {
    if (inv.to !== userId) continue;
    const srv = servers.get(inv.serverId);
    if (!srv) continue;
    list.push({ ...inv, serverName: srv.name, serverIconColor: srv.iconColor || '#5865F2' });
  }
  return list;
}

function endDmCallsBetween(a, b, reason = 'peer_disconnected') {
  for (const [cid, s] of Array.from(activeDmCalls.entries())) {
    if (!((s.a === a && s.b === b) || (s.a === b && s.b === a))) continue;
    clearAllDmTimers(cid);
    activeDmCalls.delete(cid);
    enqueueOrDeliver(a, { type: 'call_hangup', callId: cid, from: b, reason, ts: Date.now() });
    enqueueOrDeliver(b, { type: 'call_hangup', callId: cid, from: a, reason, ts: Date.now() });
  }
}

function broadcastPresence(userId) {
  const status = getPublicUserStatus(userId);
  const live = clients.get(userId);
  const prof = profiles.get(userId);
  const customStatus = live?.customStatus ?? prof?.customStatus ?? '';
  const avatarHash = live?.avatarHash ?? prof?.avatarHash ?? '';
  const payload = {
    type: 'presence_update',
    userId,
    status,
    customStatus,
    avatarHash,
    lastSeenAt: Date.now(),
  };
  const str = JSON.stringify(payload);
  const len = Buffer.byteLength(str, 'utf8');
  const notified = new Set([userId]);
  for (const srv of servers.values()) {
    if (!srv.members.some((m) => m.userId === userId)) continue;
    for (const m of srv.members) {
      if (notified.has(m.userId)) continue;
      notified.add(m.userId);
      for (const target of getUserSessions(m.userId)) {
        try {
          target.ws.send(str);
          addServerOut(len);
        } catch {}
      }
    }
  }
  for (const f of friendships.values()) {
    if (f.a !== userId && f.b !== userId) continue;
    const peerId = f.a === userId ? f.b : f.a;
    if (notified.has(peerId)) continue;
    notified.add(peerId);
    for (const target of getUserSessions(peerId)) {
      try {
        target.ws.send(str);
        addServerOut(len);
      } catch {}
    }
  }
}

function getUserRoomMuteState(userId) {
  for (const room of voiceRooms.values()) {
    const p = room.participants.get(userId);
    if (p) return Boolean(p.roomMuted);
  }
  return false;
}

function computeSnapshotDocSizes() {
  const snap = exportSnapshot();
  const byteLen = (o) => Buffer.byteLength(JSON.stringify(o), 'utf8');
  return {
    core: byteLen({
      profiles: snap.profiles,
      friendships: snap.friendships,
      pendingFriendInvites: snap.pendingFriendInvites,
      blockedUsers: snap.blockedUsers,
      offlineQueue: snap.offlineQueue,
    }),
    servers: byteLen({
      servers: snap.servers,
      serverInvites: snap.serverInvites,
      pendingServerInvites: snap.pendingServerInvites,
    }),
    history: byteLen({ dmHistory: snap.dmHistory, channelHistory: snap.channelHistory }),
    media: byteLen({ mediaIndex: snap.mediaIndex, avatarIndex: snap.avatarIndex }),
    admin: byteLen(snap.admin),
  };
}

function buildAdminStats(role = 'owner') {
  const now = Date.now();
  refreshDateKeys(now);
  const dt = new Date(now);
  const daysInMonth = new Date(Date.UTC(dt.getUTCFullYear(), dt.getUTCMonth() + 1, 0)).getUTCDate();
  const dayOfMonth = Math.max(1, dt.getUTCDate());
  const daysLeftInMonth = Math.max(0, daysInMonth - dayOfMonth);
  const avgDailyOutBytes = Math.round(serverTraffic.outBytes / dayOfMonth);
  const projectedMonthOutBytes = Math.round(avgDailyOutBytes * daysInMonth);
  const remainingOutBytes = Math.max(0, RENDER_MONTHLY_LIMIT_BYTES - serverTraffic.outBytes);
  const estimatedDaysLeft = avgDailyOutBytes > 0 ? Math.min(999, Math.round(remainingOutBytes / avgDailyOutBytes)) : 999;
  const docSizes = computeSnapshotDocSizes();
  firestoreStats.docSizes = docSizes;

  const serverCountByUser = new Map();
  const serverSummaries = [];
  for (const srv of servers.values()) {
    for (const m of srv.members) {
      serverCountByUser.set(m.userId, (serverCountByUser.get(m.userId) || 0) + 1);
    }
    if (serverSummaries.length < 100) {
      serverSummaries.push({
        serverId: srv.serverId,
        name: srv.name,
        ownerId: srv.ownerId,
        memberCount: srv.members.length,
        channelCount: srv.channels.length,
        members: srv.members.map((m) => {
          const prof = profiles.get(m.userId) || {};
          const live = clients.get(m.userId);
          return {
            userId: m.userId,
            displayName: live?.displayName || prof.displayName || 'Участник',
            role: srv.ownerId === m.userId ? 'owner' : (m.role || 'member'),
            online: Boolean(live && live.ws.readyState === 1),
          };
        }),
      });
    }
  }
  const ids = new Set([...profiles.keys(), ...bannedUsers.keys()]);
  const devices = [];
  for (const uid of ids) {
    const prof = profiles.get(uid) || {};
    const live = clients.get(uid);
    const u = usage.get(uid);
    const sameMo = u && u.mo === curMonth;
    const call = sameMo ? u.call : 0;
    const chat = sameMo ? u.chat : 0;
    const media = sameMo ? u.media : 0;
    devices.push({
      userId: uid,
      displayName: live?.displayName || prof.displayName || bannedUsers.get(uid)?.displayName || 'Устройство',
      tag: prof.tag || computeUserTag(uid),
      appVersion: prof.appVersion || '',
      osVersion: prof.osVersion || '',
      lastIp: (role === 'owner' || role === 'fulladmin') ? (live?.lastIp || prof.lastIp || '') : '',
      online: Boolean(live && live.ws.readyState === 1),
      lastSeenAt: live ? now : Number(prof.updatedAt || 0),
      banned: bannedUsers.has(uid),
      approved: !closedMode || uid === adminUserId || approvedUsers.has(uid),
      isAdmin: Boolean(adminUserId && uid === adminUserId),
      isFullAdmin: fullAdmins.has(uid),
      isSubAdmin: subAdmins.has(uid),
      globalMuted: globalMutedUsers.has(uid),
      roomMuted: getUserRoomMuteState(uid),
      avatarHash: live?.avatarHash ?? prof.avatarHash ?? '',
      monthBytes: call + chat + media,
      callBytes: call,
      chatBytes: chat,
      mediaBytes: media,
      todayBytes: u && u.dy === curDay ? u.day : 0,
      inVoice: isUserInVoice(uid),
      serversCount: serverCountByUser.get(uid) || 0,
    });
  }
  devices.sort((a, b) => (Number(b.online) - Number(a.online)) || (b.monthBytes - a.monthBytes));
  const fullAdminList = Array.from(fullAdmins.entries()).map(([uid, info]) => {
    const prof = profiles.get(uid) || {};
    const live = clients.get(uid);
    return {
      userId: uid,
      displayName: live?.displayName || prof.displayName || 'Главный админ',
      tag: prof.tag || computeUserTag(uid),
      grantedAt: Number(info?.at || 0),
    };
  });
  const subAdminList = Array.from(subAdmins.entries()).map(([uid, info]) => {
    const prof = profiles.get(uid) || {};
    const live = clients.get(uid);
    return {
      userId: uid,
      displayName: live?.displayName || prof.displayName || 'Админ',
      tag: prof.tag || computeUserTag(uid),
      grantedAt: Number(info?.at || 0),
    };
  });
  const hasOwnerLevel = role === 'owner' || role === 'fulladmin';
  return {
    ok: true,
    role,
    fullAdmins: hasOwnerLevel ? fullAdminList : [],
    subAdmins: hasOwnerLevel ? subAdminList : [],
    server: {
      version: SERVER_VERSION,
      region: REGION,
      uptimeSec: Math.floor(process.uptime()),
      month: curMonth,
      monthOutBytes: serverTraffic.outBytes,
      monthInBytes: serverTraffic.inBytes,
      todayOutBytes: serverTraffic.dayOut,
      monthlyLimitBytes: RENDER_MONTHLY_LIMIT_BYTES,
      monthActiveSec: Number(serverTraffic.monthActiveSec || 0),
      monthlyHoursLimit: RENDER_MONTHLY_HOURS_LIMIT,
      avgDailyOutBytes,
      projectedMonthOutBytes,
      daysInMonth,
      daysLeftInMonth,
      estimatedDaysLeft,
      memoryRssBytes: process.memoryUsage().rss,
      memoryLimitBytes: RENDER_MEMORY_LIMIT_BYTES,
      avatarsCount: avatarIndex.size,
      avatarsBytes: avatarTotalBytes(),
      avatarsCapBytes: AVATAR_TOTAL_CAP_BYTES,
      firestore: {
        dayReads: firestoreStats.reads,
        dayWrites: firestoreStats.writes,
        readLimit: FIRESTORE_DAILY_READ_LIMIT,
        writeLimit: FIRESTORE_DAILY_WRITE_LIMIT,
        docSizes,
        docLimitBytes: FIRESTORE_DOC_LIMIT_BYTES,
      },
      onlineUsers: clients.size,
      devicesTotal: profiles.size,
      serversTotal: servers.size,
      activeDmCalls: activeDmCalls.size,
      activeVoiceRooms: voiceRooms.size,
      mediaCount: mediaIndex.size,
      mediaBytes: mediaTotalBytes(),
      mediaCapBytes: MEDIA_TOTAL_CAP_BYTES,
      cloudStoreOk,
      closedMode,
      cameraEnabled,
      remoteControlEnabled,
      latestAnnouncement,
      updateManifest,
      pingSchedule: {
        enabled: Boolean(pingSchedule.enabled),
        startHour: clampHour(pingSchedule.startHour, 10),
        endHour: clampHour(pingSchedule.endHour, 3),
        tzOffsetHours: Math.max(-12, Math.min(14, Math.floor(Number(pingSchedule.tzOffsetHours ?? 7)))),
        inWindowNow: isInsidePingWindow(now, pingSchedule),
        lastPingAt: lastSelfPingAt,
        lastPingOk: lastSelfPingOk,
        hasPublicUrl: Boolean(PUBLIC_SELF_URL),
      },
    },
    devices: devices.slice(0, 300),
    servers: serverSummaries,
    pending: hasOwnerLevel ? Array.from(pendingDevices.values()).slice(0, 50) : [],
    ts: now,
  };
}

function getAdminSession(req) {
  const tok = String(req.headers['x-admin-token'] || '').trim();
  if (!tok) return null;
  const key = hashAdminToken(tok);
  const s = adminSessions.get(key);
  if (!s) return null;
  if (Date.now() > s.expiresAt || bannedUsers.has(s.userId) || deletedUsers.has(s.userId)) {
    adminSessions.delete(key);
    scheduleSave();
    return null;
  }
  const role = s.role || 'owner';
  if (role === 'owner') {
    if (ADMIN_PWD_FP && s.pwdFp !== ADMIN_PWD_FP) {
      adminSessions.delete(key);
      scheduleSave();
      return null;
    }
    if (s.userId !== adminUserId) return null;
    return { userId: s.userId, role: 'owner', tokenKey: key };
  }
  if (role === 'fulladmin') {
    if (!fullAdmins.has(s.userId) && s.userId !== adminUserId) {
      adminSessions.delete(key);
      scheduleSave();
      return null;
    }
    return { userId: s.userId, role: s.userId === adminUserId ? 'owner' : 'fulladmin', tokenKey: key };
  }
  if (!subAdmins.has(s.userId) && !fullAdmins.has(s.userId) && s.userId !== adminUserId) {
    adminSessions.delete(key);
    scheduleSave();
    return null;
  }
  return {
    userId: s.userId,
    role: s.userId === adminUserId ? 'owner' : (fullAdmins.has(s.userId) ? 'fulladmin' : 'subadmin'),
    tokenKey: key,
  };
}

function isValidAdminSession(req) {
  return Boolean(getAdminSession(req));
}

function isAdminLocked(key) {
  const f = adminFails.get(key);
  return Boolean(f && f.count >= ADMIN_MAX_FAILS && Date.now() < f.until);
}

function registerAdminFail(key) {
  const now = Date.now();
  const f = adminFails.get(key);
  if (!f || now > f.until) adminFails.set(key, { count: 1, until: now + ADMIN_LOCK_MS });
  else f.count++;
}

function kickUserFromVoiceAndCalls(userId, reason = 'admin_kicked') {
  if (!userId) return;
  for (const [roomId, room] of Array.from(voiceRooms.entries())) {
    if (!room.participants.has(userId)) continue;
    sendToUserSessions(userId, { type: 'voice_kicked', roomId, reason });
    removeUserFromVoiceRoom(roomId, userId);
  }
  for (const [cid, s] of Array.from(activeDmCalls.entries())) {
    if (s.a !== userId && s.b !== userId) continue;
    const peerId = s.a === userId ? s.b : s.a;
    clearAllDmTimers(cid);
    activeDmCalls.delete(cid);
    sendToUserSessions(userId, { type: 'call_hangup', callId: cid, from: peerId, reason, ts: Date.now() });
    enqueueOrDeliver(peerId, { type: 'call_hangup', callId: cid, from: userId, reason: 'peer_disconnected', ts: Date.now() });
  }
}

function promoteServerOwner(srv) {
  const rank = { admin: 0, moderator: 1, member: 2 };
  const sorted = [...srv.members].sort((a, b) => (rank[a.role] ?? 2) - (rank[b.role] ?? 2));
  if (sorted[0]) {
    srv.ownerId = sorted[0].userId;
    sorted[0].role = 'owner';
  }
}

function cleanupServerResources(srv) {
  for (const ch of srv.channels) {
    if (ch.voiceRoomId) clearVoiceRoomAndNotify(ch.voiceRoomId, 'room_closed');
    channelHistory.delete(`${srv.serverId}:${ch.channelId}`);
  }
  for (const [code, inv] of Array.from(serverInvites.entries())) {
    if (inv.serverId === srv.serverId) serverInvites.delete(code);
  }
  for (const [iid, inv] of Array.from(pendingServerInvites.entries())) {
    if (inv.serverId === srv.serverId) pendingServerInvites.delete(iid);
  }
}

function kickUserFromAllServers(userId) {
  if (!userId) return;
  kickUserFromVoiceAndCalls(userId, 'admin_kicked');
  for (const srv of Array.from(servers.values())) {
    if (!srv.members.some((m) => m.userId === userId)) continue;
    srv.members = srv.members.filter((m) => m.userId !== userId);
    if (srv.members.length === 0) {
      cleanupServerResources(srv);
      servers.delete(srv.serverId);
      enqueueOrDeliver(userId, { type: 'server_kicked', serverId: srv.serverId, banned: false });
    } else {
      if (srv.ownerId === userId) promoteServerOwner(srv);
      srv.updatedAt = Date.now();
      enqueueOrDeliver(userId, { type: 'server_kicked', serverId: srv.serverId, banned: false });
      broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
    }
  }
}

function deleteUserProfile(userId) {
  if (!userId || userId === adminUserId) return false;
  const prof = profiles.get(userId);
  const live = clients.get(userId);
  const displayName = live?.displayName || prof?.displayName || bannedUsers.get(userId)?.displayName || 'Устройство';
  deletedUsers.set(userId, { displayName, at: Date.now() });
  if (deletedUsers.size > 5000) {
    const oldest = Array.from(deletedUsers.entries()).sort((a, b) => (a[1].at || 0) - (b[1].at || 0));
    while (deletedUsers.size > 5000 && oldest.length) {
      deletedUsers.delete(oldest.shift()[0]);
    }
  }
  kickUserFromAllServers(userId);
  for (const srv of servers.values()) {
    if (Array.isArray(srv.bannedUserIds) && srv.bannedUserIds.includes(userId)) {
      srv.bannedUserIds = srv.bannedUserIds.filter((id) => id !== userId);
    }
  }
  profiles.delete(userId);
  approvedUsers.delete(userId);
  pendingDevices.delete(userId);
  bannedUsers.delete(userId);
  fullAdmins.delete(userId);
  subAdmins.delete(userId);
  accountVaults.delete(userId);
  globalMutedUsers.delete(userId);
  removeAvatarBlob(userId, false);
  offlineQueue.delete(userId);
  usage.delete(userId);
  mediaQuota.delete(userId);
  for (const [mid, m] of Array.from(mediaIndex.entries())) {
    if (m.owner === userId) removeMediaBlob(mid);
    else if (Array.isArray(m.pending) && m.pending.includes(userId)) {
      m.pending = m.pending.filter((id) => id !== userId);
    }
  }
  for (const k of Array.from(dmHistory.keys())) {
    if (k.split('|').includes(userId)) dmHistory.delete(k);
  }
  for (const [fk, f] of Array.from(friendships.entries())) {
    if (f.a === userId || f.b === userId) {
      const peerId = f.a === userId ? f.b : f.a;
      friendships.delete(fk);
      enqueueOrDeliver(peerId, { type: 'friend_removed', peerId: userId }, true);
    }
  }
  for (const [iid, inv] of Array.from(pendingFriendInvites.entries())) {
    if (inv.from === userId || inv.to === userId) pendingFriendInvites.delete(iid);
  }
  for (const [iid, inv] of Array.from(pendingServerInvites.entries())) {
    if (inv.from === userId || inv.to === userId) pendingServerInvites.delete(iid);
  }
  blockedUsers.delete(userId);
  for (const set of blockedUsers.values()) set.delete(userId);
  for (const [tokKey, sess] of Array.from(adminSessions.entries())) {
    if (sess.userId === userId) adminSessions.delete(tokKey);
  }
  closeAllUserSessions(userId, 4013, 'Deleted', { type: 'auth_error', code: 'PROFILE_DELETED', error: 'Ваш профиль удалён администратором' });
  saveLocalStore();
  scheduleSave();
  return true;
}

function banUser(userId) {
  if (!userId || userId === adminUserId) return;
  const prof = profiles.get(userId);
  bannedUsers.set(userId, { displayName: prof?.displayName || 'Устройство', at: Date.now() });
  approvedUsers.delete(userId);
  pendingDevices.delete(userId);
  fullAdmins.delete(userId);
  subAdmins.delete(userId);
  for (const [tokKey, sess] of Array.from(adminSessions.entries())) {
    if (sess.userId === userId) adminSessions.delete(tokKey);
  }
  kickUserFromVoiceAndCalls(userId, 'banned');
  closeAllUserSessions(userId, 4010, 'Banned', { type: 'auth_error', code: 'BANNED', error: 'Доступ закрыт администратором' });
  saveLocalStore();
  scheduleSave();
}

// --- HTTP Server ---
const server = http.createServer(async (req, res) => {
  const reqUrl = new URL(req.url || '/', `http://${req.headers.host || '127.0.0.1'}`);
  const pathname = reqUrl.pathname;

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, PUT, DELETE, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, X-User-Id, X-Ts, X-Signature, X-Admin-Token, X-AI-Api-Key, X-AI-Provider, X-Audio-Mime, X-Media-Id, X-Server-Id, X-To-Peer, X-Dm-Voice',
    });
    res.end();
    return;
  }

function isTurnConfigured() {
  const hasExpress = Boolean(EXPRESS_TURN_URLS.length && EXPRESS_TURN_USERNAME && EXPRESS_TURN_CREDENTIAL);
  const hasGeneric = Boolean(GENERIC_TURN_URLS.length && GENERIC_TURN_USERNAME && GENERIC_TURN_CREDENTIAL);
  const hasMetered = Boolean(METERED_APP_DOMAIN && METERED_API_KEY);
  return hasExpress || hasGeneric || hasMetered;
}

function hasTurnUrl(entry) {
  const urls = Array.isArray(entry?.urls) ? entry.urls : typeof entry?.urls === 'string' ? [entry.urls] : [];
  return urls.some((u) => /^turns?:/.test(String(u || '').trim()));
}

async function fetchMeteredTurnServers() {
  if (!METERED_APP_DOMAIN || !METERED_API_KEY) return [];
  const now = Date.now();
  if (meteredTurnCache.servers.length && now - meteredTurnCache.fetchedAt < TURN_CACHE_TTL_MS) {
    return meteredTurnCache.servers;
  }
  try {
    const url = `https://${METERED_APP_DOMAIN}/api/v1/turn/credentials?apiKey=${encodeURIComponent(METERED_API_KEY)}`;
    const resp = await fetchWithTimeout(url, { method: 'GET' }, 5000);
    if (!resp.ok) throw new Error(`Metered HTTP ${resp.status}`);
    const data = await resp.json();
    if (!Array.isArray(data)) throw new Error('Invalid Metered response');
    const filtered = data
      .filter((item) => item && typeof item === 'object' && hasTurnUrl(item))
      .map((item) => {
        const urls = Array.isArray(item.urls)
          ? item.urls.map((u) => String(u || '').trim()).filter(Boolean)
          : String(item.urls || '').trim();
        const out = { urls };
        if (typeof item.username === 'string' && item.username) out.username = item.username;
        if (typeof item.credential === 'string' && item.credential) out.credential = item.credential;
        return out;
      });
    if (filtered.length) {
      meteredTurnCache.servers = filtered;
      meteredTurnCache.fetchedAt = now;
    }
    return filtered;
  } catch (err) {
    console.warn('[TURN] Metered fetch failed:', err?.message);
    if (meteredTurnCache.servers.length && now - meteredTurnCache.fetchedAt < TURN_CACHE_STALE_MS) {
      return meteredTurnCache.servers;
    }
    return [];
  }
}

async function buildIceServers() {
  const iceServers = DEFAULT_STUN_ICE.map((s) => ({ ...s }));
  if (EXPRESS_TURN_URLS.length && EXPRESS_TURN_USERNAME && EXPRESS_TURN_CREDENTIAL) {
    iceServers.push({
      urls: EXPRESS_TURN_URLS,
      username: EXPRESS_TURN_USERNAME,
      credential: EXPRESS_TURN_CREDENTIAL,
    });
  }
  if (GENERIC_TURN_URLS.length && GENERIC_TURN_USERNAME && GENERIC_TURN_CREDENTIAL) {
    iceServers.push({
      urls: GENERIC_TURN_URLS,
      username: GENERIC_TURN_USERNAME,
      credential: GENERIC_TURN_CREDENTIAL,
    });
  }
  const metered = await fetchMeteredTurnServers();
  if (metered.length) iceServers.push(...metered);
  const hasTurn = iceServers.some(hasTurnUrl);
  return { iceServers, hasTurn };
}

  if (req.method === 'GET' && (pathname === '/health' || pathname === '/api/probe')) {
    return sendHttpJson(res, 200, {
      ok: true,
      name: 'semcord-relay',
      version: SERVER_VERSION,
      region: REGION,
      uptimeSec: Math.floor(process.uptime()),
      supportsBinaryVoice: true,
      supportsServers: true,
      supportsMedia: true,
      supportsAdmin: PASSWORD_PRESENT,
      cameraEnabled,
      remoteControlEnabled,
      hasTurn: isTurnConfigured(),
      latestVersion: updateManifest?.version || SERVER_VERSION,
      cloudStoreOk,
      onlineUsers: clients.size,
      serversTotal: servers.size,
      activeVoiceRooms: voiceRooms.size,
      ts: Date.now(),
    });
  }

  if (req.method === 'GET' && pathname === '/api/version.json') {
    if (updateManifest && updateManifest.version && updateManifest.downloadUrl) {
      return sendHttpJson(res, 200, updateManifest);
    }
    // Fallback to version.json sitting next to server.mjs (committed on main for unified PC+Android updates)
    try {
      const diskVerPath = path.join(__dirname, 'version.json');
      if (fs.existsSync(diskVerPath)) {
        const parsed = JSON.parse(fs.readFileSync(diskVerPath, 'utf8'));
        if (parsed && parsed.version && (parsed.downloadUrl || parsed.android?.downloadUrl)) {
          return sendHttpJson(res, 200, parsed);
        }
      }
    } catch {}
    return sendHttpJson(res, 200, {
      version: SERVER_VERSION,
      build: SERVER_BUILD,
      downloadUrl: '',
      sha256: '',
      changelog: '',
    });
  }

  // --- Zero-Knowledge Cloud Account Vault (ID + Password login across PC & Android) ---
  if (req.method === 'PUT' && pathname === '/api/account-vault') {
    try {
      const body = await readJsonBody(req, 64 * 1024);
      const userId = String(body.userId || '').trim();
      const ts = Number(body.ts || 0);
      const signature = String(body.signature || '').trim();
      const backup = String(body.backup || '').trim();
      if (!userId || !ts || !signature) return sendHttpJson(res, 400, { ok: false, error: 'Missing auth fields' });
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Доступ запрещён' });
      if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Время запроса истекло' });
      if (!verifyUserSignature(userId, `semcord-vault-put:${userId}:${ts}`, signature)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
      }
      if (!backup.startsWith('SEMCORD_BACKUP1:') || backup.length > 60 * 1024) {
        return sendHttpJson(res, 400, { ok: false, error: 'Некорректный формат зашифрованного бэкапа' });
      }
      const updatedAt = Date.now();
      accountVaults.set(userId, { backup, updatedAt });
      saveLocalStore();
      scheduleSave();
      return sendHttpJson(res, 200, { ok: true, updatedAt });
    } catch (err) {
      return sendHttpJson(res, 400, { ok: false, error: err?.message || 'Bad request' });
    }
  }

  if (req.method === 'POST' && pathname === '/api/account-vault/fetch') {
    const ip = getClientIp(req) || 'unknown';
    try {
      const body = await readJsonBody(req, 4 * 1024);
      const userId = String(body.userId || '').trim().toLowerCase();
      if (!/^[a-f0-9]{16}$/.test(userId)) {
        return sendHttpJson(res, 400, { ok: false, error: 'ID аккаунта должен состоять из 16 hex-символов' });
      }
      const bKey = `${ip}:${userId}`;
      const nowV = Date.now();
      const bucket = vaultFetchBuckets.get(bKey);
      if (!bucket || nowV > bucket.resetAt) {
        vaultFetchBuckets.set(bKey, { count: 1, resetAt: nowV + 15 * 60_000 });
      } else if (bucket.count >= 12) {
        return sendHttpJson(res, 429, { ok: false, error: 'Слишком много попыток входа. Подождите 15 минут.' });
      } else {
        bucket.count++;
      }
      if (bannedUsers.has(userId) || deletedUsers.has(userId)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Аккаунт заблокирован или удалён' });
      }
      const vault = accountVaults.get(userId);
      if (!vault || !vault.backup) {
        return sendHttpJson(res, 404, { ok: false, error: 'Облачный вход для этого ID не включён. Включите его в Настройки → Мой аккаунт на ПК.' });
      }
      return sendHttpJson(res, 200, { ok: true, backup: vault.backup, updatedAt: vault.updatedAt || 0 });
    } catch (err) {
      return sendHttpJson(res, 400, { ok: false, error: err?.message || 'Bad request' });
    }
  }

  if (req.method === 'DELETE' && pathname === '/api/account-vault') {
    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing auth headers' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Время запроса истекло' });
    if (!verifyUserSignature(userId, `semcord-vault-del:${userId}:${ts}`, signature)) {
      return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
    }
    accountVaults.delete(userId);
    saveLocalStore();
    scheduleSave();
    return sendHttpJson(res, 200, { ok: true });
  }

  const profileMatch = pathname.match(/^\/api\/profile\/([a-f0-9]{16})$/);
  if (req.method === 'GET' && profileMatch) {
    const ip = getClientIp(req) || 'unknown';
    const nowP = Date.now();
    const pb = profileRateBuckets.get(ip);
    if (!pb || nowP > pb.resetAt) profileRateBuckets.set(ip, { count: 1, resetAt: nowP + 60_000 });
    else if (pb.count >= 60) return sendHttpJson(res, 429, { ok: false, error: 'Too many requests' });
    else pb.count++;
    const uid = profileMatch[1];
    const prof = profiles.get(uid);
    if (!prof) return sendHttpJson(res, 404, { ok: false, error: 'User not found' });
    return sendHttpJson(res, 200, {
      ok: true,
      profile: {
        userId: prof.userId,
        tag: prof.tag || computeUserTag(uid),
        displayName: prof.displayName,
        avatarColor: prof.avatarColor || '#5865F2',
        avatarHash: prof.avatarHash || '',
        customStatus: prof.customStatus || '',
        x25519PubB64: prof.x25519Pub,
        ed25519PubB64: prof.ed25519Pub,
        status: getPublicUserStatus(uid),
        lastSeenAt: clients.has(uid) ? Date.now() : Number(prof.updatedAt || 0),
      },
    });
  }

  // --- Custom Avatar API (Static WebP/PNG/JPEG <= 32 KB, Animated GIF <= 240 KB) ---
  if (req.method === 'POST' && pathname === '/api/avatar/upload') {
    try {
      const userId = String(req.headers['x-user-id'] || '').trim();
      const ts = Number(req.headers['x-ts'] || 0);
      const signature = String(req.headers['x-signature'] || '').trim();
      if (!USER_ID_RE.test(userId) || !ts || !signature) return sendHttpJson(res, 400, { ok: false, error: 'Missing avatar headers' });
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
      const nowAv = Date.now();
      const ab = avatarRateBuckets.get(userId);
      if (!ab || nowAv > ab.resetAt) avatarRateBuckets.set(userId, { count: 1, resetAt: nowAv + 60_000 });
      else if (ab.count >= 15) return sendHttpJson(res, 429, { ok: false, error: 'Too many avatar updates' });
      else ab.count++;
      if (Math.abs(nowAv - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
      const buf = await readRawBody(req, AVATAR_GIF_MAX_BYTES);
      if (!buf.length) return sendHttpJson(res, 400, { ok: false, error: 'Empty avatar' });
      if (!verifyUserSignature(userId, `semcord-avatar-up:${userId}:${ts}:${buf.length}`, signature)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Invalid avatar signature' });
      }
      const mime = detectAvatarMime(buf);
      if (!mime) return sendHttpJson(res, 400, { ok: false, error: 'Поддерживаются только WebP, PNG, JPG или GIF' });
      if (mime !== 'image/gif' && buf.length > AVATAR_STATIC_MAX_BYTES) {
        return sendHttpJson(res, 413, { ok: false, error: 'Статичная аватарка больше 32 КБ' });
      }
      if (mime === 'image/gif' && buf.length > AVATAR_GIF_MAX_BYTES) {
        return sendHttpJson(res, 413, { ok: false, error: 'GIF-аватарка больше 240 КБ' });
      }
      const hash = await storeAvatarBlob(userId, buf, mime);
      const prof = profiles.get(userId);
      if (prof) { prof.avatarHash = hash; prof.updatedAt = Date.now(); }
      const live = clients.get(userId);
      if (live) live.avatarHash = hash;
      for (const room of voiceRooms.values()) {
        const p = room.participants.get(userId);
        if (p) {
          p.avatarHash = hash;
          broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
        }
      }
      serverTraffic.inBytes += buf.length;
      addUsage(userId, 'media', buf.length);
      broadcastPresence(userId);
      scheduleSave();
      return sendHttpJson(res, 200, { ok: true, avatarHash: hash, mime, size: buf.length });
    } catch (err) {
      return sendHttpJson(res, err?.message === 'Body too large' ? 413 : 500, { ok: false, error: err?.message || 'Avatar upload error' });
    }
  }

  if (req.method === 'DELETE' && pathname === '/api/avatar') {
    try {
      const userId = String(req.headers['x-user-id'] || '').trim();
      const ts = Number(req.headers['x-ts'] || 0);
      const signature = String(req.headers['x-signature'] || '').trim();
      if (!USER_ID_RE.test(userId) || !ts || !signature) return sendHttpJson(res, 400, { ok: false, error: 'Missing avatar headers' });
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
      const nowAv = Date.now();
      const ab = avatarRateBuckets.get(userId);
      if (!ab || nowAv > ab.resetAt) avatarRateBuckets.set(userId, { count: 1, resetAt: nowAv + 60_000 });
      else if (ab.count >= 15) return sendHttpJson(res, 429, { ok: false, error: 'Too many avatar updates' });
      else ab.count++;
      if (Math.abs(nowAv - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
      if (!verifyUserSignature(userId, `semcord-avatar-del:${userId}:${ts}`, signature)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Invalid avatar signature' });
      }
      removeAvatarBlob(userId, true);
      for (const room of voiceRooms.values()) {
        const p = room.participants.get(userId);
        if (p) {
          p.avatarHash = '';
          broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
        }
      }
      broadcastPresence(userId);
      scheduleSave();
      return sendHttpJson(res, 200, { ok: true });
    } catch (err) {
      return sendHttpJson(res, 500, { ok: false, error: err?.message || 'Avatar delete error' });
    }
  }

  const avatarGetMatch = pathname.match(/^\/api\/avatar\/([a-f0-9]{16})$/);
  if (req.method === 'GET' && avatarGetMatch) {
    try {
      const uid = avatarGetMatch[1];
      const loaded = await loadAvatarBlob(uid);
      if (!loaded) {
        res.writeHead(404, { 'Access-Control-Allow-Origin': '*', 'X-Content-Type-Options': 'nosniff' });
        res.end();
        return;
      }
      const reqV = String(reqUrl.searchParams.get('v') || '');
      const etag = `"${loaded.hash}"`;
      const cacheControl = reqV && reqV === loaded.hash ? 'public, max-age=31536000, immutable' : 'no-cache';
      if (String(req.headers['if-none-match'] || '').trim() === etag) {
        res.writeHead(304, {
          ETag: etag,
          'Cache-Control': cacheControl,
          'X-Content-Type-Options': 'nosniff',
          'Access-Control-Allow-Origin': '*',
        });
        res.end();
        return;
      }
      addServerOut(loaded.buf.length);
      res.writeHead(200, {
        'Content-Type': loaded.mime,
        'Content-Length': String(loaded.buf.length),
        ETag: etag,
        'Cache-Control': cacheControl,
        'X-Content-Type-Options': 'nosniff',
        'Content-Security-Policy': "default-src 'none'; sandbox",
        'Access-Control-Allow-Origin': '*',
      });
      res.end(loaded.buf);
      return;
    } catch (err) {
      return sendHttpJson(res, 500, { ok: false, error: err?.message || 'Avatar read error' });
    }
  }

  // --- Media API ---
  if (req.method === 'POST' && pathname === '/api/media/upload') {
    try {
      const userId = String(req.headers['x-user-id'] || '').trim();
      const mediaId = String(req.headers['x-media-id'] || '').trim().toLowerCase();
      const serverId = String(req.headers['x-server-id'] || '').trim();
      const toPeer = String(req.headers['x-to-peer'] || '').trim();
      const isDmVoice = String(req.headers['x-dm-voice'] || '') === '1';
      const ts = Number(req.headers['x-ts'] || 0);
      const signature = String(req.headers['x-signature'] || '').trim();

      if (!userId || !MEDIA_ID_RE.test(mediaId) || !ts || !signature) {
        return sendHttpJson(res, 400, { ok: false, error: 'Missing media upload headers' });
      }
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
      if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });

      const buf = await readRawBody(req, MEDIA_MAX_BYTES);
      if (!buf.length) return sendHttpJson(res, 400, { ok: false, error: 'Empty body' });

      if (!verifyUserSignature(userId, `semcord-media-up:${userId}:${mediaId}:${ts}:${buf.length}`, signature)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Invalid upload signature' });
      }

      const now = Date.now();
      let q = mediaQuota.get(userId);
      if (!q || now - q.dayStart > 24 * 60 * 60 * 1000) { q = { dayStart: now, dayBytes: 0 }; mediaQuota.set(userId, q); }
      if (q.dayBytes + buf.length > MEDIA_USER_DAILY_BYTES) return sendHttpJson(res, 429, { ok: false, error: 'Daily media quota exceeded' });

      let pending = [];
      let safeServerId = '';
      if (serverId) {
        const srv = servers.get(serverId);
        if (!srv || !srv.members.some((m) => m.userId === userId)) return sendHttpJson(res, 403, { ok: false, error: 'Not a server member' });
        safeServerId = serverId;
        pending = srv.members.map((m) => m.userId).filter((u) => u !== userId);
      } else if (toPeer) {
        if (!profiles.has(toPeer) || bannedUsers.has(toPeer) || !areFriends(userId, toPeer) || isBlockedEither(userId, toPeer)) {
          return sendHttpJson(res, 403, { ok: false, error: 'Recipient not allowed' });
        }
        pending = [toPeer];
      } else {
        return sendHttpJson(res, 400, { ok: false, error: 'Missing media target (serverId or toPeer)' });
      }

      makeRoomForMedia(buf.length);
      await storeMediaBlob(mediaId, buf, userId);
      q.dayBytes += buf.length;
      mediaIndex.set(mediaId, { owner: userId, pending, serverId: safeServerId, isDmVoice, size: buf.length, createdAt: now });
      serverTraffic.inBytes += buf.length;
      addUsage(userId, 'media', buf.length);
      scheduleSave();
      return sendHttpJson(res, 200, { ok: true, mediaId, size: buf.length });
    } catch (err) {
      return sendHttpJson(res, err?.message === 'Body too large' ? 413 : 500, { ok: false, error: err?.message || 'Upload error' });
    }
  }

  const mediaAckMatch = pathname.match(/^\/api\/media\/([a-f0-9]{16,32})\/ack$/);
  if (req.method === 'POST' && mediaAckMatch) {
    try {
      const mediaId = mediaAckMatch[1];
      const body = await readJsonBody(req, 8 * 1024);
      const userId = String(body.userId || '').trim();
      const ts = Number(body.ts || 0);
      const signature = String(body.signature || '').trim();
      if (!userId || !ts || !signature) return sendHttpJson(res, 400, { ok: false, error: 'Missing ack fields' });
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
      if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
      if (!verifyUserSignature(userId, `semcord-media-ack:${userId}:${mediaId}:${ts}`, signature)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Invalid ack signature' });
      }
      const entry = mediaIndex.get(mediaId);
      if (entry && entry.isDmVoice && entry.pending.includes(userId)) {
        entry.pending = entry.pending.filter((u) => u !== userId);
        if (entry.pending.length === 0) removeMediaBlob(mediaId);
        scheduleSave();
      }
      return sendHttpJson(res, 200, { ok: true, deleted: !mediaIndex.has(mediaId) });
    } catch (err) {
      return sendHttpJson(res, 400, { ok: false, error: err?.message || 'Bad request' });
    }
  }

  const mediaGetMatch = pathname.match(/^\/api\/media\/([a-f0-9]{16,32})$/);
  if (req.method === 'GET' && mediaGetMatch) {
    try {
      const mediaId = mediaGetMatch[1];
      const userId = String(req.headers['x-user-id'] || '').trim();
      const ts = Number(req.headers['x-ts'] || 0);
      const signature = String(req.headers['x-signature'] || '').trim();
      if (!userId || !ts || !signature) return sendHttpJson(res, 400, { ok: false, error: 'Missing auth headers' });
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
      if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
      if (!verifyUserSignature(userId, `semcord-media-get:${userId}:${mediaId}:${ts}`, signature)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
      }
      const entry = mediaIndex.get(mediaId);
      if (!entry) return sendHttpJson(res, 404, { ok: false, error: 'Media not found or expired' });
      const isSrvMember = entry.serverId && servers.get(entry.serverId)?.members.some((m) => m.userId === userId);
      if (entry.owner !== userId && !entry.pending.includes(userId) && !isSrvMember) {
        return sendHttpJson(res, 403, { ok: false, error: 'Forbidden' });
      }
      const buf = await loadMediaBlob(mediaId);
      if (!buf) return sendHttpJson(res, 404, { ok: false, error: 'Blob missing' });
      addServerOut(buf.length);
      addUsage(userId, 'media', buf.length);
      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Length': String(buf.length),
        'X-Content-Type-Options': 'nosniff',
        'Cache-Control': 'private, no-store',
        'Content-Disposition': 'attachment',
        'Content-Security-Policy': "default-src 'none'; sandbox",
        'Access-Control-Allow-Origin': '*',
      });
      res.end(buf);
      return;
    } catch (err) {
      return sendHttpJson(res, 500, { ok: false, error: err?.message || 'Download error' });
    }
  }

  // --- Admin API ---
  if (req.method === 'POST' && pathname === '/api/admin/login') {
    const ip = getClientIp(req);
    try {
      if (!ADMIN_PASSWORD_HASH) {
        return sendHttpJson(res, 503, { ok: false, error: 'Админ-панель не настроена (ADMIN_PASSWORD_HASH)' });
      }
      if (isAdminLocked(ip)) return sendHttpJson(res, 429, { ok: false, error: 'Слишком много попыток. Подождите 15 минут.' });
      const body = await readJsonBody(req, 8 * 1024);
      const userId = String(body.userId || '').trim();
      const ts = Number(body.ts || 0);
      const signature = String(body.signature || '').trim();
      const password = String(body.password || '');
      if (!userId) return sendHttpJson(res, 400, { ok: false, error: 'Missing userId' });
      if (adminUserId && userId !== adminUserId) {
        registerAdminFail(ip);
        return sendHttpJson(res, 403, { ok: false, error: 'Только с устройства владельца' });
      }
      if (!ts || Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Время запроса истекло' });
      if (!verifyUserSignature(userId, `semcord-admin:${userId}:${ts}`, signature)) {
        registerAdminFail(ip);
        return sendHttpJson(res, 403, { ok: false, error: 'Неверная подпись' });
      }
      if (!(await verifyAdminPassword(password))) {
        registerAdminFail(ip);
        return sendHttpJson(res, 403, { ok: false, error: 'Неверный пароль' });
      }
      adminFails.delete(ip);
      if (!adminUserId) {
        adminUserId = userId;
      }
      const token = crypto.randomBytes(24).toString('hex');
      adminSessions.set(hashAdminToken(token), { userId, role: 'owner', expiresAt: Date.now() + ADMIN_SESSION_MS, pwdFp: ADMIN_PWD_FP });
      saveLocalStore();
      scheduleSave();
      return sendHttpJson(res, 200, { ok: true, role: 'owner', token, stats: buildAdminStats('owner') });
    } catch (err) {
      return sendHttpJson(res, 400, { ok: false, error: err?.message || 'Bad request' });
    }
  }

  if (req.method === 'POST' && pathname === '/api/admin/sub-login') {
    const ip = getClientIp(req);
    try {
      if (isAdminLocked(ip)) return sendHttpJson(res, 429, { ok: false, error: 'Слишком много попыток. Подождите 15 минут.' });
      const body = await readJsonBody(req, 8 * 1024);
      const userId = String(body.userId || '').trim();
      const ts = Number(body.ts || 0);
      const signature = String(body.signature || '').trim();
      if (!userId || !ts || !signature) return sendHttpJson(res, 400, { ok: false, error: 'Missing fields' });
      if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Доступ запрещён' });
      if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Время запроса истекло' });
      if (!fullAdmins.has(userId) && !subAdmins.has(userId)) {
        registerAdminFail(ip);
        return sendHttpJson(res, 403, { ok: false, error: 'Нет прав администратора' });
      }
      if (!verifyUserSignature(userId, `semcord-subadmin:${userId}:${ts}`, signature)) {
        registerAdminFail(ip);
        return sendHttpJson(res, 403, { ok: false, error: 'Неверная подпись' });
      }
      adminFails.delete(ip);
      const role = fullAdmins.has(userId) ? 'fulladmin' : 'subadmin';
      const token = crypto.randomBytes(24).toString('hex');
      adminSessions.set(hashAdminToken(token), { userId, role, expiresAt: Date.now() + ADMIN_SESSION_MS, pwdFp: '' });
      saveLocalStore();
      scheduleSave();
      return sendHttpJson(res, 200, { ok: true, role, token, stats: buildAdminStats(role) });
    } catch (err) {
      return sendHttpJson(res, 400, { ok: false, error: err?.message || 'Bad request' });
    }
  }

  if (req.method === 'POST' && pathname === '/api/admin/logout') {
    const tok = String(req.headers['x-admin-token'] || '').trim();
    if (tok && adminSessions.delete(hashAdminToken(tok))) {
      saveLocalStore();
      scheduleSave();
    }
    return sendHttpJson(res, 200, { ok: true });
  }

  if (req.method === 'GET' && pathname === '/api/admin/stats') {
    const sess = getAdminSession(req);
    if (!sess) return sendHttpJson(res, 401, { ok: false, error: 'Сессия истекла' });
    return sendHttpJson(res, 200, buildAdminStats(sess.role));
  }

  if (req.method === 'POST' && pathname === '/api/admin/action') {
    const sess = getAdminSession(req);
    if (!sess) return sendHttpJson(res, 401, { ok: false, error: 'Сессия истекла' });
    try {
      const body = await readJsonBody(req, 8 * 1024);
      const action = String(body.action || '').trim();
      const targetId = String(body.userId || '').trim();
      const isOriginalOwner = sess.role === 'owner' && sess.userId === adminUserId;
      const hasOwnerLevel = sess.role === 'owner' || sess.role === 'fulladmin';

      if ((action === 'grant_fulladmin' || action === 'revoke_fulladmin') && !isOriginalOwner) {
        return sendHttpJson(res, 403, { ok: false, error: 'Только создатель может назначать или снимать главных админов' });
      }
      if (!hasOwnerLevel && !SUBADMIN_ACTIONS.has(action)) {
        return sendHttpJson(res, 403, { ok: false, error: 'Недостаточно прав (только главный админ)' });
      }
      if (!isOriginalOwner && targetId) {
        if (targetId === adminUserId) {
          return sendHttpJson(res, 403, { ok: false, error: 'Нельзя применить к создателю сервера' });
        }
        if (sess.role === 'fulladmin' && fullAdmins.has(targetId) && targetId !== sess.userId) {
          return sendHttpJson(res, 403, { ok: false, error: 'Нельзя применить к другому главному админу' });
        }
        if (sess.role === 'subadmin' && (fullAdmins.has(targetId) || subAdmins.has(targetId))) {
          return sendHttpJson(res, 403, { ok: false, error: 'Нельзя применить к главному или другому админу' });
        }
      }

      if (action === 'ban' && targetId) banUser(targetId);
      else if (action === 'unban' && targetId) { bannedUsers.delete(targetId); saveLocalStore(); scheduleSave(); }
      else if (action === 'grant_fulladmin' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Вы уже главный админ' });
        if (!profiles.has(targetId)) return sendHttpJson(res, 404, { ok: false, error: 'Пользователь не найден' });
        fullAdmins.set(targetId, { grantedBy: sess.userId, at: Date.now() });
        subAdmins.delete(targetId);
        enqueueOrDeliver(targetId, { type: 'subadmin_status', isFullAdmin: true, isSubAdmin: false }, true);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'revoke_fulladmin' && targetId) {
        fullAdmins.delete(targetId);
        for (const [tk, s] of Array.from(adminSessions.entries())) {
          if (s.userId === targetId && s.role === 'fulladmin') adminSessions.delete(tk);
        }
        enqueueOrDeliver(targetId, { type: 'subadmin_status', isFullAdmin: false, isSubAdmin: subAdmins.has(targetId) }, true);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'grant_subadmin' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Вы уже главный админ' });
        if (!profiles.has(targetId)) return sendHttpJson(res, 404, { ok: false, error: 'Пользователь не найден' });
        subAdmins.set(targetId, { grantedBy: sess.userId, at: Date.now() });
        enqueueOrDeliver(targetId, { type: 'subadmin_status', isSubAdmin: true, isFullAdmin: fullAdmins.has(targetId) }, true);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'revoke_subadmin' && targetId) {
        subAdmins.delete(targetId);
        for (const [tk, s] of Array.from(adminSessions.entries())) {
          if (s.userId === targetId && s.role === 'subadmin') adminSessions.delete(tk);
        }
        enqueueOrDeliver(targetId, { type: 'subadmin_status', isSubAdmin: false, isFullAdmin: fullAdmins.has(targetId) }, true);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'mute_global' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Нельзя замутить главного админа' });
        globalMutedUsers.set(targetId, { by: sess.userId, at: Date.now() });
        for (const room of voiceRooms.values()) {
          const p = room.participants.get(targetId);
          if (p) {
            p.globalMuted = true;
            room.updatedAt = Date.now();
            broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
          }
        }
        enqueueOrDeliver(targetId, { type: 'voice_moderation', globalMuted: true, roomMuted: getUserRoomMuteState(targetId) });
        saveLocalStore();
        scheduleSave();
      } else if (action === 'unmute_global' && targetId) {
        globalMutedUsers.delete(targetId);
        for (const room of voiceRooms.values()) {
          const p = room.participants.get(targetId);
          if (p) {
            p.globalMuted = false;
            room.updatedAt = Date.now();
            broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
          }
        }
        enqueueOrDeliver(targetId, { type: 'voice_moderation', globalMuted: false, roomMuted: getUserRoomMuteState(targetId) });
        saveLocalStore();
        scheduleSave();
      } else if (action === 'mute_room' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Нельзя замутить главного админа' });
        const reqRoomId = String(body.roomId || '').trim();
        let hitRoom = null;
        for (const room of voiceRooms.values()) {
          if (reqRoomId && room.roomId !== reqRoomId) continue;
          const p = room.participants.get(targetId);
          if (p) {
            p.roomMuted = true;
            room.updatedAt = Date.now();
            hitRoom = room;
            broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
          }
        }
        enqueueOrDeliver(targetId, {
          type: 'voice_moderation',
          globalMuted: globalMutedUsers.has(targetId),
          roomMuted: Boolean(hitRoom),
          roomId: hitRoom?.roomId || reqRoomId,
        });
      } else if (action === 'unmute_room' && targetId) {
        const reqRoomId = String(body.roomId || '').trim();
        for (const room of voiceRooms.values()) {
          if (reqRoomId && room.roomId !== reqRoomId) continue;
          const p = room.participants.get(targetId);
          if (p) {
            p.roomMuted = false;
            room.updatedAt = Date.now();
            broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
          }
        }
        enqueueOrDeliver(targetId, {
          type: 'voice_moderation',
          globalMuted: globalMutedUsers.has(targetId),
          roomMuted: false,
          roomId: reqRoomId,
        });
      } else if (action === 'kick' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Нельзя отключить администратора' });
        closeAllUserSessions(targetId, 4012, 'Kicked', { type: 'auth_error', code: 'KICKED', error: 'Отключён администратором' });
      } else if (action === 'kick_voice' && targetId) {
        kickUserFromVoiceAndCalls(targetId, 'admin_kicked');
      } else if (action === 'kick_chats' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Нельзя исключить администратора' });
        kickUserFromAllServers(targetId);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'delete_profile' && targetId) {
        if (targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Нельзя удалить профиль администратора' });
        deleteUserProfile(targetId);
      } else if (action === 'admin_server_kick') {
        const sid = String(body.serverId || '').trim();
        const srv = servers.get(sid);
        if (!srv || !targetId || targetId === adminUserId) return sendHttpJson(res, 400, { ok: false, error: 'Некорректные параметры' });
        for (const ch of srv.channels) {
          if (ch.voiceRoomId && voiceRooms.get(ch.voiceRoomId)?.participants.has(targetId)) {
            sendToUserSessions(targetId, { type: 'voice_kicked', roomId: ch.voiceRoomId, reason: 'admin_kicked' });
            removeUserFromVoiceRoom(ch.voiceRoomId, targetId);
          }
        }
        srv.members = srv.members.filter((m) => m.userId !== targetId);
        if (body.ban) srv.bannedUserIds = Array.from(new Set([...(srv.bannedUserIds || []), targetId]));
        if (srv.members.length === 0) {
          cleanupServerResources(srv);
          servers.delete(srv.serverId);
        } else {
          if (srv.ownerId === targetId) promoteServerOwner(srv);
          srv.updatedAt = Date.now();
          broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        }
        enqueueOrDeliver(targetId, { type: 'server_kicked', serverId: sid, banned: Boolean(body.ban) }, true);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'admin_server_delete') {
        const sid = String(body.serverId || '').trim();
        const srv = servers.get(sid);
        if (!srv) return sendHttpJson(res, 404, { ok: false, error: 'Сервер не найден' });
        cleanupServerResources(srv);
        broadcastToServer(srv.serverId, { type: 'server_deleted', serverId: srv.serverId });
        servers.delete(srv.serverId);
        saveLocalStore();
        scheduleSave();
      } else if (action === 'set_camera_enabled') {
        cameraEnabled = Boolean(body.enabled);
        if (!cameraEnabled) {
          for (const room of voiceRooms.values()) {
            let changed = false;
            for (const p of room.participants.values()) {
              if (p.cameraOn) { p.cameraOn = false; changed = true; }
            }
            if (changed) {
              room.updatedAt = Date.now();
              broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
            }
          }
        }
        broadcastGlobal({ type: 'server_config', cameraEnabled, remoteControlEnabled });
        saveLocalStore();
        scheduleSave();
      } else if (action === 'set_remote_control_enabled') {
        remoteControlEnabled = Boolean(body.enabled);
        if (!remoteControlEnabled) {
          for (const room of voiceRooms.values()) {
            let changed = false;
            for (const p of room.participants.values()) {
              if (p.remoteControlAllowed) { p.remoteControlAllowed = false; changed = true; }
            }
            if (changed) {
              room.updatedAt = Date.now();
              broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
            }
          }
        }
        broadcastGlobal({ type: 'server_config', cameraEnabled, remoteControlEnabled });
        saveLocalStore();
        scheduleSave();
      } else if (action === 'approve' && targetId) { approvedUsers.add(targetId); pendingDevices.delete(targetId); saveLocalStore(); scheduleSave(); }
      else if (action === 'reject_pending' && targetId) { pendingDevices.delete(targetId); saveLocalStore(); scheduleSave(); }
      else if (action === 'set_closed_mode') {
        closedMode = Boolean(body.enabled);
        if (closedMode) {
          for (const uid of profiles.keys()) if (!bannedUsers.has(uid)) approvedUsers.add(uid);
          if (adminUserId) approvedUsers.add(adminUserId);
        }
        saveLocalStore();
        scheduleSave();
      } else if (action === 'set_ping_schedule') {
        pingSchedule = {
          enabled: body.enabled !== undefined ? Boolean(body.enabled) : pingSchedule.enabled,
          startHour: clampHour(body.startHour, pingSchedule.startHour),
          endHour: clampHour(body.endHour, pingSchedule.endHour),
          tzOffsetHours: Math.max(-12, Math.min(14, Math.floor(Number(body.tzOffsetHours ?? pingSchedule.tzOffsetHours)))),
        };
        saveLocalStore();
        scheduleSave();
      } else if (action === 'send_broadcast') {
        const text = String(body.text || '').trim().slice(0, 400);
        if (!text) return sendHttpJson(res, 400, { ok: false, error: 'Введите текст рассылки' });
        const level = ['info', 'warning', 'update'].includes(body.level) ? body.level : 'info';
        const announcement = { id: randomHex(6), text, level, at: Date.now() };
        if (targetId) {
          enqueueOrDeliver(targetId, { type: 'admin_broadcast', announcement }, true);
        } else {
          latestAnnouncement = announcement;
          broadcastGlobal({ type: 'admin_broadcast', announcement });
          saveLocalStore();
          scheduleSave();
        }
      } else if (action === 'clear_broadcast') {
        latestAnnouncement = null;
        broadcastGlobal({ type: 'admin_broadcast', cleared: true });
        saveLocalStore();
        scheduleSave();
      } else if (action === 'set_update_manifest') {
        const ver = String(body.version || '').trim().slice(0, 24);
        const build = Math.max(1, Math.floor(Number(body.build || 1)));
        const downloadUrl = String(body.downloadUrl || '').trim().slice(0, 500);
        const sha256 = String(body.sha256 || '').trim().toLowerCase().slice(0, 64);
        if (!ver || !downloadUrl) {
          return sendHttpJson(res, 400, { ok: false, error: 'Укажите версию и HTTPS-ссылку на .exe' });
        }
        if (downloadUrl) {
          try {
            const parsedUpd = new URL(downloadUrl);
            if (parsedUpd.protocol !== 'https:' || parsedUpd.username || parsedUpd.password) {
              return sendHttpJson(res, 400, { ok: false, error: 'Укажите корректную HTTPS-ссылку на .exe' });
            }
          } catch {
            return sendHttpJson(res, 400, { ok: false, error: 'Укажите корректную HTTPS-ссылку на .exe' });
          }
        }
        if (downloadUrl && !SHA256_RE.test(sha256)) {
          return sendHttpJson(res, 400, { ok: false, error: 'Укажите корректную SHA-256 сумму (64 hex-символа)' });
        }
        updateManifest = {
          version: ver,
          build,
          downloadUrl,
          sha256,
          sizeBytes: Math.max(0, Number(body.sizeBytes || 0)),
          changelog: String(body.changelog || '').trim().slice(0, 400),
          forceUpdate: Boolean(body.forceUpdate),
          publishedAt: Date.now(),
        };
        broadcastGlobal({ type: 'update_available', manifest: updateManifest });
        saveLocalStore();
        scheduleSave();
      } else if (action === 'clear_update_manifest') {
        updateManifest = null;
        broadcastGlobal({ type: 'update_available', cleared: true, manifest: null });
        saveLocalStore();
        scheduleSave();
      } else {
        return sendHttpJson(res, 400, { ok: false, error: 'Unknown action' });
      }
      return sendHttpJson(res, 200, buildAdminStats(sess.role));
    } catch (err) {
      return sendHttpJson(res, 400, { ok: false, error: err?.message || 'Bad request' });
    }
  }

  // --- Signed TURN Credentials (zero secrets in client .exe) ---
  if ((req.method === 'GET' || req.method === 'POST') && pathname === '/api/turn-credentials') {
    const ip = getClientIp(req) || 'unknown';
    const now = Date.now();
    const bucket = turnRateBuckets.get(ip);
    if (!bucket || now > bucket.resetAt) turnRateBuckets.set(ip, { count: 1, resetAt: now + 60_000 });
    else if (bucket.count >= 20) return sendHttpJson(res, 429, { ok: false, error: 'Rate limit exceeded' });
    else bucket.count++;

    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing TURN auth headers' });
    if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
    if (!verifyUserSignature(userId, `semcord-turn:${userId}:${ts}`, signature)) {
      return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
    }

    const { iceServers, hasTurn } = await buildIceServers();
    const body = JSON.stringify({ ok: true, iceServers, hasTurn, ttlSec: 600 });
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff',
      'Referrer-Policy': 'no-referrer',
      'X-Frame-Options': 'DENY',
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, PUT, DELETE, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, X-User-Id, X-Ts, X-Signature, X-Admin-Token, X-AI-Api-Key, X-AI-Provider, X-Audio-Mime, X-Media-Id, X-Server-Id, X-To-Peer, X-Dm-Voice',
    });
    res.end(body);
    return;
  }

  // --- AI Proxy ---
  if (req.method === 'POST' && pathname === '/api/ai-proxy') {
    const ip = getClientIp(req) || 'unknown';
    const now = Date.now();
    const bucket = aiRateBuckets.get(ip);
    if (!bucket || now > bucket.resetAt) aiRateBuckets.set(ip, { count: 1, resetAt: now + 60_000 });
    else if (bucket.count >= 45) return sendHttpJson(res, 429, { ok: false, error: 'Rate limit exceeded' });
    else bucket.count++;

    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing AI auth headers' });
    if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
    if (!verifyUserSignature(userId, `semcord-ai:${userId}:${ts}`, signature)) return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
    try {
      const body = await readJsonBody(req, 1536 * 1024);
      const targetUrl = new URL(String(body.providerUrl || ''));
      if (
        targetUrl.protocol !== 'https:' ||
        !ALLOWED_AI_HOSTS.has(targetUrl.hostname) ||
        targetUrl.username ||
        targetUrl.password ||
        (targetUrl.port && targetUrl.port !== '443') ||
        !/^\/(v1|v1beta|openai|api)\//i.test(targetUrl.pathname)
      ) {
        return sendHttpJson(res, 403, { ok: false, error: `Host or path not allowed: ${targetUrl.hostname}` });
      }
      const apiKey = String(req.headers['x-ai-api-key'] || '').trim() || (targetUrl.hostname === 'api.groq.com' ? SERVER_AI_API_KEY : '');
      if (!apiKey) return sendHttpJson(res, 400, { ok: false, error: 'Missing API key' });
      const rawTemp = typeof body.temperature === 'number' && Number.isFinite(body.temperature) ? body.temperature : 0.7;
      const messages = Array.isArray(body.messages) ? body.messages.slice(0, 12) : [];
      const model = String(body.model || '').slice(0, 80);
      const maxTokens = Math.min(Math.max(Number(body.max_tokens || 600), 64), 2048);
      const temperature = Math.max(0, Math.min(2, rawTemp));

      if (targetUrl.hostname === 'generativelanguage.googleapis.com') {
        const cleanModel = (model || 'gemini-2.5-flash').replace(/^models\//, '').replace(/[^a-zA-Z0-9._-]/g, '') || 'gemini-2.5-flash';
        const sysText = messages
          .filter((m) => m?.role === 'system')
          .map((m) => (typeof m?.content === 'string' ? m.content : ''))
          .filter(Boolean)
          .join('\n')
          .trim();
        const contents = messages
          .filter((m) => m?.role !== 'system')
          .map((m) => {
            const role = m?.role === 'assistant' ? 'model' : 'user';
            const parts = [];
            if (Array.isArray(m?.content)) {
              for (const part of m.content) {
                if (part?.type === 'text' && typeof part.text === 'string' && part.text.trim()) {
                  parts.push({ text: part.text });
                } else if (part?.type === 'image_url' && typeof part.image_url?.url === 'string') {
                  const mm = part.image_url.url.match(/^data:(image\/(?:jpeg|png|webp|gif));base64,(.+)$/i);
                  if (mm) {
                    parts.push({
                      inline_data: { mime_type: mm[1].toLowerCase(), data: mm[2] },
                    });
                  }
                }
              }
            } else {
              parts.push({ text: String(m?.content || '') });
            }
            return { role, parts: parts.length ? parts : [{ text: 'Привет' }] };
          });
        const callGemini = (mName) =>
          fetchWithTimeout(`https://generativelanguage.googleapis.com/v1beta/models/${mName}:generateContent`, {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              'x-goog-api-key': apiKey,
            },
            body: JSON.stringify({
              ...(sysText ? { systemInstruction: { parts: [{ text: sysText }] } } : {}),
              contents: contents.length ? contents : [{ role: 'user', parts: [{ text: 'Привет' }] }],
              generationConfig: {
                maxOutputTokens: maxTokens,
                temperature,
              },
            }),
          }, 25000);

        let usedModel = cleanModel;
        let upstream = await callGemini(usedModel);
        let data = await upstream.json().catch(() => ({}));
        if (!upstream.ok && upstream.status === 404) {
          for (const fb of ['gemini-3.5-flash-lite', 'gemini-flash-latest', 'gemini-3.1-flash-lite']) {
            if (fb === usedModel) continue;
            usedModel = fb;
            upstream = await callGemini(usedModel);
            data = await upstream.json().catch(() => ({}));
            if (upstream.ok || upstream.status !== 404) break;
          }
        }
        if (!upstream.ok) {
          return sendHttpJson(res, upstream.status, {
            ok: false,
            error: data?.error?.message || `Gemini HTTP ${upstream.status} (${usedModel})`,
          });
        }
        const candParts = data?.candidates?.[0]?.content?.parts;
        const text = Array.isArray(candParts)
          ? candParts.filter((p) => typeof p?.text === 'string' && !p?.thought).map((p) => p.text).join('').trim()
          : '';
        const um = data?.usageMetadata;
        const usage = um
          ? {
              prompt_tokens: Number(um.promptTokenCount || 0),
              completion_tokens: Number(um.candidatesTokenCount || 0),
              total_tokens: Number(um.totalTokenCount || (Number(um.promptTokenCount || 0) + Number(um.candidatesTokenCount || 0))),
            }
          : undefined;
        return sendHttpJson(res, 200, { choices: [{ message: { content: text } }], usage });
      }

      if (targetUrl.hostname === 'api.anthropic.com') {
        const sysMsg = messages.filter((m) => m?.role === 'system').map((m) => String(m?.content || '')).join('\n').trim();
        const chatMsgs = messages
          .filter((m) => m?.role !== 'system')
          .map((m) => {
            const role = m?.role === 'assistant' ? 'assistant' : 'user';
            if (Array.isArray(m?.content)) {
              const blocks = [];
              for (const part of m.content) {
                if (part?.type === 'text' && typeof part.text === 'string') {
                  blocks.push({ type: 'text', text: part.text });
                } else if (part?.type === 'image_url' && typeof part.image_url?.url === 'string') {
                  const mm = part.image_url.url.match(/^data:(image\/(?:jpeg|png|webp|gif));base64,(.+)$/i);
                  if (mm) {
                    blocks.push({
                      type: 'image',
                      source: { type: 'base64', media_type: mm[1].toLowerCase(), data: mm[2] },
                    });
                  }
                }
              }
              return { role, content: blocks.length ? blocks : [{ type: 'text', text: 'Привет' }] };
            }
            return { role, content: String(m?.content || '') };
          });
        const upstream = await fetchWithTimeout(targetUrl.toString(), {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'x-api-key': apiKey,
            'anthropic-version': '2023-06-01',
          },
          body: JSON.stringify({
            model,
            system: sysMsg || undefined,
            messages: chatMsgs.length ? chatMsgs : [{ role: 'user', content: 'Привет' }],
            max_tokens: maxTokens,
            temperature: Math.min(1, temperature),
          }),
        }, 25000);
        const data = await upstream.json().catch(() => ({}));
        if (!upstream.ok) {
          return sendHttpJson(res, upstream.status, { ok: false, error: data?.error?.message || `Anthropic HTTP ${upstream.status}` });
        }
        const text = String(data?.content?.map((c) => c?.text || '').join('') || '').trim();
        const usage = data?.usage
          ? {
              prompt_tokens: Number(data.usage.input_tokens || 0),
              completion_tokens: Number(data.usage.output_tokens || 0),
              total_tokens: Number(data.usage.input_tokens || 0) + Number(data.usage.output_tokens || 0),
            }
          : undefined;
        return sendHttpJson(res, 200, { choices: [{ message: { content: text } }], usage });
      }

      const upstream = await fetchWithTimeout(targetUrl.toString(), {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${apiKey}`,
          ...(targetUrl.hostname === 'openrouter.ai' ? { 'HTTP-Referer': PUBLIC_SELF_URL || 'https://semcord-relay.onrender.com', 'X-Title': 'SemCord' } : {}),
        },
        body: JSON.stringify({
          model,
          messages,
          max_tokens: maxTokens,
          temperature,
        }),
      }, 25000);
      const txt = await upstream.text();
      const outHeaders = {
        'Content-Type': 'application/json; charset=utf-8',
        'X-Content-Type-Options': 'nosniff',
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Expose-Headers':
          'x-ratelimit-limit-requests, x-ratelimit-remaining-requests, x-ratelimit-limit-tokens, x-ratelimit-remaining-tokens, x-ratelimit-reset-requests, x-ratelimit-reset-tokens',
      };
      for (const h of [
        'x-ratelimit-limit-requests',
        'x-ratelimit-remaining-requests',
        'x-ratelimit-limit-tokens',
        'x-ratelimit-remaining-tokens',
        'x-ratelimit-reset-requests',
        'x-ratelimit-reset-tokens',
      ]) {
        const v = upstream.headers.get(h);
        if (v) outHeaders[h] = v;
      }
      res.writeHead(upstream.status, outHeaders);
      res.end(txt);
      return;
    } catch (err) {
      return sendHttpJson(res, 502, { ok: false, error: err?.message || 'AI proxy error' });
    }
  }

  // --- AI Key Auto-Detect & Model Discovery (VPN-free via EU-Frankfurt) ---
  if (req.method === 'POST' && pathname === '/api/ai-detect') {
    const ip = getClientIp(req) || 'unknown';
    const now = Date.now();
    const bucket = aiRateBuckets.get(ip);
    if (!bucket || now > bucket.resetAt) aiRateBuckets.set(ip, { count: 1, resetAt: now + 60_000 });
    else if (bucket.count >= 45) return sendHttpJson(res, 429, { ok: false, error: 'Rate limit exceeded' });
    else bucket.count++;

    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    const apiKey = String(req.headers['x-ai-api-key'] || '').trim();
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing AI auth headers' });
    if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
    if (!verifyUserSignature(userId, `semcord-ai:${userId}:${ts}`, signature)) return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
    if (!apiKey || apiKey.length < 10) return sendHttpJson(res, 400, { ok: false, error: 'Слишком короткий API-ключ' });

    const candidates = guessProviderOrder(apiKey);
    // Probe top 4 likely matches in parallel only if ambiguous, otherwise exact prefix first
    const probeOne = async (prov) => {
      try {
        const headers = prov.id === 'anthropic'
          ? { 'x-api-key': apiKey, 'anthropic-version': '2023-06-01' }
          : { Authorization: `Bearer ${apiKey}` };
        const resp = await fetchWithTimeout(prov.modelsUrl, { method: 'GET', headers }, 6500);
        if (!resp.ok) return null;
        const data = await resp.json().catch(() => ({}));
        const rawList = Array.isArray(data?.data) ? data.data : Array.isArray(data?.models) ? data.models : [];
        const picked = pickChatModels(prov, rawList);
        return {
          ok: true,
          provider: prov.id,
          label: prov.label,
          model: picked.model,
          models: picked.models,
          supportsWhisper: prov.id === 'groq' || prov.id === 'gemini' || prov.id === 'openai',
        };
      } catch {
        return null;
      }
    };

    const firstHit = await probeOne(candidates[0]);
    if (firstHit) return sendHttpJson(res, 200, firstHit);
    for (let i = 1; i < candidates.length; i += 3) {
      const batch = await Promise.all(candidates.slice(i, i + 3).map(probeOne));
      const hit = batch.find(Boolean);
      if (hit) return sendHttpJson(res, 200, hit);
    }
    return sendHttpJson(res, 400, {
      ok: false,
      error: 'Ключ не подошёл ни к одному из поддерживаемых провайдеров (Groq, Gemini, OpenRouter, OpenAI, DeepSeek, Claude, Cerebras, xAI, Mistral, Together). Проверьте ключ.',
    });
  }

  // --- AI Voice Transcription (Groq Whisper / Gemini Audio) ---
  if (req.method === 'POST' && pathname === '/api/ai-whisper') {
    const ip = getClientIp(req) || 'unknown';
    const now = Date.now();
    const bucket = aiRateBuckets.get(ip);
    if (!bucket || now > bucket.resetAt) aiRateBuckets.set(ip, { count: 1, resetAt: now + 60_000 });
    else if (bucket.count >= 45) return sendHttpJson(res, 429, { ok: false, error: 'Rate limit exceeded' });
    else bucket.count++;

    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    const provider = String(req.headers['x-ai-provider'] || 'groq').trim().toLowerCase();
    const rawMime = String(req.headers['x-audio-mime'] || 'audio/webm').split(';')[0].trim().toLowerCase();
    const audioMime = ALLOWED_AUDIO_MIMES.has(rawMime) ? rawMime : 'audio/webm';
    const apiKey = String(req.headers['x-ai-api-key'] || '').trim() || (provider === 'groq' ? SERVER_AI_API_KEY : '');
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing AI auth headers' });
    if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
    if (!verifyUserSignature(userId, `semcord-ai:${userId}:${ts}`, signature)) return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });
    if (!apiKey) return sendHttpJson(res, 400, { ok: false, error: 'Укажите API-ключ Groq или Gemini в Настройки → ИИ-ассистент' });

    try {
      const audioBuf = await readRawBody(req, Math.round(2.5 * 1024 * 1024));
      if (!audioBuf.length) return sendHttpJson(res, 400, { ok: false, error: 'Пустое аудио' });

      if (provider === 'gemini') {
        const callGeminiAudio = (mName) =>
          fetchWithTimeout(
            `https://generativelanguage.googleapis.com/v1beta/models/${mName}:generateContent`,
            {
              method: 'POST',
              headers: { 'Content-Type': 'application/json', 'x-goog-api-key': apiKey },
              body: JSON.stringify({
                contents: [
                  {
                    parts: [
                      { text: 'Расшифруй это голосовое сообщение дословно на языке говорящего. Верни только текст без комментариев и кавычек.' },
                      { inline_data: { mime_type: audioMime, data: audioBuf.toString('base64') } },
                    ],
                  },
                ],
              }),
            },
            30000
          );
        let resp = await callGeminiAudio('gemini-3.5-flash-lite');
        let data = await resp.json().catch(() => ({}));
        if (!resp.ok && resp.status === 404) {
          resp = await callGeminiAudio('gemini-flash-latest');
          data = await resp.json().catch(() => ({}));
        }
        if (!resp.ok && resp.status === 404) {
          resp = await callGeminiAudio('gemini-2.5-flash');
          data = await resp.json().catch(() => ({}));
        }
        if (!resp.ok) return sendHttpJson(res, resp.status, { ok: false, error: data?.error?.message || `Gemini HTTP ${resp.status}` });
        const text = String(data?.candidates?.[0]?.content?.parts?.[0]?.text || '').trim();
        return sendHttpJson(res, 200, { ok: true, text });
      }

      if (provider === 'openai') {
        const ext = audioMime.includes('wav') ? 'wav' : audioMime.includes('ogg') ? 'ogg' : audioMime.includes('mp4') ? 'm4a' : 'webm';
        const fd = new FormData();
        fd.append('file', new Blob([audioBuf], { type: audioMime }), `voice.${ext}`);
        fd.append('model', 'whisper-1');
        fd.append('language', 'ru');
        const resp = await fetchWithTimeout(
          'https://api.openai.com/v1/audio/transcriptions',
          { method: 'POST', headers: { Authorization: `Bearer ${apiKey}` }, body: fd },
          30000
        );
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) return sendHttpJson(res, resp.status, { ok: false, error: data?.error?.message || `OpenAI Whisper HTTP ${resp.status}` });
        return sendHttpJson(res, 200, {
          ok: true,
          text: String(data?.text || '').trim(),
          rateLimit: {
            limitRequests: Number(resp.headers.get('x-ratelimit-limit-requests') || 0) || undefined,
            remainingRequests: Number(resp.headers.get('x-ratelimit-remaining-requests') || 0) || undefined,
          },
        });
      }

      if (provider !== 'groq') {
        return sendHttpJson(res, 400, { ok: false, error: 'Расшифровка ГС поддерживается только с ключами Groq, Gemini или OpenAI.' });
      }

      // Groq Whisper large-v3-turbo (ultra-fast free tier!)
      const ext = audioMime.includes('wav') ? 'wav' : audioMime.includes('ogg') ? 'ogg' : audioMime.includes('mp4') ? 'm4a' : 'webm';
      const fd = new FormData();
      fd.append('file', new Blob([audioBuf], { type: audioMime }), `voice.${ext}`);
      fd.append('model', 'whisper-large-v3-turbo');
      fd.append('language', 'ru');
      fd.append('response_format', 'json');
      const resp = await fetchWithTimeout(
        'https://api.groq.com/openai/v1/audio/transcriptions',
        {
          method: 'POST',
          headers: { Authorization: `Bearer ${apiKey}` },
          body: fd,
        },
        30000
      );
      const data = await resp.json().catch(() => ({}));
      if (!resp.ok) return sendHttpJson(res, resp.status, { ok: false, error: data?.error?.message || `Whisper HTTP ${resp.status}` });
      return sendHttpJson(res, 200, {
        ok: true,
        text: String(data?.text || '').trim(),
        rateLimit: {
          limitRequests: Number(resp.headers.get('x-ratelimit-limit-requests') || 0) || undefined,
          remainingRequests: Number(resp.headers.get('x-ratelimit-remaining-requests') || 0) || undefined,
          resetRequests: resp.headers.get('x-ratelimit-reset-requests') || undefined,
        },
      });
    } catch (err) {
      return sendHttpJson(res, 502, { ok: false, error: err?.message || 'Transcription error' });
    }
  }

  // --- AI Text-to-Speech Proxy (ElevenLabs / OpenAI / Yandex / Fish / Groq, VPN-free via EU) ---
  if (req.method === 'POST' && pathname === '/api/ai-tts') {
    const ip = getClientIp(req) || 'unknown';
    const now = Date.now();
    const bucket = aiRateBuckets.get(ip);
    if (!bucket || now > bucket.resetAt) aiRateBuckets.set(ip, { count: 1, resetAt: now + 60_000 });
    else if (bucket.count >= 45) return sendHttpJson(res, 429, { ok: false, error: 'Rate limit exceeded' });
    else bucket.count++;

    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    const apiKey = String(req.headers['x-ai-api-key'] || '').trim();
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing AI auth headers' });
    if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
    if (!verifyUserSignature(userId, `semcord-ai:${userId}:${ts}`, signature)) return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });

    try {
      const body = await readJsonBody(req, 64 * 1024);
      const provider = String(body.provider || 'edge').trim().toLowerCase();
      const text = String(body.text || '').replace(/\s+/g, ' ').trim().slice(0, 600);
      const voiceId = String(body.voiceId || '').trim().slice(0, 120);
      const model = String(body.model || '').trim().slice(0, 80);
      const speedRaw = Number(body.speed);
      const speed = Number.isFinite(speedRaw) ? Math.max(0.5, Math.min(2.0, speedRaw)) : 1.0;
      if (!text) return sendHttpJson(res, 400, { ok: false, error: 'Пустой текст для озвучки' });

      if (provider === 'edge') {
        const edgeVoice = voiceId || 'ru-RU-DmitryNeural';
        const mp3Buf = await synthesizeEdgeNeuralTts(text, edgeVoice, speed, 12000);
        return sendHttpJson(res, 200, {
          ok: true,
          audioB64: mp3Buf.toString('base64'),
          mime: 'audio/mpeg',
          provider: 'edge',
        });
      }

      if (!apiKey) return sendHttpJson(res, 400, { ok: false, error: 'Укажите TTS API-ключ в Настройки → ИИ → Голосовой бот' });

      let resp;
      let mime = 'audio/mpeg';
      if (provider === 'elevenlabs') {
        const cleanVoice = (voiceId || 'EXAVITQu4vr4xnSDxMaL').replace(/[^a-zA-Z0-9_-]/g, '');
        if (!cleanVoice) return sendHttpJson(res, 400, { ok: false, error: 'Некорректный Voice ID для ElevenLabs' });
        resp = await fetchWithTimeout(
          `https://api.elevenlabs.io/v1/text-to-speech/${encodeURIComponent(cleanVoice)}?output_format=mp3_22050_32`,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              Accept: 'audio/mpeg',
              'xi-api-key': apiKey,
            },
            body: JSON.stringify({
              text,
              model_id: model || 'eleven_multilingual_v2',
              voice_settings: { stability: 0.5, similarity_boost: 0.75, speed },
            }),
          },
          25000
        );
        mime = 'audio/mpeg';
      } else if (provider === 'openai') {
        resp = await fetchWithTimeout(
          'https://api.openai.com/v1/audio/speech',
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              Authorization: `Bearer ${apiKey}`,
            },
            body: JSON.stringify({
              model: model || 'gpt-4o-mini-tts',
              voice: voiceId || 'nova',
              input: text,
              response_format: 'mp3',
              speed,
            }),
          },
          25000
        );
        mime = 'audio/mpeg';
      } else if (provider === 'groq') {
        resp = await fetchWithTimeout(
          'https://api.groq.com/openai/v1/audio/speech',
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              Authorization: `Bearer ${apiKey}`,
            },
            body: JSON.stringify({
              model: model || 'canopylabs/orpheus-v1-english',
              voice: voiceId || 'tara',
              input: text,
              response_format: 'wav',
            }),
          },
          25000
        );
        mime = 'audio/wav';
      } else if (provider === 'yandex') {
        const params = new URLSearchParams();
        params.set('text', text);
        params.set('lang', 'ru-RU');
        params.set('voice', voiceId || 'alena');
        params.set('format', 'mp3');
        params.set('speed', String(speed));
        resp = await fetchWithTimeout(
          'https://tts.api.cloud.yandex.net/speech/v1/tts:synthesize',
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/x-www-form-urlencoded',
              Authorization: `Api-Key ${apiKey}`,
            },
            body: params.toString(),
          },
          25000
        );
        mime = 'audio/mpeg';
      } else if (provider === 'fish') {
        const payload = { text, format: 'mp3', mp3_bitrate: 64 };
        if (voiceId) payload.reference_id = voiceId;
        resp = await fetchWithTimeout(
          'https://api.fish.audio/v1/tts',
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              Authorization: `Bearer ${apiKey}`,
            },
            body: JSON.stringify(payload),
          },
          25000
        );
        mime = 'audio/mpeg';
      } else {
        return sendHttpJson(res, 400, { ok: false, error: `Неподдерживаемый TTS-провайдер: ${provider}` });
      }

      if (!resp.ok) {
        const errText = await resp.text().catch(() => '');
        let errMsg = `TTS HTTP ${resp.status}`;
        try {
          const ej = JSON.parse(errText);
          errMsg = ej?.detail?.message || ej?.detail || ej?.error?.message || ej?.message || errMsg;
        } catch {
          if (errText) errMsg = errText.slice(0, 180);
        }
        return sendHttpJson(res, resp.status, { ok: false, error: String(errMsg).slice(0, 220) });
      }

      const audioBuf = Buffer.from(await resp.arrayBuffer());
      if (!audioBuf.length || audioBuf.length > 2.5 * 1024 * 1024) {
        return sendHttpJson(res, 502, { ok: false, error: 'Некорректный размер аудио от TTS API' });
      }
      const respMime = (resp.headers.get('content-type') || mime).split(';')[0].trim();
      return sendHttpJson(res, 200, {
        ok: true,
        audioB64: audioBuf.toString('base64'),
        mime: respMime || mime,
        provider,
      });
    } catch (err) {
      return sendHttpJson(res, 502, { ok: false, error: err?.message || 'TTS proxy error' });
    }
  }

  // --- AI TTS Voices Discovery (ElevenLabs live list + built-in presets) ---
  if (req.method === 'POST' && pathname === '/api/ai-tts-voices') {
    const ip = getClientIp(req) || 'unknown';
    const now = Date.now();
    const bucket = aiRateBuckets.get(ip);
    if (!bucket || now > bucket.resetAt) aiRateBuckets.set(ip, { count: 1, resetAt: now + 60_000 });
    else if (bucket.count >= 45) return sendHttpJson(res, 429, { ok: false, error: 'Rate limit exceeded' });
    else bucket.count++;

    const userId = String(req.headers['x-user-id'] || '').trim();
    const ts = Number(req.headers['x-ts'] || 0);
    const signature = String(req.headers['x-signature'] || '').trim();
    const apiKey = String(req.headers['x-ai-api-key'] || '').trim();
    if (!userId || !ts || !signature) return sendHttpJson(res, 401, { ok: false, error: 'Missing AI auth headers' });
    if (!isAccessAllowed(userId)) return sendHttpJson(res, 403, { ok: false, error: 'Access denied' });
    if (Math.abs(Date.now() - ts) > 5 * 60 * 1000) return sendHttpJson(res, 400, { ok: false, error: 'Timestamp expired' });
    if (!verifyUserSignature(userId, `semcord-ai:${userId}:${ts}`, signature)) return sendHttpJson(res, 403, { ok: false, error: 'Invalid signature' });

    try {
      const body = await readJsonBody(req, 16 * 1024);
      const provider = String(body.provider || 'elevenlabs').trim().toLowerCase();
      if (provider === 'elevenlabs') {
        if (!apiKey) return sendHttpJson(res, 400, { ok: false, error: 'Укажите ключ ElevenLabs' });
        const resp = await fetchWithTimeout(
          'https://api.elevenlabs.io/v1/voices',
          { method: 'GET', headers: { 'xi-api-key': apiKey } },
          15000
        );
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
          return sendHttpJson(res, resp.status, { ok: false, error: data?.detail?.message || `ElevenLabs HTTP ${resp.status}` });
        }
        const voices = Array.isArray(data?.voices)
          ? data.voices.slice(0, 60).map((v) => ({
              id: String(v.voice_id || ''),
              name: String(v.name || v.voice_id || ''),
              category: String(v.category || ''),
            })).filter((v) => v.id)
          : [];
        return sendHttpJson(res, 200, { ok: true, voices });
      }
      return sendHttpJson(res, 200, { ok: true, voices: [] });
    } catch (err) {
      return sendHttpJson(res, 502, { ok: false, error: err?.message || 'TTS voices error' });
    }
  }

  // --- Optional Static Web Client (for local/single-origin hosting) ---
  if (PUBLIC_WEB_DIR && req.method === 'GET') {
    const safeRel = path.normalize(pathname === '/' ? '/index.html' : pathname).replace(/^(\.\.(\/|\\|$))+/, '');
    let filePath = path.join(PUBLIC_WEB_DIR, safeRel);
    if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
      filePath = path.join(PUBLIC_WEB_DIR, 'index.html');
    }
    if (fs.existsSync(filePath) && filePath.startsWith(PUBLIC_WEB_DIR)) {
      const ext = path.extname(filePath).toLowerCase();
      res.writeHead(200, { 'Content-Type': MIME_TYPES[ext] || 'application/octet-stream' });
      fs.createReadStream(filePath).pipe(res);
      return;
    }
  }

  sendHttpJson(res, 404, { ok: false, error: 'Not found' });
});

// --- WebSocket Server ---
const wss = new WebSocketServer({
  server,
  path: '/ws',
  maxPayload: 512 * 1024,
  perMessageDeflate: false,
});

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.missedPongs = 0;
  ws.on('pong', () => { ws.isAlive = true; ws.missedPongs = 0; });
  if (req.socket) {
    req.socket.setNoDelay(true);
    req.socket.setKeepAlive(true, 15000);
  }

  const clientIp = getClientIp(req);
  if (clientIp) {
    const cnt = ipWsCounts.get(clientIp) || 0;
    if (cnt >= MAX_WS_PER_IP) { try { ws.close(4029, 'Too many connections'); } catch {} return; }
    ipWsCounts.set(clientIp, cnt + 1);
  }

  const nonce = crypto.randomBytes(24).toString('hex');
  let authedUserId = null;
  let wsJsonCount = 0;
  let wsJsonWindowReset = Date.now() + 60_000;
  let lastDeadNoticeAt = 0;

  sendJson(ws, { type: 'challenge', nonce, serverTimeMs: Date.now(), region: REGION });

  const authTimer = setTimeout(() => {
    if (!authedUserId && ws.readyState === 1) ws.close(4001, 'Auth timeout');
  }, 15_000);

  ws.on('message', (data, isBinary) => {
    ws.isAlive = true;
    ws.missedPongs = 0;
    // --- Binary Fast-Path: 0xA1 (DM 1:1) & 0xA2 (Voice Room) ---
    if (isBinary) {
      if (!authedUserId) return;
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      if (buf.length <= VOICE_HEADER_LEN || buf.length > MAX_VOICE_FRAME_BYTES) return;
      const magic = buf[0];
      const id = buf.subarray(1, VOICE_HEADER_LEN).toString('utf8');

      if (magic === DM_VOICE_MAGIC) {
        if (globalMutedUsers.has(authedUserId)) return;
        const sess = activeDmCalls.get(id);
        if (!sess || (sess.a !== authedUserId && sess.b !== authedUserId)) {
          const now = Date.now();
          if (now - lastDeadNoticeAt > 1500) {
            lastDeadNoticeAt = now;
            sendJson(ws, { type: 'call_hangup', callId: id, reason: 'call_not_found', ts: now });
          }
          return;
        }
        sess.lastFrameAt = Date.now();
        const peerId = sess.a === authedUserId ? sess.b : sess.a;
        const peerSessionId = sess.a === authedUserId ? sess.bSessionId : sess.aSessionId;
        serverTraffic.inBytes += buf.length;
        addUsage(authedUserId, 'call', buf.length);
        sendBinaryToUserSession(peerId, buf, peerSessionId);
        return;
      }

      if (magic === ROOM_VOICE_MAGIC) {
        const room = voiceRooms.get(id);
        const meP = room?.participants.get(authedUserId);
        if (!room || !meP) return;
        if (globalMutedUsers.has(authedUserId) || meP.roomMuted) return;
        serverTraffic.inBytes += buf.length;
        addUsage(authedUserId, 'call', buf.length);
        for (const [peerId, pState] of room.participants.entries()) {
          if (peerId === authedUserId || pState.deafened) continue;
          sendBinaryToUserSession(peerId, buf, pState.sessionId || null);
        }
        return;
      }
      return;
    }

    // --- JSON Messages ---
    const nowWin = Date.now();
    if (nowWin > wsJsonWindowReset) { wsJsonCount = 0; wsJsonWindowReset = nowWin + 60_000; }
    if (++wsJsonCount > WS_JSON_RATE_PER_MIN) return;

    let msg;
    try { msg = JSON.parse(data.toString('utf8')); } catch { return; }

    if (msg.type === 'ping') {
      sendJson(ws, { type: 'pong', ts: msg.ts, serverTs: Date.now() });
      return;
    }

    if (!authedUserId) {
      if (msg.type !== 'auth') return sendJson(ws, { type: 'error', code: 'UNAUTHENTICATED' });
      const { userId, x25519Pub, ed25519Pub, displayName, avatarColor, signature, status, customStatus } = msg;
      if (
        typeof userId !== 'string' ||
        typeof x25519Pub !== 'string' ||
        typeof ed25519Pub !== 'string' ||
        typeof signature !== 'string' ||
        !userId ||
        !x25519Pub ||
        !ed25519Pub ||
        !signature ||
        x25519Pub.length > 128 ||
        ed25519Pub.length > 128 ||
        signature.length > 160
      ) {
        sendJson(ws, { type: 'auth_error', error: 'Missing auth fields' });
        ws.close(4002, 'Invalid auth');
        return;
      }
      if (computeExpectedUserId(x25519Pub, ed25519Pub) !== userId) {
        sendJson(ws, { type: 'auth_error', error: 'UserId mismatch' });
        ws.close(4003, 'UserId mismatch');
        return;
      }
      if (!verifyEd25519Signature(ed25519Pub, `semcord-auth:${nonce}:${userId}`, signature)) {
        sendJson(ws, { type: 'auth_error', error: 'Invalid signature' });
        ws.close(4004, 'Bad signature');
        return;
      }
      if (deletedUsers.has(userId)) {
        sendJson(ws, { type: 'auth_error', code: 'PROFILE_DELETED', error: 'Ваш профиль удалён администратором' });
        ws.close(4013, 'Deleted');
        return;
      }
      if (bannedUsers.has(userId)) {
        sendJson(ws, { type: 'auth_error', code: 'BANNED', error: 'Доступ закрыт администратором' });
        ws.close(4010, 'Banned');
        return;
      }
      if (closedMode && userId !== adminUserId && !approvedUsers.has(userId)) {
        if (pendingDevices.size < 200 || pendingDevices.has(userId)) {
          pendingDevices.set(userId, {
            userId,
            displayName: String(displayName || 'Пользователь').slice(0, 40),
            appVersion: String(msg.appVersion || '').slice(0, 24),
            osVersion: String(msg.osVersion || '').slice(0, 32),
            lastIp: clientIp,
            at: Date.now(),
          });
          scheduleSave();
        }
        sendJson(ws, { type: 'auth_error', code: 'PENDING_APPROVAL', error: 'Ожидание одобрения администратора' });
        ws.close(4011, 'Pending approval');
        return;
      }

      clearTimeout(authTimer);
      authedUserId = userId;
      const sessionId = randomHex(8);
      const deviceId = String(msg.deviceId || '').trim().slice(0, 64);
      ws.semcordUserId = userId;
      ws.semcordSessionId = sessionId;
      ws.semcordDeviceId = deviceId;

      const prevProf = profiles.get(userId) || {};
      const validStatuses = new Set(['online', 'idle', 'dnd', 'invisible']);
      const safeStatus = validStatuses.has(status) ? status : (prevProf.lastStatus || 'online');
      const profile = {
        userId,
        tag: prevProf.tag || computeUserTag(userId),
        x25519Pub,
        ed25519Pub,
        displayName: String(displayName || prevProf.displayName || 'Пользователь').slice(0, 40),
        avatarColor: String(avatarColor || prevProf.avatarColor || '#5865F2').slice(0, 16),
        avatarHash: prevProf.avatarHash || '',
        customStatus: String(customStatus ?? prevProf.customStatus ?? '').slice(0, 80),
        lastStatus: safeStatus,
        appVersion: String(msg.appVersion || prevProf.appVersion || '').slice(0, 24),
        osVersion: String(msg.osVersion || prevProf.osVersion || '').slice(0, 32),
        lastIp: clientIp || prevProf.lastIp || '',
        updatedAt: Date.now(),
      };
      profiles.set(userId, profile);
      registerUserSession(userId, { ws, sessionId, deviceId, ...profile, status: safeStatus, lastSeen: Date.now() });
      scheduleSave();

      // Gather user's servers and their active voice rooms
      const myServers = [];
      const myServerIds = new Set();
      for (const srv of servers.values()) {
        if (srv.members.some((m) => m.userId === userId)) {
          myServers.push(serializeServer(srv));
          myServerIds.add(srv.serverId);
        }
      }
      const activeRooms = [];
      for (const room of voiceRooms.values()) {
        if (myServerIds.has(room.serverId)) activeRooms.push(serializeVoiceRoom(room));
      }

      sendJson(ws, {
        type: 'auth_ok',
        userId,
        tag: profile.tag,
        version: SERVER_VERSION,
        region: REGION,
        cloudStoreOk,
        supportsMedia: true,
        supportsAdmin: PASSWORD_PRESENT,
        cameraEnabled,
        remoteControlEnabled,
        announcement: latestAnnouncement,
        updateManifest: updateManifest && updateManifest.version && updateManifest.downloadUrl ? updateManifest : null,
        isAdmin: Boolean(adminUserId && userId === adminUserId),
        isFullAdmin: fullAdmins.has(userId),
        isSubAdmin: subAdmins.has(userId),
        globalMuted: globalMutedUsers.has(userId),
        avatarHash: profile.avatarHash || '',
        servers: myServers,
        voiceRooms: activeRooms,
        friends: getUserFriends(userId),
        incomingFriendInvites: getIncomingFriendInvites(userId),
        outgoingFriendInvites: getOutgoingFriendInvites(userId),
        pendingServerInvites: getPendingServerInvitesFor(userId),
        blockedUserIds: Array.from(blockedUsers.get(userId) || []),
        serverTimeMs: Date.now(),
      });

      // Resume DM calls & voice timers if reconnected within grace period
      for (const [cid, s] of activeDmCalls.entries()) {
        if (s.a === userId || s.b === userId) {
          clearDmTimer(cid, userId);
          const peerId = s.a === userId ? s.b : s.a;
          enqueueOrDeliver(peerId, { type: 'call_resumed', callId: cid, from: userId, ts: Date.now() });
        }
      }
      for (const [rid, room] of voiceRooms.entries()) {
        if (room.participants.has(userId)) clearVoiceTimer(rid, userId);
      }

      flushOfflineQueue(userId, ws);
      broadcastPresence(userId);
      return;
    }

    const rawBytes = Buffer.byteLength(data.toString('utf8'), 'utf8');
    serverTraffic.inBytes += rawBytes;
    addUsage(authedUserId, 'chat', rawBytes);
    const me = clients.get(authedUserId);
    if (me) me.lastSeen = Date.now();

    switch (msg.type) {
      case 'ack': {
        if (msg.queueId || msg.msgId) ackQueuedItem(authedUserId, String(msg.queueId || ''), String(msg.msgId || ''));
        break;
      }

      case 'profile_update': {
        if (!me) break;
        if (typeof msg.displayName === 'string' && msg.displayName.trim()) me.displayName = msg.displayName.trim().slice(0, 40);
        if (typeof msg.avatarColor === 'string' && msg.avatarColor.trim()) me.avatarColor = msg.avatarColor.trim().slice(0, 16);
        if (typeof msg.customStatus === 'string') me.customStatus = msg.customStatus.slice(0, 80);
        const prof = profiles.get(authedUserId);
        if (prof) {
          prof.displayName = me.displayName;
          prof.avatarColor = me.avatarColor;
          prof.customStatus = me.customStatus;
          prof.updatedAt = Date.now();
        }
        // Update participant card if currently in voice
        for (const room of voiceRooms.values()) {
          const p = room.participants.get(authedUserId);
          if (p) {
            p.displayName = me.displayName;
            p.avatarColor = me.avatarColor;
            broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
          }
        }
        scheduleSave();
        broadcastPresence(authedUserId);
        sendJson(ws, { type: 'profile_updated', ok: true });
        break;
      }

      case 'status_update': {
        if (!me) break;
        const allowed = new Set(['online', 'idle', 'dnd', 'invisible']);
        if (allowed.has(msg.status)) {
          me.status = msg.status;
          const prof = profiles.get(authedUserId);
          if (prof) { prof.lastStatus = msg.status; prof.updatedAt = Date.now(); }
        }
        if (typeof msg.customStatus === 'string') {
          me.customStatus = msg.customStatus.slice(0, 80);
          const prof = profiles.get(authedUserId);
          if (prof) prof.customStatus = me.customStatus;
        }
        scheduleSave();
        broadcastPresence(authedUserId);
        break;
      }

      case 'presence_query': {
        const peerIds = Array.isArray(msg.peerIds) ? msg.peerIds.slice(0, 100).map(String) : [];
        const statuses = peerIds.map((pid) => {
          const prof = profiles.get(pid);
          const online = clients.get(pid);
          return {
            userId: pid,
            status: getPublicUserStatus(pid),
            customStatus: online?.customStatus ?? prof?.customStatus ?? '',
            displayName: online?.displayName || prof?.displayName || null,
            avatarColor: online?.avatarColor || prof?.avatarColor || null,
            avatarHash: online?.avatarHash ?? prof?.avatarHash ?? '',
            lastSeenAt: online ? Date.now() : Number(prof?.updatedAt || 0),
          };
        });
        sendJson(ws, { type: 'presence_result', statuses });
        break;
      }

      case 'user_lookup': {
        const nowLk = Date.now();
        const lb = lookupRateBuckets.get(authedUserId);
        if (!lb || nowLk > lb.resetAt) {
          lookupRateBuckets.set(authedUserId, { count: 1, resetAt: nowLk + 60_000 });
        } else if (lb.count >= 20) {
          sendJson(ws, { type: 'error', code: 'RATE_LIMIT', error: 'Слишком много поисков. Подождите минуту.' });
          break;
        } else {
          lb.count++;
        }
        const uid = String(msg.userId || '').trim().toLowerCase();
        const prof = profiles.get(uid);
        if (!prof || bannedUsers.has(uid) || deletedUsers.has(uid)) {
          sendJson(ws, { type: 'user_lookup_result', ok: false, userId: uid });
        } else {
          sendJson(ws, {
            type: 'user_lookup_result',
            ok: true,
            profile: {
              userId: prof.userId,
              tag: prof.tag || computeUserTag(uid),
              displayName: prof.displayName,
              avatarColor: prof.avatarColor || '#5865F2',
              avatarHash: prof.avatarHash || '',
              x25519PubB64: prof.x25519Pub,
              ed25519PubB64: prof.ed25519Pub,
              status: getPublicUserStatus(uid),
              lastSeenAt: clients.has(uid) ? Date.now() : Number(prof.updatedAt || 0),
            },
          });
        }
        break;
      }

      // --- Friends & DMs (Mutual Friendship Enforced) ---
      case 'friend_invite': {
        const to = String(msg.to || '').trim();
        if (!to || to === authedUserId || !me) break;
        const targetProf = profiles.get(to);
        if (!targetProf || bannedUsers.has(to) || deletedUsers.has(to)) {
          sendJson(ws, { type: 'error', code: 'USER_NOT_FOUND', error: 'Пользователь не найден на сервере' });
          break;
        }
        if (isBlockedEither(authedUserId, to)) {
          sendJson(ws, { type: 'error', code: 'BLOCKED', error: 'Нельзя отправить заявку этому пользователю' });
          break;
        }
        if (areFriends(authedUserId, to)) {
          sendJson(ws, { type: 'error', code: 'ALREADY_FRIENDS', error: 'Вы уже в друзьях' });
          break;
        }
        // If target already sent us an invite, auto-accept both as mutual friends!
        const reverse = Array.from(pendingFriendInvites.values()).find((i) => i.from === to && i.to === authedUserId);
        if (reverse) {
          pendingFriendInvites.delete(reverse.inviteId);
          const now = Date.now();
          friendships.set(pairKey(authedUserId, to), { a: authedUserId, b: to, since: now });
          scheduleSave();
          sendJson(ws, { type: 'friend_added', inviteId: reverse.inviteId, friend: serializePeerAsFriend(to, now) });
          enqueueOrDeliver(to, {
            type: 'friend_response',
            inviteId: reverse.inviteId,
            from: authedUserId,
            fromName: me.displayName,
            fromTag: me.tag,
            fromAvatarColor: me.avatarColor,
            fromAvatarHash: me.avatarHash || '',
            fromX25519Pub: me.x25519Pub,
            fromEd25519Pub: me.ed25519Pub,
            friend: serializePeerAsFriend(authedUserId, now),
            accepted: true,
            ts: now,
          }, true);
          break;
        }
        const existingOut = Array.from(pendingFriendInvites.values()).find((i) => i.from === authedUserId && i.to === to);
        if (existingOut) {
          const targetLive = clients.get(to);
          sendJson(ws, {
            type: 'invite_sent',
            inviteId: existingOut.inviteId,
            to,
            toName: targetLive?.displayName || targetProf.displayName || 'Пользователь',
            toTag: targetProf.tag || computeUserTag(to),
            toAvatarColor: targetLive?.avatarColor || targetProf.avatarColor || '#5865F2',
            toAvatarHash: targetLive?.avatarHash ?? targetProf.avatarHash ?? '',
            ts: existingOut.ts,
          });
          break;
        }
        if (!checkInviteRate(authedUserId)) {
          sendJson(ws, { type: 'error', code: 'RATE_LIMIT', error: 'Слишком много заявок. Попробуйте позже.' });
          break;
        }
        const inviteId = String(msg.inviteId || randomHex(8)).slice(0, 32);
        const now = Date.now();
        pendingFriendInvites.set(inviteId, { inviteId, from: authedUserId, to, ts: now });
        scheduleSave();
        enqueueOrDeliver(to, {
          type: 'friend_invite',
          inviteId,
          from: authedUserId,
          fromName: me.displayName,
          fromTag: me.tag,
          fromAvatarColor: me.avatarColor,
          fromAvatarHash: me.avatarHash || '',
          fromX25519Pub: me.x25519Pub,
          fromEd25519Pub: me.ed25519Pub,
          ts: now,
        }, true);
        const targetLive = clients.get(to);
        sendJson(ws, {
          type: 'invite_sent',
          to,
          inviteId,
          toName: targetLive?.displayName || targetProf.displayName || 'Пользователь',
          toTag: targetProf.tag || computeUserTag(to),
          toAvatarColor: targetLive?.avatarColor || targetProf.avatarColor || '#5865F2',
          toAvatarHash: targetLive?.avatarHash ?? targetProf.avatarHash ?? '',
          ts: now,
        });
        break;
      }

      case 'friend_invite_cancel': {
        const inviteId = String(msg.inviteId || '').trim();
        const inv = pendingFriendInvites.get(inviteId);
        if (!inv || inv.from !== authedUserId) break;
        pendingFriendInvites.delete(inviteId);
        scheduleSave();
        sendJson(ws, { type: 'friend_invite_cancelled', inviteId });
        enqueueOrDeliver(inv.to, { type: 'friend_invite_cancelled', inviteId, from: authedUserId }, true);
        break;
      }

      case 'friend_response': {
        const to = String(msg.to || '').trim();
        const reqInvId = String(msg.inviteId || '').trim();
        if (!me) break;
        let inv = reqInvId ? pendingFriendInvites.get(reqInvId) : null;
        if (!inv && to) {
          inv = Array.from(pendingFriendInvites.values()).find((i) => i.from === to && i.to === authedUserId) || null;
        }
        if (!inv || inv.to !== authedUserId) break;
        pendingFriendInvites.delete(inv.inviteId);
        const accepted = Boolean(msg.accepted);
        const now = Date.now();
        if (accepted && !isBlockedEither(authedUserId, inv.from)) {
          friendships.set(pairKey(authedUserId, inv.from), { a: authedUserId, b: inv.from, since: now });
          sendJson(ws, { type: 'friend_added', inviteId: inv.inviteId, friend: serializePeerAsFriend(inv.from, now) });
        }
        scheduleSave();
        enqueueOrDeliver(inv.from, {
          type: 'friend_response',
          inviteId: inv.inviteId,
          from: authedUserId,
          fromName: me.displayName,
          fromTag: me.tag,
          fromAvatarColor: me.avatarColor,
          fromAvatarHash: me.avatarHash || '',
          fromX25519Pub: me.x25519Pub,
          fromEd25519Pub: me.ed25519Pub,
          friend: accepted ? serializePeerAsFriend(authedUserId, now) : undefined,
          accepted,
          ts: now,
        }, true);
        break;
      }

      case 'friend_remove': {
        const targetId = String(msg.userId || '').trim();
        if (!targetId || !areFriends(authedUserId, targetId)) break;
        friendships.delete(pairKey(authedUserId, targetId));
        endDmCallsBetween(authedUserId, targetId, 'peer_disconnected');
        scheduleSave();
        sendJson(ws, { type: 'friend_removed', peerId: targetId });
        enqueueOrDeliver(targetId, { type: 'friend_removed', peerId: authedUserId }, true);
        break;
      }

      case 'user_block': {
        const targetId = String(msg.userId || '').trim();
        if (!targetId || targetId === authedUserId) break;
        let set = blockedUsers.get(authedUserId);
        if (!set) { set = new Set(); blockedUsers.set(authedUserId, set); }
        set.add(targetId);
        const wasFriend = friendships.delete(pairKey(authedUserId, targetId));
        if (wasFriend) {
          endDmCallsBetween(authedUserId, targetId, 'peer_disconnected');
          sendJson(ws, { type: 'friend_removed', peerId: targetId });
          enqueueOrDeliver(targetId, { type: 'friend_removed', peerId: authedUserId }, true);
        }
        for (const [iid, inv] of Array.from(pendingFriendInvites.entries())) {
          if ((inv.from === authedUserId && inv.to === targetId) || (inv.from === targetId && inv.to === authedUserId)) {
            pendingFriendInvites.delete(iid);
            enqueueOrDeliver(targetId, { type: 'friend_invite_cancelled', inviteId: iid, from: authedUserId }, true);
          }
        }
        for (const [iid, inv] of Array.from(pendingServerInvites.entries())) {
          if ((inv.from === authedUserId && inv.to === targetId) || (inv.from === targetId && inv.to === authedUserId)) {
            pendingServerInvites.delete(iid);
          }
        }
        scheduleSave();
        sendJson(ws, { type: 'blocked_list_updated', blockedUserIds: Array.from(set) });
        break;
      }

      case 'user_unblock': {
        const targetId = String(msg.userId || '').trim();
        const set = blockedUsers.get(authedUserId);
        if (set) {
          set.delete(targetId);
          if (set.size === 0) blockedUsers.delete(authedUserId);
          scheduleSave();
        }
        sendJson(ws, { type: 'blocked_list_updated', blockedUserIds: Array.from(blockedUsers.get(authedUserId) || []) });
        break;
      }

      case 'dm_msg': {
        const to = String(msg.to || '').trim();
        if (!to || !msg.msgId || !msg.ciphertext || !msg.nonce) break;
        if (!areFriends(authedUserId, to) || isBlockedEither(authedUserId, to)) {
          sendJson(ws, { type: 'error', code: 'NOT_FRIENDS', error: 'Сначала добавьтесь в друзья и дождитесь подтверждения' });
          break;
        }
        const ct = String(msg.ciphertext);
        const nonce = String(msg.nonce);
        if (ct.length > MAX_CIPHERTEXT_LEN || nonce.length > 128) break;
        const payload = {
          type: 'dm_msg',
          from: authedUserId,
          to,
          fromName: me?.displayName || 'Контакт',
          fromAvatarColor: me?.avatarColor || '#5865F2',
          fromAvatarHash: me?.avatarHash || '',
          msgId: String(msg.msgId),
          ciphertext: ct,
          nonce,
          seq: Number(msg.seq || 0),
          ts: Number(msg.ts || Date.now()),
        };
        appendHistory(dmHistory, pairKey(authedUserId, to), payload);
        const resDeliver = enqueueOrDeliver(to, payload, true);
        // Sync outgoing DM to other connected devices of the same account (PC <-> Phone)
        sendToUserSessions(authedUserId, payload, ws);
        sendJson(ws, { type: 'dm_sent', msgId: payload.msgId, to, deliveredOnline: resDeliver.deliveredOnline });
        break;
      }

      case 'dm_delivered': {
        const to = String(msg.to || '').trim();
        const mid = String(msg.msgId || '');
        if (!to || !mid || !areFriends(authedUserId, to)) break;
        ackQueuedItem(authedUserId, '', mid);
        enqueueOrDeliver(to, { type: 'dm_delivered', from: authedUserId, msgId: mid, ts: Date.now() }, true);
        break;
      }

      case 'dm_read': {
        const to = String(msg.to || '').trim();
        if (!to || !areFriends(authedUserId, to)) break;
        enqueueOrDeliver(to, {
          type: 'dm_read',
          from: authedUserId,
          msgIds: Array.isArray(msg.msgIds) ? msg.msgIds.slice(0, 100).map(String) : [],
          upToTs: Number(msg.upToTs || Date.now()),
        }, true);
        break;
      }

      case 'dm_edit': {
        const to = String(msg.to || '').trim();
        if (!to || !msg.msgId || !msg.ciphertext || !msg.nonce || !areFriends(authedUserId, to)) break;
        const ct = String(msg.ciphertext);
        const nonce = String(msg.nonce);
        const ts = Number(msg.ts || Date.now());
        if (ct.length > MAX_CIPHERTEXT_LEN || nonce.length > 128) break;
        const list = dmHistory.get(pairKey(authedUserId, to));
        if (list) {
          const hit = list.find((m) => m.msgId === msg.msgId && m.from === authedUserId);
          if (hit) { hit.editCiphertext = ct; hit.editNonce = nonce; hit.editedAt = ts; scheduleSave(); }
        }
        enqueueOrDeliver(to, { type: 'dm_edit', from: authedUserId, msgId: String(msg.msgId), ciphertext: ct, nonce, ts }, true);
        break;
      }

      case 'dm_delete': {
        const to = String(msg.to || '').trim();
        const mid = String(msg.msgId || '');
        if (!to || !mid || !areFriends(authedUserId, to)) break;
        const list = dmHistory.get(pairKey(authedUserId, to));
        if (list) {
          const idx = list.findIndex((m) => m.msgId === mid && m.from === authedUserId);
          if (idx >= 0) { list.splice(idx, 1); scheduleSave(); }
        }
        enqueueOrDeliver(to, { type: 'dm_delete', from: authedUserId, msgId: mid, ts: Date.now() }, true);
        break;
      }

      case 'dm_typing': {
        const to = String(msg.to || '').trim();
        if (!to || !areFriends(authedUserId, to)) break;
        sendToUserSessions(to, { type: 'dm_typing', from: authedUserId, active: Boolean(msg.active) });
        break;
      }

      case 'dm_history_req': {
        const peerId = String(msg.peerId || '').trim();
        if (!peerId || !areFriends(authedUserId, peerId)) {
          sendJson(ws, { type: 'dm_history', peerId, messages: [] });
          break;
        }
        const list = dmHistory.get(pairKey(authedUserId, peerId)) || [];
        sendJson(ws, { type: 'dm_history', peerId, messages: list });
        break;
      }

      // --- Servers (Guilds) & Channels ---
      case 'server_create': {
        if (!me) break;
        if (servers.size >= MAX_SERVERS_TOTAL) { sendJson(ws, { type: 'error', code: 'SERVER_LIMIT' }); break; }
        let ownedCount = 0;
        for (const s of servers.values()) if (s.ownerId === authedUserId) ownedCount++;
        if (ownedCount >= 20) {
          sendJson(ws, { type: 'error', code: 'USER_SERVER_LIMIT', error: 'Достигнут лимит серверов (20)' });
          break;
        }
        const name = String(msg.name || 'Новый сервер').trim().slice(0, 50) || 'Новый сервер';
        const iconColor = String(msg.iconColor || '#5865F2').slice(0, 16);
        const serverId = `srv_${randomHex(6)}`;
        const now = Date.now();
        const channels = [
          { channelId: `ch_${randomHex(5)}`, serverId, name: 'основной', type: 'text', topic: 'Общий чат сервера (E2EE)', position: 0 },
          { channelId: `ch_${randomHex(5)}`, serverId, name: 'медиа', type: 'text', topic: 'Картинки, файлы и голосовые', position: 1 },
          { channelId: `ch_${randomHex(5)}`, serverId, name: 'Голосовая 1', type: 'voice', voiceRoomId: randomHex(8), position: 2 },
          { channelId: `ch_${randomHex(5)}`, serverId, name: 'Игровая', type: 'voice', voiceRoomId: randomHex(8), position: 3 },
        ];
        const srv = {
          serverId,
          name,
          iconColor,
          ownerId: authedUserId,
          channels,
          members: [{ userId: authedUserId, role: 'owner', joinedAt: now }],
          bannedUserIds: [],
          createdAt: now,
          updatedAt: now,
        };
        servers.set(serverId, srv);
        scheduleSave();
        sendJson(ws, { type: 'server_created', server: serializeServer(srv), clientReqId: String(msg.clientReqId || '') });
        break;
      }

      case 'server_update': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || !canManageServer(getMemberRole(srv, authedUserId))) break;
        if (typeof msg.name === 'string' && msg.name.trim()) srv.name = msg.name.trim().slice(0, 50);
        if (typeof msg.iconColor === 'string' && msg.iconColor.trim()) srv.iconColor = msg.iconColor.trim().slice(0, 16);
        srv.updatedAt = Date.now();
        scheduleSave();
        broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        break;
      }

      case 'server_delete': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || srv.ownerId !== authedUserId) break;
        cleanupServerResources(srv);
        broadcastToServer(srv.serverId, { type: 'server_deleted', serverId: srv.serverId });
        servers.delete(srv.serverId);
        scheduleSave();
        break;
      }

      case 'server_leave': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || !srv.members.some((m) => m.userId === authedUserId)) break;
        for (const ch of srv.channels) {
          if (ch.voiceRoomId) removeUserFromVoiceRoom(ch.voiceRoomId, authedUserId);
        }
        srv.members = srv.members.filter((m) => m.userId !== authedUserId);
        if (srv.members.length === 0) {
          cleanupServerResources(srv);
          servers.delete(srv.serverId);
        } else {
          if (srv.ownerId === authedUserId) {
            promoteServerOwner(srv);
          }
          srv.updatedAt = Date.now();
          broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        }
        sendJson(ws, { type: 'server_left', serverId: srv.serverId });
        scheduleSave();
        break;
      }

      case 'server_invite_create': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || !srv.members.some((m) => m.userId === authedUserId)) break;
        let activeSrvInv = 0;
        for (const x of serverInvites.values()) if (x.serverId === srv.serverId) activeSrvInv++;
        if (activeSrvInv >= 50) {
          sendJson(ws, { type: 'error', code: 'INVITE_LIMIT', error: 'Слишком много активных приглашений на сервере (50)' });
          break;
        }
        const codeId = randomHex(4); // 8 hex chars; server NEVER sees serverKeyB64!
        const ttlHours = Math.max(0, Math.min(720, Number(msg.ttlHours ?? 168)));
        const maxUses = Math.max(0, Math.min(1000, Number(msg.maxUses ?? 0)));
        const inv = {
          codeId,
          serverId: srv.serverId,
          createdBy: authedUserId,
          createdAt: Date.now(),
          expiresAt: ttlHours > 0 ? Date.now() + ttlHours * 3600_000 : 0,
          maxUses,
          uses: 0,
        };
        serverInvites.set(codeId, inv);
        scheduleSave();
        sendJson(ws, { type: 'server_invite_created', invite: inv });
        break;
      }

      case 'server_join_invite': {
        const codeId = String(msg.codeId || '').trim();
        const inv = serverInvites.get(codeId);
        if (!inv) { sendJson(ws, { type: 'error', code: 'INVITE_NOT_FOUND', error: 'Приглашение не найдено' }); break; }
        if (inv.expiresAt && Date.now() > inv.expiresAt) {
          serverInvites.delete(codeId);
          scheduleSave();
          sendJson(ws, { type: 'error', code: 'INVITE_EXPIRED', error: 'Срок действия приглашения истёк' });
          break;
        }
        if (inv.maxUses && inv.uses >= inv.maxUses) {
          sendJson(ws, { type: 'error', code: 'INVITE_EXHAUSTED', error: 'Лимит использований исчерпан' });
          break;
        }
        const srv = servers.get(inv.serverId);
        if (!srv) { sendJson(ws, { type: 'error', code: 'SERVER_NOT_FOUND', error: 'Сервер удалён' }); break; }
        if ((srv.bannedUserIds || []).includes(authedUserId)) {
          sendJson(ws, { type: 'error', code: 'SERVER_BANNED', error: 'Вы забанены на этом сервере' });
          break;
        }
        if (!srv.members.some((m) => m.userId === authedUserId)) {
          if (srv.members.length >= MAX_MEMBERS_PER_SERVER) {
            sendJson(ws, { type: 'error', code: 'SERVER_FULL', error: 'На сервере достигнут лимит участников' });
            break;
          }
          srv.members.push({ userId: authedUserId, role: 'member', joinedAt: Date.now() });
          srv.updatedAt = Date.now();
          inv.uses++;
          scheduleSave();
          broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) }, authedUserId);
        }
        const rooms = [];
        for (const r of voiceRooms.values()) if (r.serverId === srv.serverId) rooms.push(serializeVoiceRoom(r));
        sendJson(ws, { type: 'server_joined', server: serializeServer(srv), voiceRooms: rooms, codeId });
        break;
      }

      case 'server_direct_invite': {
        const srv = servers.get(String(msg.serverId || ''));
        const to = String(msg.to || '').trim();
        if (!srv || !to || !me || !srv.members.some((m) => m.userId === authedUserId)) break;
        if (!profiles.has(to) || bannedUsers.has(to) || deletedUsers.has(to)) {
          sendJson(ws, { type: 'error', code: 'USER_NOT_FOUND', error: 'Пользователь не найден' });
          break;
        }
        if (!areFriends(authedUserId, to)) {
          sendJson(ws, { type: 'error', code: 'NOT_FRIENDS', error: 'Приглашать напрямую можно только друзей' });
          break;
        }
        if (isBlockedEither(authedUserId, to)) {
          sendJson(ws, { type: 'error', code: 'BLOCKED', error: 'Нельзя пригласить этого пользователя' });
          break;
        }
        if (srv.members.some((m) => m.userId === to)) {
          sendJson(ws, { type: 'error', code: 'ALREADY_MEMBER', error: 'Пользователь уже на сервере' });
          break;
        }
        if ((srv.bannedUserIds || []).includes(to)) {
          sendJson(ws, { type: 'error', code: 'SERVER_BANNED', error: 'Пользователь забанен на этом сервере' });
          break;
        }
        if (srv.members.length >= MAX_MEMBERS_PER_SERVER) {
          sendJson(ws, { type: 'error', code: 'SERVER_FULL', error: 'На сервере достигнут лимит участников' });
          break;
        }
        if (!checkInviteRate(authedUserId)) {
          sendJson(ws, { type: 'error', code: 'RATE_LIMIT', error: 'Слишком много приглашений. Попробуйте позже.' });
          break;
        }
        const wrappedKeyCt = String(msg.wrappedKeyCt || '');
        const wrappedKeyNonce = String(msg.wrappedKeyNonce || '');
        if (wrappedKeyCt.length > 256 || wrappedKeyNonce.length > 64) break;
        // Replace any previous pending invite for the same server+target
        for (const [iid, old] of Array.from(pendingServerInvites.entries())) {
          if (old.serverId === srv.serverId && old.to === to) pendingServerInvites.delete(iid);
        }
        const inv = {
          inviteId: randomHex(8),
          serverId: srv.serverId,
          serverName: srv.name,
          serverIconColor: srv.iconColor || '#5865F2',
          from: authedUserId,
          fromName: me.displayName || 'Участник',
          to,
          wrappedKeyCt,
          wrappedKeyNonce,
          ts: Date.now(),
        };
        pendingServerInvites.set(inv.inviteId, inv);
        scheduleSave();
        enqueueOrDeliver(to, { type: 'server_invite_received', invite: inv }, true);
        sendJson(ws, { type: 'server_direct_invite_sent', inviteId: inv.inviteId, serverId: srv.serverId, to });
        break;
      }

      case 'server_direct_invite_respond': {
        const inviteId = String(msg.inviteId || '').trim();
        const inv = pendingServerInvites.get(inviteId);
        if (!inv || inv.to !== authedUserId) break;
        pendingServerInvites.delete(inviteId);
        const accepted = Boolean(msg.accepted);
        if (!accepted) {
          scheduleSave();
          enqueueOrDeliver(inv.from, {
            type: 'server_direct_invite_declined',
            inviteId,
            serverId: inv.serverId,
            serverName: inv.serverName,
            by: authedUserId,
            byName: me?.displayName || 'Пользователь',
          });
          break;
        }
        const srv = servers.get(inv.serverId);
        if (!srv) {
          scheduleSave();
          sendJson(ws, { type: 'error', code: 'SERVER_NOT_FOUND', error: 'Сервер был удалён' });
          break;
        }
        if ((srv.bannedUserIds || []).includes(authedUserId)) {
          scheduleSave();
          sendJson(ws, { type: 'error', code: 'SERVER_BANNED', error: 'Вы забанены на этом сервере' });
          break;
        }
        if (!srv.members.some((m) => m.userId === authedUserId)) {
          if (srv.members.length >= MAX_MEMBERS_PER_SERVER) {
            scheduleSave();
            sendJson(ws, { type: 'error', code: 'SERVER_FULL', error: 'На сервере достигнут лимит участников' });
            break;
          }
          srv.members.push({ userId: authedUserId, role: 'member', joinedAt: Date.now() });
          srv.updatedAt = Date.now();
          broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) }, authedUserId);
        }
        scheduleSave();
        const rooms = [];
        for (const r of voiceRooms.values()) if (r.serverId === srv.serverId) rooms.push(serializeVoiceRoom(r));
        sendJson(ws, {
          type: 'server_joined',
          server: serializeServer(srv),
          voiceRooms: rooms,
          wrappedKeyCt: inv.wrappedKeyCt,
          wrappedKeyNonce: inv.wrappedKeyNonce,
          from: inv.from,
        });
        break;
      }

      case 'server_member_role': {
        const srv = servers.get(String(msg.serverId || ''));
        const targetId = String(msg.userId || '');
        const newRole = String(msg.role || '');
        if (!srv || srv.ownerId !== authedUserId || targetId === srv.ownerId) break;
        if (!['admin', 'moderator', 'member'].includes(newRole)) break;
        const m = srv.members.find((x) => x.userId === targetId);
        if (!m) break;
        m.role = newRole;
        srv.updatedAt = Date.now();
        scheduleSave();
        broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        break;
      }

      case 'server_member_kick':
      case 'server_member_ban': {
        const srv = servers.get(String(msg.serverId || ''));
        const targetId = String(msg.userId || '');
        if (!srv || !targetId || targetId === srv.ownerId || targetId === authedUserId) break;
        const actorRole = getMemberRole(srv, authedUserId);
        const targetRole = getMemberRole(srv, targetId);
        if (!canModerate(actorRole)) break;
        const roleRank = { owner: 3, admin: 2, moderator: 1, member: 0 };
        if ((roleRank[actorRole] || 0) <= (roleRank[targetRole] || 0)) break;
        for (const ch of srv.channels) {
          if (ch.voiceRoomId) removeUserFromVoiceRoom(ch.voiceRoomId, targetId);
        }
        srv.members = srv.members.filter((x) => x.userId !== targetId);
        if (msg.type === 'server_member_ban') {
          srv.bannedUserIds = Array.from(new Set([...(srv.bannedUserIds || []), targetId]));
        }
        srv.updatedAt = Date.now();
        scheduleSave();
        enqueueOrDeliver(targetId, { type: 'server_kicked', serverId: srv.serverId, banned: msg.type === 'server_member_ban' }, true);
        broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        break;
      }

      case 'channel_create': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || !canManageServer(getMemberRole(srv, authedUserId))) break;
        if (srv.channels.length >= MAX_CHANNELS_PER_SERVER) break;
        const type = msg.channelType === 'voice' ? 'voice' : 'text';
        const rawName = String(msg.name || (type === 'voice' ? 'Голосовой' : 'новый-канал')).trim().slice(0, 36);
        const name = type === 'text' ? rawName.toLowerCase().replace(/\s+/g, '-') : rawName;
        const ch = {
          channelId: `ch_${randomHex(5)}`,
          serverId: srv.serverId,
          name: name || 'канал',
          type,
          topic: String(msg.topic || '').slice(0, 120),
          voiceRoomId: type === 'voice' ? randomHex(8) : undefined,
          position: srv.channels.length,
        };
        srv.channels.push(ch);
        srv.updatedAt = Date.now();
        scheduleSave();
        broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        sendJson(ws, { type: 'channel_created', channel: ch });
        break;
      }

      case 'channel_update': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || !canManageServer(getMemberRole(srv, authedUserId))) break;
        const ch = srv.channels.find((c) => c.channelId === msg.channelId);
        if (!ch) break;
        if (typeof msg.name === 'string' && msg.name.trim()) ch.name = msg.name.trim().slice(0, 36);
        if (typeof msg.topic === 'string') ch.topic = msg.topic.slice(0, 120);
        srv.updatedAt = Date.now();
        scheduleSave();
        broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        break;
      }

      case 'channel_delete': {
        const srv = servers.get(String(msg.serverId || ''));
        if (!srv || !canManageServer(getMemberRole(srv, authedUserId))) break;
        const ch = srv.channels.find((c) => c.channelId === msg.channelId);
        if (!ch) break;
        if (ch.voiceRoomId) clearVoiceRoomAndNotify(ch.voiceRoomId, 'room_closed');
        srv.channels = srv.channels.filter((c) => c.channelId !== ch.channelId);
        channelHistory.delete(`${srv.serverId}:${ch.channelId}`);
        srv.updatedAt = Date.now();
        scheduleSave();
        broadcastToServer(srv.serverId, { type: 'server_updated', server: serializeServer(srv) });
        break;
      }

      // --- Channel Chat (E2EE) ---
      case 'channel_msg': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const srv = servers.get(serverId);
        if (!srv || !srv.members.some((m) => m.userId === authedUserId)) break;
        if (!srv.channels.some((c) => c.channelId === channelId)) break;
        if (!msg.msgId || String(msg.msgId).length > 64 || !msg.ciphertext || !msg.nonce) break;
        const ct = String(msg.ciphertext);
        const nonce = String(msg.nonce);
        if (ct.length > MAX_CIPHERTEXT_LEN || nonce.length > 128) break;
        const payload = {
          type: 'channel_msg',
          serverId,
          channelId,
          from: authedUserId,
          fromName: me?.displayName || 'Участник',
          fromAvatarColor: me?.avatarColor || '#5865F2',
          fromAvatarHash: me?.avatarHash || '',
          msgId: String(msg.msgId),
          ciphertext: ct,
          nonce,
          seq: Number(msg.seq || 0),
          ts: Number(msg.ts || Date.now()),
          reactions: {},
          pinned: false,
        };
        appendHistory(channelHistory, `${serverId}:${channelId}`, payload);
        broadcastToServer(serverId, payload);
        break;
      }

      case 'channel_msg_edit': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const srv = servers.get(serverId);
        if (!srv || !srv.members.some((m) => m.userId === authedUserId)) break;
        const ct = String(msg.ciphertext || '');
        const nonce = String(msg.nonce || '');
        const ts = Number(msg.ts || Date.now());
        if (!msg.msgId || !ct || !nonce || ct.length > MAX_CIPHERTEXT_LEN || nonce.length > 128) break;
        const list = channelHistory.get(`${serverId}:${channelId}`);
        const hit = list?.find((m) => m.msgId === msg.msgId);
        if (hit && hit.from !== authedUserId) break;
        if (hit) { hit.editCiphertext = ct; hit.editNonce = nonce; hit.editedAt = ts; scheduleSave(); }
        broadcastToServer(serverId, { type: 'channel_msg_edit', serverId, channelId, from: authedUserId, msgId: String(msg.msgId), ciphertext: ct, nonce, ts });
        break;
      }

      case 'channel_msg_delete': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const srv = servers.get(serverId);
        const role = getMemberRole(srv, authedUserId);
        if (!srv || !role) break;
        const list = channelHistory.get(`${serverId}:${channelId}`);
        const target = list?.find((m) => m.msgId === msg.msgId);
        if (target && target.from !== authedUserId && !canModerate(role)) break;
        if (list && target) {
          const idx = list.indexOf(target);
          if (idx >= 0) { list.splice(idx, 1); scheduleSave(); }
        }
        broadcastToServer(serverId, { type: 'channel_msg_delete', serverId, channelId, msgId: String(msg.msgId), from: authedUserId, byMod: canModerate(role) });
        break;
      }

      case 'channel_reaction': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const emoji = String(msg.emoji || '').slice(0, 12);
        const msgId = String(msg.msgId || '');
        const srv = servers.get(serverId);
        if (!srv || !srv.members.some((m) => m.userId === authedUserId) || !emoji || !msgId) break;
        const list = channelHistory.get(`${serverId}:${channelId}`);
        const target = list?.find((m) => m.msgId === msgId);
        let reactions = target?.reactions || {};
        const arr = Array.isArray(reactions[emoji]) ? [...reactions[emoji]] : [];
        const idx = arr.indexOf(authedUserId);
        if (idx >= 0) arr.splice(idx, 1); else arr.push(authedUserId);
        if (arr.length === 0) delete reactions[emoji]; else reactions[emoji] = arr;
        if (target) { target.reactions = reactions; scheduleSave(); }
        broadcastToServer(serverId, { type: 'channel_reaction', serverId, channelId, msgId, emoji, userId: authedUserId, active: idx < 0 });
        break;
      }

      case 'channel_pin': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const msgId = String(msg.msgId || '');
        const srv = servers.get(serverId);
        if (!srv || !srv.members.some((m) => m.userId === authedUserId) || !msgId) break;
        const pinned = Boolean(msg.pinned);
        const list = channelHistory.get(`${serverId}:${channelId}`);
        const target = list?.find((m) => m.msgId === msgId);
        if (target) { target.pinned = pinned; scheduleSave(); }
        broadcastToServer(serverId, { type: 'channel_pin', serverId, channelId, msgId, pinned });
        break;
      }

      case 'channel_typing': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        if (!servers.get(serverId)?.members.some((m) => m.userId === authedUserId)) break;
        broadcastToServer(serverId, { type: 'channel_typing', serverId, channelId, userId: authedUserId, displayName: me?.displayName || 'Кто-то', active: Boolean(msg.active) }, authedUserId);
        break;
      }

      case 'channel_history_req': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const srv = servers.get(serverId);
        if (!srv || !srv.members.some((m) => m.userId === authedUserId)) break;
        sendJson(ws, { type: 'channel_history', serverId, channelId, messages: channelHistory.get(`${serverId}:${channelId}`) || [] });
        break;
      }

      // --- Persistent Discord Voice Channels ---
      case 'voice_join': {
        const serverId = String(msg.serverId || '');
        const channelId = String(msg.channelId || '');
        const srv = servers.get(serverId);
        const ch = srv?.channels.find((c) => c.channelId === channelId && c.type === 'voice');
        if (!srv || !ch || !me || !srv.members.some((m) => m.userId === authedUserId)) break;
        const roomId = ch.voiceRoomId;
        // If user is already in a voice room on another device of the same account, cleanly transfer voice without kicking WS
        for (const [prevRid, prevRoom] of voiceRooms.entries()) {
          const prevP = prevRoom.participants.get(authedUserId);
          if (prevP && prevP.sessionId && prevP.sessionId !== ws.semcordSessionId) {
            sendToUserSessionById(authedUserId, prevP.sessionId, { type: 'voice_kicked', roomId: prevRid, reason: 'switched_device' });
          }
        }
        removeUserFromAllVoiceRooms(authedUserId);
        clearVoiceTimer(roomId, authedUserId);
        let room = voiceRooms.get(roomId);
        if (!room) {
          room = { roomId, serverId, channelId, participants: new Map(), updatedAt: Date.now() };
          voiceRooms.set(roomId, room);
        }
        room.participants.set(authedUserId, {
          userId: authedUserId,
          sessionId: ws.semcordSessionId,
          displayName: me.displayName,
          avatarColor: me.avatarColor,
          avatarHash: me.avatarHash || '',
          muted: Boolean(msg.muted),
          deafened: Boolean(msg.deafened),
          globalMuted: globalMutedUsers.has(authedUserId),
          roomMuted: false,
          cameraOn: false,
          screenOn: false,
          joinedAt: Date.now(),
        });
        room.updatedAt = Date.now();
        broadcastToServer(serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
        break;
      }

      case 'voice_leave': {
        const roomId = String(msg.roomId || '');
        if (roomId) removeUserFromVoiceRoom(roomId, authedUserId);
        else removeUserFromAllVoiceRooms(authedUserId);
        break;
      }

      case 'voice_state_update': {
        const roomId = String(msg.roomId || '');
        const room = voiceRooms.get(roomId);
        const p = room?.participants.get(authedUserId);
        if (!room || !p) break;
        if (msg.muted !== undefined) p.muted = Boolean(msg.muted);
        if (msg.deafened !== undefined) p.deafened = Boolean(msg.deafened);
        if (msg.cameraOn !== undefined) p.cameraOn = cameraEnabled ? Boolean(msg.cameraOn) : false;
        if (msg.screenOn !== undefined) p.screenOn = Boolean(msg.screenOn);
        if (msg.remoteControlAllowed !== undefined) p.remoteControlAllowed = remoteControlEnabled ? Boolean(msg.remoteControlAllowed) : false;
        if (typeof msg.screenLabel === 'string') p.screenLabel = msg.screenLabel.slice(0, 48);
        room.updatedAt = Date.now();
        broadcastToServer(room.serverId, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
        break;
      }

      case 'voice_check': {
        const roomId = String(msg.roomId || '');
        const room = voiceRooms.get(roomId);
        if (room && room.participants.has(authedUserId)) {
          const meP = room.participants.get(authedUserId);
          if (meP) meP.sessionId = ws.semcordSessionId;
          clearVoiceTimer(roomId, authedUserId);
          sendJson(ws, { type: 'voice_room_state', room: serializeVoiceRoom(room) });
        } else {
          sendJson(ws, { type: 'voice_kicked', roomId, reason: 'room_not_found' });
        }
        break;
      }

      case 'voice_rtc_signal': {
        const roomId = String(msg.roomId || '');
        const to = String(msg.to || '').trim();
        const room = voiceRooms.get(roomId);
        if (!room || !room.participants.has(authedUserId) || !room.participants.has(to)) break;
        if (!msg.ciphertext || !msg.nonce) break;
        const ct = String(msg.ciphertext);
        if (ct.length > MAX_RTC_SIGNAL_BYTES) break;
        const targetP = room.participants.get(to);
        sendToUserSessionById(to, targetP?.sessionId || null, {
          type: 'voice_rtc_signal',
          roomId,
          from: authedUserId,
          ciphertext: ct,
          nonce: String(msg.nonce),
        });
        break;
      }

      // --- 1-on-1 DM Calls ---
      case 'call_start': {
        const to = String(msg.to || '').trim();
        let callId = String(msg.callId || randomHex(8)).slice(0, 16).padEnd(16, '0');
        if (!to || to === authedUserId || !me) break;
        if (!areFriends(authedUserId, to) || isBlockedEither(authedUserId, to)) {
          sendJson(ws, { type: 'error', code: 'NOT_FRIENDS', error: 'Сначала добавьтесь в друзья и дождитесь подтверждения' });
          break;
        }
        const existingCall = activeDmCalls.get(callId);
        if (existingCall && existingCall.a !== authedUserId && existingCall.b !== authedUserId) {
          callId = randomHex(8);
        }
        activeDmCalls.set(callId, {
          callId,
          a: authedUserId,
          aSessionId: ws.semcordSessionId,
          b: to,
          bSessionId: null,
          accepted: false,
          createdAt: Date.now(),
          lastFrameAt: Date.now(),
        });
        const delivered = enqueueOrDeliver(to, {
          type: 'call_incoming',
          callId,
          from: authedUserId,
          fromName: me.displayName,
          fromAvatarColor: me.avatarColor,
          fromAvatarHash: me.avatarHash || '',
          ephemeralPub: String(msg.ephemeralPub || ''),
          ephemeralSig: String(msg.ephemeralSig || ''),
          ts: Date.now(),
        }, false);
        sendJson(ws, { type: 'call_ringing', callId, to, peerOnline: delivered.deliveredOnline });
        break;
      }

      case 'call_accept': {
        const callId = String(msg.callId || '');
        const s = activeDmCalls.get(callId);
        if (!s || s.b !== authedUserId) break;
        s.accepted = true;
        s.bSessionId = ws.semcordSessionId;
        s.lastFrameAt = Date.now();
        // Stop ringing on user's other devices (e.g., PC stops ringing when Phone accepts)
        sendToUserSessions(authedUserId, { type: 'call_hangup', callId, from: authedUserId, reason: 'answered_elsewhere', ts: Date.now() }, ws);
        sendToUserSessionById(s.a, s.aSessionId, {
          type: 'call_accepted',
          callId,
          from: authedUserId,
          ephemeralPub: String(msg.ephemeralPub || ''),
          ephemeralSig: String(msg.ephemeralSig || ''),
          ts: Date.now(),
        });
        break;
      }

      case 'call_reject':
      case 'call_hangup': {
        const callId = String(msg.callId || '');
        const s = activeDmCalls.get(callId);
        if (!s || (s.a !== authedUserId && s.b !== authedUserId)) break;
        const peerId = s.a === authedUserId ? s.b : s.a;
        clearAllDmTimers(callId);
        activeDmCalls.delete(callId);
        sendToUserSessions(authedUserId, { type: msg.type, callId, from: authedUserId, reason: 'ended_elsewhere', ts: Date.now() }, ws);
        enqueueOrDeliver(peerId, { type: msg.type, callId, from: authedUserId, reason: String(msg.reason || ''), ts: Date.now() });
        break;
      }

      case 'call_check': {
        const callId = String(msg.callId || '');
        const s = activeDmCalls.get(callId);
        if (!s || (s.a !== authedUserId && s.b !== authedUserId)) {
          sendJson(ws, { type: 'call_hangup', callId, reason: 'call_not_found' });
        } else {
          if (s.a === authedUserId) s.aSessionId = ws.semcordSessionId;
          else s.bSessionId = ws.semcordSessionId;
          s.lastFrameAt = Date.now();
          const peerId = s.a === authedUserId ? s.b : s.a;
          sendJson(ws, { type: 'call_alive', callId, peerOnline: getUserSessions(peerId).length > 0 });
        }
        break;
      }

      case 'call_ice': {
        const callId = String(msg.callId || '');
        const s = activeDmCalls.get(callId);
        if (!s || (s.a !== authedUserId && s.b !== authedUserId) || msg.candidate == null) break;
        if (JSON.stringify(msg.candidate).length > MAX_RTC_SIGNAL_BYTES) break;
        const peerId = s.a === authedUserId ? s.b : s.a;
        const peerSessionId = s.a === authedUserId ? s.bSessionId : s.aSessionId;
        sendToUserSessionById(peerId, peerSessionId, { type: 'call_ice', callId, from: authedUserId, candidate: msg.candidate });
        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => {
    clearTimeout(authTimer);
    if (clientIp) {
      const next = (ipWsCounts.get(clientIp) || 1) - 1;
      if (next <= 0) ipWsCounts.delete(clientIp); else ipWsCounts.set(clientIp, next);
    }
    if (!authedUserId) return;
    const uid = authedUserId;
    const closedSessionId = ws.semcordSessionId;
    const remainingCount = unregisterUserSession(uid, ws);

    if (remainingCount === 0) {
      const prof = profiles.get(uid);
      if (prof) { prof.updatedAt = Date.now(); scheduleSave(); }
      broadcastPresence(uid);
    }

    for (const [cid, s] of activeDmCalls.entries()) {
      if (s.a !== uid && s.b !== uid) continue;
      // Only start disconnect timer if the closed socket was the one participating in this call!
      const isCallSocket = (s.a === uid && (!s.aSessionId || s.aSessionId === closedSessionId)) ||
        (s.b === uid && (!s.bSessionId || s.bSessionId === closedSessionId));
      if (!isCallSocket && remainingCount > 0) continue;
      const peerId = s.a === uid ? s.b : s.a;
      const key = `${cid}:${uid}`;
      if (dmTimers.has(key)) continue;
      if (s.accepted) {
        enqueueOrDeliver(peerId, { type: 'call_reconnecting', callId: cid, from: uid, graceSec: 25, ts: Date.now() });
      }
      dmTimers.set(key, setTimeout(() => {
        dmTimers.delete(key);
        const curCall = activeDmCalls.get(cid);
        if (!curCall) return;
        const stillSameMissing = (curCall.a === uid && curCall.aSessionId === closedSessionId) ||
          (curCall.b === uid && curCall.bSessionId === closedSessionId);
        if (!stillSameMissing && getUserSessions(uid).length > 0) return;
        if (getUserSessions(uid).some((sess) => sess.sessionId === (curCall.a === uid ? curCall.aSessionId : curCall.bSessionId))) return;
        clearAllDmTimers(cid);
        activeDmCalls.delete(cid);
        enqueueOrDeliver(peerId, { type: 'call_hangup', callId: cid, from: uid, reason: 'peer_disconnected', ts: Date.now() });
      }, s.accepted ? RECONNECT_GRACE_MS : RING_GRACE_MS));
    }

    for (const [rid, room] of voiceRooms.entries()) {
      const p = room.participants.get(uid);
      if (!p) continue;
      // Only start voice grace timer if THIS closed socket was the one in the voice room!
      if (p.sessionId && p.sessionId !== closedSessionId && remainingCount > 0) continue;
      const key = `${rid}:${uid}`;
      if (voiceTimers.has(key)) continue;
      voiceTimers.set(key, setTimeout(() => {
        voiceTimers.delete(key);
        const curP = voiceRooms.get(rid)?.participants.get(uid);
        if (!curP) return;
        if (curP.sessionId && curP.sessionId !== closedSessionId) return;
        if (getUserSessions(uid).some((sess) => sess.sessionId === curP.sessionId)) return;
        removeUserFromVoiceRoom(rid, uid);
      }, RECONNECT_GRACE_MS));
    }
  });
});

// Cleanup & heartbeat
setInterval(() => {
  const now = Date.now();
  refreshDateKeys(now);
  serverTraffic.monthActiveSec = Number(serverTraffic.monthActiveSec || 0) + 30;
  for (const [uid, items] of offlineQueue.entries()) {
    const fresh = items.filter((it) => now - (it.ts || 0) < QUEUE_TTL_MS);
    if (fresh.length === 0) offlineQueue.delete(uid);
    else if (fresh.length !== items.length) offlineQueue.set(uid, fresh);
  }
  for (const [mid, m] of Array.from(mediaIndex.entries())) {
    if (now - (m.createdAt || 0) > MEDIA_TTL_MS) removeMediaBlob(mid);
  }
  for (const [ip, b] of aiRateBuckets.entries()) {
    if (now > b.resetAt) aiRateBuckets.delete(ip);
  }
  for (const [uid, b] of inviteRateBuckets.entries()) {
    if (now > b.resetAt) inviteRateBuckets.delete(uid);
  }
  for (const [uid, b] of lookupRateBuckets.entries()) {
    if (now > b.resetAt) lookupRateBuckets.delete(uid);
  }
  for (const [uid, b] of avatarRateBuckets.entries()) {
    if (now > b.resetAt) avatarRateBuckets.delete(uid);
  }
  for (const [ip, b] of profileRateBuckets.entries()) {
    if (now > b.resetAt) profileRateBuckets.delete(ip);
  }
  for (const [ip, f] of adminFails.entries()) {
    if (now > f.until) adminFails.delete(ip);
  }
  for (const [uid, q] of mediaQuota.entries()) {
    if (now - (q.dayStart || 0) > 24 * 60 * 60 * 1000) mediaQuota.delete(uid);
  }
  for (const [iid, inv] of Array.from(pendingFriendInvites.entries())) {
    if (now - (inv.ts || 0) > PENDING_FRIEND_TTL_MS) pendingFriendInvites.delete(iid);
  }
  for (const [iid, inv] of Array.from(pendingServerInvites.entries())) {
    if (now - (inv.ts || 0) > PENDING_SERVER_TTL_MS) pendingServerInvites.delete(iid);
  }
  for (const [code, inv] of Array.from(serverInvites.entries())) {
    if (inv.expiresAt && now > inv.expiresAt) serverInvites.delete(code);
  }
  for (const [tokKey, sess] of Array.from(adminSessions.entries())) {
    if (now > (sess.expiresAt || 0)) adminSessions.delete(tokKey);
  }
}, 30_000);

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.missedPongs = (ws.missedPongs || 0) + 1;
      if (ws.missedPongs >= 3) { ws.terminate(); continue; }
    } else {
      ws.missedPongs = 0;
    }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 30_000);

async function flushAndExit() {
  if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
  saveLocalStore();
  if (fcmServiceAccount) await saveCloudStore();
  process.exit(0);
}
process.on('SIGTERM', flushAndExit);
process.on('SIGINT', flushAndExit);

async function startServer() {
  loadLocalStore();
  await loadCloudStore();
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`SemCord Relay v${SERVER_VERSION} listening on :${PORT} (region=${REGION}, cloudStore=${cloudStoreOk}, staticWeb=${Boolean(PUBLIC_WEB_DIR)})`);
    if (PUBLIC_SELF_URL) {
      setInterval(async () => {
        if (!isInsidePingWindow(Date.now(), pingSchedule)) return;
        try {
          const r = await fetchWithTimeout(`${PUBLIC_SELF_URL}/health`, {}, 5000);
          lastSelfPingAt = Date.now();
          lastSelfPingOk = Boolean(r?.ok);
        } catch {
          lastSelfPingAt = Date.now();
          lastSelfPingOk = false;
        }
      }, SELF_PING_INTERVAL_MS);
    }
  });
}

startServer();
