// Servidor de YTLiveChat para Vercel. Dirección: wss://TU-PROYECTO.vercel.app/api/ws
import http from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import { EventEmitter } from 'node:events';

const POLL_MS = 2000;      // cada cuánto se pregunta a YouTube (menos = más consumo de CPU)
const HISTORY = 100;       // mensajes guardados para quien entra o reconecta
const MAX_ERRORS = 5;      // errores seguidos antes de soltar un directo

// Un solo lector de YouTube por video, compartido por todos sus oyentes
const rooms = new Map();

// ---------- Lector del chat: API interna de YouTube, sin librerías ni clave ----------
// Mismos datos que envía youtube.com (versión tomada de la librería youtubei.js 18.3.0)
const CLIENT = { clientName: 'WEB', clientVersion: '2.20260623.01.00', hl: 'en', gl: 'US' };
const USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36';

async function youtube(endpoint, body, visitorData) {
  const headers = {
    'Content-Type': 'application/json',
    'Accept-Language': 'en-US',
    'User-Agent': USER_AGENT,
    Origin: 'https://www.youtube.com',
    'X-Youtube-Client-Name': '1',
    'X-Youtube-Client-Version': CLIENT.clientVersion
  };
  if (visitorData) headers['X-Goog-Visitor-Id'] = visitorData;
  const client = visitorData ? { ...CLIENT, visitorData } : CLIENT;
  const res = await fetch('https://www.youtube.com/youtubei/v1/' + endpoint + '?prettyPrint=false', {
    method: 'POST',
    headers,
    body: JSON.stringify({ context: { client }, ...body }),
    signal: AbortSignal.timeout(10000)
  });
  if (!res.ok) {
    const info = await res.json().catch(() => null);
    throw new Error(`YouTube answered HTTP ${res.status} in ${endpoint}: ${info?.error?.message ?? 'no details'}`);
  }
  return res.json();
}

async function findChat(videoId) {
  const data = await youtube('next', { videoId });
  const chat = data.contents?.twoColumnWatchNextResults?.conversationBar?.liveChatRenderer;
  if (!chat) throw new Error('this video has no live chat (not live, chat disabled, or blocked by YouTube)');
  if (chat.isReplay) throw new Error('the stream has already ended');
  // La segunda opción del menú es "todos los mensajes"; la primera filtra algunos
  const all = chat.header?.liveChatHeaderRenderer?.viewSelector?.sortFilterSubMenuRenderer?.subMenuItems?.[1];
  const tokens = [
    all?.continuation?.reloadContinuationData?.continuation,
    chat.continuations?.[0]?.reloadContinuationData?.continuation
  ].filter(Boolean);
  if (!tokens.length) throw new Error('YouTube did not send the chat token');
  // YouTube espera que las siguientes peticiones lleven la misma identidad de visitante
  return { tokens, visitorData: data.responseContext?.visitorData };
}

function toComment(action) {
  const item = action.addChatItemAction?.item;
  const r = item?.liveChatTextMessageRenderer
    ?? item?.liveChatPaidMessageRenderer
    ?? item?.liveChatPaidStickerRenderer
    ?? item?.liveChatMembershipItemRenderer;
  if (!r) return null;
  const runs = r.message?.runs ?? r.headerSubtext?.runs ?? [];
  const badges = (r.authorBadges ?? []).map((b) => b.liveChatAuthorBadgeRenderer?.icon?.iconType);
  return {
    id: r.id,
    author: r.authorName?.simpleText ?? '',
    message: runs.map((part) => part.text
      ?? (part.emoji?.isCustomEmoji ? part.emoji.shortcuts?.[0] : part.emoji?.emojiId)
      ?? '').join(''),
    avatar: r.authorPhoto?.thumbnails?.at(-1)?.url ?? '',
    isMod: badges.includes('MODERATOR'),
    isOwner: badges.includes('OWNER')
  };
}

class LiveChat extends EventEmitter {
  constructor(videoId) {
    super();
    this.videoId = videoId;
    this.stopped = false;
  }

  // Primera lectura: si YouTube rechaza un token, se prueba el siguiente
  async connect() {
    const { tokens, visitorData } = await findChat(this.videoId);
    this.visitorData = visitorData;
    let failure;
    for (const token of tokens) {
      this.token = token;
      try { return await this.read(); } catch (err) { failure = err; }
    }
    throw failure;
  }

  async start() {
    try {
      await this.connect();
    } catch (err) {
      this.emit('error', err);
      return false;
    }
    this.schedule();
    return true;
  }

  async read() {
    const data = await youtube('live_chat/get_live_chat', { continuation: this.token }, this.visitorData);
    if (this.stopped) return;
    const chat = data.continuationContents?.liveChatContinuation;
    const next = chat?.continuations?.[0];
    const token = (next?.invalidationContinuationData ?? next?.timedContinuationData ?? next?.reloadContinuationData)?.continuation;
    for (const action of chat?.actions ?? []) {
      const comment = toComment(action);
      if (comment) this.emit('chat', comment);
    }
    if (token) this.token = token;
    else this.emit('end');
  }

  // Espera a que termine una lectura antes de programar la siguiente
  schedule() {
    if (this.stopped) return;
    this.timer = setTimeout(async () => {
      try { await this.read(); } catch (err) { if (!this.stopped) this.emit('error', err); }
      this.schedule();
    }, POLL_MS);
  }

  stop() {
    this.stopped = true;
    clearTimeout(this.timer);
  }
}


// Abre /api/ws?v=ID_DEL_DIRECTO en el navegador para ver si YouTube responde
const server = http.createServer(async (req, res) => {
  const v = new URL(req.url, 'http://x').searchParams.get('v');
  let text = 'Servidor YTLiveChat activo (v3)';
  if (v) {
    try {
      const id = parseVideoId(v);
      if (!id) throw new Error('invalid video ID');
      const chat = new LiveChat(id);
      let count = 0;
      chat.on('chat', () => count++);
      await chat.connect();
      text = `OK: chat leído, ${count} mensajes recientes`;
    } catch (err) {
      text = 'error: ' + err.message;
    }
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end(text);
});

const wss = new WebSocketServer({ server, maxPayload: 2048 });

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function broadcast(room, obj) {
  for (const ws of room.clients) send(ws, obj);
}

// Acepta el ID solo o un enlace completo de YouTube
function parseVideoId(input) {
  const text = String(input || '').trim();
  const match = text.match(/(?:v=|youtu\.be\/|\/live\/|\/shorts\/)([\w-]{11})/);
  if (match) return match[1];
  return /^[\w-]{11}$/.test(text) ? text : null;
}

function closeRoom(videoId) {
  const room = rooms.get(videoId);
  if (!room) return;
  rooms.delete(videoId);
  room.chat.stop();
}

function createRoom(videoId) {
  const room = {
    chat: new LiveChat(videoId),
    clients: new Set(),
    history: [],
    errors: 0,
    lastError: 0,
    ready: false
  };
  rooms.set(videoId, room);

  room.chat.on('chat', (data) => {
    if (room.history.some((old) => old.id === data.id)) return;
    room.history.push(data);
    if (room.history.length > HISTORY) room.history.shift();
    broadcast(room, { type: 'COMMENT', videoId, data });
  });

  room.chat.on('error', (err) => {
    const now = Date.now();
    room.errors = now - room.lastError < 30000 ? room.errors + 1 : 1;
    room.lastError = now;
    const text = String(err?.message || err);
    console.error(videoId, text);
    // Si nunca arrancó, se avisa ya. Si ya estaba leyendo, se toleran fallos sueltos.
    if (!room.ready || room.errors >= MAX_ERRORS) {
      broadcast(room, { type: 'STATUS', videoId, status: 'error: ' + text });
      if (rooms.get(videoId) === room) closeRoom(videoId);
    }
  });

  room.chat.on('end', () => {
    broadcast(room, { type: 'STATUS', videoId, status: 'stream ended' });
    if (rooms.get(videoId) === room) closeRoom(videoId);
  });

  room.chat.start().then((ok) => {
    if (!ok) return;
    room.ready = true;
    // Todos se fueron mientras arrancaba
    if (rooms.get(videoId) !== room) return room.chat.stop();
    broadcast(room, { type: 'STATUS', videoId, status: 'listening' });
  });

  return room;
}

function leave(ws) {
  const room = rooms.get(ws.videoId);
  if (room) {
    room.clients.delete(ws);
    if (room.clients.size === 0) closeRoom(ws.videoId);
  }
  ws.videoId = null;
}

function join(ws, videoId) {
  leave(ws);
  const room = rooms.get(videoId) || createRoom(videoId);
  room.clients.add(ws);
  ws.videoId = videoId;
  if (room.ready) send(ws, { type: 'STATUS', videoId, status: 'listening' });
  for (const data of room.history) send(ws, { type: 'COMMENT', videoId, data });
}

wss.on('connection', (ws) => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    if (msg?.action === 'START') {
      const videoId = parseVideoId(msg.videoId);
      if (videoId) join(ws, videoId);
      else send(ws, { type: 'STATUS', status: 'error: invalid video ID' });
    } else if (msg?.action === 'STOP') {
      leave(ws);
    }
  });
});

// Elimina conexiones muertas para no gastar memoria de tu plan
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000).unref();

export default server;
