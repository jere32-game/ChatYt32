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
const CLIENT = { clientName: 'WEB', clientVersion: '2.20261201.00.00', hl: 'en', gl: 'US' };

async function youtube(endpoint, body) {
  const res = await fetch('https://www.youtube.com/youtubei/v1/' + endpoint + '?prettyPrint=false', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Accept-Language': 'en-US', Cookie: 'SOCS=CAI' },
    body: JSON.stringify({ context: { client: CLIENT }, ...body }),
    signal: AbortSignal.timeout(10000)
  });
  if (!res.ok) throw new Error('YouTube answered HTTP ' + res.status);
  return res.json();
}

async function findChat(videoId) {
  const data = await youtube('next', { videoId });
  const chat = data.contents?.twoColumnWatchNextResults?.conversationBar?.liveChatRenderer;
  if (!chat) throw new Error('this video has no live chat (not live, chat disabled, or blocked by YouTube)');
  if (chat.isReplay) throw new Error('the stream has already ended');
  // La segunda opción del menú es "todos los mensajes"; la primera filtra algunos
  const all = chat.header?.liveChatHeaderRenderer?.viewSelector?.sortFilterSubMenuRenderer?.subMenuItems?.[1];
  const token = all?.continuation?.reloadContinuationData?.continuation
    ?? chat.continuations?.[0]?.reloadContinuationData?.continuation;
  if (!token) throw new Error('YouTube did not send the chat token');
  return token;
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

  async start() {
    try {
      this.token = await findChat(this.videoId);
      await this.read();
    } catch (err) {
      this.emit('error', err);
      return false;
    }
    this.schedule();
    return true;
  }

  async read() {
    const data = await youtube('live_chat/get_live_chat', { continuation: this.token });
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
  let text = 'Servidor YTLiveChat activo (v2)';
  if (v) {
    try {
      const id = parseVideoId(v);
      if (!id) throw new Error('invalid video ID');
      await findChat(id);
      text = 'OK: chat encontrado';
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
