// Servidor de YTLiveChat para Vercel. Dirección: wss://TU-PROYECTO.vercel.app/api/ws
import http from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import youtubeChat from 'youtube-chat';

const { LiveChat } = youtubeChat;

const POLL_MS = 2000;      // cada cuánto se pregunta a YouTube (menos = más consumo de CPU)
const HISTORY = 100;       // mensajes guardados para quien entra o reconecta
const MAX_ERRORS = 5;      // errores seguidos antes de soltar un directo

// Un solo lector de YouTube por video, compartido por todos sus oyentes
const rooms = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Servidor YTLiveChat activo');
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

function toComment(item) {
  return {
    id: item.id,
    author: item.author.name,
    message: item.message.map((part) => part.text ?? part.emojiText ?? '').join(''),
    avatar: item.author.thumbnail?.url ?? '',
    isMod: item.isModerator,
    isOwner: item.isOwner
  };
}

function closeRoom(videoId) {
  const room = rooms.get(videoId);
  if (!room) return;
  rooms.delete(videoId);
  room.chat.stop();
}

function createRoom(videoId) {
  const room = {
    chat: new LiveChat({ liveId: videoId }, POLL_MS),
    clients: new Set(),
    history: [],
    errors: 0,
    lastError: 0,
    ready: false
  };
  rooms.set(videoId, room);

  room.chat.on('chat', (item) => {
    const data = toComment(item);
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
