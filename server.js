// 星際方舟號 多人伺服器：同時提供網頁檔案與 WebSocket 房間轉送
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const HOST = process.env.HOST || '0.0.0.0'; // 監聽所有網路介面，其他裝置才連得進來
const PUB = path.join(__dirname, 'public');
const MAX_PER_ROOM = 60;
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.webp': 'image/webp', '.png': 'image/png', '.svg': 'image/svg+xml', '.json': 'application/json', '.ico': 'image/x-icon' };

// ---- 靜態檔案 ----
const server = http.createServer((req, res) => {
  let p;
  try { p = decodeURIComponent(new URL(req.url, 'http://x').pathname); } catch { res.writeHead(400); return res.end(); }
  if (p === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (p.endsWith('/')) p += 'index.html';
  const file = path.join(PUB, path.normalize(p));
  if (!file.startsWith(PUB + path.sep)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('找不到檔案'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

// ---- 房間：建立、加入、同步、斷線 ----
const rooms = new Map(); // 房間名稱 -> Map(玩家id -> { ws, p })
let seq = 0;
const KEYS = ['role', 'nick', 'av', 'lv', 'sc', 'prog', 'pos', 'rec', 'link', 'sp'];
const cleanRoom = r => (String(r || 'main').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 32)) || 'main';
function cleanPresence(p) {
  if (!p || typeof p !== 'object') return null;
  const o = {};
  for (const k of KEYS) if (p[k] != null) o[k] = p[k];
  return JSON.stringify(o).length < 4000 ? o : null;
}
function roster(R) { const o = {}; for (const [id, c] of R) o[id] = c.p; return o; }
function broadcast(R, msg) {
  const s = JSON.stringify(msg);
  for (const c of R.values()) if (c.ws.readyState === 1) c.ws.send(s);
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
wss.on('connection', (ws, req) => {
  const room = cleanRoom(new URL(req.url, 'http://x').searchParams.get('room'));
  if (!rooms.has(room)) rooms.set(room, new Map());          // 建立房間（第一個人進來時）
  const R = rooms.get(room);
  if (R.size >= MAX_PER_ROOM) { ws.close(1013, 'room full'); return; }
  const id = 'p' + (++seq).toString(36) + Math.random().toString(36).slice(2, 6);
  R.set(id, { ws, p: {} });                                   // 加入房間
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.send(JSON.stringify({ t: 'hello', id, room }));
  broadcast(R, { t: 'list', all: roster(R) });
  console.log(`[${room}] 加入 ${id}（目前 ${R.size} 人）`);

  ws.on('message', buf => {
    let m; try { m = JSON.parse(buf); } catch { return; }
    if (m.t === 'me') {                                       // 玩家狀態同步（暱稱、頭像、分數、位置…）
      const p = cleanPresence(m.p);
      if (p && R.has(id)) { R.get(id).p = p; broadcast(R, { t: 'list', all: roster(R) }); }
    } else if (m.t === 'ev' && typeof m.topic === 'string' && /^[a-z]{1,16}$/.test(m.topic)) {
      broadcast(R, { t: 'ev', topic: m.topic, data: m.data ?? null, from: id }); // 開始關卡、暫停、位置等指令
    }
  });
  ws.on('close', () => {                                      // 斷線處理
    R.delete(id);
    if (!R.size) rooms.delete(room); else broadcast(R, { t: 'list', all: roster(R) });
    console.log(`[${room}] 離開 ${id}（剩 ${R.size} 人）`);
  });
});

// 心跳：10 秒沒回應就視為斷線（例如手機鎖屏、網路中斷）
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 10000);

server.listen(PORT, HOST, () => {
  console.log(`星際方舟號伺服器已啟動：http://${HOST}:${PORT}`);
  const nets = require('os').networkInterfaces();
  for (const list of Object.values(nets)) for (const n of list || [])
    if (n.family === 'IPv4' && !n.internal) console.log(`  同一個 Wi-Fi 的裝置請開：http://${n.address}:${PORT}`);
});
