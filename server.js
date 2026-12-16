// Tight Lines game server: serves the game page and passes live player positions between crews.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const CREW_MAX = 16, MSG_MAX = 4096, PER_SECOND = 40, SOCKETS_MAX = 400;
// index.html may sit next to this file or inside a "public" folder
const file = [path.join(__dirname, 'index.html'), path.join(__dirname, 'public', 'index.html')].find(f => fs.existsSync(f));
if (!file) { console.error('index.html is missing. Upload it to the repository next to server.js.'); process.exit(1); }
const page = fs.readFileSync(file);
const zipped = require('zlib').gzipSync(page);

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url !== '/' && url !== '/index.html') { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('Not found'); }
  const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  const head = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', 'x-content-type-options': 'nosniff', vary: 'accept-encoding' };
  if (gz) head['content-encoding'] = 'gzip';
  res.writeHead(200, head);
  res.end(req.method === 'HEAD' ? undefined : gz ? zipped : page);
});

const rooms = new Map();
let nextId = 1;
const send = (ws, text) => { if (ws.readyState === 1 && ws.bufferedAmount < 262144) ws.send(text); };
const others = (ws, text) => { for (const o of ws.room) if (o !== ws) send(o, text); };

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MSG_MAX });
wss.on('connection', ws => {
  if (wss.clients.size > SOCKETS_MAX) return ws.close(1013);
  ws.id = 'p' + (nextId++).toString(36);
  ws.alive = true; ws.count = 0; ws.since = Date.now(); ws.room = null; ws.state = null;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', raw => {
    const now = Date.now();
    if (now - ws.since > 1000) { ws.since = now; ws.count = 0; }
    if (++ws.count > PER_SECOND) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'j' && !ws.room) {
      const code = String(m.r || '');
      if (!/^(open|[A-Z0-9]{5})$/.test(code)) return ws.close(1008);
      // a full crew overflows into a second one with the same name
      let key = code, n = 1;
      while (rooms.has(key) && rooms.get(key).size >= CREW_MAX) key = code + '#' + (++n);
      if (!rooms.has(key)) rooms.set(key, new Set());
      ws.key = key; ws.room = rooms.get(key); ws.room.add(ws);
      send(ws, JSON.stringify({ t: 'h', i: ws.id }));
      for (const o of ws.room) if (o !== ws && o.state) send(ws, o.state);
    } else if (m.t === 'p' && ws.room && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) {
      ws.state = JSON.stringify({ t: 'p', i: ws.id, d: m.d });
      others(ws, ws.state);
    }
  });
  ws.on('close', () => {
    if (!ws.room) return;
    ws.room.delete(ws);
    others(ws, JSON.stringify({ t: 'x', i: ws.id }));
    if (!ws.room.size) rooms.delete(ws.key);
  });
});

// drop connections that have silently gone away
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 20000);
server.listen(PORT, () => console.log('Tight Lines is running on port ' + PORT));
