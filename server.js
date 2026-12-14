const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PASSWORD = process.env.ROOM_PASSWORD || 'change-me';
const HISTORY_FILE = path.join(__dirname, 'history.json');
const MAX_HISTORY = 100; // לכל חדר

let rooms = {};
try { rooms = JSON.parse(fs.readFileSync(HISTORY_FILE, 'utf8')); } catch {}
const save = () => fs.writeFile(HISTORY_FILE, JSON.stringify(rooms), () => {});

const server = http.createServer((req, res) => {
  if (req.url !== '/') { res.writeHead(404); return res.end(); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, 'public', 'index.html')).pipe(res);
});

const wss = new WebSocketServer({ server, maxPayload: 800 * 1024 });
const clean = (s, n) => String(s || '').slice(0, n);
const inRoom = (room) => [...wss.clients].filter((c) => c.room === room && c.readyState === 1);
const broadcast = (room, obj) => { const d = JSON.stringify(obj); inRoom(room).forEach((c) => c.send(d)); };
const sendOnline = (room) => broadcast(room, { type: 'online', names: inRoom(room).map((c) => c.name) });

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }

    if (!ws.room) {
      if (m.type === 'join' && m.password === PASSWORD) {
        ws.name = clean(m.name, 20).trim() || 'אורח';
        ws.room = clean(m.room, 30).trim().toLowerCase() || 'כללי';
        ws.send(JSON.stringify({ type: 'history', messages: rooms[ws.room] || [] }));
        sendOnline(ws.room);
      } else ws.send(JSON.stringify({ type: 'denied' }));
      return;
    }

    if (m.type === 'msg') {
      const text = clean(m.text, 1000).trim();
      const img = typeof m.img === 'string' && m.img.startsWith('data:image/jpeg;base64,') && m.img.length < 700000 ? m.img : null;
      if (!text && !img) return;
      const msg = { id: Date.now() + Math.random(), name: ws.name, text, img, ts: Date.now() };
      const h = (rooms[ws.room] = rooms[ws.room] || []);
      h.push(msg);
      if (h.length > MAX_HISTORY) h.shift();
      save();
      broadcast(ws.room, { type: 'msg', msg });
    } else if (m.type === 'typing') {
      inRoom(ws.room).forEach((c) => c !== ws && c.send(JSON.stringify({ type: 'typing', name: ws.name })));
    }
  });
  ws.on('close', () => ws.room && sendOnline(ws.room));
});

setInterval(() => wss.clients.forEach((c) => c.ping()), 30000);
server.listen(PORT, () => console.log('Chat running on port ' + PORT));
