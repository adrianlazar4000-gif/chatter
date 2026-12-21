const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_MSGS = 100;
const indexPath = path.join(__dirname, 'index.html');
const logoPath = path.join(__dirname, 'logo.png');

const ROOMS = [
  'România / General',
  'Alba', 'Arad', 'Argeș', 'Bacău', 'Bihor', 'Bistrița-Năsăud', 'Botoșani', 'Brașov',
  'Brăila', 'București', 'Buzău', 'Caraș-Severin', 'Călărași', 'Cluj', 'Constanța', 'Covasna',
  'Dâmbovița', 'Dolj', 'Galați', 'Giurgiu', 'Gorj', 'Harghita', 'Hunedoara', 'Ialomița',
  'Iași', 'Ilfov', 'Maramureș', 'Mehedinți', 'Mureș', 'Neamț', 'Olt', 'Prahova',
  'Satu Mare', 'Sălaj', 'Sibiu', 'Suceava', 'Teleorman', 'Timiș', 'Tulcea', 'Vaslui',
  'Vâlcea', 'Vrancea'
];

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url.startsWith('/?')) {
    fs.readFile(indexPath, (err, data) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Eroare la citirea index.html');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(data);
    });
    return;
  }
  if (
    req.url === '/favicon.ico' ||
    req.url === '/logo.png' ||
    req.url.startsWith('/logo.png?')
  ) {
    fs.readFile(logoPath, (err, data) => {
      if (err) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Logo not found');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'image/png' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

const wss = new WebSocketServer({ server });

const clients = new Map();
const roomMsgs = new Map();

function getRoomsSummary() {
  const counts = {};
  for (const r of ROOMS) counts[r] = 0;

  let total = 0;
  for (const c of clients.values()) {
    if (c.room) {
      total += 1;
      counts[c.room] = (counts[c.room] || 0) + 1;
    }
  }
  return { total, counts };
}

function broadcastRoomsSummary(targetWs = null) {
  const { total, counts } = getRoomsSummary();
  const payload = JSON.stringify({ t: 'rooms', total, counts });
  if (targetWs) {
    if (targetWs.readyState === 1) targetWs.send(payload);
    return;
  }
  for (const c of clients.values()) {
    if (c.ws.readyState === 1) c.ws.send(payload);
  }
}

function broadcastRoomUsers(room) {
  if (!room) return;
  const users = [...clients.values()]
    .filter((c) => c.room === room)
    .map((c) => c.me);
  const payload = JSON.stringify({ t: 'users', room, users });
  for (const c of clients.values()) {
    if (c.room === room && c.ws.readyState === 1) {
      c.ws.send(payload);
    }
  }
}

wss.on('connection', (ws) => {
  const id = Math.random().toString(36).slice(2) + Date.now().toString(36);
  clients.set(id, { ws, me: '', room: '' });
  broadcastRoomsSummary(ws);

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }
    const client = clients.get(id);
    if (!client || !data) return;

    if (data.t === 'join' && data.room) {
      const prevRoom = client.room;
      client.me = String(data.me || 'Anonim').slice(0, 24);
      client.room = ROOMS.includes(String(data.room)) ? String(data.room) : ROOMS[0];
      if (prevRoom && prevRoom !== client.room) broadcastRoomUsers(prevRoom);
      broadcastRoomUsers(client.room);
      broadcastRoomsSummary();

      const history = roomMsgs.get(client.room) || [];
      ws.send(JSON.stringify({ t: 'history', room: client.room, msgs: history }));
      return;
    }

    if (data.t === 'leave') {
      const prevRoom = client.room;
      client.room = '';
      if (prevRoom) broadcastRoomUsers(prevRoom);
      broadcastRoomsSummary();
      return;
    }

    if (data.t === 'msg' && client.room && typeof data.text === 'string') {
      const text = data.text.trim().slice(0, 500);
      if (!text) return;
      const msg = {
        user: client.me || 'Anonim',
        text,
        time: new Date().toLocaleTimeString('ro-RO', { hour: '2-digit', minute: '2-digit' })
      };
      const list = roomMsgs.get(client.room) || [];
      list.push(msg);
      if (list.length > MAX_MSGS) list.splice(0, list.length - MAX_MSGS);
      roomMsgs.set(client.room, list);

      const payload = JSON.stringify({ t: 'msg', room: client.room, ...msg });
      for (const c of clients.values()) {
        if (c.room === client.room && c.ws.readyState === 1) {
          c.ws.send(payload);
        }
      }
    }
  });

  ws.on('close', () => {
    const client = clients.get(id);
    const prevRoom = client ? client.room : '';
    clients.delete(id);
    if (prevRoom) broadcastRoomUsers(prevRoom);
    broadcastRoomsSummary();
  });
});

server.listen(PORT, () => {
  console.log(`Chatter rulează pe portul ${PORT}`);
});