const http = require("http");
const { WebSocketServer } = require("ws");

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("AR Arena relay OK");
});
const wss = new WebSocketServer({ server });
const rooms = new Map(); // code -> Set<ws>
let nextId = 1;

function broadcast(code, obj, except) {
  const set = rooms.get(code);
  if (!set) return;
  const s = JSON.stringify(obj);
  for (const c of set) if (c !== except && c.readyState === 1) c.send(s);
}
function sendPeers(code) {
  const set = rooms.get(code);
  if (!set) return;
  const peers = [...set].map(c => ({ id: c.pid, presence: c.presence || {} }));
  broadcast(code, { t: "peers", peers });
}

wss.on("connection", (ws) => {
  ws.pid = "p" + nextId++;
  ws.code = null;
  ws.presence = {};
  ws.alive = true;
  ws.on("pong", () => (ws.alive = true));
  ws.send(JSON.stringify({ t: "hello", id: ws.pid }));

  ws.on("message", (raw) => {
    if (raw.length > 2000) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === "join") {
      const code = String(m.code || "lobby").toLowerCase().replace(/[^a-z0-9_-]/g, "").slice(0, 16) || "lobby";
      ws.code = code;
      if (!rooms.has(code)) rooms.set(code, new Set());
      rooms.get(code).add(ws);
      sendPeers(code);
    } else if (m.t === "presence" && ws.code) {
      const p = m.p || {};
      ws.presence = {
        name: String(p.name || "Player").slice(0, 12),
        kills: Math.max(0, Math.min(9999, +p.kills || 0)),
        round: +p.round || 0,
      };
      sendPeers(ws.code);
    } else if (m.t === "kill" && ws.code) {
      broadcast(ws.code, { t: "kill", id: +m.id, n: String(m.n || "").slice(0, 12), from: ws.pid }, ws);
    }
  });

  ws.on("close", () => {
    const code = ws.code;
    if (code && rooms.has(code)) {
      rooms.get(code).delete(ws);
      if (rooms.get(code).size === 0) rooms.delete(code);
      else sendPeers(code);
    }
  });
});

// drop dead connections
setInterval(() => {
  for (const c of wss.clients) {
    if (!c.alive) { c.terminate(); continue; }
    c.alive = false; c.ping();
  }
}, 30000);

server.listen(process.env.PORT || 3000, () => console.log("relay up"));
