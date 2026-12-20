const http = require("http");
const { WebSocketServer } = require("ws");

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("AR Arena relay OK");
});
const wss = new WebSocketServer({ server });
const rooms = new Map(); // code -> Set<ws>
const meta = new Map();  // code -> { mode, anchor }
let nextId = 1;

const send = (c, o) => { if (c && c.readyState === 1) c.send(JSON.stringify(o)); };
function broadcast(code, obj, except) {
  const set = rooms.get(code);
  if (!set) return;
  for (const c of set) if (c !== except) send(c, obj);
}
function sendPeers(code) {
  const set = rooms.get(code);
  if (!set) return;
  broadcast(code, { t: "peers", peers: [...set].map(c => ({ id: c.pid, presence: c.presence || {} })) });
}
function findPeer(code, pid) {
  const set = rooms.get(code);
  if (!set) return null;
  for (const c of set) if (c.pid === pid) return c;
  return null;
}
const nm = (c) => String((c.presence && c.presence.name) || "Player").slice(0, 12);

wss.on("connection", (ws) => {
  ws.pid = "p" + nextId++;
  ws.code = null;
  ws.presence = {};
  ws.alive = true;
  ws.lastHit = 0;
  ws.on("pong", () => (ws.alive = true));
  send(ws, { t: "hello", id: ws.pid });

  ws.on("message", (raw) => {
    if (raw.length > 2000) return;
    let m; try { m = JSON.parse(raw); } catch { return; }

    if (m.t === "join") {
      const code = String(m.code || "lobby").toLowerCase().replace(/[^a-z0-9_-]/g, "").slice(0, 16) || "lobby";
      ws.code = code;
      if (!rooms.has(code)) {
        rooms.set(code, new Set());
        meta.set(code, { mode: ["ffa", "drone", "alien"].includes(m.mode) ? m.mode : "drone", anchor: null });
      }
      rooms.get(code).add(ws);
      send(ws, { t: "room", ...meta.get(code) });
      sendPeers(code);

    } else if (m.t === "loc" && ws.code) {          // first GPS fix in the room becomes the shared map center
      const mt = meta.get(ws.code), la = +m.lat, lo = +m.lon;
      if (mt && !mt.anchor && Number.isFinite(la) && Number.isFinite(lo) && Math.abs(la) <= 90 && Math.abs(lo) <= 180) {
        mt.anchor = { lat: la, lon: lo };
        broadcast(ws.code, { t: "room", ...mt });
      }

    } else if (m.t === "edmg" && ws.code) {
      broadcast(ws.code, { t: "edmg", id: +m.id, d: Math.max(1, Math.min(400, +m.d || 0)) }, ws);

    } else if (m.t === "presence" && ws.code) {
      const p = m.p || {};
      ws.presence = {
        name: String(p.name || "Player").slice(0, 12),
        kills: Math.max(0, Math.min(99999, +p.kills || 0)),
        round: +p.round || 0,
      };
      sendPeers(ws.code);

    } else if (m.t === "kill" && ws.code) {
      broadcast(ws.code, { t: "kill", id: +m.id, n: String(m.n || "").slice(0, 12), ty: m.ty === "alien" ? "alien" : "drone", from: ws.pid }, ws);

    } else if (m.t === "hit" && ws.code) {
      const now = Date.now();
      if (now - ws.lastHit < 50) return;          // rate limit
      ws.lastHit = now;
      const target = findPeer(ws.code, m.to);
      if (target && target !== ws) {
        send(target, { t: "hit", from: ws.pid, fn: nm(ws), dmg: Math.max(1, Math.min(400, +m.dmg || 50)) });
      }

    } else if (m.t === "frag" && ws.code) {        // sent by the player who just got downed
      const shooter = findPeer(ws.code, m.by);
      if (shooter && shooter !== ws) {
        send(shooter, { t: "frag", vn: nm(ws) });
        broadcast(ws.code, { t: "feed", txt: nm(shooter) + " downed " + nm(ws) }, shooter);
      }
    }
  });

  ws.on("close", () => {
    const code = ws.code;
    if (code && rooms.has(code)) {
      rooms.get(code).delete(ws);
      if (rooms.get(code).size === 0) { rooms.delete(code); meta.delete(code); }
      else sendPeers(code);
    }
  });
});

setInterval(() => {
  for (const c of wss.clients) {
    if (!c.alive) { c.terminate(); continue; }
    c.alive = false; c.ping();
  }
}, 30000);

server.listen(process.env.PORT || 3000, () => console.log("relay up"));
