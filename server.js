const http = require("http");
const fs = require("fs");
const path = require("path");
const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const rooms = new Map();

function getRoom(code) {
  if (!rooms.has(code)) rooms.set(code, { peers: new Map(), streams: new Set() });
  return rooms.get(code);
}
function snapshot(room) {
  return JSON.stringify([...room.peers.entries()].map(([id, p]) => ({ id, p })));
}
function broadcast(room) {
  const payload = `data: ${snapshot(room)}\n\n`;
  for (const stream of room.streams) {
    try { stream.write(payload); } catch (_) {}
  }
}
function cors(res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
}
const mime = {
  ".html":"text/html; charset=utf-8", ".jpg":"image/jpeg", ".jpeg":"image/jpeg",
  ".png":"image/png", ".css":"text/css; charset=utf-8", ".js":"text/javascript; charset=utf-8",
  ".txt":"text/plain; charset=utf-8", ".json":"application/json"
};

const server = http.createServer((req, res) => {
  cors(res);
  if (req.method === "OPTIONS") { res.writeHead(204); return res.end(); }
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);

  if (url.pathname === "/events" && req.method === "GET") {
    const roomCode = (url.searchParams.get("room") || "").slice(0, 60);
    const id = (url.searchParams.get("id") || "").slice(0, 90);
    if (!roomCode || !id) { res.writeHead(400); return res.end("room and id required"); }
    const room = getRoom(roomCode);
    res.writeHead(200, {
      "Content-Type":"text/event-stream; charset=utf-8",
      "Cache-Control":"no-cache, no-transform",
      "Connection":"keep-alive",
      "X-Accel-Buffering":"no"
    });
    res.write("retry: 2000\n\n");
    room.streams.add(res);
    room.peers.set(id, room.peers.get(id) || {});
    res.write(`data: ${snapshot(room)}\n\n`);
    broadcast(room);
    const heartbeat = setInterval(() => { try { res.write(": ping\n\n"); } catch (_) {} }, 20000);
    req.on("close", () => {
      clearInterval(heartbeat);
      room.streams.delete(res);
      room.peers.delete(id);
      broadcast(room);
      if (!room.peers.size && !room.streams.size) rooms.delete(roomCode);
    });
    return;
  }

  if (url.pathname === "/p" && req.method === "POST") {
    let body = "";
    req.on("data", chunk => {
      body += chunk;
      if (body.length > 100000) req.destroy();
    });
    req.on("end", () => {
      try {
        const msg = JSON.parse(body || "{}");
        const roomCode = String(msg.room || "").slice(0, 60);
        const id = String(msg.id || "").slice(0, 90);
        if (!roomCode || !id || !msg.p || typeof msg.p !== "object") {
          res.writeHead(400); return res.end("invalid payload");
        }
        const room = getRoom(roomCode);
        room.peers.set(id, msg.p);
        broadcast(room);
        res.writeHead(204); res.end();
      } catch (_) { res.writeHead(400); res.end("invalid JSON"); }
    });
    return;
  }

  let pathname;
  try { pathname = decodeURIComponent(url.pathname); }
  catch (_) { res.writeHead(400); return res.end("bad path"); }
  if (pathname === "/") pathname = "/index.html";
  const file = path.resolve(ROOT, "." + pathname);
  if (!file.startsWith(ROOT + path.sep)) { res.writeHead(403); return res.end("Forbidden"); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end("Not found"); }
    res.writeHead(200, { "Content-Type":mime[path.extname(file)] || "application/octet-stream", "X-Content-Type-Options":"nosniff" });
    res.end(data);
  });
});
server.listen(PORT, "0.0.0.0", () => console.log(`OPEN KEY STUDIO running on port ${PORT}`));
