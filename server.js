"use strict";
/*
 * Pen Clash: Last Bench Legends — CLOUD Public Server (for Play Store app)
 * Pure Node.js, ZERO npm dependencies.
 * - Listens on process.env.PORT (cloud hosts assign it) or 7070 locally.
 * - GET /health returns "OK" (cloud health checks + free-tier wake-up pings).
 * - WebSocket (RFC 6455) room relay: clients join a room with
 *   {_join:true, code, peerId}; every other message is relayed verbatim
 *   to all OTHER sockets in the same room.
 * - Quick Match matchmaking: {_qm_join:true, stake, peerId, name} queues
 *   the peer per stake (100/200/500/1000); when two peers wait on the same
 *   stake the server sends each {_qm_matched:true, code, stake, opponent,
 *   host} and the clients join that room themselves via _join.
 *   {_qm_cancel:true, peerId} (or a disconnect) removes a peer from all
 *   queues. QM messages are handled by the server, never relayed.
 * - If an app-game folder sits next to this folder it also serves the game
 *   over HTTP (handy for browser testing); the app itself does not need it.
 */
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const os = require("os");

const PORT = process.env.PORT || 7070;
const GAME_DIR_CANDIDATES = [
  path.join(__dirname, "..", "app-game"),
  path.join(__dirname, "game")
];
const GAME_DIR = GAME_DIR_CANDIDATES.find(p => {
  try { return fs.statSync(path.join(p, "index.html")).isFile(); } catch (e) { return false; }
}) || null;

const MIME = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".woff2": "font/woff2",
  ".woff": "font/woff",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".gif": "image/gif",
  ".svg": "image/svg+xml",
  ".ico": "image/x-icon",
  ".mp3": "audio/mpeg",
  ".wav": "audio/wav",
  ".txt": "text/plain; charset=utf-8"
};

const server = http.createServer((req, res) => {
  try {
    let urlPath = decodeURIComponent((req.url || "/").split("?")[0]);
    if (urlPath === "/health") {
      res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("OK");
      return;
    }
    if (!GAME_DIR) {
      res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Pen Clash Server is running. Players connect by WebSocket.");
      return;
    }
    if (urlPath === "/" || urlPath === "") urlPath = "/index.html";
    const filePath = path.normalize(path.join(GAME_DIR, urlPath));
    if (!filePath.startsWith(GAME_DIR)) {
      res.writeHead(403); res.end("Forbidden"); return;
    }
    fs.stat(filePath, (err, st) => {
      if (err || !st.isFile()) { res.writeHead(404); res.end("Not found"); return; }
      res.writeHead(200, {
        "Content-Type": MIME[path.extname(filePath).toLowerCase()] || "application/octet-stream",
        "Content-Length": st.size,
        "Cache-Control": "no-cache"
      });
      fs.createReadStream(filePath).pipe(res);
    });
  } catch (e) {
    res.writeHead(500); res.end("Server error");
  }
});

/* ---------------- WebSocket (RFC 6455) ---------------- */
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const rooms = new Map(); // code -> Set<socket>

function wsAccept(key) {
  return crypto.createHash("sha1").update(key + WS_GUID).digest("base64");
}

function encodeFrame(payloadStr) {
  const payload = Buffer.from(payloadStr, "utf8");
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  header[0] = 0x81; // FIN + text opcode
  return Buffer.concat([header, payload]);
}

function encodeControl(opcode, payload) {
  const header = Buffer.alloc(2);
  header[0] = 0x80 | opcode;
  header[1] = payload.length;
  return Buffer.concat([header, payload]);
}

function removeFromRoom(sock) {
  if (sock._roomCode && rooms.has(sock._roomCode)) {
    const set = rooms.get(sock._roomCode);
    set.delete(sock);
    console.log(`[room ${sock._roomCode}] peer left (${set.size} in room)`);
    if (set.size === 0) rooms.delete(sock._roomCode);
  }
  sock._roomCode = null;
}

/* ---------------- Quick Match matchmaking ---------------- */
const QM_STAKES = [100, 200, 500, 1000];
const qmQueues = new Map(); // stake -> Array<{sock, peerId, name}> (FIFO)
const QM_CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

function qmRemovePeer(peerId, sock) {
  for (const stake of QM_STAKES) {
    const q = qmQueues.get(stake);
    if (!q) continue;
    const kept = q.filter(e => e.sock !== sock && (!peerId || e.peerId !== peerId));
    if (kept.length !== q.length) {
      qmQueues.set(stake, kept);
      console.log(`[qm] peer ${peerId || "?"} removed from stake ${stake} queue`);
    }
  }
}

function qmSend(sock, obj) {
  if (sock && !sock.destroyed) {
    try { sock.write(encodeFrame(JSON.stringify(obj))); } catch (e) {}
  }
}

function qmTryMatch(stake) {
  const q = (qmQueues.get(stake) || []).filter(e => !e.sock.destroyed);
  qmQueues.set(stake, q);
  while (q.length >= 2) {
    const first = q.shift();
    const second = q.shift();
    let suffix = "";
    for (let i = 0; i < 4; i++) suffix += QM_CODE_CHARS[crypto.randomInt(QM_CODE_CHARS.length)];
    const code = "QM" + suffix;
    qmSend(first.sock, {
      _qm_matched: true, code, stake,
      opponent: { name: second.name, peerId: second.peerId },
      host: true
    });
    qmSend(second.sock, {
      _qm_matched: true, code, stake,
      opponent: { name: first.name, peerId: first.peerId },
      host: false
    });
    console.log(`[qm] matched ${first.peerId} (host) vs ${second.peerId} @ stake ${stake} -> room ${code}`);
  }
}

function handleWsMessage(sock, raw) {
  let msg = null;
  try { msg = JSON.parse(raw); } catch (e) { /* malformed JSON: ignore */ }
  if (msg && msg._join === true && typeof msg.code === "string" && msg.code) {
    removeFromRoom(sock);
    sock._roomCode = msg.code;
    sock._peerId = msg.peerId || "unknown";
    if (!rooms.has(msg.code)) rooms.set(msg.code, new Set());
    rooms.get(msg.code).add(sock);
    console.log(`[room ${msg.code}] peer ${sock._peerId} joined (${rooms.get(msg.code).size} in room)`);
    return;
  }
  if (msg && msg._qm_join === true) {
    const stake = Number(msg.stake);
    const peerId = typeof msg.peerId === "string" ? msg.peerId : "";
    if (peerId && QM_STAKES.includes(stake)) {
      qmRemovePeer(peerId, sock); // re-join replaces any previous queue entry
      sock._qmPeerId = peerId;
      if (!qmQueues.has(stake)) qmQueues.set(stake, []);
      qmQueues.get(stake).push({
        sock, peerId,
        name: typeof msg.name === "string" ? msg.name : ""
      });
      console.log(`[qm] peer ${peerId} queued @ stake ${stake} (${qmQueues.get(stake).length} waiting)`);
      qmTryMatch(stake);
    }
    return; // invalid stakes are ignored; QM messages are never relayed
  }
  if (msg && msg._qm_cancel === true) {
    const peerId = typeof msg.peerId === "string" ? msg.peerId : (sock._qmPeerId || "");
    qmRemovePeer(peerId, sock);
    return;
  }
  // Relay verbatim to all OTHER sockets in the same room
  if (sock._roomCode && rooms.has(sock._roomCode)) {
    const frame = encodeFrame(raw);
    for (const other of rooms.get(sock._roomCode)) {
      if (other !== sock && !other.destroyed) {
        try { other.write(frame); } catch (e) {}
      }
    }
  }
}

server.on("upgrade", (req, socket, head) => {
  const key = req.headers["sec-websocket-key"];
  if (!key) { socket.destroy(); return; }
  const accept = wsAccept(key);
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\n" +
    "Connection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: " + accept + "\r\n" +
    "\r\n"
  );
  socket.setNoDelay(true);

  let buffer = Buffer.alloc(0);
  let fragParts = [];

  socket.on("data", chunk => {
    buffer = Buffer.concat([buffer, chunk]);
    while (true) {
      if (buffer.length < 2) return;
      const b0 = buffer[0], b1 = buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buffer.length < 4) return;
        len = buffer.readUInt16BE(2); offset = 4;
      } else if (len === 127) {
        if (buffer.length < 10) return;
        len = Number(buffer.readBigUInt64BE(2)); offset = 10;
      }
      const maskLen = masked ? 4 : 0;
      if (buffer.length < offset + maskLen + len) return; // wait for more
      let payload = buffer.slice(offset + maskLen, offset + maskLen + len);
      if (masked) {
        const mask = buffer.slice(offset, offset + 4);
        const un = Buffer.alloc(payload.length);
        for (let i = 0; i < payload.length; i++) un[i] = payload[i] ^ mask[i % 4];
        payload = un;
      }
      buffer = buffer.slice(offset + maskLen + len);

      if (opcode === 0x8) { // close
        try { socket.write(encodeControl(0x8, Buffer.alloc(0))); } catch (e) {}
        socket.end();
        return;
      } else if (opcode === 0x9) { // ping -> pong
        try { socket.write(encodeControl(0xA, payload)); } catch (e) {}
      } else if (opcode === 0xA) { // pong: ignore
      } else if (opcode === 0x1 || opcode === 0x2 || opcode === 0x0) {
        fragParts.push(payload);
        if (fin) {
          const full = Buffer.concat(fragParts).toString("utf8");
          fragParts = [];
          handleWsMessage(socket, full);
        }
      }
    }
  });

  const cleanup = () => {
    removeFromRoom(socket);
    qmRemovePeer(socket._qmPeerId || "", socket);
  };
  socket.on("close", cleanup);
  socket.on("error", cleanup);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("==================================================");
  console.log("  PEN CLASH — Cloud Server is RUNNING");
  console.log("==================================================");
  console.log(`  Port       : ${PORT}`);
  console.log(`  Health     : http://localhost:${PORT}/health`);
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name] || []) {
      if (net.family === "IPv4" && !net.internal) {
        console.log(`  Network    : http://${net.address}:${PORT}`);
      }
    }
  }
  console.log("  Keep this window open while playing. Close it to stop.");
});

// --- Self-ping: keep the free server awake during play hours (07:00–02:00 IST, 19 hrs) ---
const SELF_URL = process.env.RENDER_EXTERNAL_URL || "https://bench-sanda-server.onrender.com";
setInterval(() => {
  try {
    const now = new Date(new Date().toLocaleString("en-US", { timeZone: "Asia/Kolkata" }));
    const h = now.getHours();
    if (h >= 7 || h < 2) {
      require("https").get(SELF_URL + "/health", (res) => { res.resume(); }).on("error", () => {});
    }
  } catch (e) { /* ignore */ }
}, 10 * 60 * 1000);
