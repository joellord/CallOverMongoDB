require("dotenv").config();
const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const { MongoClient, Binary } = require("mongodb");
const { v4: uuidv4 } = require("uuid");
const path = require("path");

const PORT = process.env.PORT || 3000;
const MONGODB_URI = process.env.MONGODB_URI || "mongodb://localhost:27017";
const DB_NAME = process.env.DB_NAME || "calloverdb";
const CHUNK_TTL_SECONDS = 60; // auto-delete chunks after 60s

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Track rooms: roomId -> Set<{ ws, participantId }>
const rooms = new Map();

let db;
let chunksCollection;

async function initDB() {
  const client = new MongoClient(MONGODB_URI);
  await client.connect();
  console.log("Connected to MongoDB");

  db = client.db(DB_NAME);
  chunksCollection = db.collection("chunks");

  // TTL index: auto-expire chunks after CHUNK_TTL_SECONDS
  await chunksCollection.createIndex(
    { createdAt: 1 },
    { expireAfterSeconds: CHUNK_TTL_SECONDS }
  );

  // Index for efficient room+participant queries
  await chunksCollection.createIndex({ roomId: 1, participantId: 1, chunkIndex: 1 });

  // Start watching for new chunks via Change Streams
  watchChanges();

  return client;
}

function watchChanges() {
  const pipeline = [{ $match: { operationType: "insert" } }];
  const changeStream = chunksCollection.watch(pipeline, { fullDocument: "updateLookup" });

  changeStream.on("change", (change) => {
    const doc = change.fullDocument;
    if (!doc) return;

    const { roomId, participantId, chunkIndex, data, mimeType } = doc;
    const room = rooms.get(roomId);
    if (!room) return;

    // Broadcast chunk to everyone in the room EXCEPT the sender
    for (const member of room) {
      if (member.participantId === participantId) continue;
      if (member.ws.readyState !== 1) continue; // WebSocket.OPEN

      member.ws.send(
        JSON.stringify({
          type: "chunk",
          participantId,
          chunkIndex,
          mimeType,
          data: data.buffer.toString("base64"),
        })
      );
    }
  });

  changeStream.on("error", (err) => {
    console.error("Change stream error:", err);
    setTimeout(watchChanges, 1000);
  });

  console.log("Change stream active — watching for new chunks");
}

// Serve static files from /public
app.use("/public", express.static(path.join(__dirname, "public")));

// Any non-API route serves the room page
app.get("/:roomId", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

// Root redirects to a new random room
app.get("/", (req, res) => {
  const roomId = uuidv4().slice(0, 8);
  res.redirect(`/${roomId}`);
});

// WebSocket handling
wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const parts = url.pathname.split("/").filter(Boolean);
  if (parts[0] !== "ws" || !parts[1]) {
    ws.close(4000, "Invalid path. Use /ws/<roomId>");
    return;
  }

  const roomId = parts[1];
  const participantId = uuidv4();

  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Set());
  }
  const room = rooms.get(roomId);
  const member = { ws, participantId };

  // Tell existing peers to restart their recorder so the new joiner
  // will receive a fresh init segment (chunk 0) through the change stream.
  for (const m of room) {
    if (m.ws.readyState !== 1) continue;
    m.ws.send(JSON.stringify({ type: "restart-stream" }));
  }

  // Add to room
  room.add(member);
  console.log(`[${roomId}] Participant ${participantId} joined (${room.size} in room)`);

  // Tell the client their participant ID and who's already here
  const existingPeers = [];
  for (const m of room) {
    if (m.participantId !== participantId) {
      existingPeers.push(m.participantId);
    }
  }
  ws.send(JSON.stringify({ type: "welcome", participantId, roomId, existingPeers }));

  // Notify others that someone joined
  for (const m of room) {
    if (m.participantId === participantId) continue;
    if (m.ws.readyState !== 1) continue;
    m.ws.send(JSON.stringify({ type: "peer-joined", participantId }));
  }

  ws.on("message", async (raw) => {
    try {
      const msg = JSON.parse(raw);

      if (msg.type === "chunk") {
        const buffer = Buffer.from(msg.data, "base64");

        await chunksCollection.insertOne({
          roomId,
          participantId,
          chunkIndex: msg.chunkIndex,
          mimeType: msg.mimeType,
          data: new Binary(buffer),
          createdAt: new Date(),
        });
      }
    } catch (err) {
      console.error("Error handling message:", err.message);
    }
  });

  ws.on("close", () => {
    room.delete(member);
    console.log(`[${roomId}] Participant ${participantId} left (${room.size} in room)`);

    for (const m of room) {
      if (m.ws.readyState !== 1) continue;
      m.ws.send(JSON.stringify({ type: "peer-left", participantId }));
    }

    if (room.size === 0) {
      rooms.delete(roomId);
    }
  });
});

// Start
initDB()
  .then(() => {
    server.listen(PORT, () => {
      console.log(`CallOverDB running on http://localhost:${PORT}`);
    });
  })
  .catch((err) => {
    console.error("Failed to connect to MongoDB:", err);
    process.exit(1);
  });
