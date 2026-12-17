const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type",
  "Cache-Control": "no-store"
};

const LIMITS = {
  maxBodyBytes: 4096,
  maxWebSocketBytes: 2048,
  maxMessageLength: 500,
  maxUsernameLength: 24,
  maxJobIdLength: 64,
  httpRequestsPerIp: 40,
  websocketConnectsPerIp: 10,
  messagesPerIp: 30,
  messagesPerUsername: 8,
  messagesPerConnection: 5,
  messagesPerRoom: 300,
  maxConnectionsPerIp: 5
};

function json(data, status = 200, extraHeaders = {}) {
  return Response.json(data, {
    status,
    headers: { ...CORS_HEADERS, ...extraHeaders }
  });
}

function validUsername(value) {
  return typeof value === "string" && /^[a-zA-Z0-9_]{1,24}$/.test(value);
}

function validJobId(value) {
  return typeof value === "string" && /^[a-zA-Z0-9_-]{1,64}$/.test(value);
}

async function hashIp(ip) {
  const bytes = new TextEncoder().encode(ip || "unknown");
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest), b => b.toString(16).padStart(2, "0")).join("");
}

function getIp(request) {
  // Cloudflare supplies this header at its edge. Never trust a client-supplied X-Forwarded-For.
  return request.headers.get("CF-Connecting-IP") || "unknown";
}

export class ChatRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.sql = ctx.storage.sql;
    this.operationCount = 0;

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT NOT NULL,
        message TEXT NOT NULL,
        recipient TEXT,
        is_private INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL
      )
    `);

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS rate_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS rate_buckets (
        scope TEXT NOT NULL,
        bucket_key TEXT NOT NULL,
        bucket_start INTEGER NOT NULL,
        hits INTEGER NOT NULL,
        PRIMARY KEY (scope, bucket_key, bucket_start)
      )
    `);

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS connections (
        connection_id TEXT PRIMARY KEY,
        ip_hash TEXT NOT NULL,
        username TEXT NOT NULL,
        connected_at INTEGER NOT NULL
      )
    `);

    this.sql.exec(`CREATE INDEX IF NOT EXISTS messages_created ON messages(created_at)`);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS connections_ip ON connections(ip_hash)`);
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      return this.connectWebSocket(request, url);
    }

    const ipHash = await hashIp(getIp(request));
    if (!(await this.takeLimit("http", ipHash, LIMITS.httpRequestsPerIp, 10000))) {
      return json({ error: "Too many requests. Try again shortly." }, 429, { "Retry-After": "10" });
    }

    if (url.pathname === "/send" && request.method === "POST") {
      return this.sendHTTP(request, ipHash);
    }

    if (url.pathname === "/messages" && request.method === "GET") {
      if (!(await this.takeLimit("history", ipHash, 20, 10000))) {
        return json({ error: "Too many history requests" }, 429, { "Retry-After": "10" });
      }
      const username = url.searchParams.get("username") || "";
      if (!validUsername(username)) return json({ error: "Valid username required" }, 400);
      // Anonymous usernames are not authenticated. Never expose old private-message history.
      return json({ success: true, messages: this.getPublicHistory() });
    }

    return json({ error: "Route not found" }, 404);
  }

  async takeLimit(scope, key, limit, windowMs) {
    const now = Date.now();
    const bucketStart = Math.floor(now / windowMs) * windowMs;
    const row = this.sql.exec(
      "SELECT hits FROM rate_buckets WHERE scope = ? AND bucket_key = ? AND bucket_start = ?",
      scope, key, bucketStart
    ).toArray()[0];

    if ((row?.hits || 0) >= limit) return false;

    this.sql.exec(`
      INSERT INTO rate_buckets (scope, bucket_key, bucket_start, hits)
      VALUES (?, ?, ?, 1)
      ON CONFLICT(scope, bucket_key, bucket_start)
      DO UPDATE SET hits = hits + 1
    `, scope, key, bucketStart);

    this.operationCount++;
    if (this.operationCount % 100 === 0) {
      this.sql.exec("DELETE FROM rate_buckets WHERE bucket_start < ?", now - 120000);
      this.sql.exec("DELETE FROM rate_events WHERE created_at < ?", now - 120000);
    }
    return true;
  }

  async connectWebSocket(request, url) {
    if (request.method !== "GET" || request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return json({ error: "WebSocket upgrade required" }, 426);
    }

    const username = url.searchParams.get("username") || "";
    if (!validUsername(username)) return json({ error: "Invalid username" }, 400);

    const ipHash = await hashIp(getIp(request));
    if (!(await this.takeLimit("ws-connect", ipHash, LIMITS.websocketConnectsPerIp, 60000))) {
      return json({ error: "Too many connection attempts" }, 429, { "Retry-After": "60" });
    }

    const active = this.sql.exec(
      "SELECT COUNT(*) AS total FROM connections WHERE ip_hash = ?",
      ipHash
    ).toArray()[0].total;
    if (active >= LIMITS.maxConnectionsPerIp) {
      return json({ error: "Connection limit reached" }, 429);
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    const connectionId = crypto.randomUUID();

    this.sql.exec(
      "INSERT INTO connections (connection_id, ip_hash, username, connected_at) VALUES (?, ?, ?, ?)",
      connectionId, ipHash, username, Date.now()
    );

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ username, ipHash, connectionId });

    // Only public history is safe until account identity is verified.
    server.send(JSON.stringify({ type: "history", messages: this.getPublicHistory() }));

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, rawMessage) {
    let raw;
    if (typeof rawMessage === "string") raw = rawMessage;
    else if (rawMessage instanceof ArrayBuffer) raw = new TextDecoder().decode(rawMessage);
    else if (ArrayBuffer.isView(rawMessage)) raw = new TextDecoder().decode(rawMessage);
    else {
      this.sendSocketError(ws, "Unsupported message format");
      return;
    }

    if (new TextEncoder().encode(raw).length > LIMITS.maxWebSocketBytes) {
      this.sendSocketError(ws, "Message payload too large");
      try { ws.close(1009, "Payload too large"); } catch {}
      return;
    }

    let data;
    try { data = JSON.parse(raw); }
    catch { this.sendSocketError(ws, "Invalid JSON"); return; }

    if (!data || typeof data !== "object" || Array.isArray(data) || data.type !== "send") {
      this.sendSocketError(ws, "Invalid packet");
      return;
    }

    const keys = Object.keys(data);
    if (keys.some(k => !["type", "message", "recipient"].includes(k))) {
      this.sendSocketError(ws, "Unexpected packet fields");
      return;
    }

    const attachment = ws.deserializeAttachment();
    if (!attachment?.username || !attachment?.ipHash || !attachment?.connectionId) {
      this.sendSocketError(ws, "Invalid connection");
      try { ws.close(1008, "Invalid connection"); } catch {}
      return;
    }

    const result = await this.createMessage({
      username: attachment.username,
      message: data.message,
      recipient: data.recipient || "",
      ipHash: attachment.ipHash,
      connectionId: attachment.connectionId
    });

    if (!result.success) {
      this.sendSocketError(ws, result.error);
      return;
    }

    this.broadcast(result.message);
  }

  sendSocketError(ws, error) {
    try { ws.send(JSON.stringify({ type: "error", error })); } catch {}
  }

  async createMessage({ username, message, recipient = "", ipHash, connectionId = "http" }) {
    if (!validUsername(username)) return { success: false, error: "Invalid username" };
    if (typeof message !== "string") return { success: false, error: "Message must be text" };

    const cleanMessage = message.trim();
    if (!cleanMessage || cleanMessage.length > LIMITS.maxMessageLength) {
      return { success: false, error: `Message must be 1-${LIMITS.maxMessageLength} characters` };
    }
    if (/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/.test(cleanMessage)) {
      return { success: false, error: "Message contains invalid characters" };
    }

    // Private messages are disabled until sender and recipient identities can be verified.
    if (recipient) return { success: false, error: "Private messages require verified accounts and are temporarily disabled" };

    if (!ipHash) ipHash = "http-unknown";
    if (!(await this.takeLimit("message-ip", ipHash, LIMITS.messagesPerIp, 10000))) {
      return { success: false, error: "IP message rate limit exceeded" };
    }
    if (!(await this.takeLimit("message-user", username.toLowerCase(), LIMITS.messagesPerUsername, 10000))) {
      return { success: false, error: "Username message rate limit exceeded" };
    }
    if (connectionId !== "http" && !(await this.takeLimit("message-connection", connectionId, LIMITS.messagesPerConnection, 10000))) {
      return { success: false, error: "Connection message rate limit exceeded" };
    }
    if (!(await this.takeLimit("message-room", "all", LIMITS.messagesPerRoom, 10000))) {
      return { success: false, error: "Chat room is busy. Try again shortly." };
    }

    const now = Date.now();
    const result = this.sql.exec(
      `INSERT INTO messages (username, message, recipient, is_private, created_at)
       VALUES (?, ?, NULL, 0, ?) RETURNING id`,
      username, cleanMessage, now
    ).toArray()[0];

    this.sql.exec(`
      DELETE FROM messages
      WHERE id NOT IN (SELECT id FROM messages ORDER BY id DESC LIMIT 1000)
    `);

    return {
      success: true,
      message: {
        id: result.id,
        username,
        message: cleanMessage,
        recipient: null,
        private: false,
        timestamp: now
      }
    };
  }

  async sendHTTP(request, ipHash) {
    const length = Number(request.headers.get("Content-Length") || 0);
    if (length > LIMITS.maxBodyBytes) return json({ error: "Request body too large" }, 413);

    let raw;
    try { raw = await request.text(); }
    catch { return json({ error: "Unable to read request body" }, 400); }
    if (new TextEncoder().encode(raw).length > LIMITS.maxBodyBytes) {
      return json({ error: "Request body too large" }, 413);
    }

    let data;
    try { data = JSON.parse(raw); }
    catch { return json({ error: "Invalid JSON" }, 400); }
    if (!data || typeof data !== "object" || Array.isArray(data)) {
      return json({ error: "Invalid request" }, 400);
    }

    const allowed = ["username", "message", "recipient", "jobId"];
    if (Object.keys(data).some(k => !allowed.includes(k))) {
      return json({ error: "Unexpected request fields" }, 400);
    }

    const result = await this.createMessage({
      username: data.username,
      message: data.message,
      recipient: data.recipient || "",
      ipHash,
      connectionId: "http"
    });
    if (!result.success) return json({ error: result.error }, 429);

    this.broadcast(result.message);
    return json({ success: true, id: result.message.id, private: false });
  }

  broadcast(message) {
    const payload = JSON.stringify({ type: "message", message });
    for (const ws of this.ctx.getWebSockets()) {
      try { ws.send(payload); }
      catch { /* Closed sockets are cleaned up by the platform. */ }
    }
  }

  getPublicHistory() {
    return this.sql.exec(
      `SELECT id, username, message, created_at
       FROM messages WHERE is_private = 0
       ORDER BY id DESC LIMIT 1000`
    ).toArray().reverse().map(m => ({
      id: m.id,
      username: m.username,
      message: m.message,
      recipient: null,
      private: false,
      timestamp: m.created_at
    }));
  }

  webSocketClose(ws) {
    try {
      const attachment = ws.deserializeAttachment();
      if (attachment?.connectionId) {
        this.sql.exec("DELETE FROM connections WHERE connection_id = ?", attachment.connectionId);
      }
    } catch {}
  }

  webSocketError(ws) {
    this.webSocketClose(ws);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    if (url.pathname === "/health" && request.method === "GET") {
      return json({
        status: "online",
        project: "Nothing Panel",
        database: "SQLite Durable Objects",
        websocket: true,
        security: "enabled"
      });
    }

    let jobId;
    if (url.pathname === "/ws" && request.method === "GET") {
      jobId = url.searchParams.get("jobId") || "";
    } else if (url.pathname === "/send" && request.method === "POST") {
      const length = Number(request.headers.get("Content-Length") || 0);
      if (length > LIMITS.maxBodyBytes) return json({ error: "Request body too large" }, 413);
      let raw;
      try { raw = await request.clone().text(); }
      catch { return json({ error: "Invalid request body" }, 400); }
      if (new TextEncoder().encode(raw).length > LIMITS.maxBodyBytes) {
        return json({ error: "Request body too large" }, 413);
      }
      let data;
      try { data = JSON.parse(raw); }
      catch { return json({ error: "Invalid JSON" }, 400); }
      jobId = data?.jobId || "";
    } else if (url.pathname === "/messages" && request.method === "GET") {
      jobId = url.searchParams.get("jobId") || "";
    } else {
      return json({ error: "Route not found" }, 404);
    }

    if (!validJobId(jobId)) return json({ error: "Invalid jobId" }, 400);

    const room = env.CHAT_ROOM.getByName(jobId);
    return room.fetch(request);
  }
};
