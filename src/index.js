
const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type",
  "Cache-Control": "no-store"
};

const LIMITS = {
  maxBodyBytes: 2096,
  maxWebSocketBytes: 1048,

  maxMessageLength: 200,
  maxUsernameLength: 24,
  maxJobIdLength: 64,

  httpRequestsPerIp: 40,
  websocketConnectsPerIp: 20,

  messagesPerIp: 30,
  messagesPerUsername: 8,
  messagesPerConnection: 8,
  messagesPerRoom: 200,

  maxConnectionsPerIp: 9
};

const DUPLICATE_WINDOW = 5000;

function json(data, status = 200, extraHeaders = {}) {
  return Response.json(data, {
    status,
    headers: {
      ...CORS_HEADERS,
      ...extraHeaders
    }
  });
}

function validUsername(value) {
  return (
    typeof value === "string" &&
    value.length <= LIMITS.maxUsernameLength &&
    /^[a-zA-Z0-9_]+$/.test(value)
  );
}

function getIp(request) {
  return request.headers.get("CF-Connecting-IP") || "unknown";
}

async function hashIp(ip) {
  const bytes = new TextEncoder().encode(ip || "unknown");

  const digest = await crypto.subtle.digest(
    "SHA-256",
    bytes
  );

  return Array.from(new Uint8Array(digest))
    .map(b => b.toString(16).padStart(2, "0"))
    .join("");
}

async function readLimitedBody(request, maxBytes) {
  if (!request.body) return "";

  const reader = request.body.getReader();
  const chunks = [];
  let total = 0;

  try {
    while (true) {
      const { done, value } = await reader.read();

      if (done) break;

      total += value.byteLength;

      if (total > maxBytes) {
        await reader.cancel();

        throw new Error("BODY_TOO_LARGE");
      }

      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  const merged = new Uint8Array(total);
  let offset = 0;

  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.length;
  }

  return new TextDecoder().decode(merged);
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

    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS recent_messages (
        ip_hash TEXT NOT NULL,
        message TEXT NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);

    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS messages_created
      ON messages(created_at)
    `);

    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS connections_ip
      ON connections(ip_hash)
    `);

    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS recent_messages_lookup
      ON recent_messages(ip_hash, message, created_at)
    `);
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      return this.connectWebSocket(request, url);
    }

    if (url.pathname !== "/send" && url.pathname !== "/messages") {
      return json({ error: "Route not found" }, 404);
    }

    const ipHash = await hashIp(getIp(request));

    if (
      !(await this.takeLimit(
        "http",
        ipHash,
        LIMITS.httpRequestsPerIp,
        10000
      ))
    ) {
      return json(
        { error: "Too many requests. Try again shortly." },
        429,
        { "Retry-After": "10" }
      );
    }

    if (url.pathname === "/send") {
      if (request.method !== "POST") {
        return json({ error: "Method not allowed" }, 405);
      }

      return this.sendHTTP(request, ipHash);
    }

    if (url.pathname === "/messages") {
      if (request.method !== "GET") {
        return json({ error: "Method not allowed" }, 405);
      }

      if (
        !(await this.takeLimit(
          "history",
          ipHash,
          20,
          10000
        ))
      ) {
        return json(
          { error: "Too many history requests" },
          429
        );
      }

      const username = url.searchParams.get("username") || "";

      if (!validUsername(username)) {
        return json(
          { error: "Valid username required" },
          400
        );
      }

      return json({
        success: true,
        messages: this.getPublicHistory()
      });
    }

    return json({ error: "Route not found" }, 404);
  }

  async takeLimit(scope, key, limit, windowMs) {
    const now = Date.now();

    const bucketStart =
      Math.floor(now / windowMs) * windowMs;

    const row = this.sql.exec(
      `SELECT hits FROM rate_buckets
       WHERE scope = ?
       AND bucket_key = ?
       AND bucket_start = ?`,
      scope,
      key,
      bucketStart
    ).toArray()[0];

    if ((row?.hits || 0) >= limit) {
      return false;
    }

    this.sql.exec(`
      INSERT INTO rate_buckets
      (scope, bucket_key, bucket_start, hits)
      VALUES (?, ?, ?, 1)

      ON CONFLICT(scope, bucket_key, bucket_start)
      DO UPDATE SET hits = hits + 1
    `,
      scope,
      key,
      bucketStart
    );

    this.operationCount++;

    if (this.operationCount % 100 === 0) {
      this.sql.exec(
        "DELETE FROM rate_buckets WHERE bucket_start < ?",
        now - 120000
      );

      this.sql.exec(
        "DELETE FROM recent_messages WHERE created_at < ?",
        now - 60000
      );
    }

    return true;
  }

  async connectWebSocket(request, url) {
    if (
      request.method !== "GET" ||
      request.headers.get("Upgrade")?.toLowerCase() !== "websocket"
    ) {
      return json(
        { error: "WebSocket upgrade required" },
        426
      );
    }

    const username =
      url.searchParams.get("username") || "";

    if (!validUsername(username)) {
      return json({ error: "Invalid username" }, 400);
    }

    const ipHash = await hashIp(getIp(request));

    if (
      !(await this.takeLimit(
        "ws-connect",
        ipHash,
        LIMITS.websocketConnectsPerIp,
        60000
      ))
    ) {
      return json(
        { error: "Too many connection attempts" },
        429,
        { "Retry-After": "60" }
      );
    }

    const active = this.sql.exec(
      `SELECT COUNT(*) AS total
       FROM connections
       WHERE ip_hash = ?`,
      ipHash
    ).toArray()[0].total;

    if (active >= LIMITS.maxConnectionsPerIp) {
      return json(
        { error: "Connection limit reached" },
        429
      );
    }

    const pair = new WebSocketPair();

    const client = pair[0];
    const server = pair[1];

    const connectionId = crypto.randomUUID();

    this.sql.exec(
      `INSERT INTO connections
       (connection_id, ip_hash, username, connected_at)
       VALUES (?, ?, ?, ?)`,
      connectionId,
      ipHash,
      username,
      Date.now()
    );

    this.ctx.acceptWebSocket(server);

    server.serializeAttachment({
      username,
      ipHash,
      connectionId
    });

    server.send(JSON.stringify({
      type: "history",
      messages: this.getPublicHistory()
    }));

    return new Response(null, {
      status: 101,
      webSocket: client
    });
  }

  async webSocketMessage(ws, rawMessage) {
    let raw;

    if (typeof rawMessage === "string") {
      raw = rawMessage;
    } else if (rawMessage instanceof ArrayBuffer) {
      raw = new TextDecoder().decode(rawMessage);
    } else if (ArrayBuffer.isView(rawMessage)) {
      raw = new TextDecoder().decode(rawMessage);
    } else {
      this.sendSocketError(ws, "Unsupported message format");
      return;
    }

    if (
      new TextEncoder().encode(raw).length >
      LIMITS.maxWebSocketBytes
    ) {
      this.sendSocketError(ws, "Message payload too large");

      try {
        ws.close(1009, "Payload too large");
      } catch {}

      return;
    }

    let data;

    try {
      data = JSON.parse(raw);
    } catch {
      this.sendSocketError(ws, "Invalid JSON");
      return;
    }

    if (
      !data ||
      typeof data !== "object" ||
      Array.isArray(data) ||
      data.type !== "send"
    ) {
      this.sendSocketError(ws, "Invalid packet");
      return;
    }

    const keys = Object.keys(data);

    if (
      keys.some(
        key => !["type", "message", "recipient"].includes(key)
      )
    ) {
      this.sendSocketError(ws, "Unexpected packet fields");
      return;
    }

    const attachment = ws.deserializeAttachment();

    if (
      !attachment?.username ||
      !attachment?.ipHash ||
      !attachment?.connectionId
    ) {
      this.sendSocketError(ws, "Invalid connection");

      try {
        ws.close(1008, "Invalid connection");
      } catch {}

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
    try {
      ws.send(JSON.stringify({
        type: "error",
        error
      }));
    } catch {}
  }

  async createMessage({
    username,
    message,
    recipient = "",
    ipHash,
    connectionId = "http"
  }) {
    if (!validUsername(username)) {
      return {
        success: false,
        status: 400,
        error: "Invalid username"
      };
    }

    if (typeof message !== "string") {
      return {
        success: false,
        status: 400,
        error: "Message must be text"
      };
    }

    const cleanMessage = message.trim();

    if (
      !cleanMessage ||
      cleanMessage.length > LIMITS.maxMessageLength
    ) {
      return {
        success: false,
        status: 400,
        error: `Message must be 1-${LIMITS.maxMessageLength} characters`
      };
    }

    if (/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/.test(cleanMessage)) {
      return {
        success: false,
        status: 400,
        error: "Message contains invalid characters"
      };
    }

    if (/(.)\1{11,}/u.test(cleanMessage)) {
      return {
        success: false,
        status: 400,
        error: "Repeated characters detected"
      };
    }

    if (recipient) {
      return {
        success: false,
        status: 400,
        error: "Private messages require verified accounts and are temporarily disabled"
      };
    }

    if (!ipHash) {
      ipHash = "http-unknown";
    }

    if (
      !(await this.takeLimit(
        "message-ip",
        ipHash,
        LIMITS.messagesPerIp,
        10000
      ))
    ) {
      return {
        success: false,
        status: 429,
        error: "IP message rate limit exceeded"
      };
    }

    const now = Date.now();

    const duplicate = this.sql.exec(
      `SELECT created_at
       FROM recent_messages
       WHERE ip_hash = ?
       AND message = ?
       AND created_at > ?
       LIMIT 1`,
      ipHash,
      cleanMessage,
      now - DUPLICATE_WINDOW
    ).toArray()[0];

    if (duplicate) {
      return {
        success: false,
        status: 429,
        error: "Duplicate message"
      };
    }

    if (
      !(await this.takeLimit(
        "message-user",
        username.toLowerCase(),
        LIMITS.messagesPerUsername,
        10000
      ))
    ) {
      return {
        success: false,
        status: 429,
        error: "Username message rate limit exceeded"
      };
    }

    if (
      connectionId !== "http" &&
      !(await this.takeLimit(
        "message-connection",
        connectionId,
        LIMITS.messagesPerConnection,
        10000
      ))
    ) {
      return {
        success: false,
        status: 429,
        error: "Connection message rate limit exceeded"
      };
    }

    if (
      !(await this.takeLimit(
        "message-room",
        "all",
        LIMITS.messagesPerRoom,
        10000
      ))
    ) {
      return {
        success: false,
        status: 429,
        error: "Chat room is busy. Try again shortly."
      };
    }

    const result = this.sql.exec(
      `INSERT INTO messages
       (username, message, recipient, is_private, created_at)
       VALUES (?, ?, NULL, 0, ?)
       RETURNING id`,
      username,
      cleanMessage,
      now
    ).toArray()[0];

    this.sql.exec(
      `INSERT INTO recent_messages
       (ip_hash, message, created_at)
       VALUES (?, ?, ?)`,
      ipHash,
      cleanMessage,
      now
    );

    this.sql.exec(`
      DELETE FROM messages
      WHERE id NOT IN (
        SELECT id FROM messages
        ORDER BY id DESC
        LIMIT 1000
      )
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
    let raw;

    try {
      raw = await readLimitedBody(
        request,
        LIMITS.maxBodyBytes
      );
    } catch (error) {
      if (error.message === "BODY_TOO_LARGE") {
        return json(
          { error: "Request body too large" },
          413
        );
      }

      return json(
        { error: "Unable to read request body" },
        400
      );
    }

    let data;

    try {
      data = JSON.parse(raw);
    } catch {
      return json({ error: "Invalid JSON" }, 400);
    }

    if (
      !data ||
      typeof data !== "object" ||
      Array.isArray(data)
    ) {
      return json({ error: "Invalid request" }, 400);
    }

    const allowed = [
      "username",
      "message",
      "recipient",
      "jobId"
    ];

    if (
      Object.keys(data).some(
        key => !allowed.includes(key)
      )
    ) {
      return json(
        { error: "Unexpected request fields" },
        400
      );
    }

    if (
      data.jobId !== undefined &&
      (
        typeof data.jobId !== "string" ||
        data.jobId.length > LIMITS.maxJobIdLength
      )
    ) {
      return json({ error: "Invalid jobId" }, 400);
    }

    const result = await this.createMessage({
      username: data.username,
      message: data.message,
      recipient: data.recipient || "",
      ipHash,
      connectionId: "http"
    });

    if (!result.success) {
      return json(
        { error: result.error },
        result.status || 400
      );
    }

    this.broadcast(result.message);

    return json({
      success: true,
      id: result.message.id,
      private: false
    });
  }

  broadcast(message) {
    const payload = JSON.stringify({
      type: "message",
      message
    });

    for (const ws of this.ctx.getWebSockets()) {
      try {
        ws.send(payload);
      } catch {}
    }
  }

  getPublicHistory() {
    return this.sql.exec(
      `SELECT id, username, message, created_at
       FROM messages
       WHERE is_private = 0
       ORDER BY id DESC
       LIMIT 100`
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
        this.sql.exec(
          "DELETE FROM connections WHERE connection_id = ?",
          attachment.connectionId
        );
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
      return new Response(null, {
        status: 204,
        headers: CORS_HEADERS
      });
    }

    if (
      url.pathname === "/health" &&
      request.method === "GET"
    ) {
      return json({
        status: "online",
        project: "Nothing Panel",
        database: "SQLite Durable Objects",
        websocket: true,
        security: "enabled"
      });
    }

    const allowed =
      (url.pathname === "/ws" && request.method === "GET") ||
      (url.pathname === "/send" && request.method === "POST") ||
      (url.pathname === "/messages" && request.method === "GET");

    if (!allowed) {
      return json({ error: "Route not found" }, 404);
    }

    // Cloudflare edge rate limit.
    const ip = getIp(request);

    const { success } = await env.CHAT_RATE_LIMIT.limit({
      key: ip
    });

    if (!success) {
      return json(
        { error: "Too many requests. Try again later." },
        429,
        { "Retry-After": "10" }
      );
    }

    // One shared global chat room.
    const room = env.CHAT_ROOM.getByName("GLOBAL");

    return room.fetch(request);
  }
};
