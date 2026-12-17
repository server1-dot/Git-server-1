
const corsHeaders = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type"
};

function json(data, status = 200) {
  return Response.json(data, { status, headers: corsHeaders });
}

export class ChatRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.sql = ctx.storage.sql;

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
      CREATE INDEX IF NOT EXISTS messages_created
      ON messages(created_at)
    `);
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      return this.connectWebSocket(request, url);
    }

    if (request.method === "POST" && url.pathname === "/send") {
      return this.sendHTTP(request);
    }

    if (request.method === "GET" && url.pathname === "/messages") {
      return this.getMessages(url);
    }

    return json({ error: "Route not found" }, 404);
  }

  connectWebSocket(request, url) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return json({ error: "WebSocket upgrade required" }, 426);
    }

    const username = url.searchParams.get("username") || "";

    if (!/^[a-zA-Z0-9_]{1,24}$/.test(username)) {
      return json({ error: "Invalid username" }, 400);
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ username });

    const history = this.getHistory(username);

    server.send(JSON.stringify({
      type: "history",
      messages: history
    }));

    return new Response(null, {
      status: 101,
      webSocket: client
    });
  }

  webSocketMessage(ws, rawMessage) {
    let data;

    try {
      data = JSON.parse(rawMessage);
    } catch {
      ws.send(JSON.stringify({ type: "error", error: "Invalid JSON" }));
      return;
    }

    if (data.type !== "send") return;

    const attachment = ws.deserializeAttachment();
    const username = attachment?.username;

    if (!username) {
      ws.send(JSON.stringify({ type: "error", error: "Invalid connection" }));
      return;
    }

    const result = this.insertMessage({
      username,
      message: data.message,
      recipient: data.recipient || ""
    });

    if (!result.success) {
      ws.send(JSON.stringify({
        type: "error",
        error: result.error
      }));
      return;
    }

    this.broadcast(result.message);
  }

  webSocketClose(ws) {
    // Cloudflare removes the closed socket automatically.
  }

  webSocketError(ws) {
    // Cloudflare handles the failed connection.
  }

  insertMessage(data) {
    const username = String(data.username || "").trim();
    const message = String(data.message || "").trim();
    const recipient = String(data.recipient || "").trim();

    if (!/^[a-zA-Z0-9_]{1,24}$/.test(username)) {
      return { success: false, error: "Invalid username" };
    }

    if (!message || message.length > 500) {
      return { success: false, error: "Message must be 1-500 characters" };
    }

    if (recipient && !/^[a-zA-Z0-9_]{1,24}$/.test(recipient)) {
      return { success: false, error: "Invalid recipient" };
    }

    const now = Date.now();

    this.sql.exec(
      "DELETE FROM rate_events WHERE created_at < ?",
      now - 10000
    );

    const count = this.sql.exec(
      "SELECT COUNT(*) AS total FROM rate_events WHERE username = ?",
      username
    ).toArray()[0].total;

    if (count >= 8) {
      return { success: false, error: "Rate limit exceeded" };
    }

    this.sql.exec(
      "INSERT INTO rate_events (username, created_at) VALUES (?, ?)",
      username,
      now
    );

    const isPrivate = recipient !== "";

    const result = this.sql.exec(
      `INSERT INTO messages
       (username, message, recipient, is_private, created_at)
       VALUES (?, ?, ?, ?, ?)
       RETURNING id`,
      username,
      message,
      recipient || null,
      isPrivate ? 1 : 0,
      now
    ).toArray()[0];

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
        message,
        recipient: recipient || null,
        private: isPrivate,
        timestamp: now
      }
    };
  }

  broadcast(message) {
    for (const ws of this.ctx.getWebSockets()) {
      try {
        const attachment = ws.deserializeAttachment();
        const username = attachment?.username;

        if (
          !message.private ||
          username === message.username ||
          username === message.recipient
        ) {
          ws.send(JSON.stringify({
            type: "message",
            message
          }));
        }
      } catch {
        // Ignore sockets that have closed.
      }
    }
  }

  async sendHTTP(request) {
    let data;

    try {
      data = await request.json();
    } catch {
      return json({ error: "Invalid JSON" }, 400);
    }

    const result = this.insertMessage(data);

    if (!result.success) {
      return json({ error: result.error }, 400);
    }

    this.broadcast(result.message);

    return json({
      success: true,
      id: result.message.id,
      private: result.message.private
    });
  }

  getHistory(username) {
    return this.sql.exec(
      `SELECT id, username, message, recipient,
              is_private, created_at
       FROM messages
       WHERE is_private = 0
          OR (is_private = 1 AND
              (recipient = ? OR username = ?))
       ORDER BY id DESC
       LIMIT 1000`,
      username,
      username
    ).toArray().reverse().map(m => ({
      id: m.id,
      username: m.username,
      message: m.message,
      recipient: m.recipient,
      private: Boolean(m.is_private),
      timestamp: m.created_at
    }));
  }

  async getMessages(url) {
    const username = url.searchParams.get("username") || "";

    if (!/^[a-zA-Z0-9_]{1,24}$/.test(username)) {
      return json({ error: "Valid username required" }, 400);
    }

    return json({
      success: true,
      messages: this.getHistory(username)
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return json({
        status: "online",
        project: "Nothing Panel",
        database: "SQLite Durable Objects",
        websocket: true
      });
    }

    let jobId;

    if (url.pathname === "/ws") {
      jobId = url.searchParams.get("jobId");
    } else if (url.pathname === "/send" && request.method === "POST") {
      let data;

      try {
        data = await request.clone().json();
      } catch {
        return json({ error: "Invalid JSON" }, 400);
      }

      jobId = String(data.jobId || "");
    } else if (url.pathname === "/messages" && request.method === "GET") {
      jobId = url.searchParams.get("jobId");
    } else {
      return json({ error: "Route not found" }, 404);
    }

    if (!jobId || jobId.length > 128) {
      return json({ error: "Invalid jobId" }, 400);
    }

    const room = env.CHAT_ROOM.getByName(jobId);

    return room.fetch(request);
  }
};
