
const corsHeaders = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type"
};

function json(data, status = 200) {
  return Response.json(data, {
    status,
    headers: corsHeaders
  });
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

    if (request.method === "POST" && url.pathname === "/send") {
      return this.send(request);
    }

    if (request.method === "GET" && url.pathname === "/messages") {
      return this.getMessages(url);
    }

    return json({ error: "Route not found" }, 404);
  }

  async send(request) {
    let data;

    try {
      data = await request.json();
    } catch {
      return json({ error: "Invalid JSON" }, 400);
    }

    const username = String(data.username || "").trim();
    const message = String(data.message || "").trim();
    const recipient = String(data.recipient || "").trim();

    if (!/^[a-zA-Z0-9_]{1,24}$/.test(username)) {
      return json({ error: "Invalid username" }, 400);
    }

    if (!message || message.length > 500) {
      return json({ error: "Message must be 1-500 characters" }, 400);
    }

    if (recipient && !/^[a-zA-Z0-9_]{1,24}$/.test(recipient)) {
      return json({ error: "Invalid recipient" }, 400);
    }

    const now = Date.now();

    // Allow up to 8 messages per username every 10 seconds.
    this.sql.exec(
      "DELETE FROM rate_events WHERE created_at < ?",
      now - 10000
    );

    const count = this.sql.exec(
      "SELECT COUNT(*) AS total FROM rate_events WHERE username = ?",
      username
    ).toArray()[0].total;

    if (count >= 8) {
      return json({ error: "Rate limit exceeded" }, 429);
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

    // Retain only the latest 1,000 messages.
    this.sql.exec(`
      DELETE FROM messages
      WHERE id NOT IN (
        SELECT id FROM messages
        ORDER BY id DESC
        LIMIT 1000
      )
    `);

    return json({
      success: true,
      id: result.id,
      private: isPrivate
    });
  }

  async getMessages(url) {
    const username = url.searchParams.get("username") || "";

    if (!/^[a-zA-Z0-9_]{1,24}$/.test(username)) {
      return json({ error: "Valid username required" }, 400);
    }

    const messages = this.sql.exec(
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
    ).toArray();

    return json({
      success: true,
      messages: messages.reverse().map(m => ({
        id: m.id,
        username: m.username,
        message: m.message,
        recipient: m.recipient,
        private: Boolean(m.is_private),
        timestamp: m.created_at
      }))
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, {
        headers: corsHeaders
      });
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return json({
        status: "online",
        project: "Nothing Panel",
        database: "SQLite Durable Objects"
      });
    }

    if (request.method === "POST" && url.pathname === "/send") {
      let data;

      try {
        data = await request.json();
      } catch {
        return json({ error: "Invalid JSON" }, 400);
      }

      const jobId = String(data.jobId || "");

      if (!jobId || jobId.length > 128) {
        return json({ error: "Invalid jobId" }, 400);
      }

      const room = env.CHAT_ROOM.getByName(jobId);

      return room.fetch("https://chat-room/send", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(data)
      });
    }

    if (request.method === "GET" && url.pathname === "/messages") {
      const jobId = url.searchParams.get("jobId");

      if (!jobId || jobId.length > 128) {
        return json({ error: "Invalid jobId" }, 400);
      }

      const room = env.CHAT_ROOM.getByName(jobId);

      return room.fetch(
        "https://chat-room/messages" + url.search,
        { method: "GET" }
      );
    }

    return json({ error: "Route not found" }, 404);
  }
};
