const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type",
  "Cache-Control": "no-store",
};

const LIMITS = {
  maxBodyBytes: 4096,
  maxWebSocketBytes: 4096,
  maxMessageLength: 200,
  maxUsernameLength: 24,
  maxDisplayNameLength: 40,
  maxJobIdLength: 64,
  maxRemoteEventLength: 64,
  maxRemoteArgs: 10,
  maxRemoteArgStringLength: 200,
  httpRequestsPerIp: 40,
  websocketConnectsPerIp: 20,
  messagesPerIp: 30,
  messagesPerUsername: 8,
  messagesPerConnection: 8,
  remoteEventsPerConnection: 5,
  messagesPerRoom: 200,
  maxConnectionsPerIp: 9,
  duplicateWindowMs: 5000,
  staleConnectionMs: 2 * 60 * 60 * 1000,
  historyLimit: 100,
  retainedMessages: 1000,

  // --- Visual sync limits (new) ---
  maxVisualsPerOwner: 8,
  maxVisualsTotal: 200,
  maxVisualNameLength: 32,
  pendingLoadMs: 30 * 1000,          // a "load" is only paired with a "visual" if it came within 30s
  visualAddsPerOwner: 12,            // per owner, per minute
  ownerOfflineGraceMs: 60 * 1000,    // owner gets 60s to reconnect before their visuals are removed
  visualMaxAgeMs: 12 * 60 * 60 * 1000, // safety net: nothing stays forever
};

const VISUAL_NAME_RE = /^[a-zA-Z0-9_-]{1,32}$/;
const PASTE_ID_RE = /^[a-zA-Z0-9]{6,16}$/;

function json(data, status = 200, extraHeaders = {}) {
  return Response.json(data, {
    status,
    headers: {
      ...CORS_HEADERS,
      ...extraHeaders,
    },
  });
}

function validUsername(value) {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    value.length <= LIMITS.maxUsernameLength &&
    /^[a-zA-Z0-9_]+$/.test(value)
  );
}

function sanitizeDisplayName(value, fallbackUsername) {
  if (typeof value !== "string") return fallbackUsername;
  const cleaned = value
    .replace(/[\u0000-\u001F\u007F<>]/g, "")
    .trim()
    .slice(0, LIMITS.maxDisplayNameLength);
  return cleaned || fallbackUsername;
}

function getIp(request) {
  return request.headers.get("CF-Connecting-IP") || "unknown";
}

async function hashIp(ip) {
  const bytes = new TextEncoder().encode(ip || "unknown");
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

function sanitizeRemoteArgs(args) {
  if (args === undefined) return [];
  if (!Array.isArray(args) || args.length > LIMITS.maxRemoteArgs) return null;

  const clean = [];
  for (const item of args) {
    const t = typeof item;
    if (item === null || t === "boolean" || t === "number") {
      if (t === "number" && !Number.isFinite(item)) return null;
      clean.push(item);
    } else if (t === "string") {
      clean.push(item.slice(0, LIMITS.maxRemoteArgStringLength));
    } else {
      return null;
    }
  }
  return clean;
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
        display_name TEXT,
        message TEXT NOT NULL,
        recipient TEXT,
        is_private INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL
      )
    `);

    try {
      this.sql.exec("ALTER TABLE messages ADD COLUMN display_name TEXT");
    } catch {}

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

    // Active visuals (new). One row = one visual that late joiners should see.
    // UNIQUE(owner, visual_name) is what stops duplicates. NOCASE = "Bob" and "bob" are the same.
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS visuals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        owner TEXT NOT NULL COLLATE NOCASE,
        display_name TEXT,
        visual_name TEXT NOT NULL COLLATE NOCASE,
        paste_id TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        owner_offline_at INTEGER,
        UNIQUE (owner, visual_name)
      )
    `);

    this.sql.exec("CREATE INDEX IF NOT EXISTS messages_created ON messages(created_at)");
    this.sql.exec("CREATE INDEX IF NOT EXISTS connections_ip ON connections(ip_hash)");
    this.sql.exec("CREATE INDEX IF NOT EXISTS recent_messages_lookup ON recent_messages(ip_hash, message, created_at)");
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
    if (!(await this.takeLimit("http", ipHash, LIMITS.httpRequestsPerIp, 10000))) {
      return json({ error: "Too many requests. Try again shortly." }, 429, { "Retry-After": "10" });
    }

    if (url.pathname === "/send") {
      if (request.method !== "POST") return json({ error: "Method not allowed" }, 405);
      return this.sendHTTP(request, ipHash);
    }

    if (request.method !== "GET") return json({ error: "Method not allowed" }, 405);
    if (!(await this.takeLimit("history", ipHash, 20, 10000))) {
      return json({ error: "Too many history requests" }, 429);
    }

    const username = url.searchParams.get("username") || "";
    if (!validUsername(username)) {
      return json({ error: "Valid username required" }, 400);
    }

    return json({ success: true, messages: this.getPublicHistory() });
  }

  async takeLimit(scope, key, limit, windowMs) {
    const now = Date.now();
    const bucketStart = Math.floor(now / windowMs) * windowMs;

    const row = this.sql
      .exec(
        `SELECT hits FROM rate_buckets
         WHERE scope = ? AND bucket_key = ? AND bucket_start = ?`,
        scope,
        key,
        bucketStart
      )
      .toArray()[0];

    if ((row?.hits || 0) >= limit) return false;

    this.sql.exec(
      `INSERT INTO rate_buckets (scope, bucket_key, bucket_start, hits)
       VALUES (?, ?, ?, 1)
       ON CONFLICT(scope, bucket_key, bucket_start)
       DO UPDATE SET hits = hits + 1`,
      scope,
      key,
      bucketStart
    );

    this.operationCount++;
    if (this.operationCount % 100 === 0) {
      this.sql.exec("DELETE FROM rate_buckets WHERE bucket_start < ?", now - 120000);
      this.sql.exec("DELETE FROM recent_messages WHERE created_at < ?", now - 60000);
    }
    return true;
  }

  async connectWebSocket(request, url) {
    if (
      request.method !== "GET" ||
      request.headers.get("Upgrade")?.toLowerCase() !== "websocket"
    ) {
      return json({ error: "WebSocket upgrade required" }, 426);
    }

    const username = url.searchParams.get("username") || "";
    if (!validUsername(username)) {
      return json({ error: "Invalid username" }, 400);
    }

    const ipHash = await hashIp(getIp(request));
    if (!(await this.takeLimit("ws-connect", ipHash, LIMITS.websocketConnectsPerIp, 60000))) {
      return json({ error: "Too many connection attempts" }, 429, { "Retry-After": "60" });
    }

    const now = Date.now();
    this.sql.exec(
      "DELETE FROM connections WHERE connected_at < ?",
      now - LIMITS.staleConnectionMs
    );

    const active = this.sql
      .exec("SELECT COUNT(*) AS total FROM connections WHERE ip_hash = ?", ipHash)
      .toArray()[0].total;

    if (active >= LIMITS.maxConnectionsPerIp) {
      return json({ error: "Connection limit reached" }, 429);
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    const connectionId = crypto.randomUUID();

    this.sql.exec(
      `INSERT INTO connections (connection_id, ip_hash, username, connected_at)
       VALUES (?, ?, ?, ?)`,
      connectionId,
      ipHash,
      username,
      now
    );

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ username, ipHash, connectionId });
    server.send(JSON.stringify({ type: "history", messages: this.getPublicHistory() }));

    // Owner is back: cancel any "owner left" countdown on their visuals.
    this.sql.exec(
      "UPDATE visuals SET owner_offline_at = NULL WHERE owner = ? AND owner_offline_at IS NOT NULL",
      username
    );

    // Tell the new client about every active visual (old clients just ignore this packet type).
    server.send(JSON.stringify({ type: "visual_sync", visuals: this.getActiveVisuals() }));

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, rawMessage) {
    let raw;
    if (typeof rawMessage === "string") {
      raw = rawMessage;
    } else if (rawMessage instanceof ArrayBuffer || ArrayBuffer.isView(rawMessage)) {
      raw = new TextDecoder().decode(rawMessage);
    } else {
      this.sendSocketError(ws, "Unsupported message format");
      return;
    }

    if (new TextEncoder().encode(raw).length > LIMITS.maxWebSocketBytes) {
      this.sendSocketError(ws, "Message payload too large");
      try { ws.close(1009, "Payload too large"); } catch {}
      return;
    }

    let data;
    try {
      data = JSON.parse(raw);
    } catch {
      this.sendSocketError(ws, "Invalid JSON");
      return;
    }

    if (!data || typeof data !== "object" || Array.isArray(data)) {
      this.sendSocketError(ws, "Invalid packet");
      return;
    }

    const attachment = ws.deserializeAttachment();
    if (!attachment?.username || !attachment?.ipHash || !attachment?.connectionId) {
      this.sendSocketError(ws, "Invalid connection");
      try { ws.close(1008, "Invalid connection"); } catch {}
      return;
    }

    if (data.type === "remote") {
      const allowedKeys = [
  "type",
  "event",
  "args",
  "username",
  "displayName"
];
      if (Object.keys(data).some((key) => !allowedKeys.includes(key))) {
        this.sendSocketError(ws, "Unexpected packet fields");
        return;
      }

      if (
        typeof data.event !== "string" ||
        !/^[a-zA-Z0-9_-]{1,64}$/.test(data.event)
      ) {
        this.sendSocketError(ws, "Invalid remote event name");
        return;
      }

      const cleanArgs = sanitizeRemoteArgs(data.args);
      if (!cleanArgs) {
        this.sendSocketError(ws, "Invalid remote args");
        return;
      }

      const allowed = await this.takeLimit(
        "remote-conn",
        attachment.connectionId,
        LIMITS.remoteEventsPerConnection,
        10000
      );
      if (!allowed) {
        this.sendSocketError(ws, "Remote rate limit exceeded");
        return;
      }

      const eventName = data.event.toLowerCase();
      const displayName = sanitizeDisplayName(data.displayName, attachment.username);

      // NEW: removal request. Handled by the server, never forwarded as a normal remote.
      if (eventName === "visual_remove") {
        this.removeVisuals(ws, attachment, cleanArgs);
        return;
      }

      // NEW: remember the PasteID from "load" so the next "visual" can be paired with it.
      // Stored on the socket itself (no database write).
      if (eventName === "load") {
        const pasteId = cleanArgs[0];
        if (typeof pasteId === "string" && PASTE_ID_RE.test(pasteId)) {
          ws.serializeAttachment({ ...attachment, pendingLoad: { pasteId, at: Date.now() } });
        }
      }

      // OLD behavior, unchanged: everyone gets the same remote packet as before.
      this.broadcastRaw({
        type: "remote",
        event: data.event,
        username: attachment.username,
        displayName,
        args: cleanArgs,
        timestamp: Date.now(),
      });

      // NEW: after the old broadcast, save the visual so late joiners get it.
      if (eventName === "visual") {
        await this.recordVisual(ws, attachment, cleanArgs, displayName);
      }
      return;
    }

    if (data.type !== "send") {
      this.sendSocketError(ws, "Invalid packet");
      return;
    }

    const allowedKeys = ["type", "message", "recipient", "displayName"];
    if (Object.keys(data).some((key) => !allowedKeys.includes(key))) {
      this.sendSocketError(ws, "Unexpected packet fields");
      return;
    }

    const result = await this.createMessage({
      username: attachment.username,
      displayName: data.displayName,
      message: data.message,
      recipient: data.recipient || "",
      ipHash: attachment.ipHash,
      connectionId: attachment.connectionId,
    });

    if (!result.success) {
      this.sendSocketError(ws, result.error);
      return;
    }

    this.broadcast(result.message);
  }

  sendSocketError(ws, error) {
    try {
      ws.send(JSON.stringify({ type: "error", error }));
    } catch {}
  }

  async createMessage({
    username,
    displayName,
    message,
    recipient = "",
    ipHash,
    connectionId = "http",
  }) {
    if (!validUsername(username)) {
      return { success: false, status: 400, error: "Invalid username" };
    }
    if (typeof message !== "string") {
      return { success: false, status: 400, error: "Message must be text" };
    }

    const cleanMessage = message.trim();
    if (!cleanMessage || cleanMessage.length > LIMITS.maxMessageLength) {
      return {
        success: false,
        status: 400,
        error: `Message must be 1-${LIMITS.maxMessageLength} characters`,
      };
    }

    if (/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/.test(cleanMessage)) {
      return { success: false, status: 400, error: "Message contains invalid characters" };
    }
    if (/(.)\1{11,}/u.test(cleanMessage)) {
      return { success: false, status: 400, error: "Repeated characters detected" };
    }
    if (recipient) {
      return {
        success: false,
        status: 400,
        error: "Private messages require verified accounts and are temporarily disabled",
      };
    }

    const resolvedDisplayName = sanitizeDisplayName(displayName, username);
    const actorIp = ipHash || "http-unknown";
    const now = Date.now();

    const limits = [
      ["message-ip", actorIp, LIMITS.messagesPerIp, 10000, "IP message rate limit exceeded"],
      ["message-user", username.toLowerCase(), LIMITS.messagesPerUsername, 10000, "Username message rate limit exceeded"],
      ["message-room", "all", LIMITS.messagesPerRoom, 10000, "Chat room is busy. Try again shortly."],
    ];
    if (connectionId !== "http") {
      limits.push(["message-connection", connectionId, LIMITS.messagesPerConnection, 10000, "Connection message rate limit exceeded"]);
    }

    for (const [scope, key, limit, windowMs, error] of limits) {
      if (!(await this.takeLimit(scope, key, limit, windowMs))) {
        return { success: false, status: 429, error };
      }
    }

    const duplicate = this.sql
      .exec(
        `SELECT created_at FROM recent_messages
         WHERE ip_hash = ? AND message = ? AND created_at > ?
         LIMIT 1`,
        actorIp,
        cleanMessage,
        now - LIMITS.duplicateWindowMs
      )
      .toArray()[0];

    if (duplicate) {
      return { success: false, status: 429, error: "Duplicate message" };
    }

    const inserted = this.sql
      .exec(
        `INSERT INTO messages (username, display_name, message, recipient, is_private, created_at)
         VALUES (?, ?, ?, NULL, 0, ?)
         RETURNING id`,
        username,
        resolvedDisplayName,
        cleanMessage,
        now
      )
      .toArray()[0];

    this.sql.exec(
      "INSERT INTO recent_messages (ip_hash, message, created_at) VALUES (?, ?, ?)",
      actorIp,
      cleanMessage,
      now
    );

    this.sql.exec(
      `DELETE FROM messages
       WHERE id NOT IN (SELECT id FROM messages ORDER BY id DESC LIMIT ?)`,
      LIMITS.retainedMessages
    );

    return {
      success: true,
      message: {
        id: inserted.id,
        username,
        displayName: resolvedDisplayName,
        message: cleanMessage,
        recipient: null,
        private: false,
        timestamp: now,
      },
    };
  }

  async sendHTTP(request, ipHash) {
    let raw;
    try {
      raw = await readLimitedBody(request, LIMITS.maxBodyBytes);
    } catch (error) {
      return json(
        { error: error.message === "BODY_TOO_LARGE" ? "Request body too large" : "Unable to read request body" },
        error.message === "BODY_TOO_LARGE" ? 413 : 400
      );
    }

    let data;
    try {
      data = JSON.parse(raw);
    } catch {
      return json({ error: "Invalid JSON" }, 400);
    }

    if (!data || typeof data !== "object" || Array.isArray(data)) {
      return json({ error: "Invalid request" }, 400);
    }

    const allowed = ["username", "displayName", "message", "recipient", "jobId"];
    if (Object.keys(data).some((key) => !allowed.includes(key))) {
      return json({ error: "Unexpected request fields" }, 400);
    }

    if (data.jobId !== undefined && (typeof data.jobId !== "string" || data.jobId.length > LIMITS.maxJobIdLength)) {
      return json({ error: "Invalid jobId" }, 400);
    }

    const result = await this.createMessage({
      username: data.username,
      displayName: data.displayName,
      message: data.message,
      recipient: data.recipient || "",
      ipHash,
      connectionId: "http",
    });

    if (!result.success) {
      return json({ error: result.error }, result.status || 400);
    }

    this.broadcast(result.message);
    return json({ success: true, id: result.message.id, private: false });
  }

  // ---------------------------------------------------------------
  // VISUAL STATE (new)
  // ---------------------------------------------------------------

  // Called after a "visual" remote event. Saves it and tells clients (VISUAL_ADD).
  async recordVisual(ws, attachment, args, displayName) {
    const visualName = args[0];
    if (typeof visualName !== "string" || !VISUAL_NAME_RE.test(visualName)) {
      return; // old-style broadcast already happened; we just don't save weird names
    }

    // Find the PasteID: the recent "load" from this socket, or the one we already saved.
    const owner = attachment.username;
    const pending = attachment.pendingLoad;
    let pasteId = null;
    if (pending && Date.now() - pending.at <= LIMITS.pendingLoadMs) {
      pasteId = pending.pasteId;
    }
    if (pending) {
      const { pendingLoad, ...rest } = attachment; // "load" is used up
      ws.serializeAttachment(rest);
    }

    const existing = this.sql
      .exec("SELECT id, paste_id FROM visuals WHERE owner = ? AND visual_name = ?", owner, visualName)
      .toArray()[0];

    if (!pasteId && existing) pasteId = existing.paste_id;
    if (!pasteId) return; // nothing to rebuild it from

    // Same visual, same paste: nothing changed, so no write and no message.
    if (existing && existing.paste_id === pasteId) return;

    if (!(await this.takeLimit("visual-add", owner.toLowerCase(), LIMITS.visualAddsPerOwner, 60000))) {
      this.sendSocketError(ws, "Visual rate limit exceeded");
      return;
    }

    let id;
    if (existing) {
      // Same owner + same visual name, new paste: update the row.
      this.sql.exec("UPDATE visuals SET paste_id = ?, created_at = ? WHERE id = ?", pasteId, Date.now(), existing.id);
      id = existing.id;
    } else {
      const mine = this.sql.exec("SELECT COUNT(*) AS n FROM visuals WHERE owner = ?", owner).toArray()[0].n;
      const total = this.sql.exec("SELECT COUNT(*) AS n FROM visuals").toArray()[0].n;
      if (mine >= LIMITS.maxVisualsPerOwner || total >= LIMITS.maxVisualsTotal) {
        this.sendSocketError(ws, "Too many active visuals");
        return;
      }
      id = this.sql
        .exec(
          `INSERT INTO visuals (owner, display_name, visual_name, paste_id, created_at)
           VALUES (?, ?, ?, ?, ?) RETURNING id`,
          owner, displayName, visualName, pasteId, Date.now()
        )
        .toArray()[0].id;
      await this.scheduleVisualCleanup();
    }

    this.broadcastRaw({
      type: "visual_add",
      visual: { id, owner, displayName, name: visualName, pasteId, timestamp: Date.now() },
    });
  }

  // "visual_remove" request. The owner comes from the server-side connection data,
  // so a client can only ever delete its own visuals. Name "*" = all of mine.
  removeVisuals(ws, attachment, args) {
    const owner = attachment.username;
    const name = typeof args[0] === "string" ? args[0] : "";
    let rows;

    if (name === "*") {
      rows = this.sql
        .exec("DELETE FROM visuals WHERE owner = ? RETURNING id, owner, visual_name", owner)
        .toArray();
    } else if (VISUAL_NAME_RE.test(name)) {
      rows = this.sql
        .exec(
          "DELETE FROM visuals WHERE owner = ? AND visual_name = ? RETURNING id, owner, visual_name",
          owner, name
        )
        .toArray();
    } else {
      this.sendSocketError(ws, "Invalid visual name");
      return;
    }

    this.broadcastRemoved(rows);
  }

  // One message for any number of removed visuals.
  broadcastRemoved(rows) {
    if (!rows.length) return;
    this.broadcastRaw({
      type: "visual_remove",
      visuals: rows.map((r) => ({ id: r.id, owner: r.owner, name: r.visual_name })),
    });
  }

  // Visuals whose owner is currently online. This is what new clients receive.
  getActiveVisuals() {
    return this.sql
      .exec(
        `SELECT id, owner, display_name, visual_name, paste_id, created_at
         FROM visuals
         WHERE owner_offline_at IS NULL
         ORDER BY id ASC
         LIMIT ?`,
        LIMITS.maxVisualsTotal
      )
      .toArray()
      .map((v) => ({
        id: v.id,
        owner: v.owner,
        displayName: v.display_name || v.owner,
        name: v.visual_name,
        pasteId: v.paste_id,
        timestamp: v.created_at,
      }));
  }

  // Sets one Durable Object alarm for the earliest thing that needs cleaning up.
  async scheduleVisualCleanup() {
    const row = this.sql
      .exec(
        `SELECT
           MIN(CASE WHEN owner_offline_at IS NOT NULL THEN owner_offline_at + ? END) AS offline_due,
           MIN(created_at) + ? AS age_due
         FROM visuals`,
        LIMITS.ownerOfflineGraceMs,
        LIMITS.visualMaxAgeMs
      )
      .toArray()[0];

    const dues = [row.offline_due, row.age_due].filter((x) => typeof x === "number");
    if (!dues.length) return;
    await this.ctx.storage.setAlarm(Math.max(Math.min(...dues), Date.now() + 1000));
  }

  // Runs by itself when the alarm time comes.
  async alarm() {
    const now = Date.now();
    const rows = this.sql
      .exec(
        `DELETE FROM visuals
         WHERE (owner_offline_at IS NOT NULL AND owner_offline_at <= ?)
            OR created_at <= ?
         RETURNING id, owner, visual_name`,
        now - LIMITS.ownerOfflineGraceMs,
        now - LIMITS.visualMaxAgeMs
      )
      .toArray();
    this.broadcastRemoved(rows);
    await this.scheduleVisualCleanup();
  }

  broadcast(message) {
    this.broadcastRaw({ type: "message", message });
  }

  broadcastRaw(payloadObj) {
    const payload = JSON.stringify(payloadObj);
    for (const ws of this.ctx.getWebSockets()) {
      try { ws.send(payload); } catch {}
    }
  }

  getPublicHistory() {
    return this.sql
      .exec(
        `SELECT id, username, display_name, message, created_at
         FROM messages
         WHERE is_private = 0
         ORDER BY id DESC
         LIMIT ?`,
        LIMITS.historyLimit
      )
      .toArray()
      .reverse()
      .map((m) => ({
        id: m.id,
        username: m.username,
        displayName: m.display_name || m.username,
        message: m.message,
        recipient: null,
        private: false,
        timestamp: m.created_at,
      }));
  }

  async webSocketClose(ws) {
    try {
      const attachment = ws.deserializeAttachment();
      if (attachment?.connectionId) {
        this.sql.exec("DELETE FROM connections WHERE connection_id = ?", attachment.connectionId);
      }

      // NEW: if this was the owner's LAST open socket (a player can have a sender socket
      // and a listener socket), start the countdown to remove their visuals.
      if (attachment?.username) {
        const me = attachment.username.toLowerCase();
        const stillOnline = this.ctx.getWebSockets().some((other) => {
          try {
            const a = other.deserializeAttachment();
            return (
              a?.connectionId &&
              a.connectionId !== attachment.connectionId &&
              a.username.toLowerCase() === me
            );
          } catch {
            return false;
          }
        });

        if (!stillOnline) {
          this.sql.exec(
            "UPDATE visuals SET owner_offline_at = ? WHERE owner = ? AND owner_offline_at IS NULL",
            Date.now(),
            attachment.username
          );
          await this.scheduleVisualCleanup();
        }
      }
    } catch {}
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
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
        security: "enabled",
      });
    }

    const allowed =
      (url.pathname === "/ws" && request.method === "GET") ||
      (url.pathname === "/send" && request.method === "POST") ||
      (url.pathname === "/messages" && request.method === "GET");

    if (!allowed) return json({ error: "Route not found" }, 404);

    const ip = getIp(request);
    const { success } = await env.CHAT_RATE_LIMIT.limit({ key: ip });
    if (!success) {
      return json({ error: "Too many requests. Try again later." }, 429, { "Retry-After": "10" });
    }

    const room = env.CHAT_ROOM.getByName("GLOBAL");
    return room.fetch(request);
  },
};
