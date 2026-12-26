// Nothing Panel - Worker v2
// Goal of this version: almost ZERO database reads when a player connects,
// and the WebSocket keeps working even if the database is over its free limit.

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
  historyLimit: 30,
  retainedMessages: 1000,

  // Visual sync
  maxVisualsPerOwner: 8,
  maxVisualsTotal: 200,
  maxVisualNameLength: 32,
  pendingLoadMs: 30 * 1000,
  visualAddsPerOwner: 12,
  ownerOfflineGraceMs: 60 * 1000,
  visualMaxAgeMs: 12 * 60 * 60 * 1000,
};

const VISUAL_NAME_RE = /^[a-zA-Z0-9_-]{1,32}$/;
const PASTE_ID_RE = /^[a-zA-Z0-9]{6,16}$/;

function json(data, status = 200, extraHeaders = {}) {
  return Response.json(data, {
    status,
    headers: { ...CORS_HEADERS, ...extraHeaders },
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

function sanitizeJobId(value) {
  if (typeof value !== "string") return null;
  const cleaned = value
    .replace(/[\u0000-\u001F\u007F<>]/g, "")
    .trim()
    .slice(0, LIMITS.maxJobIdLength);
  return cleaned || null;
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

    // Things we now keep in MEMORY instead of the database (no reads, no writes):
    this.buckets = new Map();        // rate limit counters
    this.recentMessages = new Map(); // duplicate-message check
    this.operationCount = 0;
    this.historyCache = null;        // last chat messages
    this.visualCache = null;         // active visuals list

    // Create tables. If the database is over its limit this may fail;
    // that is fine because the tables already exist, so we just carry on.
    try {
      this.sql.exec(`
        CREATE TABLE IF NOT EXISTS messages (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          username TEXT NOT NULL,
          display_name TEXT,
          job_id TEXT,
          message TEXT NOT NULL,
          recipient TEXT,
          is_private INTEGER NOT NULL DEFAULT 0,
          created_at INTEGER NOT NULL
        )
      `);
      try { this.sql.exec("ALTER TABLE messages ADD COLUMN display_name TEXT"); } catch {}
      try { this.sql.exec("ALTER TABLE messages ADD COLUMN job_id TEXT"); } catch {}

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
    } catch (err) {
      console.error("schema setup skipped:", err && err.message);
    }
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

  // Rate limiter in MEMORY. (Before, every check read and wrote the database.)
  async takeLimit(scope, key, limit, windowMs) {
    const now = Date.now();
    const mapKey = scope + "|" + key;

    let bucket = this.buckets.get(mapKey);
    if (!bucket || now - bucket.start >= windowMs) {
      bucket = { start: now, hits: 0, windowMs };
      this.buckets.set(mapKey, bucket);
    }
    if (bucket.hits >= limit) return false;
    bucket.hits++;

    this.operationCount++;
    if (this.operationCount % 200 === 0) {
      for (const [k, b] of this.buckets) {
        if (now - b.start >= b.windowMs) this.buckets.delete(k);
      }
      for (const [k, t] of this.recentMessages) {
        if (now - t > 60000) this.recentMessages.delete(k);
      }
    }
    return true;
  }

  // Runs a write and tells how many rows it changed (undefined if unknown).
  writeCount(query, ...bindings) {
    const cursor = this.sql.exec(query, ...bindings);
    cursor.toArray();
    return cursor.rowsWritten;
  }

  // Counts this IP's open sockets from memory (no database).
  countSocketsForIp(ipHash) {
    let n = 0;
    for (const w of this.ctx.getWebSockets()) {
      try {
        if (w.deserializeAttachment()?.ipHash === ipHash) n++;
      } catch {}
    }
    return n;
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

    const rawJobId = url.searchParams.get("jobId");
    if (rawJobId !== null && rawJobId.length > LIMITS.maxJobIdLength) {
      return json({ error: "Invalid jobId" }, 400);
    }
    const jobId = sanitizeJobId(rawJobId);

    const ipHash = await hashIp(getIp(request));
    if (!(await this.takeLimit("ws-connect", ipHash, LIMITS.websocketConnectsPerIp, 60000))) {
      return json({ error: "Too many connection attempts" }, 429, { "Retry-After": "60" });
    }

    if (this.countSocketsForIp(ipHash) >= LIMITS.maxConnectionsPerIp) {
      return json({ error: "Connection limit reached" }, 429);
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    const connectionId = crypto.randomUUID();

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ username, ipHash, connectionId, jobId });

    server.send(JSON.stringify({ type: "history", messages: this.getPublicHistory() }));

    // Owner is back: cancel any "owner left" countdown on their visuals.
    try {
      const changed = this.writeCount(
        "UPDATE visuals SET owner_offline_at = NULL WHERE owner = ? AND owner_offline_at IS NOT NULL",
        username
      );
      if (changed === undefined || changed > 0) this.visualCache = null;
    } catch (err) {
      console.error("owner-online update failed:", err && err.message);
    }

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
      const allowedKeys = ["type", "event", "args", "username", "displayName"];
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

      // Removal request: handled by the server, never forwarded as a normal remote.
      if (eventName === "visual_remove") {
        try {
          this.removeVisuals(ws, attachment, cleanArgs);
        } catch (err) {
          console.error("removeVisuals failed:", err && err.message);
        }
        return;
      }

      // Remember the PasteID from "load" so the next "visual" can be paired with it.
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

      // Save the visual for late joiners. If the database fails, live visuals still work.
      if (eventName === "visual") {
        try {
          await this.recordVisual(ws, attachment, cleanArgs, displayName);
        } catch (err) {
          console.error("recordVisual failed:", err && err.message);
        }
      }
      return;
    }

    if (data.type !== "send") {
      this.sendSocketError(ws, "Invalid packet");
      return;
    }

    const allowedKeys = ["type", "message", "recipient", "displayName", "jobId"];
    if (Object.keys(data).some((key) => !allowedKeys.includes(key))) {
      this.sendSocketError(ws, "Unexpected packet fields");
      return;
    }

    if (data.jobId !== undefined && (typeof data.jobId !== "string" || data.jobId.length > LIMITS.maxJobIdLength)) {
      this.sendSocketError(ws, "Invalid jobId");
      return;
    }

    const jobId = data.jobId !== undefined ? sanitizeJobId(data.jobId) : (attachment.jobId || null);

    const result = await this.createMessage({
      username: attachment.username,
      displayName: data.displayName,
      jobId,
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
    jobId = null,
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
    const resolvedJobId = sanitizeJobId(jobId);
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

    // Duplicate check in memory.
    const dupKey = actorIp + "|" + cleanMessage;
    const lastSeen = this.recentMessages.get(dupKey);
    if (lastSeen && now - lastSeen < LIMITS.duplicateWindowMs) {
      return { success: false, status: 429, error: "Duplicate message" };
    }
    this.recentMessages.set(dupKey, now);

    let inserted;
    try {
      inserted = this.sql
        .exec(
          `INSERT INTO messages (username, display_name, job_id, message, recipient, is_private, created_at)
           VALUES (?, ?, ?, ?, NULL, 0, ?)
           RETURNING id`,
          username,
          resolvedDisplayName,
          resolvedJobId,
          cleanMessage,
          now
        )
        .toArray()[0];

      // Cheap cleanup: delete the one old row that just fell out of the window (primary key lookup).
      this.sql.exec("DELETE FROM messages WHERE id <= ?", inserted.id - LIMITS.retainedMessages);
    } catch (err) {
      console.error("message save failed:", err && err.message);
      if (!inserted) {
        return { success: false, status: 503, error: "Server busy, try again later" };
      }
    }

    const publicMessage = {
      id: inserted.id,
      username,
      displayName: resolvedDisplayName,
      jobId: resolvedJobId,
      message: cleanMessage,
      recipient: null,
      private: false,
      timestamp: now,
    };

    if (this.historyCache) {
      this.historyCache.push(publicMessage);
      if (this.historyCache.length > LIMITS.historyLimit) this.historyCache.shift();
    }

    return { success: true, message: publicMessage };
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
      jobId: sanitizeJobId(data.jobId),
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
  // VISUAL STATE
  // ---------------------------------------------------------------

  async recordVisual(ws, attachment, args, displayName) {
    const visualName = args[0];
    if (typeof visualName !== "string" || !VISUAL_NAME_RE.test(visualName)) {
      return;
    }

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
    if (!pasteId) return;

    // Same visual, same paste: nothing changed, so no write and no message.
    if (existing && existing.paste_id === pasteId) return;

    if (!(await this.takeLimit("visual-add", owner.toLowerCase(), LIMITS.visualAddsPerOwner, 60000))) {
      this.sendSocketError(ws, "Visual rate limit exceeded");
      return;
    }

    let id;
    if (existing) {
      this.sql.exec("UPDATE visuals SET paste_id = ?, created_at = ? WHERE id = ?", pasteId, Date.now(), existing.id);
      id = existing.id;
    } else {
      const counts = this.sql
        .exec(
          `SELECT
             (SELECT COUNT(*) FROM visuals WHERE owner = ?) AS mine,
             (SELECT COUNT(*) FROM visuals) AS total`,
          owner
        )
        .toArray()[0];
      if (counts.mine >= LIMITS.maxVisualsPerOwner || counts.total >= LIMITS.maxVisualsTotal) {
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

    this.visualCache = null;
    this.broadcastRaw({
      type: "visual_add",
      visual: { id, owner, displayName, name: visualName, pasteId, timestamp: Date.now() },
    });
  }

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

    if (rows.length) this.visualCache = null;
    this.broadcastRemoved(rows);
  }

  broadcastRemoved(rows) {
    if (!rows.length) return;
    this.broadcastRaw({
      type: "visual_remove",
      visuals: rows.map((r) => ({ id: r.id, owner: r.owner, name: r.visual_name })),
    });
  }

  // Active visuals whose owner is online. Cached in memory: the database is only
  // read after something changed, not on every connection.
  getActiveVisuals() {
    if (this.visualCache) return this.visualCache;
    try {
      const list = this.sql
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
      this.visualCache = list;
      return list;
    } catch (err) {
      console.error("visual list failed:", err && err.message);
      return [];
    }
  }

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
    if (rows.length) this.visualCache = null;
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

  // Chat history, loaded from the database ONCE and then kept in memory.
  getPublicHistory() {
    if (this.historyCache) return this.historyCache;
    try {
      const list = this.sql
        .exec(
          `SELECT id, username, display_name, job_id, message, created_at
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
          jobId: m.job_id || null,
          message: m.message,
          recipient: null,
          private: false,
          timestamp: m.created_at,
        }));
      this.historyCache = list;
      return list;
    } catch (err) {
      console.error("history load failed:", err && err.message);
      return [];
    }
  }

  async webSocketClose(ws) {
    try {
      const attachment = ws.deserializeAttachment();
      if (!attachment?.username) return;

      // If this was the owner's LAST open socket (sender + listener = 2 sockets),
      // start the countdown to remove their visuals.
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
      if (stillOnline) return;

      const changed = this.writeCount(
        "UPDATE visuals SET owner_offline_at = ? WHERE owner = ? AND owner_offline_at IS NULL",
        Date.now(),
        attachment.username
      );
      if (changed === undefined || changed > 0) {
        this.visualCache = null;
        await this.scheduleVisualCleanup();
      }
    } catch (err) {
      console.error("close handling failed:", err && err.message);
    }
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

    // Cheap checks BEFORE touching the Durable Object, so junk requests cost nothing.
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
        return json({ error: "WebSocket upgrade required" }, 426);
      }
      if (!validUsername(url.searchParams.get("username") || "")) {
        return json({ error: "Invalid username" }, 400);
      }
    }

    const ip = getIp(request);
    const { success } = await env.CHAT_RATE_LIMIT.limit({ key: ip });
    if (!success) {
      return json({ error: "Too many requests. Try again later." }, 429, { "Retry-After": "10" });
    }

    try {
      const room = env.CHAT_ROOM.getByName("GLOBAL");
      return await room.fetch(request);
    } catch (err) {
      console.error("room error:", err && err.message);
      return json({ error: "Server busy. Try again later." }, 503, { "Retry-After": "60" });
    }
  },
};
