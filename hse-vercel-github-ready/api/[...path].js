/* ------------------------------------------------------------------
 * سرور سامانه HSE — نسخهٔ Vercel (توابع Serverless + PostgreSQL)
 *
 *   GET  /api/state?rev=N   نسخه وضعیت (اگر rev برابر باشد فقط شماره نسخه)
 *   PUT  /api/state         ذخیره وضعیت با کنترل نسخه
 *   GET  /api/messages      پیام‌ها و نامه‌های جدید (since)
 *   POST /api/messages      ثبت پیام / نامه
 *   POST /api/messages/read علامت خوانده‌شدن نامه
 *   POST /api/messages/delete حذف پیام
 *   POST /api/files         بارگذاری فایل
 *   GET  /api/files/:id     دریافت فایل
 *
 * متغیر محیطی لازم: DATABASE_URL (یا POSTGRES_URL)
 * جدول‌ها در اولین درخواست به‌صورت خودکار ساخته می‌شوند.
 * ------------------------------------------------------------------ */
import pg from "pg";
import { gunzipSync } from "node:zlib";
import {
  SEED_STATE,
  SEED_REV,
  SEED_UPDATED_AT,
  SEED_UPDATED_BY,
  SEED_MESSAGES,
  SEED_FILES,
} from "../db/seed/main-site.js";

const { Pool } = pg;
const CHUNK = 200000;

/* ---------------- اتصال دیتابیس ---------------- */
function connectionString() {
  return (
    process.env.DATABASE_URL ||
    process.env.POSTGRES_URL ||
    process.env.DATABASE_URL_UNPOOLED ||
    process.env.POSTGRES_URL_NON_POOLING ||
    ""
  );
}

let pool = null;
function getPool() {
  if (pool) return pool;
  const cs = connectionString();
  if (!cs) return null;
  const local = /localhost|127\.0\.0\.1/.test(cs);
  pool = new Pool({
    connectionString: cs,
    max: 3,
    ssl: local ? false : { rejectUnauthorized: false },
  });
  pool.on("error", () => {
    /* اتصال بیکار قطع شد؛ استخر خودش دوباره وصل می‌شود */
  });
  return pool;
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS state_meta (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  rev INTEGER NOT NULL,
  updated_at BIGINT NOT NULL,
  updated_by TEXT
);
CREATE TABLE IF NOT EXISTS state_chunks (
  chunk INTEGER PRIMARY KEY,
  data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
  id BIGSERIAL PRIMARY KEY,
  kind TEXT NOT NULL DEFAULT 'chat',
  channel TEXT DEFAULT '',
  author TEXT DEFAULT '',
  role TEXT DEFAULT '',
  recipient TEXT DEFAULT '',
  subject TEXT DEFAULT '',
  body TEXT NOT NULL DEFAULT '',
  created_at BIGINT NOT NULL,
  read_at BIGINT,
  file_id BIGINT,
  file_name TEXT,
  file_type TEXT,
  file_size BIGINT,
  cc JSONB DEFAULT '[]'::jsonb,
  tags JSONB DEFAULT '[]'::jsonb
);
CREATE INDEX IF NOT EXISTS messages_created ON messages (id);
CREATE TABLE IF NOT EXISTS files (
  id BIGSERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  type TEXT,
  size BIGINT,
  created_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS file_chunks (
  file_id BIGINT NOT NULL,
  chunk INTEGER NOT NULL,
  data TEXT NOT NULL,
  PRIMARY KEY (file_id, chunk)
);
CREATE TABLE IF NOT EXISTS app_meta (
  key TEXT PRIMARY KEY,
  value TEXT
);
`;

let schemaReady = null;
async function ensureSchema() {
  if (schemaReady) return schemaReady;
  const db = getPool();
  if (!db) throw new Error("database-not-configured");
  schemaReady = db.query(SCHEMA).catch((error) => {
    schemaReady = null;
    throw error;
  });
  return schemaReady;
}

/* ---------------- کمکی‌ها ---------------- */
function parseList(value) {
  if (!value) return [];
  if (Array.isArray(value)) return value;
  try {
    const parsed = JSON.parse(value);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

function toMessage(row) {
  const num = (v) => (v === null || v === undefined ? 0 : Number(v));
  return {
    id: num(row.id),
    kind: row.kind || "chat",
    channel: row.channel || "",
    author: row.author || "",
    role: row.role || "",
    recipient: row.recipient || "",
    subject: row.subject || "",
    body: row.body || "",
    file:
      row.file_id !== null && row.file_id !== undefined
        ? {
            id: num(row.file_id),
            name: row.file_name || "فایل",
            type: row.file_type || "",
            size: num(row.file_size),
          }
        : null,
    cc: parseList(row.cc),
    tags: parseList(row.tags),
    createdAt: num(row.created_at),
    readAt: num(row.read_at),
  };
}

async function readState(db) {
  const meta = await db.query("SELECT rev, updated_at, updated_by FROM state_meta WHERE id = 1");
  if (!meta.rows.length) return { rev: 0, updatedAt: 0, updatedBy: "", data: "" };
  const row = meta.rows[0];
  const rows = await db.query("SELECT data FROM state_chunks ORDER BY chunk ASC");
  const data = rows.rows.map((r) => r.data).join("");
  return { rev: Number(row.rev), updatedAt: Number(row.updated_at), updatedBy: row.updated_by || "", data };
}

/* ---------------- اطلاعات اولیه ----------------
 * فقط یک بار و فقط وقتی دیتابیس خالی است اجرا می‌شود.
 * برای حذف اطلاعات اولیه: در دیتابیس جدول‌های state_* و messages و files را خالی کنید؛
 * ردیف seed در app_meta مانع اجرای دوباره می‌شود.
 */
let seedPromise = null;
async function seedIfEmpty(db) {
  if (!SEED_STATE) return;
  if (!seedPromise) {
    seedPromise = doSeed(db).catch((error) => {
      seedPromise = null;
      throw error;
    });
  }
  return seedPromise;
}

async function doSeed(db) {
  const done = await db.query("SELECT value FROM app_meta WHERE key = 'seed'");
  if (done.rows.length) return;
  const client = await db.connect();
  try {
    await client.query("BEGIN");
    await client.query("SELECT pg_advisory_xact_lock(424243)");
    const flag = await client.query("SELECT value FROM app_meta WHERE key = 'seed'");
    if (flag.rows.length) {
      await client.query("ROLLBACK");
      return;
    }
    const meta = await client.query("SELECT rev FROM state_meta WHERE id = 1");
    if (!meta.rows.length) {
      const parts = chunksOf(SEED_STATE);
      for (let i = 0; i < parts.length; i += 1) {
        await client.query("INSERT INTO state_chunks (chunk, data) VALUES ($1, $2)", [i, parts[i]]);
      }
      await client.query("INSERT INTO state_meta (id, rev, updated_at, updated_by) VALUES (1, $1, $2, $3)", [
        SEED_REV,
        SEED_UPDATED_AT || Date.now(),
        SEED_UPDATED_BY || "seed",
      ]);
    }
    const msgCount = await client.query("SELECT COUNT(*)::int AS n FROM messages");
    if (!msgCount.rows[0].n) {
      for (const m of SEED_MESSAGES || []) {
        await client.query(
          `INSERT INTO messages
            (kind, channel, author, role, recipient, subject, body, created_at, read_at, file_id, file_name, file_type, file_size, cc, tags)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
          [
            String(m.kind || "chat").slice(0, 20),
            String(m.channel || "").slice(0, 120),
            String(m.author || "").slice(0, 80),
            String(m.role || "").slice(0, 20),
            String(m.recipient || "").slice(0, 80),
            String(m.subject || "").slice(0, 160),
            String(m.body || "").slice(0, 4000),
            Number(m.createdAt) || Date.now(),
            Number(m.readAt) || null,
            m.file ? Number(m.file.id) || null : null,
            m.file ? String(m.file.name || "").slice(0, 160) : null,
            m.file ? String(m.file.type || "").slice(0, 120) : null,
            m.file ? Number(m.file.size) || 0 : null,
            JSON.stringify(Array.isArray(m.cc) ? m.cc : []),
            JSON.stringify(Array.isArray(m.tags) ? m.tags : []),
          ]
        );
      }
    }
    const fileCount = await client.query("SELECT COUNT(*)::int AS n FROM files");
    if (!fileCount.rows[0].n) {
      for (const f of SEED_FILES || []) {
        const id = Number(f.id) || null;
        if (id) {
          await client.query("INSERT INTO files (id, name, type, size, created_at) VALUES ($1,$2,$3,$4,$5)", [
            id,
            String(f.name || "فایل").slice(0, 160),
            String(f.type || "application/octet-stream").slice(0, 120),
            Number(f.size) || 0,
            Number(f.createdAt) || Date.now(),
          ]);
        } else {
          const inserted = await client.query("INSERT INTO files (name, type, size, created_at) VALUES ($1,$2,$3,$4) RETURNING id", [
            String(f.name || "فایل").slice(0, 160),
            String(f.type || "application/octet-stream").slice(0, 120),
            Number(f.size) || 0,
            Number(f.createdAt) || Date.now(),
          ]);
          f.id = Number(inserted.rows[0].id);
        }
        const data = String(f.base64 || "");
        for (let i = 0, chunk = 0; i < data.length; i += CHUNK, chunk += 1) {
          await client.query("INSERT INTO file_chunks (file_id, chunk, data) VALUES ($1, $2, $3)", [
            Number(f.id),
            chunk,
            data.slice(i, i + CHUNK),
          ]);
        }
      }
      await client.query("SELECT setval(pg_get_serial_sequence('files','id'), (SELECT COALESCE(MAX(id), 1) FROM files))");
    }
    await client.query("INSERT INTO app_meta (key, value) VALUES ('seed', $1) ON CONFLICT (key) DO NOTHING", [
      new Date().toISOString(),
    ]);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}

function chunksOf(text) {
  const out = [];
  for (let i = 0; i < text.length; i += CHUNK) out.push(text.slice(i, i + CHUNK));
  if (!out.length) out.push("");
  return out;
}

function readJsonBody(req) {
  const encoding = String((req.headers && req.headers["content-encoding"]) || "").toLowerCase();
  if (Buffer.isBuffer(req.body)) {
    try {
      const text = encoding.includes("gzip") ? gunzipSync(req.body).toString("utf8") : req.body.toString("utf8");
      return JSON.parse(text);
    } catch {
      return null;
    }
  }
  if (req.body && typeof req.body === "object") return req.body;
  if (typeof req.body === "string") {
    try {
      return JSON.parse(req.body);
    } catch {
      return null;
    }
  }
  return null;
}

/* ---------------- مسیرها ---------------- */
export default async function handler(req, res) {
  res.setHeader("cache-control", "no-store");

  const raw = req.query.path;
  const segments = (Array.isArray(raw) ? raw : raw ? String(raw).split("/") : []).filter(Boolean);
  const path = "/api/" + segments.join("/");
  const method = req.method || "GET";
  const url = new URL(req.url || path, "http://localhost");

  if (method === "OPTIONS") {
    res.setHeader("access-control-allow-methods", "GET,PUT,POST");
    return res.status(204).end();
  }

  try {
    await ensureSchema();
  } catch (error) {
    if (String(error && error.message) === "database-not-configured") {
      return res.status(503).json({ error: "database-not-configured" });
    }
    return res.status(500).json({ error: "server-error", message: String(error && error.message) });
  }

  const db = getPool();

  try {
    /* --- وضعیت برنامه --- */
    if (path === "/api/state" && method === "GET") {
      await seedIfEmpty(db);
      const current = await readState(db);
      const wantRev = Number(url.searchParams.get("rev"));
      if (Number.isFinite(wantRev) && wantRev === current.rev && current.rev > 0) {
        return res.status(200).json({ rev: current.rev, updatedAt: current.updatedAt, data: null });
      }
      return res.status(200).json(current);
    }

    if (path === "/api/state" && method === "PUT") {
      const body = readJsonBody(req);
      if (!body || typeof body.data !== "string") return res.status(400).json({ error: "invalid-body" });
      const client = await db.connect();
      try {
        await client.query("BEGIN");
        await client.query("SELECT pg_advisory_xact_lock(424242)");
        const meta = await client.query("SELECT rev FROM state_meta WHERE id = 1");
        const currentRev = meta.rows.length ? Number(meta.rows[0].rev) : 0;
        const baseRev = Number(body.rev);
        if (currentRev > 0 && Number.isFinite(baseRev) && baseRev !== currentRev) {
          await client.query("ROLLBACK");
          return res.status(409).json({ error: "conflict", rev: currentRev });
        }
        const nextRev = currentRev + 1;
        await client.query("DELETE FROM state_chunks");
        const parts = chunksOf(body.data);
        for (let i = 0; i < parts.length; i += 1) {
          await client.query("INSERT INTO state_chunks (chunk, data) VALUES ($1, $2)", [i, parts[i]]);
        }
        await client.query(
          `INSERT INTO state_meta (id, rev, updated_at, updated_by) VALUES (1, $1, $2, $3)
           ON CONFLICT (id) DO UPDATE SET rev = EXCLUDED.rev, updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by`,
          [nextRev, Date.now(), String(body.by || "").slice(0, 80)]
        );
        await client.query("COMMIT");
        return res.status(200).json({ ok: true, rev: nextRev });
      } catch (error) {
        await client.query("ROLLBACK").catch(() => {});
        throw error;
      } finally {
        client.release();
      }
    }

    /* --- پیام‌ها و نامه‌ها --- */
    if (path === "/api/messages" && method === "GET") {
      await seedIfEmpty(db);
      const since = Number(url.searchParams.get("since") || 0) || 0;
      const rows = await db.query("SELECT * FROM messages WHERE id > $1 ORDER BY id ASC LIMIT 500", [since]);
      return res.status(200).json({ items: rows.rows.map(toMessage) });
    }

    if (path === "/api/messages" && method === "POST") {
      const body = readJsonBody(req);
      if (!body || !String(body.body || "").trim()) return res.status(400).json({ error: "empty" });
      const file = body.file || null;
      const cc = Array.isArray(body.cc) ? body.cc.slice(0, 50).map((x) => String(x).slice(0, 80)) : [];
      const tags = Array.isArray(body.tags) ? body.tags.slice(0, 50).map((x) => String(x).slice(0, 80)) : [];
      const inserted = await db.query(
        `INSERT INTO messages
          (kind, channel, author, role, recipient, subject, body, created_at, file_id, file_name, file_type, file_size, cc, tags)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) RETURNING *`,
        [
          String(body.kind || "chat").slice(0, 20),
          String(body.channel || "").slice(0, 120),
          String(body.author || "").slice(0, 80),
          String(body.role || "").slice(0, 20),
          String(body.recipient || "").slice(0, 80),
          String(body.subject || "").slice(0, 160),
          String(body.body || "").slice(0, 4000),
          Date.now(),
          file ? Number(file.id) || null : null,
          file ? String(file.name || "").slice(0, 160) : null,
          file ? String(file.type || "").slice(0, 120) : null,
          file ? Number(file.size) || 0 : null,
          JSON.stringify(cc),
          JSON.stringify(tags),
        ]
      );
      return res.status(200).json({ ok: true, item: toMessage(inserted.rows[0]) });
    }

    if (path === "/api/messages/read" && method === "POST") {
      const body = readJsonBody(req);
      const id = Number(body && body.id);
      if (!id) return res.status(400).json({ error: "invalid" });
      await db.query("UPDATE messages SET read_at = $1 WHERE id = $2 AND read_at IS NULL", [Date.now(), id]);
      return res.status(200).json({ ok: true });
    }

    if (path === "/api/messages/delete" && method === "POST") {
      const body = readJsonBody(req);
      const id = Number(body && body.id);
      const author = String((body && body.author) || "");
      const isManager = String((body && body.role) || "") === "manager";
      if (!id || (!author && !isManager)) return res.status(400).json({ error: "invalid" });
      if (isManager) {
        await db.query("DELETE FROM messages WHERE id = $1", [id]);
      } else {
        await db.query("DELETE FROM messages WHERE id = $1 AND author = $2", [id, author]);
      }
      return res.status(200).json({ ok: true });
    }

    /* --- فایل‌ها --- */
    if (path === "/api/files" && method === "POST") {
      const body = readJsonBody(req);
      const rawData = body && typeof body.data === "string" ? body.data : "";
      if (!rawData) return res.status(400).json({ error: "empty" });
      if (rawData.length > 3000000) return res.status(413).json({ error: "too-large" });
      const base64 = rawData.includes(",") ? rawData.slice(rawData.indexOf(",") + 1) : rawData;
      const name = String(body.name || "فایل").slice(0, 160);
      const type = String(body.type || "application/octet-stream").slice(0, 120);

      const client = await db.connect();
      try {
        await client.query("BEGIN");
        const inserted = await client.query(
          "INSERT INTO files (name, type, size, created_at) VALUES ($1, $2, $3, $4) RETURNING id",
          [name, type, base64.length, Date.now()]
        );
        const id = Number(inserted.rows[0].id);
        for (let i = 0, chunk = 0; i < base64.length; i += CHUNK, chunk += 1) {
          await client.query("INSERT INTO file_chunks (file_id, chunk, data) VALUES ($1, $2, $3)", [
            id,
            chunk,
            base64.slice(i, i + CHUNK),
          ]);
        }
        await client.query("COMMIT");
        return res.status(200).json({ ok: true, file: { id, name, type, size: base64.length } });
      } catch (error) {
        await client.query("ROLLBACK").catch(() => {});
        throw error;
      } finally {
        client.release();
      }
    }

    if (segments[0] === "files" && segments.length >= 2 && method === "GET") {
      const id = Number(segments[1]);
      if (!id) return res.status(400).json({ error: "invalid" });
      const meta = await db.query("SELECT * FROM files WHERE id = $1", [id]);
      if (!meta.rows.length) return res.status(404).json({ error: "not-found" });
      const rows = await db.query("SELECT data FROM file_chunks WHERE file_id = $1 ORDER BY chunk ASC", [id]);
      const base64 = rows.rows.map((r) => r.data).join("");
      const info = meta.rows[0];
      res.setHeader("content-type", info.type || "application/octet-stream");
      res.setHeader("cache-control", "private, max-age=86400");
      res.setHeader("content-disposition", `inline; filename*=UTF-8''${encodeURIComponent(info.name || "file")}`);
      return res.status(200).send(Buffer.from(base64, "base64"));
    }

    return res.status(404).json({ error: "not-found" });
  } catch (error) {
    return res.status(500).json({ error: "server-error", message: String(error && error.message) });
  }
}
