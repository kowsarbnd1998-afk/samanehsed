/* ------------------------------------------------------------------
 * انتقال داده‌های فعلی سایت به دیتابیس جدید (اختیاری)
 *
 * اگر می‌خواهید چک‌لیست‌ها، نامه‌ها و پیام‌های موجود از سایت فعلی
 * به نسخهٔ Vercel منتقل شوند، این را یک بار اجرا کنید:
 *
 *   DATABASE_URL="postgres://..." SRC="https://آدرس-سایت-فعلی" node db/import-from-live.mjs
 * ------------------------------------------------------------------ */
import pg from "pg";

const { Pool } = pg;
const source = (process.env.SRC || "").replace(/\/+$/, "");
const databaseUrl = process.env.DATABASE_URL || process.env.POSTGRES_URL;

if (!source || !databaseUrl) {
  console.error("استفاده: SRC=https://site DATABASE_URL=postgres://... node db/import-from-live.mjs");
  process.exit(1);
}

const pool = new Pool({
  connectionString: databaseUrl,
  ssl: /localhost|127\.0\.0\.1/.test(databaseUrl) ? false : { rejectUnauthorized: false },
});

async function getJson(path) {
  const res = await fetch(source + path, { headers: { "cache-control": "no-store" } });
  if (!res.ok) throw new Error(`${path} -> ${res.status}`);
  return res.json();
}

async function run() {
  const state = await getJson("/api/state?rev=-1");
  if (state && typeof state.data === "string" && state.data) {
    await pool.query("DELETE FROM state_chunks");
    for (let i = 0, chunk = 0; i < state.data.length; i += 200000, chunk += 1) {
      await pool.query("INSERT INTO state_chunks (chunk, data) VALUES ($1, $2)", [chunk, state.data.slice(i, i + 200000)]);
    }
    await pool.query(
      `INSERT INTO state_meta (id, rev, updated_at, updated_by) VALUES (1, $1, $2, $3)
       ON CONFLICT (id) DO UPDATE SET rev = EXCLUDED.rev, updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by`,
      [Number(state.rev) || 1, Number(state.updatedAt) || Date.now(), String(state.updatedBy || "import")]
    );
    console.log(`وضعیت برنامه منتقل شد (rev=${state.rev}).`);
  }

  const messages = await getJson("/api/messages?since=0");
  const items = Array.isArray(messages.items) ? messages.items : [];
  let copied = 0;
  for (const m of items) {
    await pool.query(
      `INSERT INTO messages
        (id, kind, channel, author, role, recipient, subject, body, created_at, read_at, file_id, file_name, file_type, file_size, cc, tags)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
       ON CONFLICT (id) DO NOTHING`,
      [
        m.id,
        m.kind || "chat",
        m.channel || "",
        m.author || "",
        m.role || "",
        m.recipient || "",
        m.subject || "",
        m.body || "",
        m.createdAt || Date.now(),
        m.readAt || null,
        m.file ? m.file.id : null,
        m.file ? m.file.name : null,
        m.file ? m.file.type : null,
        m.file ? m.file.size : 0,
        JSON.stringify(m.cc || []),
        JSON.stringify(m.tags || []),
      ]
    );
    copied += 1;
  }
  await pool.query("SELECT setval(pg_get_serial_sequence('messages','id'), GREATEST((SELECT COALESCE(MAX(id),1) FROM messages),1))");
  console.log(`${copied} پیام/نامه منتقل شد.`);
  await pool.end();
}

run().catch(async (error) => {
  console.error("خطا در انتقال داده:", error.message);
  await pool.end().catch(() => {});
  process.exit(1);
});
