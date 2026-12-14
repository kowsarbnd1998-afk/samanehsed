-- ------------------------------------------------------------------
-- ساخت دیتابیس سامانه HSE (PostgreSQL / Vercel Postgres / Neon / Supabase)
-- این فایل را یک بار در کنسول SQL دیتابیس اجرا کنید.
-- (سرور هم در اولین درخواست همین جدول‌ها را خودکار می‌سازد؛ اجرای دستی اختیاری است.)
-- ------------------------------------------------------------------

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
