-- پاک کردن اطلاعات اولیه (اطلاعاتی که از سایت اصلی گرفته شده)
-- این دستور را در بخش SQL دیتابیس (Neon یا Vercel Postgres) یک بار اجرا کنید.
-- بعد از اجرا، سایت خالی می‌شود و اطلاعات اولیه دیگر برنمی‌گردد.

DELETE FROM state_chunks;
DELETE FROM state_meta;
DELETE FROM messages;
DELETE FROM file_chunks;
DELETE FROM files;

-- ردیف seed در app_meta دست‌نخورده می‌ماند تا اطلاعات اولیه دوباره بارگذاری نشود.
-- اگر بخواهید اطلاعات اولیه دوباره بارگذاری شود، این خط را هم اجرا کنید:
-- DELETE FROM app_meta;
