/* این بسته از قبل ساخته شده است؛ فایل‌های آماده در dist هستند. */
import fs from "node:fs";

if (!fs.existsSync("dist/index.html")) {
  console.error("dist/index.html پیدا نشد.");
  process.exit(1);
}
console.log("dist آماده است.");
