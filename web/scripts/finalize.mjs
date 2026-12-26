import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const distDir = path.resolve(__dirname, "..", "dist");
const rootDir = path.resolve(__dirname, "..", "..");
const staticDir = path.join(rootDir, "static");

fs.rmSync(staticDir, { recursive: true, force: true });
fs.mkdirSync(path.join(staticDir, "assets"), { recursive: true });

// Rewrite /static/assets/... to relative static/assets/... so reverse-proxy
// subpaths like /peerlink/dashboard work seamlessly alongside /dashboard!
let html = fs.readFileSync(path.join(distDir, "index.html"), "utf8");
html = html.replaceAll('"/static/assets/', '"static/assets/');
html = html.replaceAll("'/static/assets/", "'static/assets/");
const dashPath = path.join(rootDir, "dashboard.html");
fs.writeFileSync(dashPath, html, "utf8");
fs.writeFileSync(dashPath + ".gz", zlib.gzipSync(Buffer.from(html), { level: 9 }));

const assetsSrc = path.join(distDir, "assets");
let totalRaw = Buffer.byteLength(html);
let totalGz = zlib.gzipSync(Buffer.from(html), { level: 9 }).length;

for (const name of fs.readdirSync(assetsSrc)) {
  const src = path.join(assetsSrc, name);
  const dst = path.join(staticDir, "assets", name);
  const buf = fs.readFileSync(src);
  fs.writeFileSync(dst, buf);
  totalRaw += buf.length;
  if (/\.(js|css|svg|json|html)$/i.test(name)) {
    const gz = zlib.gzipSync(buf, { level: 9 });
    fs.writeFileSync(dst + ".gz", gz);
    totalGz += gz.length;
    console.log(
      `  asset ${name}: ${(buf.length / 1024).toFixed(1)} KB raw / ${(gz.length / 1024).toFixed(1)} KB gzip`
    );
  }
}

console.log(
  `TOTAL bundle (html + assets): ${(totalRaw / 1024).toFixed(1)} KB raw / ${(totalGz / 1024).toFixed(1)} KB gzip`
);
