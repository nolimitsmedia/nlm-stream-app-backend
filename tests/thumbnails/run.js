// NLM Streaming App: archived-recording thumbnail regression test (Dec 2026).
// Usage from the server folder: node tests/thumbnails/run.js  (needs ffmpeg on PATH)
// Real ffmpeg + fake Bunny (CDN with Range, storage API needing AccessKey).
const fs = require("fs"), os = require("os"), path = require("path"), http = require("http");
const { spawn } = require("child_process");
const serverPath = process.argv[2] || path.resolve(__dirname, "../../server.js");
const src = fs.readFileSync(serverPath, "utf8").replace(/\r\n/g, "\n");
const cut = (a, b) => { const i = src.indexOf(a), j = src.indexOf(b, i); if (i < 0 || j < 0) throw new Error("missing " + a); return src.slice(i, j); };
const { spawnSync } = require("child_process");
if (spawnSync("ffmpeg", ["-version"]).status !== 0) { console.log("SKIP: ffmpeg not found on PATH (runs on the server)"); process.exit(0); }
const media = fs.mkdtempSync(path.join(os.tmpdir(), "thumbmedia-"));
for (const [name, secs] of [["long.mp4", 8], ["short.mp4", 2]]) {
  const r = spawnSync("ffmpeg", ["-loglevel", "error", "-y", "-f", "lavfi", "-i", "testsrc=size=320x180:rate=30", "-t", String(secs), "-c:v", "libx264", "-pix_fmt", "yuv420p", path.join(media, name)]);
  if (r.status !== 0) { console.log("SKIP: ffmpeg cannot encode test video"); process.exit(0); }
}
const helpers = cut("const safeRecordingSegment = (value) =>", "const quotePath =") +
  cut("const getRecordingAbsolutePath = (streamKey, fileName) =>", "const isFileStable =");
const hasRestore = src.includes("const THUMBNAIL_RESTORE_RETRY_MS");
const restore = hasRestore ? cut("const THUMBNAIL_RESTORE_RETRY_MS", "// \"Record all incoming streams\" toggle") : "";
const dto = cut("const mapRecordingRowToDto = (row, channelName = null) =>", "const upsertRecordingRowFromFile =");
const archiver = cut("const archiveRecordingRow = async (recording) =>", "const archiveReadyRecordingsForOrganization");

const root = fs.mkdtempSync(path.join(os.tmpdir(), "thumb-"));
const hits = [];
const srv = http.createServer((req, res) => {
  const u = decodeURIComponent(req.url); hits.push(u);
  let file = null, ok = true;
  if (u.startsWith("/cdn/")) file = u.includes("cdn-broken") ? null : u.slice(5);
  if (u.startsWith("/storage/zone-own/")) { ok = req.headers.accesskey === "KEY"; file = u.slice("/storage/zone-own/".length); }
  const map = { "manual recording/sk/2026/12/23/manual-1.mp4": "long.mp4", "sk/2026/12/23/auto-1.mp4": "long.mp4",
    "sk/short.mp4": "short.mp4", "sk/only-storage.mp4": "long.mp4" };
  const f = ok && file && map[file] && path.join(media, map[file]);
  if (!f) { res.statusCode = ok ? 404 : 401; return res.end(); }
  const size = fs.statSync(f).size, range = /bytes=(\d+)-(\d*)/.exec(req.headers.range || "");
  if (range) { const s = +range[1], e = range[2] ? +range[2] : size - 1; res.writeHead(206, { "Content-Range": `bytes ${s}-${e}/${size}`, "Content-Length": e - s + 1, "Accept-Ranges": "bytes" }); fs.createReadStream(f, { start: s, end: e }).pipe(res); }
  else { res.writeHead(200, { "Content-Length": size, "Accept-Ranges": "bytes" }); fs.createReadStream(f).pipe(res); }
});
srv.listen(0, async () => {
  const port = srv.address().port, base = `http://127.0.0.1:${port}`;
  const rows = [
    { id: 1, organization_id: 7, stream_key: "sk", filename: "manual-1.flv", mp4_filename: "manual-1.mp4", thumbnail_filename: "manual-1.jpg", archive_status: "archived", bunny_storage_path: "manual recording/sk/2026/12/23/manual-1.mp4", bunny_cdn_url: `${base}/cdn/manual recording/sk/2026/12/23/manual-1.mp4` },
    { id: 2, organization_id: 7, stream_key: "sk", filename: "auto-1.mp4", mp4_filename: null, file_type: "mp4", thumbnail_filename: null, archive_status: "archived", bunny_storage_path: "sk/2026/12/23/auto-1.mp4", bunny_cdn_url: `${base}/cdn/sk/2026/12/23/auto-1.mp4` },
    { id: 3, organization_id: 7, stream_key: "sk", filename: "short.mp4", thumbnail_filename: "short.jpg", archive_status: "archived", bunny_storage_path: "sk/short.mp4", bunny_cdn_url: `${base}/cdn/sk/short.mp4` },
    { id: 4, organization_id: 7, stream_key: "sk", filename: "only-storage.mp4", thumbnail_filename: "only-storage.jpg", archive_status: "archived", bunny_storage_path: "sk/only-storage.mp4", bunny_cdn_url: `${base}/cdn-broken/x.mp4` },
    { id: 5, organization_id: 7, stream_key: "sk", filename: "gone.mp4", thumbnail_filename: "gone.jpg", archive_status: "archived", bunny_storage_path: "sk/gone.mp4", bunny_cdn_url: `${base}/cdn/sk/gone.mp4` },
    { id: 6, organization_id: 7, stream_key: "sk", filename: "local.mp4", mp4_filename: "local.mp4", thumbnail_filename: "local.jpg", archive_status: "local" },
  ];
  const updates = []; let restoreQueries = 0;
  const pool = { query: async (sql, p = []) => {
    if (/FROM recordings\s+WHERE stream_key = \$1\s+AND archive_status = 'archived'/.test(sql)) {
      restoreQueries++;
      const re = /regexp_replace\(COALESCE\(mp4_filename, ''\), '\\\.\[\^\.\]\+\$', ''\)/; if (!re.test(sql)) throw new Error("SQL regex changed: " + sql);
      const strip = (v) => String(v || "").replace(/\.[^.]+$/, "");
      const r = rows.filter((x) => x.stream_key === p[0] && x.archive_status === "archived" && x.bunny_storage_path && (x.thumbnail_filename === p[1] || strip(x.mp4_filename) === p[2] || strip(x.filename) === p[2])).sort((a, b) => b.id - a.id);
      return { rows: r.slice(0, 1) };
    }
    if (/FROM organizations WHERE id = \$1/.test(sql)) return { rows: [{ bunny_storage_zone_name: "zone-own", bunny_storage_zone_hostname: `127.0.0.1:${port}/storage`, bunny_storage_zone_password: "KEY" }] };
    if (/UPDATE recordings\s+SET thumbnail_filename/.test(sql)) { updates.push(p); return { rows: [] }; }
    return { rows: [] };
  }};
  const ctx = { fs, path, os, spawn, pool, console: { log() {}, error() {} },
    RECORDINGS_LIVE_ROOT: root, CLIENT_URL: "https://c.test", BUNNY_RECORDINGS_CDN_URL: "https://cdn.test",
    BUNNY_STORAGE_HOSTNAME: "", BUNNY_STORAGE_ZONE: "", BUNNY_STORAGE_API_KEY: "",
    formatRecordingThumbnailUrl: (s, f) => `thumb:${s}/${f}`, formatRecordingPlaybackUrl: () => "p", formatRecordingUrl: () => "u",
    getOrgBunnyZoneCreds: (o) => ({ zoneCreds: { zoneName: o.bunny_storage_zone_name, hostname: o.bunny_storage_zone_hostname, apiKey: o.bunny_storage_zone_password } }) };
  // storage URL is https://host/zone/path; point "https" at our http server by rewriting in spawn
  const realSpawn = spawn; ctx.spawn = (cmd, args) => realSpawn(cmd, args.map((a) => a.replace(/^https:\/\/127\.0\.0\.1/, "http://127.0.0.1")));
  const body = helpers + restore + dto + "\nreturn { mapRecordingRowToDto, ensureRecordingThumbnail: typeof ensureRecordingThumbnail === 'function' ? ensureRecordingThumbnail : null, thumbnailRestoreRecentlyFailed: typeof thumbnailRestoreRecentlyFailed === 'function' ? thumbnailRestoreRecentlyFailed : null };";
  const api = new Function(...Object.keys(ctx), body)(...Object.values(ctx));
  let pass = 0, fail = 0; const ok = (n, c, i) => { c ? pass++ : fail++; console.log(`${c ? "PASS" : "FAIL"} ${n}${c ? "" : " " + JSON.stringify(i)}`); };
  const isJpeg = (p) => { try { const b = fs.readFileSync(p); return b[0] === 0xff && b[1] === 0xd8 && b.length > 500; } catch { return false; } };
  const dtoThumb = (r) => api.mapRecordingRowToDto(r).thumbnail_url;

  ok("T1 archiver no longer deletes the local thumbnail", !/recording\.thumbnail_filepath,\s*\]\.filter\(Boolean\)/.test(archiver) && !/filesToRemove = \[[^\]]*thumbnail_filepath/.test(archiver));
  if (!api.ensureRecordingThumbnail) { ok("T2 thumbnail restore exists", false); console.log(`\n${pass}/${pass + fail} passed`); process.exit(1); }

  ok("T2 list shows thumbnail URL for archived manual clip", dtoThumb(rows[0]) === "thumb:sk/manual-1.jpg", dtoThumb(rows[0]));
  ok("T3 archived auto recording without a thumbnail gets one offered", dtoThumb(rows[1]) === "thumb:sk/auto-1.jpg", dtoThumb(rows[1]));
  ok("T4 local recording with missing thumbnail -> placeholder, not broken image", dtoThumb(rows[5]) === null, dtoThumb(rows[5]));

  const p1 = await api.ensureRecordingThumbnail("sk", "manual-1.jpg");
  ok("T5 manual clip thumbnail rebuilt from CDN as a real JPEG", p1 === path.join(root, "sk", "manual-1.jpg") && isJpeg(p1), { p1, hits });
  ok("T6 CDN URL with spaces fetched correctly", hits.some((h) => h.startsWith("/cdn/manual recording/")), hits);
  ok("T7 row updated with restored thumbnail", updates.some((u) => u[0] === 1 && u[1] === "manual-1.jpg"), updates);
  const q = restoreQueries; const again = await api.ensureRecordingThumbnail("sk", "manual-1.jpg");
  ok("T8 second request served from disk, no rebuild", again === p1 && restoreQueries === q);

  const p2 = await api.ensureRecordingThumbnail("sk", "auto-1.jpg");
  ok("T9 auto recording thumbnail created", isJpeg(p2) && updates.some((u) => u[0] === 2), updates);
  const p3 = await api.ensureRecordingThumbnail("sk", "short.jpg");
  ok("T10 clip shorter than 5s still gets a thumbnail", isJpeg(p3));
  const p4 = await api.ensureRecordingThumbnail("sk", "only-storage.jpg");
  ok("T11 falls back to storage API with AccessKey when CDN fails", isJpeg(p4) && hits.some((h) => h.startsWith("/storage/zone-own/sk/only-storage.mp4")));

  const [a, b] = await Promise.all([api.ensureRecordingThumbnail("sk", "gone.jpg"), api.ensureRecordingThumbnail("sk", "gone.jpg")]);
  ok("T12 file gone from Bunny -> null, no crash", a === null && b === null);
  ok("T13 no leftover .part file", !fs.existsSync(path.join(root, "sk", "gone.jpg.part")));
  ok("T14 failed thumbnail then shows placeholder in list", dtoThumb(rows[4]) === null, dtoThumb(rows[4]));
  const q2 = restoreQueries; await api.ensureRecordingThumbnail("sk", "gone.jpg");
  ok("T15 failure is not retried on every page load", restoreQueries === q2);
  ok("T16 path traversal rejected", (await api.ensureRecordingThumbnail("sk", "../../etc/passwd")) === null && (await api.ensureRecordingThumbnail("sk", "x.mp4")) === null);
  ok("T17 unknown recording -> null", (await api.ensureRecordingThumbnail("sk", "nothing.jpg")) === null);
  console.log(`\n${pass}/${pass + fail} passed`); srv.close(); process.exit(fail ? 1 : 0);
});
