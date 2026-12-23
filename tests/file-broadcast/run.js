// NLM Streaming App: File Broadcast regression test (Dec 2026).
// Usage from the server folder: node tests/file-broadcast/run.js
// Runs the real File Broadcast section of server.js against fakes.
const fs = require("fs"), os = require("os"), path = require("path"), { EventEmitter } = require("events");
const src = fs.readFileSync(process.argv[2] || path.resolve(__dirname, "../../server.js"), "utf8").replace(/\r\n/g, "\n");
const start = src.indexOf("const fileBroadcastProcesses = new Map()");
const endMarker = "/*\n|--------------------------------------------------------------------------\n| MANUAL RECORDING CLIPS";
const end = src.indexOf(endMarker, start);
if (start < 0 || end < 0) throw new Error("section not found");
const section = src.slice(start, end);

const routes = {};
const app = { get: (p, ...h) => (routes["GET " + p] = h.at(-1)), post: (p, ...h) => (routes["POST " + p] = h.at(-1)) };
const noop = () => {};
const work = fs.mkdtempSync(path.join(os.tmpdir(), "fbt-"));
const localFile = path.join(work, "local.mp4"); fs.writeFileSync(localFile, "LOCAL");
const recs = {
  1: { id: 1, organization_id: 7, mp4_filepath: localFile },
  2: { id: 2, organization_id: 7, mp4_filepath: "/gone/a.mp4", archive_status: "archived", bunny_storage_path: "manual recording/sk/2026/12/23/clip one.mp4" },
  3: { id: 3, organization_id: 7, mp4_filepath: "/gone/b.mp4", archive_status: "ready" },
  4: { id: 4, organization_id: 7, mp4_filepath: "/gone/c.mp4", archive_status: "archived", bunny_storage_path: "sk/missing.mp4" },
};
const pool = { query: async (sql, p) => {
  if (/FROM recordings/.test(sql)) return { rows: recs[p[0]] && p[1] === 7 ? [recs[p[0]]] : [] };
  if (/FROM organizations/.test(sql)) return { rows: [{ bunny_storage_zone_name: "zone-own", bunny_storage_zone_hostname: "storage.test", bunny_storage_zone_password: "KEY" }] };
  return { rows: [] };
}};
const fetchLog = []; let fetchDelay = 0;
const fetchFn = async (url, opts) => {
  fetchLog.push({ url, key: opts.headers.AccessKey });
  if (fetchDelay) await new Promise((r) => setTimeout(r, fetchDelay));
  if (url.includes("missing")) return { ok: false, status: 404, body: null };
  return { ok: true, status: 200, body: new Blob(["ARCHIVED-BYTES"]).stream() };
};
const spawned = [];
const spawn = (cmd, args) => { const p = new EventEmitter(); p.stderr = new EventEmitter(); p.args = args; p.killed = null;
  p.kill = (s) => { p.killed = s; setImmediate(() => p.emit("exit", null)); }; spawned.push(p); return p; };
let live = false;
const ctx = { app, pool, fs, os, path, spawn, fetch: fetchFn, console: { log: noop, error: noop },
  authenticateAdmin: noop, resolveOrganizationForRequest: noop, requireRole: () => noop, requireOrganizationRole: () => noop,
  getOwnedChannel: async (id) => ({ id: Number(id), stream_key: "sk_test" }), isSrsStreamLive: async () => live,
  getOrgBunnyZoneCreds: (o) => ({ zoneCreds: o.bunny_storage_zone_name ? { zoneName: o.bunny_storage_zone_name, hostname: o.bunny_storage_zone_hostname, apiKey: o.bunny_storage_zone_password } : {} }),
  BUNNY_STORAGE_HOSTNAME: "shared.test", BUNNY_STORAGE_ZONE: "shared", BUNNY_STORAGE_API_KEY: "SHARED", require };
// os.tmpdir -> our work dir so we can see temp files
ctx.os = { ...os, tmpdir: () => work };
new Function(...Object.keys(ctx), section)(...Object.values(ctx));
const tmpDir = path.join(work, "nlm-file-broadcast");
const call = async (m, p, body = {}) => { let out; const res = { status(c) { this.code = c; return this; }, json(j) { out = { code: this.code || 200, ...j }; } };
  await routes[`${m} ${p}`]({ params: { channelId: "5" }, body, organization: { id: 7 } }, res); return out; };
const S = "/api/channels/:channelId/file-broadcast/";
let pass = 0, fail = 0; const ok = (n, c, info) => { c ? pass++ : fail++; console.log(`${c ? "PASS" : "FAIL"} ${n}${c ? "" : " " + JSON.stringify(info)}`); };
const tmpFiles = () => (fs.existsSync(tmpDir) ? fs.readdirSync(tmpDir) : []);
(async () => {
  let r = await call("POST", S + "start", { recording_id: 1, loop: true });
  ok("F1 local recording still plays from disk", r.ok && spawned[0].args.includes(localFile) && fetchLog.length === 0, r);
  ok("F2 loop flag passed", spawned[0].args.includes("-stream_loop"));
  await call("POST", S + "stop"); await new Promise((r) => setImmediate(r));

  r = await call("POST", S + "start", { recording_id: 2, loop: true });
  const inArg = spawned[1] && spawned[1].args[spawned[1].args.indexOf("-i") + 1];
  ok("F3 archived recording starts (was 'missing from disk')", r.ok && r.code === 200, r);
  ok("F4 fetched from the org's own zone with its key", fetchLog[0].url === "https://storage.test/zone-own/manual%20recording/sk/2026/12/23/clip%20one.mp4" && fetchLog[0].key === "KEY", fetchLog[0]);
  ok("F5 ffmpeg reads the downloaded copy", inArg && inArg.startsWith(tmpDir) && fs.readFileSync(inArg, "utf8") === "ARCHIVED-BYTES", inArg);
  let st = await call("GET", S + "status");
  ok("F6 status shows running", st.running === true && st.recordingId === 2 && st.preparing === false, st);
  spawned[1].emit("exit", 0); await new Promise((r) => setTimeout(r, 20));
  ok("F7 temp copy deleted when broadcast ends", tmpFiles().length === 0, tmpFiles());
  st = await call("GET", S + "status"); ok("F8 status idle after exit", st.running === false, st);

  r = await call("POST", S + "start", { recording_id: 3 });
  ok("F9 not archived and not on disk -> clear 404", r.code === 404 && /missing/.test(r.message), r);
  st = await call("GET", S + "status"); ok("F10 failed start does not lock the channel", st.running === false, st);

  r = await call("POST", S + "start", { recording_id: 4 });
  ok("F11 archived but gone from Bunny -> 404 with reason", r.code === 404 && /not found in storage/.test(r.message), r);
  st = await call("GET", S + "status"); ok("F12 storage failure does not lock the channel", st.running === false, st);

  fetchDelay = 80; const nSpawn = spawned.length;
  const pending = call("POST", S + "start", { recording_id: 2 });
  await new Promise((r) => setTimeout(r, 10));
  const dup = await call("POST", S + "start", { recording_id: 2 });
  ok("F13 second click during fetch is refused", dup.code === 400, dup);
  st = await call("GET", S + "status"); ok("F14 status shows preparing during fetch", st.running && st.preparing, st);
  await call("POST", S + "stop");
  r = await pending; await new Promise((r) => setTimeout(r, 20));
  ok("F15 Stop during fetch cancels: no ffmpeg, no temp file", spawned.length === nSpawn && tmpFiles().length === 0 && /cancel/.test(r.message), { r, files: tmpFiles() });
  fetchDelay = 0;

  // stale exit must not clear a newer broadcast
  r = await call("POST", S + "start", { recording_id: 1 }); const old = spawned.at(-1);
  await call("POST", S + "stop");            // map cleared, exit fires on next tick
  r = await call("POST", S + "start", { recording_id: 1 });
  await new Promise((r) => setTimeout(r, 10));
  st = await call("GET", S + "status");
  ok("F16 old ffmpeg exiting does not clear the new broadcast", st.running === true, st);
  spawned.at(-1).emit("error", new Error("spawn ffmpeg ENOENT"));
  st = await call("GET", S + "status"); ok("F17 ffmpeg spawn error handled, channel freed", st.running === false, st);

  live = true; r = await call("POST", S + "start", { recording_id: 1 });
  ok("F18 still refuses when a real broadcast is live", r.code === 400, r);
  console.log(`\n${pass}/${pass + fail} passed`); process.exit(fail ? 1 : 0);
})().catch((e) => { console.error(e); process.exit(1); });
