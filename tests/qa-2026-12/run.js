// NLM Streaming App — QA 2026-12 live-reliability regression harness.
// Usage (from the backend root):   node tests/qa-2026-12/run.js
//
// Boots the real server.js in an isolated temp copy (mocked DB, recorded
// child_process, no .env, no outbound network) against a mock SRS, then
// asserts the December 2026 go-live fixes:
//   R*  direct-encoder reconnect grace: a short encoder drop no longer tears
//       the broadcast down; a drop that outlasts the grace still finalizes.
//   W*  token-less (legacy) SRS webhooks are refused when relayed by the
//       public reverse proxy, and still accepted from the local SRS.
//   K*  AES key URLs and ABR rendition segments carry the per-broadcast
//       session tag (nlmsid=...), so a CDN can never serve a previous
//       broadcast's key or segment.
//   L*  a venue full of viewers behind one public IP is not rate-limited.
// Exit code 0 = all checks passed. Ports 127.0.0.1:19880 / 15085.

const http = require("http");
const { spawn } = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const ROOT = path.resolve(__dirname, "..", "..");
const FIXTURE = JSON.parse(
  fs.readFileSync(path.join(__dirname, "fixture.json"), "utf8"),
);
const WORK = fs.mkdtempSync(path.join(os.tmpdir(), "nlm-qa202612-"));
const APP = path.join(WORK, "app");
fs.mkdirSync(APP);
for (const f of fs.readdirSync(ROOT)) {
  if (f.endsWith(".js")) fs.copyFileSync(path.join(ROOT, f), path.join(APP, f));
}
fs.symlinkSync(
  path.join(ROOT, "node_modules"),
  path.join(APP, "node_modules"),
  "junction",
);

const SECRET = "test-secret-not-production-0123456789abcdef";
const SRS_PORT = Number(process.env.QA_SRS_PORT || 19880);
const APP_PORT = Number(process.env.QA_APP_PORT || 15085);
const GRACE_MS = 5000; // minimum allowed grace, keeps the run short
const LIVE = FIXTURE.channels.find((c) => c.id === 201);
const OTHER = FIXTURE.channels.find((c) => c.id === 301);
const K = LIVE.stream_key;
const K2 = OTHER.stream_key;

// Mutable "what SRS is publishing" set, so tests can simulate drops.
const publishing = new Set([K, `${K}_720p`, K2]);

const mediaPlaylist = (name) =>
  [
    "#EXTM3U",
    "#EXT-X-VERSION:3",
    "#EXT-X-TARGETDURATION:4",
    "#EXT-X-MEDIA-SEQUENCE:0",
    `#EXT-X-KEY:METHOD=AES-128,URI="http://127.0.0.1:5000/api/hls/key/live/${name}-0.key",IV=0x00000000000000000000000000000000`,
    "#EXTINF:4.000,",
    `${name}-0.ts`,
    "#EXTINF:4.000,",
    `${name}-1.ts`,
    "",
  ].join("\n");

let tick = 0;
const srs = http.createServer((req, res) => {
  tick++;
  const url = new URL(req.url, "http://x");
  if (url.pathname.startsWith("/api/v1/streams")) {
    res.setHeader("content-type", "application/json");
    return res.end(
      JSON.stringify({
        code: 0,
        streams: [...publishing].map((name, i) => ({
          id: "s" + i,
          name,
          app: "live",
          vhost: "__defaultVhost__",
          publish: { active: true },
          clients: 1,
          video: { codec: "H264", width: 1920, height: 1080 },
          audio: { codec: "AAC" },
          kbps: { recv_30s: 3000 },
          frames: 100 + tick * 30,
          recv_bytes: 100000 + tick * 50000,
        })),
      }),
    );
  }
  if (url.pathname.startsWith("/api/v1/")) {
    res.setHeader("content-type", "application/json");
    return res.end('{"code":0,"data":{"ok":true}}');
  }
  const m = url.pathname.match(/^\/live\/([^/]+)\.m3u8$/);
  if (m && publishing.has(m[1])) {
    res.setHeader("content-type", "application/vnd.apple.mpegurl");
    return res.end(mediaPlaylist(m[1]));
  }
  res.statusCode = 404;
  res.end("not found");
});

let port = APP_PORT;
const results = [];
const check = (name, cond, detail) =>
  results.push({ name, pass: !!cond, detail });
async function req(method, p, body, headers = {}) {
  const r = await fetch(`http://127.0.0.1:${port}${p}`, {
    method,
    headers: {
      ...(body ? { "content-type": "application/json" } : {}),
      ...headers,
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await r.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {}
  return { status: r.status, text, json };
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function boot() {
  return new Promise((resolve, reject) => {
    const env = {
      PATH: process.env.PATH,
      HOME: WORK,
      NODE_ENV: "test",
      PORT: String(port),
      HARNESS_APP_DIR: APP + path.sep,
      JWT_SECRET: SECRET,
      DOTENV_CONFIG_PATH: path.join(WORK, "does-not-exist.env"),
      SRS_API_URL: `http://127.0.0.1:${SRS_PORT}`,
      SRS_INTERNAL_HLS_BASE_URL: `http://127.0.0.1:${SRS_PORT}`,
      SRS_HLS_ORIGIN: `http://127.0.0.1:${SRS_PORT}`,
      MEDIA_NODE_AGENT_SRS_API_URL: `http://127.0.0.1:${SRS_PORT}`,
      MOCK_SRS_PORT: String(SRS_PORT),
      TEST_FIXTURE: path.join(__dirname, "fixture.json"),
      RECORDINGS_ROOT: path.join(WORK, "rec"),
      CLIENT_URL: "http://localhost",
      CORS_ORIGINS: "http://localhost",
      MEDIA_NODE_ID: "1",
      MAILGUN_ENABLED: "false",
      ENCODER_RECONNECT_GRACE_MS: String(GRACE_MS),
    };
    const child = spawn(
      process.execPath,
      ["-r", path.join(__dirname, "preload.js"), "server.js"],
      { cwd: APP, env },
    );
    let log = "";
    let done = false;
    const onData = (d) => {
      log += d;
      if (!done && /API running on/i.test(log)) {
        done = true;
        setTimeout(() => resolve({ child, getLog: () => log }), 1500);
      }
    };
    child.stdout.on("data", onData);
    child.stderr.on("data", onData);
    child.on("exit", (c) => {
      if (!done)
        reject(new Error("server exited " + c + "\n" + log.slice(-3000)));
    });
    setTimeout(() => {
      if (!done) {
        done = true;
        resolve({ child, getLog: () => log });
      }
    }, 25000);
  });
}
const finalizes = (log, key) =>
  log
    .split("\n")
    .filter((l) => l.startsWith("[HARNESS-FINALIZE] "))
    .map((l) => JSON.parse(l.slice(19)))
    .filter((e) => e.stream === key).length;
const hook = (action, stream, headers) =>
  req(
    "POST",
    `/api/srs/${action}`,
    { action, app: "live", stream, vhost: "__defaultVhost__", client_id: "c1" },
    headers,
  );

(async () => {
  await new Promise((r) => srs.listen(SRS_PORT, "127.0.0.1", r));
  const s = await boot();

  // ---------- W. legacy webhook source guard ----------
  const viaProxy = await hook("on_unpublish", K, {
    "x-forwarded-for": "203.0.113.9",
    "x-real-ip": "203.0.113.9",
  });
  check(
    "W1 token-less on_unpublish relayed by the public proxy is refused",
    viaProxy.status === 403 && viaProxy.json?.code === 403,
    `${viaProxy.status} ${viaProxy.text.slice(0, 40)}`,
  );
  check(
    "W2 refused hook did not touch the broadcast",
    finalizes(s.getLog(), K) === 0 &&
      !/\[SRS-RECONNECT\][^\n]*/.test(s.getLog()),
    "",
  );
  const viaProxyPlay = await hook("on_play", K, {
    "x-forwarded-for": "203.0.113.9",
  });
  check(
    "W3 token-less on_play via proxy refused too",
    viaProxyPlay.status === 403,
    `${viaProxyPlay.status}`,
  );
  const local = await hook("on_play", K);
  check(
    "W4 token-less hook straight from local SRS (loopback, no proxy headers) still accepted",
    local.status === 200 && local.json?.code === 0,
    `${local.status} ${local.text.slice(0, 40)}`,
  );

  // ---------- R. encoder reconnect grace ----------
  // R1-R4: encoder drops, comes back inside the grace window.
  publishing.delete(K);
  const unpub = await hook("on_unpublish", K);
  await sleep(200);
  check(
    "R1 on_unpublish answered",
    unpub.status === 200 && unpub.json?.code === 0,
    `${unpub.status}`,
  );
  check(
    "R2 short encoder drop does NOT finalize the broadcast immediately",
    finalizes(s.getLog(), K) === 0,
    `${finalizes(s.getLog(), K)} finalize(s)`,
  );
  check(
    "R3 reconnect grace is logged",
    /\[SRS-RECONNECT\] Encoder for .* holding broadcast for 5s/.test(
      s.getLog(),
    ),
    "",
  );
  await sleep(1500);
  publishing.add(K);
  const repub = await hook("on_publish", K);
  await sleep(300);
  check(
    "R4 republish inside the window resumes the same broadcast (targets preserved)",
    repub.status === 200 &&
      /\[STREAM-TARGET-HANDOFF\] Preserving targets for .*canonical source republished/.test(
        s.getLog(),
      ),
    `${repub.status}`,
  );
  check(
    "R5 resumed broadcast skips fresh target auto-start (no duplicate Facebook/YouTube go-live)",
    /\[STREAM-TARGET-HANDOFF\] Skipping fresh target auto-start/.test(
      s.getLog(),
    ),
    "",
  );
  await sleep(GRACE_MS + 1500);
  check(
    "R6 after the window passes, the resumed broadcast is still not finalized",
    finalizes(s.getLog(), K) === 0,
    `${finalizes(s.getLog(), K)} finalize(s)`,
  );

  // R7-R8: a different encoder drops and never comes back.
  publishing.delete(K2);
  await hook("on_unpublish", K2);
  await sleep(300);
  check(
    "R7 drop of second channel is held, not finalized at once",
    finalizes(s.getLog(), K2) === 0,
    "",
  );
  await sleep(GRACE_MS + 2500);
  check(
    "R8 encoder that never returns IS finalized once the grace expires",
    finalizes(s.getLog(), K2) === 1,
    `${finalizes(s.getLog(), K2)} finalize(s)`,
  );
  check(
    "R9 finalize reason is the expired recovery window",
    /Recovery window ended for .*finalizing the channel as a real source end/.test(
      s.getLog(),
    ),
    "",
  );

  // ---------- K. per-broadcast tags on keys and ABR segments ----------
  const raw = await req("GET", `/api/hls/${K}.m3u8`);
  const rawKey = (raw.text.match(/#EXT-X-KEY:[^\n]*/) || [""])[0];
  check(
    "K1 raw manifest served",
    raw.status === 200 && raw.text.startsWith("#EXTM3U"),
    `${raw.status} ${raw.text.slice(0, 40)}`,
  );
  check(
    "K2 raw manifest AES key URI is rewritten to the public route",
    /URI="\/api\/hls\/key\/live\//.test(rawKey),
    rawKey.slice(0, 120),
  );
  check(
    "K3 raw manifest AES key URI carries a non-zero session tag",
    /URI="[^"]*[?&]nlmsid=[1-9]\d*/.test(rawKey),
    rawKey.slice(0, 160),
  );
  const abr = await req("GET", `/api/abr/${K}/720p.m3u8`);
  const abrKey = (abr.text.match(/#EXT-X-KEY:[^\n]*/) || [""])[0];
  const abrSegs = abr.text
    .split("\n")
    .filter((l) => l.includes("/api/hls/seg/"));
  check(
    "K4 ABR rendition manifest served",
    abr.status === 200 && abrSegs.length === 2,
    `${abr.status} segs=${abrSegs.length}`,
  );
  check(
    "K5 every ABR segment URL carries a non-zero session tag",
    abrSegs.length === 2 && abrSegs.every((l) => /[?&]nlmsid=[1-9]\d*/.test(l)),
    abrSegs[0] || "",
  );
  check(
    "K6 ABR AES key URI carries a non-zero session tag",
    /URI="[^"]*[?&]nlmsid=[1-9]\d*/.test(abrKey),
    abrKey.slice(0, 160),
  );
  const rawTag = (rawKey.match(/nlmsid=(\d+)/) || [])[1];
  const abrTag = (abrSegs[0]?.match(/nlmsid=(\d+)/) || [])[1];
  check(
    "K7 raw and ABR paths use the same broadcast tag",
    rawTag && rawTag === abrTag,
    `${rawTag} vs ${abrTag}`,
  );

  // ---------- L. venue behind one IP ----------
  let throttled = 0;
  for (let i = 0; i < 200; i++) {
    const r = await fetch(
      `http://127.0.0.1:${port}/api/public/watch/${LIVE.playback_id}`,
    );
    await r.arrayBuffer();
    if (r.status === 429) throttled++;
  }
  check(
    "L1 200 status polls/min from one IP (≈20 viewers) are not throttled (old limit 429'd at 121)",
    throttled === 0,
    `${throttled} throttled`,
  );

  fs.writeFileSync(path.join(WORK, "boot.log"), s.getLog());
  s.child.kill("SIGKILL");
  srs.close();
  for (const r of results)
    console.log(
      `${r.pass ? "PASS" : "FAIL"}  ${r.name}  |  ${String(r.detail ?? "").slice(0, 150)}`,
    );
  console.log(`\nWorkspace (logs): ${WORK}`);
  const failed = results.filter((r) => !r.pass);
  console.log(`\n${results.length - failed.length}/${results.length} passed`);
  process.exit(failed.length ? 1 : 0);
})().catch((e) => {
  console.error("RUNNER ERROR", e);
  process.exit(2);
});
