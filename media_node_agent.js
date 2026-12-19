"use strict";

require("dotenv").config();

const http = require("http");
const https = require("https");
const fs = require("fs");
const os = require("os");
const crypto = require("crypto");
const { execFileSync, spawn } = require("child_process");

const {
  getLocalSystemMetrics,
  getSrsHealth,
  getFfmpegProcessCount,
} = require("./media_node_service");

const AGENT_VERSION = "5F.4";
// Phase 5F.4 — unique to this Agent process lifetime. The control plane uses
// this opaque value only to detect a restart; it is not a credential.
const AGENT_BOOT_ID = crypto.randomUUID();
const DEFAULT_HOST = "127.0.0.1";
const DEFAULT_PORT = 5091;
const DEFAULT_SRS_API_URL = "http://127.0.0.1:1985";
const DEFAULT_SRS_HLS_BASE_URL = "http://127.0.0.1:8080";
const MAX_RESPONSE_BYTES = 1024 * 1024;
const MAX_REQUEST_BYTES = 16 * 1024;
const JOB_RETENTION_MS = 60 * 60 * 1000;
const JOB_MAX_RUNTIME_MS = 15 * 1000;
const jobs = new Map();
const requestIds = new Map();
const PULL_SOURCE_PROBE_PROTOCOLS = new Set([
  "rtmp",
  "rtmps",
  "rtsp",
  "srt",
  "hls",
  "http_flv",
  "mpegts_udp",
  "mpegts_tcp",
]);
const PULL_SOURCE_START_PROTOCOLS = new Set([
  ...PULL_SOURCE_PROBE_PROTOCOLS,
  "rist",
]);
const STREAM_TARGET_START_PROTOCOLS = new Set(["rtmp", "rtmps", "srt"]);
const STREAM_TARGET_MIN_VERIFIED_BYTES = Math.max(
  1,
  Number(process.env.STREAM_TARGET_MIN_VERIFIED_BYTES || 1024),
);
const STREAM_TARGET_MIN_VERIFIED_OUT_TIME_MS = Math.max(
  0,
  Number(process.env.STREAM_TARGET_MIN_VERIFIED_OUT_TIME_MS || 500),
);
const STREAM_TARGET_AUDIO_MODE =
  String(process.env.STREAM_TARGET_AUDIO_MODE || "transcode").toLowerCase() ===
  "copy"
    ? "copy"
    : "transcode";
const STREAM_TARGET_SRT_AUDIO_SAMPLE_RATE = Math.max(
  8000,
  Number(process.env.STREAM_TARGET_SRT_AUDIO_SAMPLE_RATE || 44100),
);
const STREAM_TARGET_SRT_AUDIO_CHANNELS = Math.max(
  1,
  Math.min(2, Number(process.env.STREAM_TARGET_SRT_AUDIO_CHANNELS || 2)),
);
const STREAM_TARGET_INTERNAL_RTMP_BASE = String(
  process.env.STREAM_TARGET_INTERNAL_RTMP_BASE || "rtmp://127.0.0.1:1935/live",
).replace(/\/+$/, "");
const DEFAULT_PULL_SOURCE_RECONNECT_BASE_MS = 3000;
const DEFAULT_PULL_SOURCE_RECONNECT_MAX_MS = 30000;
const DEFAULT_PULL_SOURCE_RECONNECT_JITTER = 0.15;
const INTERNAL_RTMP_BASE = String(
  process.env.PULL_SOURCE_INTERNAL_RTMP_BASE || "rtmp://127.0.0.1:1935/live",
).replace(/\/+$/, "");
const RTSP_TRANSPORT = (() => {
  const value = String(process.env.PULL_SOURCE_RTSP_TRANSPORT || "tcp")
    .trim()
    .toLowerCase();
  return ["tcp", "udp", "udp_multicast", "http", "https"].includes(value)
    ? value
    : "tcp";
})();

const host = String(process.env.MEDIA_NODE_AGENT_HOST || DEFAULT_HOST).trim();
const port = Math.max(
  1,
  Math.min(65535, Number(process.env.MEDIA_NODE_AGENT_PORT || DEFAULT_PORT)),
);
const srsApiUrl = String(
  process.env.MEDIA_NODE_AGENT_SRS_API_URL ||
    process.env.SRS_API_URL ||
    DEFAULT_SRS_API_URL,
).replace(/\/$/, "");
const srsHlsBaseUrl = String(
  process.env.MEDIA_NODE_AGENT_SRS_HLS_BASE_URL || DEFAULT_SRS_HLS_BASE_URL,
).replace(/\/$/, "");
const nodeId = String(process.env.MEDIA_NODE_ID || "").trim();
const nodeName = String(process.env.MEDIA_NODE_NAME || os.hostname()).trim();
const agentToken = String(process.env.MEDIA_NODE_AGENT_TOKEN || "").trim();
const tlsCertFile = String(
  process.env.MEDIA_NODE_AGENT_TLS_CERT_FILE || "",
).trim();
const tlsKeyFile = String(
  process.env.MEDIA_NODE_AGENT_TLS_KEY_FILE || "",
).trim();
const allowInsecureRemote =
  String(process.env.MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE || "false")
    .trim()
    .toLowerCase() === "true";
const useTls = Boolean(tlsCertFile && tlsKeyFile);

if (!agentToken || agentToken.length < 32) {
  console.error(
    "[MediaNodeAgent] MEDIA_NODE_AGENT_TOKEN is required and must be at least 32 characters.",
  );
  process.exit(1);
}

if (Boolean(tlsCertFile) !== Boolean(tlsKeyFile)) {
  console.error(
    "[MediaNodeAgent] MEDIA_NODE_AGENT_TLS_CERT_FILE and MEDIA_NODE_AGENT_TLS_KEY_FILE must be configured together.",
  );
  process.exit(1);
}

function isLoopbackBind(value) {
  const normalized = String(value || "")
    .trim()
    .toLowerCase();
  return (
    normalized === "127.0.0.1" ||
    normalized === "localhost" ||
    normalized === "::1" ||
    normalized.startsWith("127.")
  );
}

if (!useTls && !isLoopbackBind(host) && !allowInsecureRemote) {
  console.error(
    "[MediaNodeAgent] Refusing non-loopback plaintext listener. Configure TLS or explicitly set MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE=true for an isolated private-network test.",
  );
  process.exit(1);
}

function timingSafeTokenEqual(receivedToken) {
  const expected = Buffer.from(agentToken, "utf8");
  const received = Buffer.from(String(receivedToken || ""), "utf8");

  if (expected.length !== received.length) {
    return false;
  }

  return crypto.timingSafeEqual(expected, received);
}

function isAuthorized(req) {
  const header = String(req.headers.authorization || "");
  const match = header.match(/^Bearer\s+(.+)$/i);
  return Boolean(match && timingSafeTokenEqual(match[1].trim()));
}

function sendJson(res, statusCode, payload) {
  const body = Buffer.from(JSON.stringify(payload));

  if (body.length > MAX_RESPONSE_BYTES) {
    const overflow = Buffer.from(
      JSON.stringify({
        ok: false,
        error: "Agent response exceeded safety limit",
      }),
    );
    res.writeHead(500, {
      "Content-Type": "application/json; charset=utf-8",
      "Content-Length": overflow.length,
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
    });
    res.end(overflow);
    return;
  }

  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": body.length,
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(body);
}

function getDiskFreeBytes() {
  try {
    const output = execFileSync("df", ["-Pk", "/"], {
      encoding: "utf8",
      timeout: 3000,
    })
      .trim()
      .split("\n");

    const row = output[output.length - 1] || "";
    const parts = row.trim().split(/\s+/);
    const availableKb = Number(parts[3] || 0);

    return Number.isFinite(availableKb) ? availableKb * 1024 : null;
  } catch {
    return null;
  }
}

async function fetchJson(url, timeoutMs = 5000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  timer.unref?.();

  try {
    const response = await fetch(url, { signal: controller.signal });

    if (!response.ok) {
      throw new Error(`HTTP ${response.status}`);
    }

    return await response.json();
  } finally {
    clearTimeout(timer);
  }
}

async function getSanitizedStreams() {
  const data = await fetchJson(`${srsApiUrl}/api/v1/streams/?count=1000`);
  const streams = Array.isArray(data?.streams) ? data.streams : [];

  return streams.map((stream) => ({
    id: stream?.id ?? null,
    vhost: stream?.vhost ?? null,
    app: stream?.app ?? null,
    name: stream?.name ?? null,
    publish_active: stream?.publish?.active === true,
    clients: Number(stream?.clients || 0),
    frames: Number(stream?.frames || 0),
    send_bytes: Number(stream?.send_bytes || 0),
    recv_bytes: Number(stream?.recv_bytes || 0),
    kbps: {
      recv_30s: Number(stream?.kbps?.recv_30s || 0),
      send_30s: Number(stream?.kbps?.send_30s || 0),
    },
  }));
}

function baseIdentity() {
  return {
    node_id: nodeId || null,
    node_name: nodeName,
    hostname: os.hostname(),
    agent_version: AGENT_VERSION,
    boot_id: AGENT_BOOT_ID,
    transport: useTls ? "https" : "http",
    pid: process.pid,
    uptime_seconds: Math.floor(process.uptime()),
    timestamp: new Date().toISOString(),
  };
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > MAX_REQUEST_BYTES) {
        const error = new Error("Request body too large");
        error.status = 413;
        reject(error);
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      try {
        const text = Buffer.concat(chunks).toString("utf8");
        resolve(text ? JSON.parse(text) : {});
      } catch {
        const error = new Error("Invalid JSON body");
        error.status = 400;
        reject(error);
      }
    });
    req.on("error", reject);
  });
}

function sanitizeJobError(job, value) {
  if (!value) return null;
  let text = String(value);
  if (job?.type === "pull_source_probe" || job?.type === "pull_source_start") {
    for (const sensitive of job.sensitive_values || []) {
      if (sensitive)
        text = text.split(String(sensitive)).join("[source-url-redacted]");
    }
    text = text.replace(
      /(?:rtmps?|rtsp|srt|https?|udp|tcp):\/\/[^\s]+/gi,
      "[source-url-redacted]",
    );
  } else if (job?.type === "stream_target_start") {
    for (const sensitive of job.sensitive_values || []) {
      if (sensitive)
        text = text.split(String(sensitive)).join("[target-url-redacted]");
    }
    text = text.replace(/(?:rtmps?|srt):\/\/[^\s]+/gi, "[target-url-redacted]");
  }
  return text;
}

function publicJob(job) {
  const startedMs = job.started_at ? Date.parse(job.started_at) : 0;
  const finishedMs = job.finished_at ? Date.parse(job.finished_at) : Date.now();
  return {
    id: job.id,
    request_id: job.request_id,
    type: job.type,
    channel_id: job.channel_id ?? null,
    source_id: job.source_id ?? null,
    target_id: job.target_id ?? null,
    protocol: job.protocol ?? null,
    persistent: job.persistent === true,
    reconnect_enabled: job.reconnect_policy?.enabled === true,
    reconnect_count: Math.max(0, Number(job.reconnect_count || 0)),
    next_retry_at: job.next_retry_at || null,
    last_process_exit_at: job.last_process_exit_at || null,
    status: job.status,
    bitrate_kbps: Math.max(0, Math.round(Number(job.bitrate_kbps || 0))),
    output_bytes: Math.max(0, Number(job.output_bytes || 0)),
    output_time_ms: Math.max(0, Number(job.output_time_ms || 0)),
    output_frames: Math.max(0, Number(job.output_frames || 0)),
    dropped_frames: Math.max(0, Number(job.dropped_frames || 0)),
    delivery_verified: job.delivery_verified === true,
    delivery_verified_at: job.delivery_verified_at || null,
    uptime_seconds:
      startedMs &&
      ["starting", "running", "reconnecting", "stopping"].includes(job.status)
        ? Math.max(0, Math.floor((finishedMs - startedMs) / 1000))
        : 0,
    created_at: job.created_at,
    started_at: job.started_at,
    finished_at: job.finished_at,
    exit_code: job.exit_code,
    signal: job.signal,
    error: sanitizeJobError(job, job.error),
    diagnostic: sanitizeJobError(job, job.diagnostic),
  };
}

function cleanupJobs() {
  const cutoff = Date.now() - JOB_RETENTION_MS;
  for (const [id, job] of jobs) {
    const finished = job.finished_at ? Date.parse(job.finished_at) : 0;
    if (finished && finished < cutoff) {
      jobs.delete(id);
      if (job.request_id) requestIds.delete(job.request_id);
    }
  }
}

function makeJob(requestId, jobType, metadata = {}) {
  const id = crypto.randomUUID();
  const now = new Date().toISOString();
  const job = {
    id,
    request_id: requestId || null,
    type: jobType,
    status: "starting",
    created_at: now,
    started_at: now,
    finished_at: null,
    exit_code: null,
    signal: null,
    error: null,
    child: null,
    timer: null,
    ...metadata,
  };
  jobs.set(id, job);
  if (requestId) requestIds.set(requestId, id);
  return job;
}

function attachJobProcess(job, child) {
  job.child = child;
  job.status = "running";
  let stderr = "";

  child.stderr.on("data", (chunk) => {
    stderr = (stderr + chunk.toString("utf8")).slice(-2048);
  });

  child.on("error", (error) => {
    job.status = "failed";
    job.error = error.message;
    job.finished_at = new Date().toISOString();
    job.child = null;
    clearTimeout(job.timer);
  });

  child.on("exit", (code, signal) => {
    job.exit_code = code;
    job.signal = signal || null;
    job.finished_at = new Date().toISOString();
    job.child = null;
    clearTimeout(job.timer);

    if (job.status === "stopping") {
      job.status = "stopped";
    } else if (code === 0) {
      job.status = "succeeded";
    } else {
      job.status = "failed";
      job.error = stderr || `FFmpeg exited with code ${code}`;
    }
  });

  job.timer = setTimeout(() => {
    if (job.child && job.status === "running") {
      job.status = "stopping";
      job.error = "Job exceeded maximum runtime";
      job.child.kill("SIGTERM");
    }
  }, JOB_MAX_RUNTIME_MS);
  job.timer.unref?.();
  return job;
}

function startFfmpegProbe(requestId, jobType = "ffmpeg_probe") {
  cleanupJobs();
  if (requestId && requestIds.has(requestId))
    return jobs.get(requestIds.get(requestId));

  const job = makeJob(requestId, jobType);
  const durationSeconds = jobType === "ffmpeg_stop_probe" ? "10" : "3";
  const args = [
    "-hide_banner",
    "-loglevel",
    "error",
    ...(jobType === "ffmpeg_stop_probe" ? ["-re"] : []),
    "-f",
    "lavfi",
    "-i",
    "testsrc=size=320x180:rate=10",
    "-t",
    durationSeconds,
    "-f",
    "null",
    "-",
  ];

  const child = spawn("ffmpeg", args, {
    stdio: ["ignore", "ignore", "pipe"],
    shell: false,
  });
  return attachJobProcess(job, child);
}

function isValidStreamKey(value) {
  return /^[A-Za-z0-9_-]{1,255}$/.test(String(value || ""));
}

function startLiveStreamProbe(requestId, channelId, streamKey) {
  cleanupJobs();
  if (requestId && requestIds.has(requestId)) {
    return jobs.get(requestIds.get(requestId));
  }

  if (!Number.isInteger(channelId) || channelId <= 0) {
    throw new Error("Invalid channel_id");
  }
  if (!isValidStreamKey(streamKey)) {
    throw new Error("Invalid stream key");
  }

  const job = makeJob(requestId, "live_stream_probe", {
    channel_id: channelId,
  });

  const inputUrl = `${srsHlsBaseUrl}/live/${encodeURIComponent(streamKey)}.m3u8`;
  const args = [
    "-hide_banner",
    "-loglevel",
    "error",
    "-i",
    inputUrl,
    "-t",
    "5",
    "-map",
    "0:v:0?",
    "-map",
    "0:a:0?",
    "-c",
    "copy",
    "-f",
    "null",
    "-",
  ];

  const child = spawn("ffmpeg", args, {
    stdio: ["ignore", "ignore", "pipe"],
    shell: false,
  });
  return attachJobProcess(job, child);
}

function normalizePullSourceProtocol(value) {
  const protocol = String(value || "")
    .trim()
    .toLowerCase()
    .replace(/-/g, "_");
  return PULL_SOURCE_START_PROTOCOLS.has(protocol) ? protocol : null;
}

function normalizeProbeProtocol(value) {
  const protocol = normalizePullSourceProtocol(value);
  return protocol && PULL_SOURCE_PROBE_PROTOCOLS.has(protocol)
    ? protocol
    : null;
}

function validatePullSourceUrl(sourceUrl, protocol) {
  const normalized = normalizePullSourceProtocol(protocol);
  if (!normalized) throw new Error("Unsupported Pull Source protocol");

  let parsed;
  try {
    parsed = new URL(String(sourceUrl || "").trim());
  } catch {
    throw new Error("Invalid pull-source probe URL");
  }

  const schemes = {
    rtmp: ["rtmp:"],
    rtmps: ["rtmps:"],
    rtsp: ["rtsp:"],
    srt: ["srt:"],
    hls: ["http:", "https:"],
    http_flv: ["http:", "https:"],
    mpegts_udp: ["udp:"],
    mpegts_tcp: ["tcp:"],
    rist: ["rist:"],
  }[normalized];

  if (!schemes.includes(parsed.protocol.toLowerCase())) {
    throw new Error("Pull-source probe protocol does not match source URL");
  }
  if (normalized === "mpegts_udp") {
    const hostname = String(parsed.hostname || "").toLowerCase();
    const port = Number(parsed.port || 0);
    if (
      !["0.0.0.0", "::", "[::]"].includes(hostname) ||
      !Number.isInteger(port) ||
      port < 1024 ||
      port > 65535
    ) {
      throw new Error(
        "MPEG-TS UDP listener must use udp://0.0.0.0:<port> (port 1024-65535)",
      );
    }
    if (
      parsed.username ||
      parsed.password ||
      parsed.search ||
      (parsed.pathname && parsed.pathname !== "/")
    ) {
      throw new Error(
        "MPEG-TS UDP listener URL must not contain credentials, a path, or query options",
      );
    }
  }
  if (normalized === "rist") {
    const raw = String(sourceUrl || "").trim();
    const hostname = String(parsed.hostname || "").toLowerCase();
    const port = Number(parsed.port || 0);

    if (
      !raw.toLowerCase().startsWith("rist://@") ||
      !["0.0.0.0", "::", "[::]"].includes(hostname) ||
      !Number.isInteger(port) ||
      port < 1024 ||
      port > 65535
    ) {
      throw new Error(
        "RIST listener must use rist://@0.0.0.0:<port> (port 1024-65535)",
      );
    }

    if (
      parsed.username ||
      parsed.password ||
      parsed.search ||
      (parsed.pathname && parsed.pathname !== "/")
    ) {
      throw new Error(
        "RIST listener URL must not contain credentials, a path, or query options",
      );
    }

    return `rist://@${hostname}:${port}`;
  }

  if (normalized === "mpegts_tcp") {
    const port = Number(parsed.port || 0);
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
      throw new Error(
        "MPEG-TS TCP source requires an explicit port from 1-65535",
      );
    }
    if (
      parsed.username ||
      parsed.password ||
      (parsed.pathname && parsed.pathname !== "/") ||
      parsed.searchParams.get("listen") === "1"
    ) {
      throw new Error(
        "MPEG-TS TCP is outbound-only and must not contain credentials, a path, or listen=1",
      );
    }
  }
  return parsed.toString();
}

function buildPersistentPullSourceArgs(sourceUrl, protocol, streamKey) {
  const normalized = normalizePullSourceProtocol(protocol);
  if (!normalized) throw new Error("Unsupported Pull Source start protocol");
  if (!isValidStreamKey(streamKey)) throw new Error("Invalid stream key");

  const input = [
    "-hide_banner",
    "-loglevel",
    "error",
    "-analyzeduration",
    "3000000",
    "-probesize",
    "1000000",
    "-fflags",
    "+genpts+discardcorrupt",
    "-avoid_negative_ts",
    "make_zero",
  ];

  if (
    normalized === "rtmp" ||
    normalized === "rtmps" ||
    normalized === "mpegts_tcp"
  ) {
    input.push("-rw_timeout", "15000000");
  } else if (normalized === "rtsp") {
    input.push("-rtsp_transport", RTSP_TRANSPORT);
  } else if (normalized === "hls" || normalized === "http_flv") {
    input.push(
      "-rw_timeout",
      "15000000",
      "-reconnect",
      "1",
      "-reconnect_streamed",
      "1",
      "-reconnect_delay_max",
      "5",
    );
  }

  if (normalized === "mpegts_udp" || normalized === "mpegts_tcp") {
    input.push("-f", "mpegts");
  }

  const normalizeVideo =
    normalized === "hls" ||
    normalized === "http_flv" ||
    normalized === "rtsp" ||
    normalized === "mpegts_udp" ||
    normalized === "mpegts_tcp" ||
    normalized === "rist";
  const video = normalizeVideo
    ? [
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-pix_fmt",
        "yuv420p",
        "-r",
        "25",
        "-g",
        "50",
        "-keyint_min",
        "50",
        "-sc_threshold",
        "0",
        "-bf",
        "0",
      ]
    : ["-c:v", "copy"];

  return [
    ...input,
    "-i",
    sourceUrl,
    "-map",
    "0:v:0",
    "-map",
    "0:a:0?",
    ...video,
    "-c:a",
    "aac",
    "-b:a",
    "128k",
    "-ar",
    "48000",
    "-af",
    "aresample=async=1:first_pts=0",
    "-progress",
    "pipe:1",
    "-f",
    "flv",
    `${INTERNAL_RTMP_BASE}/${streamKey}`,
  ];
}

function normalizeStreamTargetProtocol(value) {
  const protocol = String(value || "")
    .trim()
    .toLowerCase();
  return STREAM_TARGET_START_PROTOCOLS.has(protocol) ? protocol : null;
}

function normalizeStreamTargetSourceMode(value, protocol) {
  // RTMP/RTMPS outputs deliberately consume canonical RTMP so a Pull Source
  // handoff reconnects with a fresh FFmpeg timeline. SRT may use either source.
  if (protocol === "rtmp" || protocol === "rtmps") return "rtmp";
  return String(value || "rtmp")
    .trim()
    .toLowerCase() === "hls"
    ? "hls"
    : "rtmp";
}

function validateStreamTargetDestination(destinationUrl, protocol) {
  const normalized = normalizeStreamTargetProtocol(protocol);
  if (!normalized) throw new Error("Unsupported Stream Target protocol");

  const raw = String(destinationUrl || "").trim();
  if (!raw || raw.length > 4096 || /[\r\n\0]/.test(raw)) {
    throw new Error("Invalid Stream Target destination URL");
  }

  let parsed;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error("Invalid Stream Target destination URL");
  }

  if (parsed.protocol.toLowerCase() !== `${normalized}:`) {
    throw new Error("Stream Target protocol does not match destination URL");
  }
  if (!parsed.hostname)
    throw new Error("Stream Target destination host is missing");
  if (normalized === "srt" && !parsed.port) {
    throw new Error("SRT Stream Target destinations require an explicit port");
  }
  return parsed.toString();
}

function getStreamTargetAudioArgs(protocol) {
  if (STREAM_TARGET_AUDIO_MODE === "copy") return ["-c:a", "copy"];
  const args = ["-c:a", "aac", "-b:a", "128k"];
  if (protocol === "srt") {
    args.push(
      "-ar",
      String(STREAM_TARGET_SRT_AUDIO_SAMPLE_RATE),
      "-ac",
      String(STREAM_TARGET_SRT_AUDIO_CHANNELS),
    );
  }
  args.push("-af", "aresample=async=1:first_pts=0");
  return args;
}

function buildPersistentStreamTargetArgs(
  streamKey,
  protocol,
  destinationUrl,
  sourceMode = "rtmp",
) {
  const normalized = normalizeStreamTargetProtocol(protocol);
  if (!normalized) throw new Error("Unsupported Stream Target protocol");
  if (!isValidStreamKey(streamKey)) throw new Error("Invalid stream key");
  const cleanDestination = validateStreamTargetDestination(
    destinationUrl,
    normalized,
  );
  const normalizedSourceMode = normalizeStreamTargetSourceMode(
    sourceMode,
    normalized,
  );
  const sourceUrl =
    normalizedSourceMode === "hls"
      ? `${srsHlsBaseUrl}/live/${encodeURIComponent(streamKey)}.m3u8`
      : `${STREAM_TARGET_INTERNAL_RTMP_BASE}/${encodeURIComponent(streamKey)}`;

  const sourceIsHls = normalizedSourceMode === "hls";
  const input = [
    "-analyzeduration",
    "3000000",
    "-probesize",
    "1000000",
    "-fflags",
    sourceIsHls ? "+genpts+discardcorrupt+igndts" : "+genpts+discardcorrupt",
    "-avoid_negative_ts",
    "make_zero",
    ...(sourceIsHls ? ["-dts_delta_threshold", "1"] : []),
  ];
  const audioArgs = getStreamTargetAudioArgs(normalized);
  const output =
    normalized === "srt"
      ? [
          "-c:v",
          "copy",
          ...audioArgs,
          "-err_detect",
          "ignore_err",
          "-pes_payload_size",
          "0",
          "-flush_packets",
          "1",
          "-f",
          "mpegts",
          cleanDestination,
        ]
      : [
          "-c:v",
          "copy",
          ...audioArgs,
          "-err_detect",
          "ignore_err",
          "-f",
          "flv",
          cleanDestination,
        ];

  return [
    ...input,
    "-i",
    sourceUrl,
    "-map",
    "0:v:0",
    "-map",
    "0:a:0?",
    "-nostats",
    "-progress",
    "pipe:1",
    ...output,
  ];
}

function findActiveStreamTargetJob(targetId, channelId) {
  for (const job of jobs.values()) {
    if (
      job.type === "stream_target_start" &&
      (job.target_id === targetId ||
        (job.channel_id === channelId && job.target_id === targetId)) &&
      ["starting", "running", "stopping"].includes(job.status)
    ) {
      return job;
    }
  }
  return null;
}

function updateStreamTargetProgress(job, line) {
  const index = String(line || "").indexOf("=");
  if (index <= 0) return;
  const key = line.slice(0, index);
  const value = line.slice(index + 1);

  if (key === "bitrate") {
    const match = value.match(/([0-9.]+)kbits\/s/i);
    if (match) job.bitrate_kbps = Number(match[1]);
  } else if (key === "total_size") {
    const size = Number(value);
    if (Number.isFinite(size)) job.output_bytes = Math.max(0, size);
  } else if (key === "out_time_ms") {
    // FFmpeg's progress protocol calls this out_time_ms although builds
    // commonly report microseconds. Match the control-plane parser.
    const raw = Number(value);
    if (Number.isFinite(raw)) {
      job.output_time_ms = Math.max(
        0,
        raw >= 100000 ? Math.floor(raw / 1000) : raw,
      );
    }
  } else if (key === "out_time_us") {
    const micros = Number(value);
    if (Number.isFinite(micros)) {
      job.output_time_ms = Math.max(0, Math.floor(micros / 1000));
    }
  } else if (key === "frame") {
    const frames = Number(value);
    if (Number.isFinite(frames)) job.output_frames = Math.max(0, frames);
  } else if (key === "drop_frames") {
    const dropped = Number(value);
    if (Number.isFinite(dropped)) job.dropped_frames = Math.max(0, dropped);
  }

  // Network outputs such as RTMP/RTMPS can report total_size=N/A through
  // FFmpeg's -progress protocol. In that case derive a conservative byte
  // estimate from mux bitrate and output media time. This is only used after
  // FFmpeg has reported real output time and bitrate; it is not a PID-only
  // liveness signal.
  if (
    Number(job.output_bytes || 0) < STREAM_TARGET_MIN_VERIFIED_BYTES &&
    Number(job.bitrate_kbps || 0) > 0 &&
    Number(job.output_time_ms || 0) > 0
  ) {
    const estimatedBytes = Math.floor(
      ((Number(job.bitrate_kbps) * 1000) / 8) *
        (Number(job.output_time_ms) / 1000),
    );
    if (Number.isFinite(estimatedBytes) && estimatedBytes > 0) {
      job.output_bytes = Math.max(
        Number(job.output_bytes || 0),
        estimatedBytes,
      );
    }
  }

  if (
    job.delivery_verified !== true &&
    Number(job.output_bytes || 0) >= STREAM_TARGET_MIN_VERIFIED_BYTES &&
    Number(job.output_time_ms || 0) >= STREAM_TARGET_MIN_VERIFIED_OUT_TIME_MS &&
    (Number(job.output_frames || 0) > 0 || Number(job.bitrate_kbps || 0) > 0)
  ) {
    job.delivery_verified = true;
    job.delivery_verified_at = new Date().toISOString();
  }
}

function finishPersistentStreamTarget(
  job,
  child,
  code,
  signal,
  stderr,
  spawnError,
) {
  if (job.child !== child) return;
  job.exit_code = code;
  job.signal = signal || null;
  job.last_process_exit_at = new Date().toISOString();
  job.child = null;
  job.bitrate_kbps = 0;
  if (job.stop_timer) {
    clearTimeout(job.stop_timer);
    job.stop_timer = null;
  }

  if (job.status === "stopping") {
    job.status = "stopped";
    // Preserve sanitized FFmpeg diagnostics even for a control-plane initiated
    // stop. Previously the verification timeout erased the only evidence of
    // why a worker had produced no output.
    job.diagnostic = stderr || job.diagnostic || null;
    job.error = null;
  } else {
    job.status = "failed";
    job.error =
      spawnError?.message ||
      stderr ||
      `Persistent Stream Target worker exited code=${code} signal=${signal || "none"}`;
  }
  job.finished_at = new Date().toISOString();
  logStreamTargetExit(job, code, signal, spawnError, stderr);
}

// QA 2026-12: FFmpeg diagnostics for Stream Target workers were kept only in
// memory (and purged after JOB_RETENTION_MS), so a failed push left no trace in
// the PM2 logs. Log every worker exit with its counters and the last part of
// FFmpeg's stderr, passed through sanitizeJobError so source/destination URLs
// and stream keys are redacted.
function logStreamTargetExit(job, code, signal, spawnError, stderr) {
  try {
    const tail = sanitizeJobError(
      job,
      String(spawnError?.message || stderr || "")
        .trim()
        .slice(-800),
    );
    const safeTail = tail
      ? String(tail)
          .replace(/https?:\/\/[^\s'"]+/gi, "[source-url-redacted]")
          .replace(/\/live\/[A-Za-z0-9_-]{6,}/g, "/live/[key-redacted]")
      : "";
    const line =
      `[MediaNodeAgent][STREAM-TARGET] target=${job.target_id ?? "?"} ` +
      `channel=${job.channel_id ?? "?"} status=${job.status} ` +
      `exit_code=${code ?? "null"} signal=${signal || "none"} ` +
      `ran_ms=${job.started_at ? Math.max(0, Date.now() - Date.parse(job.started_at)) : "?"} ` +
      `stop_requested=${job.stop_requested_at ? "yes" : "no"} ` +
      `output_bytes=${Math.max(0, Number(job.output_bytes || 0))} ` +
      `output_frames=${Math.max(0, Number(job.output_frames || 0))} ` +
      `delivery_verified=${job.delivery_verified === true}`;
    const log = job.status === "failed" || !job.delivery_verified
      ? console.warn
      : console.log;
    log(safeTail ? `${line}\n  ffmpeg: ${safeTail.replace(/\s*\n\s*/g, " | ")}` : line);
  } catch (err) {
    console.warn("[MediaNodeAgent][STREAM-TARGET] exit log failed:", err.message);
  }
}

function attachPersistentStreamTargetProcess(job, child) {
  job.child = child;
  job.persistent = true;
  job.status = "running";
  job.bitrate_kbps = 0;
  job.output_bytes = 0;
  job.output_time_ms = 0;
  job.output_frames = 0;
  job.dropped_frames = 0;
  job.delivery_verified = false;
  job.delivery_verified_at = null;
  job.error = null;
  job.finished_at = null;
  let stderr = "";
  let progressBuffer = "";
  let finished = false;

  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    progressBuffer += chunk;
    const lines = progressBuffer.split(/\r?\n/);
    progressBuffer = lines.pop() || "";
    for (const line of lines) updateStreamTargetProgress(job, line);
  });

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderr = `${stderr}${chunk}`.slice(-12000);
    job.diagnostic = stderr;
  });

  const finish = (code, signal, spawnError = null) => {
    if (finished) return;
    finished = true;
    finishPersistentStreamTarget(job, child, code, signal, stderr, spawnError);
  };
  child.on("error", (error) => finish(null, null, error));
  child.on("exit", (code, signal) => finish(code, signal));
  return job;
}

function startPersistentStreamTarget(
  requestId,
  targetId,
  channelId,
  protocol,
  streamKey,
  destinationUrl,
  sourceMode = "rtmp",
  reconnectPolicy = null,
) {
  cleanupJobs();
  if (requestId && requestIds.has(requestId)) {
    return jobs.get(requestIds.get(requestId));
  }
  if (!Number.isInteger(targetId) || targetId <= 0)
    throw new Error("Invalid target_id");
  if (!Number.isInteger(channelId) || channelId <= 0)
    throw new Error("Invalid channel_id");
  if (!isValidStreamKey(streamKey)) throw new Error("Invalid stream key");

  const normalized = normalizeStreamTargetProtocol(protocol);
  if (!normalized) throw new Error("Unsupported Stream Target protocol");
  const cleanDestination = validateStreamTargetDestination(
    destinationUrl,
    normalized,
  );
  const policy = normalizeReconnectPolicy(reconnectPolicy);
  if (policy.enabled) {
    throw new Error(
      "Agent-side Stream Target reconnect must remain disabled; the control plane owns reconnect decisions",
    );
  }

  const existing = findActiveStreamTargetJob(targetId, channelId);
  if (existing) {
    const error = new Error(
      "A persistent Stream Target worker is already active",
    );
    error.status = 409;
    error.existingJob = existing;
    throw error;
  }

  const normalizedSourceMode = normalizeStreamTargetSourceMode(
    sourceMode,
    normalized,
  );
  const job = makeJob(requestId, "stream_target_start", {
    target_id: targetId,
    channel_id: channelId,
    protocol: normalized,
    source_mode: normalizedSourceMode,
    stream_key: streamKey,
    destination_url: cleanDestination,
    persistent: true,
    reconnect_policy: policy,
    reconnect_count: 0,
    next_retry_at: null,
    last_process_exit_at: null,
    bitrate_kbps: 0,
    output_bytes: 0,
    output_time_ms: 0,
    output_frames: 0,
    dropped_frames: 0,
    delivery_verified: false,
    delivery_verified_at: null,
    stop_timer: null,
    sensitive_values: [cleanDestination],
  });

  const args = buildPersistentStreamTargetArgs(
    streamKey,
    normalized,
    cleanDestination,
    normalizedSourceMode,
  );
  const child = spawn("ffmpeg", args, {
    stdio: ["ignore", "pipe", "pipe"],
    shell: false,
  });
  return attachPersistentStreamTargetProcess(job, child);
}

function findActivePullSourceJob(sourceId, channelId) {
  for (const job of jobs.values()) {
    if (
      job.type === "pull_source_start" &&
      (job.source_id === sourceId || job.channel_id === channelId) &&
      ["starting", "running", "reconnecting", "stopping"].includes(job.status)
    ) {
      return job;
    }
  }
  return null;
}

function normalizeReconnectPolicy(value) {
  const input =
    value && typeof value === "object" && !Array.isArray(value) ? value : {};
  const enabled = input.enabled === true;
  const baseDelayMs = Math.max(
    1000,
    Math.min(
      60000,
      Number(input.base_delay_ms || DEFAULT_PULL_SOURCE_RECONNECT_BASE_MS),
    ),
  );
  const maxDelayMs = Math.max(
    baseDelayMs,
    Math.min(
      300000,
      Number(input.max_delay_ms || DEFAULT_PULL_SOURCE_RECONNECT_MAX_MS),
    ),
  );
  const jitterPercent = Math.max(
    0,
    Math.min(
      0.5,
      Number(input.jitter_percent ?? DEFAULT_PULL_SOURCE_RECONNECT_JITTER),
    ),
  );
  return {
    enabled,
    base_delay_ms: baseDelayMs,
    max_delay_ms: maxDelayMs,
    jitter_percent: jitterPercent,
  };
}

function pullSourceReconnectDelay(job) {
  const policy = normalizeReconnectPolicy(job.reconnect_policy);
  const attempt = Math.max(1, Number(job.reconnect_count || 1));
  const exponential = Math.min(
    policy.max_delay_ms,
    policy.base_delay_ms * Math.pow(2, Math.min(attempt - 1, 10)),
  );
  const spread = exponential * policy.jitter_percent;
  const jitter = spread > 0 ? Math.random() * spread * 2 - spread : 0;
  return Math.max(1000, Math.round(exponential + jitter));
}

function clearPullSourceReconnectTimer(job) {
  if (job?.reconnect_timer) {
    clearTimeout(job.reconnect_timer);
    job.reconnect_timer = null;
  }
  if (job) job.next_retry_at = null;
}

function schedulePersistentPullSourceReconnect(job, failureMessage) {
  const policy = normalizeReconnectPolicy(job.reconnect_policy);
  if (
    !policy.enabled ||
    job.status === "stopping" ||
    job.status === "stopped"
  ) {
    job.status = "failed";
    job.error = failureMessage;
    job.finished_at = new Date().toISOString();
    return;
  }

  job.reconnect_count = Math.max(0, Number(job.reconnect_count || 0)) + 1;
  job.status = "reconnecting";
  job.error = failureMessage;
  job.finished_at = null;
  const delay = pullSourceReconnectDelay(job);
  job.next_retry_at = new Date(Date.now() + delay).toISOString();

  clearPullSourceReconnectTimer(job);
  job.next_retry_at = new Date(Date.now() + delay).toISOString();
  job.reconnect_timer = setTimeout(() => {
    job.reconnect_timer = null;
    job.next_retry_at = null;
    if (job.status !== "reconnecting") return;
    try {
      spawnPersistentPullSourceAttempt(job);
    } catch (error) {
      schedulePersistentPullSourceReconnect(
        job,
        error?.message || "Persistent Pull Source reconnect spawn failed",
      );
    }
  }, delay);
  job.reconnect_timer.unref?.();
}

function finishPersistentPullSourceAttempt(
  job,
  child,
  code,
  signal,
  stderr,
  spawnError = null,
) {
  if (job.child !== child) return;

  job.exit_code = code;
  job.signal = signal || null;
  job.last_process_exit_at = new Date().toISOString();
  job.child = null;
  job.bitrate_kbps = 0;
  if (job.stop_timer) {
    clearTimeout(job.stop_timer);
    job.stop_timer = null;
  }

  if (job.status === "stopping") {
    clearPullSourceReconnectTimer(job);
    job.status = "stopped";
    job.error = null;
    job.finished_at = new Date().toISOString();
    return;
  }

  const failureMessage =
    spawnError?.message ||
    stderr ||
    `Persistent Pull Source worker exited code=${code} signal=${signal || "none"}`;
  schedulePersistentPullSourceReconnect(job, failureMessage);
}

function attachPersistentPullSourceProcess(job, child) {
  job.child = child;
  job.persistent = true;
  job.status = "running";
  job.bitrate_kbps = 0;
  job.error = null;
  job.finished_at = null;
  job.next_retry_at = null;
  let stderr = "";
  let progressBuffer = "";
  let finished = false;

  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk) => {
    progressBuffer += chunk;
    const lines = progressBuffer.split(/\r?\n/);
    progressBuffer = lines.pop() || "";
    for (const line of lines) {
      const [key, ...rest] = line.split("=");
      if (key !== "bitrate") continue;
      const match = rest.join("=").match(/([0-9.]+)kbits\/s/i);
      if (match) job.bitrate_kbps = Number(match[1]);
    }
  });

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderr = `${stderr}${chunk}`.slice(-4096);
  });

  const finish = (code, signal, spawnError = null) => {
    if (finished) return;
    finished = true;
    finishPersistentPullSourceAttempt(
      job,
      child,
      code,
      signal,
      stderr,
      spawnError,
    );
  };

  child.on("error", (error) => finish(null, null, error));
  child.on("exit", (code, signal) => finish(code, signal));
  return job;
}

function spawnPersistentPullSourceAttempt(job) {
  if (!job || job.status === "stopping" || job.status === "stopped") return job;
  clearPullSourceReconnectTimer(job);
  const args = buildPersistentPullSourceArgs(
    job.source_url,
    job.protocol,
    job.stream_key,
  );
  const ffmpegBinary =
    job.protocol === "rist" ? "/opt/nlm-stream/bin/ffmpeg-rist" : "ffmpeg";
  const child = spawn(ffmpegBinary, args, {
    stdio: ["ignore", "pipe", "pipe"],
    shell: false,
  });
  return attachPersistentPullSourceProcess(job, child);
}

function startPersistentPullSource(
  requestId,
  sourceId,
  channelId,
  protocol,
  sourceUrl,
  streamKey,
  reconnectPolicy = null,
) {
  cleanupJobs();
  if (requestId && requestIds.has(requestId)) {
    return jobs.get(requestIds.get(requestId));
  }

  const normalized = normalizePullSourceProtocol(protocol);
  if (!normalized || !PULL_SOURCE_START_PROTOCOLS.has(normalized)) {
    throw new Error("Unsupported Pull Source start protocol");
  }
  if (!Number.isInteger(sourceId) || sourceId <= 0)
    throw new Error("Invalid source_id");
  if (!Number.isInteger(channelId) || channelId <= 0)
    throw new Error("Invalid channel_id");
  if (!isValidStreamKey(streamKey)) throw new Error("Invalid stream key");

  const existing = findActivePullSourceJob(sourceId, channelId);
  if (existing) {
    const error = new Error(
      "A persistent Pull Source worker is already active for this source or channel",
    );
    error.status = 409;
    error.existingJob = existing;
    throw error;
  }

  const cleanUrl = validatePullSourceUrl(sourceUrl, normalized);
  if (normalized === "mpegts_udp" || normalized === "rist") {
    const requestedPort = Number(new URL(cleanUrl).port || 0);
    const conflict = Array.from(jobs.values()).find((candidate) => {
      if (
        candidate?.type !== "pull_source_start" ||
        !["mpegts_udp", "rist"].includes(candidate?.protocol)
      )
        return false;
      if (!["starting", "running", "reconnecting"].includes(candidate.status))
        return false;
      if (Number(candidate.source_id) === sourceId) return false;
      try {
        return (
          Number(new URL(candidate.source_url).port || 0) === requestedPort
        );
      } catch {
        return false;
      }
    });
    if (conflict) {
      const error = new Error(
        `UDP listener port ${requestedPort} is already in use by Pull Source #${conflict.source_id}`,
      );
      error.status = 409;
      error.code =
        normalized === "rist" ? "rist_port_in_use" : "mpegts_udp_port_in_use";
      error.existingJob = conflict;
      throw error;
    }
  }
  const job = makeJob(requestId, "pull_source_start", {
    source_id: sourceId,
    channel_id: channelId,
    protocol: normalized,
    persistent: true,
    bitrate_kbps: 0,
    stop_timer: null,
    reconnect_timer: null,
    reconnect_count: 0,
    next_retry_at: null,
    last_process_exit_at: null,
    reconnect_policy: normalizeReconnectPolicy(reconnectPolicy),
    sensitive_values: [cleanUrl],
    source_url: cleanUrl,
    stream_key: streamKey,
  });
  return spawnPersistentPullSourceAttempt(job);
}

function startPullSourceProbe(
  requestId,
  sourceId,
  channelId,
  protocol,
  sourceUrl,
) {
  cleanupJobs();
  if (requestId && requestIds.has(requestId)) {
    return jobs.get(requestIds.get(requestId));
  }

  const normalized = normalizeProbeProtocol(protocol);
  if (!normalized) throw new Error("Unsupported pull-source probe protocol");

  if (!Number.isInteger(sourceId) || sourceId <= 0) {
    throw new Error("Invalid source_id");
  }
  if (!Number.isInteger(channelId) || channelId <= 0) {
    throw new Error("Invalid channel_id");
  }

  const cleanUrl = validatePullSourceUrl(sourceUrl, normalized);
  const job = makeJob(requestId, "pull_source_probe", {
    source_id: sourceId,
    channel_id: channelId,
    protocol: normalized,
    sensitive_values: [cleanUrl],
  });

  // Read-only real Pull Source validation. Nothing is published or written.
  const inputArgs = ["-hide_banner", "-loglevel", "error"];
  if (normalized === "rtsp") {
    inputArgs.push("-rtsp_transport", "tcp");
  } else if (
    normalized === "rtmp" ||
    normalized === "rtmps" ||
    normalized === "hls" ||
    normalized === "http_flv" ||
    normalized === "mpegts_tcp"
  ) {
    inputArgs.push("-rw_timeout", "15000000");
  }
  if (normalized === "mpegts_udp" || normalized === "mpegts_tcp") {
    inputArgs.push("-f", "mpegts");
  }

  const args = [
    ...inputArgs,
    "-i",
    cleanUrl,
    "-t",
    "5",
    "-map",
    "0:v:0?",
    "-map",
    "0:a:0?",
    "-c",
    "copy",
    "-f",
    "null",
    "-",
  ];

  const child = spawn("ffmpeg", args, {
    stdio: ["ignore", "ignore", "pipe"],
    shell: false,
  });
  return attachJobProcess(job, child);
}

async function handleCreateJob(req, res) {
  const body = await readJsonBody(req);
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    sendJson(res, 400, { ok: false, error: "Job body must be an object" });
    return;
  }

  const allowedTypes = new Set([
    "ffmpeg_probe",
    "ffmpeg_stop_probe",
    "live_stream_probe",
    "pull_source_probe",
    "pull_source_start",
    "stream_target_start",
  ]);
  if (!allowedTypes.has(body.type)) {
    sendJson(res, 400, { ok: false, error: "Unsupported job type" });
    return;
  }

  const allowedKeys =
    body.type === "live_stream_probe"
      ? new Set(["type", "request_id", "channel_id", "stream_key"])
      : body.type === "pull_source_probe" || body.type === "pull_source_start"
        ? new Set([
            "type",
            "request_id",
            "source_id",
            "channel_id",
            "protocol",
            "source_url",
            ...(body.type === "pull_source_start"
              ? ["stream_key", "reconnect_policy"]
              : []),
          ])
        : body.type === "stream_target_start"
          ? new Set([
              "type",
              "request_id",
              "target_id",
              "channel_id",
              "protocol",
              "stream_key",
              "destination_url",
              "source_mode",
              "reconnect_policy",
            ])
          : new Set(["type", "request_id"]);

  const unknownKeys = Object.keys(body).filter((key) => !allowedKeys.has(key));
  if (unknownKeys.length) {
    sendJson(res, 400, {
      ok: false,
      error: `Unsupported job fields: ${unknownKeys.join(", ")}`,
    });
    return;
  }

  const requestId =
    body.request_id == null ? null : String(body.request_id).trim();
  if (requestId && !/^[A-Za-z0-9._:-]{1,128}$/.test(requestId)) {
    sendJson(res, 400, { ok: false, error: "Invalid request_id" });
    return;
  }

  if (requestId && requestIds.has(requestId)) {
    const existing = jobs.get(requestIds.get(requestId));
    if (existing && existing.type !== body.type) {
      sendJson(res, 409, {
        ok: false,
        error: "request_id is already associated with a different job type",
        job: publicJob(existing),
      });
      return;
    }
  }

  let job;
  if (body.type === "pull_source_probe" || body.type === "pull_source_start") {
    const sourceId = Number(body.source_id);
    const channelId = Number(body.channel_id);
    const protocol = normalizeProbeProtocol(body.protocol);
    const sourceUrl = String(body.source_url || "").trim();

    if (!Number.isInteger(sourceId) || sourceId <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid source_id" });
      return;
    }
    if (!Number.isInteger(channelId) || channelId <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid channel_id" });
      return;
    }
    if (!protocol) {
      sendJson(res, 400, {
        ok: false,
        error: "Unsupported Pull Source protocol",
      });
      return;
    }
    if (!sourceUrl || sourceUrl.length > 4096) {
      sendJson(res, 400, { ok: false, error: "Invalid Pull Source URL" });
      return;
    }

    if (body.type === "pull_source_start") {
      const streamKey = String(body.stream_key || "").trim();
      if (!isValidStreamKey(streamKey)) {
        sendJson(res, 400, { ok: false, error: "Invalid stream key" });
        return;
      }
      const reconnectPolicy = body.reconnect_policy;
      if (
        !reconnectPolicy ||
        typeof reconnectPolicy !== "object" ||
        Array.isArray(reconnectPolicy) ||
        Object.keys(reconnectPolicy).some(
          (key) =>
            ![
              "enabled",
              "base_delay_ms",
              "max_delay_ms",
              "jitter_percent",
            ].includes(key),
        )
      ) {
        sendJson(res, 400, { ok: false, error: "Invalid reconnect_policy" });
        return;
      }
      const baseDelay = Number(reconnectPolicy.base_delay_ms);
      const maxDelay = Number(reconnectPolicy.max_delay_ms);
      const jitter = Number(reconnectPolicy.jitter_percent);
      if (
        typeof reconnectPolicy.enabled !== "boolean" ||
        !Number.isFinite(baseDelay) ||
        baseDelay < 1000 ||
        baseDelay > 60000 ||
        !Number.isFinite(maxDelay) ||
        maxDelay < baseDelay ||
        maxDelay > 300000 ||
        !Number.isFinite(jitter) ||
        jitter < 0 ||
        jitter > 0.5
      ) {
        sendJson(res, 400, {
          ok: false,
          error: "Invalid reconnect_policy values",
        });
        return;
      }
      try {
        job = startPersistentPullSource(
          requestId,
          sourceId,
          channelId,
          protocol,
          sourceUrl,
          streamKey,
          reconnectPolicy,
        );
      } catch (error) {
        if (error?.status === 409) {
          sendJson(res, 409, {
            ok: false,
            ...baseIdentity(),
            error: error.message,
            job: error.existingJob ? publicJob(error.existingJob) : null,
          });
          return;
        }
        throw error;
      }
    } else {
      job = startPullSourceProbe(
        requestId,
        sourceId,
        channelId,
        protocol,
        sourceUrl,
      );
    }
  } else if (body.type === "stream_target_start") {
    const targetId = Number(body.target_id);
    const channelId = Number(body.channel_id);
    const protocol = normalizeStreamTargetProtocol(body.protocol);
    const streamKey = String(body.stream_key || "").trim();
    const destinationUrl = String(body.destination_url || "").trim();
    const sourceMode = String(body.source_mode || "rtmp")
      .trim()
      .toLowerCase();

    if (!Number.isInteger(targetId) || targetId <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid target_id" });
      return;
    }
    if (!Number.isInteger(channelId) || channelId <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid channel_id" });
      return;
    }
    if (!protocol) {
      sendJson(res, 400, {
        ok: false,
        error: "Unsupported Stream Target protocol",
      });
      return;
    }
    if (!isValidStreamKey(streamKey)) {
      sendJson(res, 400, { ok: false, error: "Invalid stream key" });
      return;
    }
    if (!["rtmp", "hls"].includes(sourceMode)) {
      sendJson(res, 400, {
        ok: false,
        error: "Invalid Stream Target source_mode",
      });
      return;
    }
    try {
      validateStreamTargetDestination(destinationUrl, protocol);
    } catch (error) {
      sendJson(res, 400, { ok: false, error: error.message });
      return;
    }

    const reconnectPolicy = body.reconnect_policy;
    if (
      !reconnectPolicy ||
      typeof reconnectPolicy !== "object" ||
      Array.isArray(reconnectPolicy) ||
      Object.keys(reconnectPolicy).some(
        (key) =>
          ![
            "enabled",
            "base_delay_ms",
            "max_delay_ms",
            "jitter_percent",
          ].includes(key),
      )
    ) {
      sendJson(res, 400, { ok: false, error: "Invalid reconnect_policy" });
      return;
    }
    if (reconnectPolicy.enabled !== false) {
      sendJson(res, 400, {
        ok: false,
        error: "Agent-side Stream Target reconnect must be disabled",
      });
      return;
    }
    const baseDelay = Number(reconnectPolicy.base_delay_ms);
    const maxDelay = Number(reconnectPolicy.max_delay_ms);
    const jitter = Number(reconnectPolicy.jitter_percent);
    if (
      !Number.isFinite(baseDelay) ||
      baseDelay < 1000 ||
      baseDelay > 60000 ||
      !Number.isFinite(maxDelay) ||
      maxDelay < baseDelay ||
      maxDelay > 300000 ||
      !Number.isFinite(jitter) ||
      jitter < 0 ||
      jitter > 0.5
    ) {
      sendJson(res, 400, {
        ok: false,
        error: "Invalid reconnect_policy values",
      });
      return;
    }

    try {
      job = startPersistentStreamTarget(
        requestId,
        targetId,
        channelId,
        protocol,
        streamKey,
        destinationUrl,
        sourceMode,
        reconnectPolicy,
      );
    } catch (error) {
      if (error?.status === 409) {
        sendJson(res, 409, {
          ok: false,
          ...baseIdentity(),
          error: error.message,
          job: error.existingJob ? publicJob(error.existingJob) : null,
        });
        return;
      }
      throw error;
    }
  } else if (body.type === "live_stream_probe") {
    const channelId = Number(body.channel_id);
    const streamKey = String(body.stream_key || "").trim();
    if (!Number.isInteger(channelId) || channelId <= 0) {
      sendJson(res, 400, { ok: false, error: "Invalid channel_id" });
      return;
    }
    if (!isValidStreamKey(streamKey)) {
      sendJson(res, 400, { ok: false, error: "Invalid stream key" });
      return;
    }
    job = startLiveStreamProbe(requestId, channelId, streamKey);
  } else {
    job = startFfmpegProbe(requestId, body.type);
  }

  sendJson(res, 202, { ok: true, ...baseIdentity(), job: publicJob(job) });
}

function handleGetJob(res, id) {
  cleanupJobs();
  const job = jobs.get(id);
  if (!job) return sendJson(res, 404, { ok: false, error: "Job not found" });
  sendJson(res, 200, { ok: true, ...baseIdentity(), job: publicJob(job) });
}

function handleStopJob(res, id) {
  const job = jobs.get(id);
  if (!job) return sendJson(res, 404, { ok: false, error: "Job not found" });
  if (job.type === "pull_source_start" || job.type === "stream_target_start") {
    return sendJson(res, 409, {
      ok: false,
      error:
        job.type === "pull_source_start"
          ? "Persistent Pull Source jobs must be stopped through the authoritative Pull Source stop endpoint"
          : "Persistent Stream Target jobs must be stopped through the authoritative Stream Target stop endpoint",
      job: publicJob(job),
    });
  }
  if (!["starting", "running"].includes(job.status) || !job.child) {
    return sendJson(res, 409, {
      ok: false,
      error: `Job is already ${job.status}`,
      job: publicJob(job),
    });
  }
  job.status = "stopping";
  const child = job.child;
  child.kill("SIGTERM");
  if (job.persistent === true) {
    job.stop_timer = setTimeout(() => {
      if (job.child === child && child.exitCode === null) child.kill("SIGKILL");
    }, 5000);
    job.stop_timer.unref?.();
  }
  sendJson(res, 202, { ok: true, ...baseIdentity(), job: publicJob(job) });
}

function latestPullSourceJob(sourceId, channelId = null) {
  return (
    Array.from(jobs.values())
      .filter(
        (job) =>
          job.type === "pull_source_start" &&
          job.source_id === sourceId &&
          (channelId == null || job.channel_id === channelId),
      )
      .sort(
        (a, b) => Date.parse(b.created_at || 0) - Date.parse(a.created_at || 0),
      )[0] || null
  );
}

function requestPersistentPullSourceStop(job) {
  if (!job) return { accepted: false, already_stopped: true };

  if (job.status === "stopping") {
    return { accepted: true, already_stopped: false };
  }

  if (job.status === "reconnecting") {
    clearPullSourceReconnectTimer(job);
    job.status = "stopped";
    job.error = null;
    job.finished_at = new Date().toISOString();
    job.bitrate_kbps = 0;
    return { accepted: true, already_stopped: false };
  }

  if (!["starting", "running"].includes(job.status) || !job.child) {
    return { accepted: false, already_stopped: true };
  }

  clearPullSourceReconnectTimer(job);
  job.status = "stopping";
  const child = job.child;
  child.kill("SIGTERM");
  if (job.stop_timer) clearTimeout(job.stop_timer);
  job.stop_timer = setTimeout(() => {
    if (job.child === child && child.exitCode === null) child.kill("SIGKILL");
  }, 5000);
  job.stop_timer.unref?.();
  return { accepted: true, already_stopped: false };
}

async function handlePullSourceStop(req, res, sourceId) {
  cleanupJobs();
  if (!Number.isInteger(sourceId) || sourceId <= 0) {
    return sendJson(res, 400, { ok: false, error: "Invalid source_id" });
  }

  const body = await readJsonBody(req);
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    return sendJson(res, 400, {
      ok: false,
      error: "Pull Source stop body must be an object",
    });
  }
  const unknownKeys = Object.keys(body).filter((key) => key !== "channel_id");
  if (unknownKeys.length) {
    return sendJson(res, 400, {
      ok: false,
      error: `Unsupported Pull Source stop fields: ${unknownKeys.join(", ")}`,
    });
  }

  const channelId = Number(body.channel_id);
  if (!Number.isInteger(channelId) || channelId <= 0) {
    return sendJson(res, 400, { ok: false, error: "Invalid channel_id" });
  }

  const job = latestPullSourceJob(sourceId, channelId);
  if (!job) {
    return sendJson(res, 200, {
      ok: true,
      ...baseIdentity(),
      source_id: sourceId,
      channel_id: channelId,
      result: "not_running",
      stop_accepted: false,
      already_stopped: true,
      job: null,
    });
  }

  const stop = requestPersistentPullSourceStop(job);
  sendJson(res, stop.accepted ? 202 : 200, {
    ok: true,
    ...baseIdentity(),
    source_id: sourceId,
    channel_id: channelId,
    result: stop.accepted ? "stopping" : "already_stopped",
    stop_accepted: stop.accepted,
    already_stopped: stop.already_stopped,
    job: publicJob(job),
  });
}

async function handlePullSourceRuntimeStatus(res, sourceId) {
  cleanupJobs();
  if (!Number.isInteger(sourceId) || sourceId <= 0) {
    return sendJson(res, 400, { ok: false, error: "Invalid source_id" });
  }

  const matching = Array.from(jobs.values())
    .filter(
      (job) => job.type === "pull_source_start" && job.source_id === sourceId,
    )
    .sort(
      (a, b) => Date.parse(b.created_at || 0) - Date.parse(a.created_at || 0),
    );
  const job = matching[0] || null;

  let canonical = {
    expected: false,
    publish_active: false,
    clients: 0,
    frames: 0,
    recv_kbps: 0,
    send_kbps: 0,
    error: null,
  };

  if (job?.stream_key) {
    canonical.expected = [
      "starting",
      "running",
      "reconnecting",
      "stopping",
    ].includes(job.status);
    try {
      const streams = await getSanitizedStreams();
      const stream = streams.find(
        (item) => item.app === "live" && item.name === job.stream_key,
      );
      if (stream) {
        canonical = {
          ...canonical,
          publish_active: stream.publish_active === true,
          clients: Number(stream.clients || 0),
          frames: Number(stream.frames || 0),
          recv_kbps: Number(stream?.kbps?.recv_30s || 0),
          send_kbps: Number(stream?.kbps?.send_30s || 0),
        };
      }
    } catch (error) {
      canonical.error = error?.message || "Unable to read SRS stream inventory";
    }
  }

  const active =
    !!job &&
    ["starting", "running", "reconnecting", "stopping"].includes(job.status);
  const processAlive =
    !!job?.child && job.child.exitCode === null && !job.child.killed;

  sendJson(res, 200, {
    ok: true,
    ...baseIdentity(),
    source_id: sourceId,
    runtime: {
      found: !!job,
      active,
      process_alive: processAlive,
      child_pid: processAlive ? job.child.pid : null,
      job: job ? publicJob(job) : null,
      canonical_publish: canonical,
      healthy:
        !!job &&
        job.status === "running" &&
        processAlive &&
        canonical.publish_active === true,
    },
  });
}

function latestStreamTargetJob(targetId, channelId = null) {
  return (
    Array.from(jobs.values())
      .filter(
        (job) =>
          job.type === "stream_target_start" &&
          job.target_id === targetId &&
          (channelId == null || job.channel_id === channelId),
      )
      .sort(
        (a, b) => Date.parse(b.created_at || 0) - Date.parse(a.created_at || 0),
      )[0] || null
  );
}

function requestPersistentStreamTargetStop(job) {
  if (!job) return { accepted: false, already_stopped: true };
  if (job.status === "stopping") {
    return { accepted: true, already_stopped: false };
  }
  if (!["starting", "running"].includes(job.status) || !job.child) {
    return { accepted: false, already_stopped: true };
  }

  job.status = "stopping";
  job.stop_requested_at = new Date().toISOString();
  console.log(
    `[MediaNodeAgent][STREAM-TARGET] stop requested target=${job.target_id ?? "?"} channel=${job.channel_id ?? "?"} ` +
      `ran_ms=${job.started_at ? Math.max(0, Date.now() - Date.parse(job.started_at)) : "?"}`,
  );
  const child = job.child;
  child.kill("SIGTERM");
  if (job.stop_timer) clearTimeout(job.stop_timer);
  job.stop_timer = setTimeout(() => {
    if (job.child === child && child.exitCode === null) child.kill("SIGKILL");
  }, 5000);
  job.stop_timer.unref?.();
  return { accepted: true, already_stopped: false };
}

async function handleStreamTargetStop(req, res, targetId) {
  cleanupJobs();
  if (!Number.isInteger(targetId) || targetId <= 0) {
    return sendJson(res, 400, { ok: false, error: "Invalid target_id" });
  }

  const body = await readJsonBody(req);
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    return sendJson(res, 400, {
      ok: false,
      error: "Stream Target stop body must be an object",
    });
  }
  const unknownKeys = Object.keys(body).filter((key) => key !== "channel_id");
  if (unknownKeys.length) {
    return sendJson(res, 400, {
      ok: false,
      error: `Unsupported Stream Target stop fields: ${unknownKeys.join(", ")}`,
    });
  }
  const channelId = Number(body.channel_id);
  if (!Number.isInteger(channelId) || channelId <= 0) {
    return sendJson(res, 400, { ok: false, error: "Invalid channel_id" });
  }

  const job = latestStreamTargetJob(targetId, channelId);
  if (!job) {
    return sendJson(res, 200, {
      ok: true,
      ...baseIdentity(),
      target_id: targetId,
      channel_id: channelId,
      result: "not_running",
      stop_accepted: false,
      already_stopped: true,
      job: null,
    });
  }

  const stop = requestPersistentStreamTargetStop(job);
  sendJson(res, stop.accepted ? 202 : 200, {
    ok: true,
    ...baseIdentity(),
    target_id: targetId,
    channel_id: channelId,
    result: stop.accepted ? "stopping" : "already_stopped",
    stop_accepted: stop.accepted,
    already_stopped: stop.already_stopped,
    job: publicJob(job),
  });
}

async function handleStreamTargetRuntimeStatus(res, targetId) {
  cleanupJobs();
  if (!Number.isInteger(targetId) || targetId <= 0) {
    return sendJson(res, 400, { ok: false, error: "Invalid target_id" });
  }
  const job = latestStreamTargetJob(targetId);
  const active =
    !!job && ["starting", "running", "stopping"].includes(job.status);
  const processAlive =
    !!job?.child && job.child.exitCode === null && !job.child.killed;

  sendJson(res, 200, {
    ok: true,
    ...baseIdentity(),
    target_id: targetId,
    runtime: {
      found: !!job,
      active,
      process_alive: processAlive,
      child_pid: processAlive ? job.child.pid : null,
      status: job?.status || "stopped",
      bitrate_kbps: Math.max(0, Number(job?.bitrate_kbps || 0)),
      output_bytes: Math.max(0, Number(job?.output_bytes || 0)),
      output_time_ms: Math.max(0, Number(job?.output_time_ms || 0)),
      output_frames: Math.max(0, Number(job?.output_frames || 0)),
      dropped_frames: Math.max(0, Number(job?.dropped_frames || 0)),
      delivery_verified: job?.delivery_verified === true,
      delivery_verified_at: job?.delivery_verified_at || null,
      healthy:
        !!job &&
        job.status === "running" &&
        processAlive &&
        job.delivery_verified === true,
      job: job ? publicJob(job) : null,
    },
  });
}

async function handleHealth(res) {
  const startedAt = Date.now();
  const system = getLocalSystemMetrics();
  const srs = await getSrsHealth(srsApiUrl);
  const ffmpegProcesses = getFfmpegProcessCount();

  sendJson(res, srs.healthy ? 200 : 503, {
    ok: srs.healthy,
    ...baseIdentity(),
    api_healthy: true,
    srs_healthy: srs.healthy,
    active_streams: srs.active_streams,
    ffmpeg_processes: ffmpegProcesses,
    cpu_percent: system.cpu_percent,
    memory_percent: system.memory_percent,
    disk_percent: system.disk_percent,
    load_1m: system.load_1m,
    disk_free_bytes: getDiskFreeBytes(),
    last_error: srs.error,
    response_ms: Date.now() - startedAt,
  });
}

function handleCapabilities(res) {
  sendJson(res, 200, {
    ok: true,
    ...baseIdentity(),
    mode: "controlled_jobs",
    capabilities: {
      health: true,
      system_metrics: true,
      srs_health: true,
      stream_inventory: true,
      ffmpeg_process_count: true,
      remote_job_start: true,
      remote_job_stop: true,
      allowed_job_types: [
        "ffmpeg_probe",
        "ffmpeg_stop_probe",
        "live_stream_probe",
        "pull_source_probe",
        "pull_source_start",
        "stream_target_start",
      ],
      persistent_pull_source_start: true,
      persistent_stream_target_start: true,
      stream_target_runtime_status: true,
      authoritative_stream_target_stop: true,
      stream_target_reconnect_policy_source: "control_plane",
      pull_source_runtime_status: true,
      authoritative_pull_source_stop: true,
      pull_source_reconnect_execution: true,
      pull_source_reconnect_policy_source: "control_plane",
      pull_source_ha_execution_adapter: true,
      stream_migration: false,
      automatic_load_balancing: false,
      secure_remote_transport: useTls,
      node_identity_response: true,
      agent_boot_identity: true,
    },
    protocols: {
      ingest: ["rtmp", "rtmps", "srt"],
      pull_foundation: ["rtmp", "rtmps", "rtsp", "srt", "hls", "http-flv"],
      playback: ["hls"],
      output: ["rtmp", "rtmps", "srt"],
    },
  });
}

async function handleStreams(res) {
  try {
    const streams = await getSanitizedStreams();
    sendJson(res, 200, {
      ok: true,
      ...baseIdentity(),
      count: streams.length,
      active_count: streams.filter((stream) => stream.publish_active).length,
      streams,
    });
  } catch (error) {
    sendJson(res, 503, {
      ok: false,
      ...baseIdentity(),
      error:
        error?.name === "AbortError"
          ? "SRS stream inventory timed out"
          : error?.message || "Unable to read SRS streams",
    });
  }
}

function handleFfmpeg(res) {
  sendJson(res, 200, {
    ok: true,
    ...baseIdentity(),
    process_count: getFfmpegProcessCount(),
    note: "Phase 4A intentionally does not expose FFmpeg command lines or secrets.",
  });
}

const requestHandler = async (req, res) => {
  try {
    const requestProtocol = useTls ? "https" : "http";
    const url = new URL(
      req.url || "/",
      `${requestProtocol}://${req.headers.host || "localhost"}`,
    );

    if (!isAuthorized(req)) {
      res.setHeader("WWW-Authenticate", 'Bearer realm="nlm-media-node-agent"');
      sendJson(res, 401, { ok: false, error: "Unauthorized" });
      return;
    }

    if (req.method === "POST" && url.pathname === "/v1/jobs") {
      await handleCreateJob(req, res);
      return;
    }
    const jobMatch = url.pathname.match(/^\/v1\/jobs\/([0-9a-f-]{36})$/i);
    if (jobMatch && req.method === "GET") {
      handleGetJob(res, jobMatch[1]);
      return;
    }
    if (jobMatch && req.method === "POST") {
      handleStopJob(res, jobMatch[1]);
      return;
    }
    const pullSourceStopMatch = url.pathname.match(
      /^\/v1\/pull-sources\/(\d+)\/stop$/,
    );
    if (pullSourceStopMatch && req.method === "POST") {
      await handlePullSourceStop(req, res, Number(pullSourceStopMatch[1]));
      return;
    }
    const pullSourceStatusMatch = url.pathname.match(
      /^\/v1\/pull-sources\/(\d+)\/status$/,
    );
    if (pullSourceStatusMatch && req.method === "GET") {
      await handlePullSourceRuntimeStatus(
        res,
        Number(pullSourceStatusMatch[1]),
      );
      return;
    }
    const streamTargetStopMatch = url.pathname.match(
      /^\/v1\/stream-targets\/(\d+)\/stop$/,
    );
    if (streamTargetStopMatch && req.method === "POST") {
      await handleStreamTargetStop(req, res, Number(streamTargetStopMatch[1]));
      return;
    }
    const streamTargetStatusMatch = url.pathname.match(
      /^\/v1\/stream-targets\/(\d+)\/status$/,
    );
    if (streamTargetStatusMatch && req.method === "GET") {
      await handleStreamTargetRuntimeStatus(
        res,
        Number(streamTargetStatusMatch[1]),
      );
      return;
    }
    if (req.method !== "GET") {
      sendJson(res, 405, { ok: false, error: "Method not allowed" });
      return;
    }

    switch (url.pathname) {
      case "/v1/health":
        await handleHealth(res);
        return;
      case "/v1/capabilities":
        handleCapabilities(res);
        return;
      case "/v1/streams":
        await handleStreams(res);
        return;
      case "/v1/processes/ffmpeg":
        handleFfmpeg(res);
        return;
      default:
        sendJson(res, 404, { ok: false, error: "Not found" });
    }
  } catch (error) {
    console.error("[MediaNodeAgent] request failed:", error);
    if (!res.headersSent) {
      sendJson(res, 500, { ok: false, error: "Internal agent error" });
    } else {
      res.end();
    }
  }
};

let server;
if (useTls) {
  try {
    server = https.createServer(
      {
        cert: fs.readFileSync(tlsCertFile),
        key: fs.readFileSync(tlsKeyFile),
        minVersion: "TLSv1.2",
      },
      requestHandler,
    );
  } catch (error) {
    console.error(
      "[MediaNodeAgent] Failed to load TLS certificate/key:",
      error.message,
    );
    process.exit(1);
  }
} else {
  server = http.createServer(requestHandler);
}

server.requestTimeout = 10_000;
server.headersTimeout = 12_000;
server.keepAliveTimeout = 5_000;
server.maxRequestsPerSocket = 100;

server.on("clientError", (error, socket) => {
  console.warn("[MediaNodeAgent] client error:", error.message);
  if (socket.writable) {
    socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n");
  }
});

server.listen(port, host, () => {
  console.log(
    `[MediaNodeAgent] v${AGENT_VERSION} listening on ${useTls ? "https" : "http"}://${host}:${port} node=${nodeId || "unset"} mode=controlled-jobs`,
  );
});

function shutdown(signal) {
  console.log(`[MediaNodeAgent] ${signal} received; shutting down`);

  // Phase 5F.4 keeps shutdown conservative: Agent-owned workers are stopped
  // deliberately. After the Agent returns with a new boot_id, the backend
  // detects that generation change and runs the existing authoritative Pull
  // Source and Stream Target reconciliation paths. This avoids orphan workers
  // and avoids unsafe OS-level process adoption.
  for (const job of jobs.values()) {
    if (job.type === "pull_source_start") clearPullSourceReconnectTimer(job);
    if (job.child && ["starting", "running", "stopping"].includes(job.status)) {
      try {
        job.status = "stopping";
        job.child.kill("SIGTERM");
      } catch {}
    }
  }

  server.close(() => process.exit(0));

  const timer = setTimeout(() => {
    for (const job of jobs.values()) {
      if (job.child && job.child.exitCode === null) {
        try {
          job.child.kill("SIGKILL");
        } catch {}
      }
    }
    process.exit(1);
  }, 5000);
  timer.unref?.();
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
