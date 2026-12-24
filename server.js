// server/server.js
const express = require("express");
const rateLimit = require("express-rate-limit");
const cors = require("cors");
const http = require("http");
const { Server } = require("socket.io");
const { exec, spawn, execSync } = require("child_process");
const os = require("os");
const crypto = require("crypto");
require("dotenv").config({ override: true });

const fs = require("fs");
const path = require("path");

// QA fix (2026-12): process-level safety net. This process supervises every
// ABR transcoder and restream worker on the node; Node 22 terminates on any
// unhandled promise rejection by default, and PM2's tree-kill then takes all
// of those ffmpeg children with it — one stray rejection in a fire-and-forget
// path would interrupt every live stream at once. Log and keep serving.
// Synchronous uncaught exceptions keep Node's default (log + exit) because
// process state can be genuinely corrupt after one.
process.on("unhandledRejection", (reason) => {
  console.error(
    "[PROCESS] Unhandled promise rejection (kept running):",
    reason && reason.stack ? reason.stack : reason,
  );
});

const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");
const whmcs = require("./whmcs_client");
const whmcsLinkService = require("./whmcs_link_service"); // Import from WHMCS (2026-10-26)
const bunny = require("./bunny_client");
const embedRoutes = require("./embed_routes"); // Phase 1 — embedded player (Copy Embed Code)
const {
  ensurePlaybackIdColumns,
  isPlaybackId,
  PLAYBACK_ID_SEARCH_PATTERN,
} = require("./playback_id_schema"); // Phase 2 — public playback IDs
const {
  analyzeLiveStream,
  getCachedStreamAnalysis,
  scheduleLiveStreamAnalysis,
} = require("./stream_health_service");
const { startMediaNodeHeartbeat } = require("./media_node_service");
const {
  resolveAgentConnection,
  validateAgentBaseUrlForNode,
  requestMediaNodeAgent,
  getAgentHealth,
} = require("./media_node_agent_client");

let UAParser = null;
try {
  const uaParserModule = require("ua-parser-js");
  UAParser = uaParserModule.UAParser || uaParserModule;
} catch {
  UAParser = null;
}

const { AsyncLocalStorage } = require("async_hooks");
const pool = require("./db");

const dbRetrySleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const isRetryableDatabaseError = (error) => {
  const code = String(error?.code || "").toUpperCase();
  const message = String(error?.message || "");

  return (
    [
      "ETIMEDOUT",
      "ECONNRESET",
      "ECONNREFUSED",
      "EPIPE",
      "57P01",
      "57P02",
      "57P03",
    ].includes(code) ||
    /timeout|connection terminated|connection reset|terminated unexpectedly|server closed the connection/i.test(
      message,
    )
  );
};

// Use for dashboard/background reads where one short Railway proxy hiccup
// should not turn into a user-visible 500. Writes keep their existing direct
// pool.query behavior so they are never accidentally repeated.
const queryWithRetry = async (text, params = [], options = {}) => {
  const retries = Number.isInteger(options.retries) ? options.retries : 1;
  const retryDelayMs = Number(options.retryDelayMs || 750);
  let lastError;

  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      return await pool.query(text, params);
    } catch (error) {
      lastError = error;
      if (!isRetryableDatabaseError(error) || attempt >= retries) throw error;

      console.warn(
        `[DATABASE] Temporary query connection failure; retrying (${attempt + 1}/${retries}) in ${retryDelayMs}ms: ${error.message}`,
      );
      await dbRetrySleep(retryDelayMs);
    }
  }

  throw lastError;
};
const {
  ensureSocialOAuthTables,
  encryptOAuthToken,
  decryptOAuthAccount,
} = require("./social_oauth_schema");
const {
  ensureStreamTargetColumns,
  decryptTargetCredentials,
  targetCredentialLookupHash,
} = require("./stream_target_schema");
const registerStreamTargetRoutes = require("./stream_target_routes");
const {
  ensurePullSourceTables,
  decryptSourceUrl,
  maskSourceUrl,
} = require("./pull_source_schema");
const {
  ensureMediaNodeMigrationTables,
} = require("./media_node_migration_schema");
const {
  createMediaNodeMigrationManager,
} = require("./media_node_migration_service");
const registerPullSourceRoutes = require("./pull_source_routes");
const facebookGraph = require("./facebook_graph_service");
const youtubeApi = require("./youtube_api_service");
const { clear } = require("console");

// Tracks which organization (if any) the current request is scoped to,
// so errors logged deep inside async route handlers can still be tagged
// with the right organization_id for support-mode filtering.
const requestContext = new AsyncLocalStorage();

const app = express();

// The API is served behind nginx/Bunny. Trust the first proxy hop so
// express-rate-limit and request IP handling use the forwarded client IP
// without raising ERR_ERL_UNEXPECTED_X_FORWARDED_FOR warnings.
app.set("trust proxy", 1);

const server = http.createServer(app);

const PORT = process.env.PORT || 5000;
const CLIENT_URL = process.env.CLIENT_URL || "http://localhost:5174";
const CORS_ORIGINS = (process.env.CORS_ORIGINS || CLIENT_URL)
  .split(",")
  .map((origin) => origin.trim())
  .filter(Boolean);

const SRS_API_URL = process.env.SRS_API_URL || "http://localhost:1985";
const HLS_BASE_URL = process.env.HLS_BASE_URL || "http://localhost:8080";

// Phase 5F.5 — stable public ingest-routing contract.
//
// PUBLIC_INGEST_HOST is intentionally separate from media_nodes.public_ip. When
// configured it represents the stable hostname encoders keep across Media Node
// placement changes. Until a real gateway/router is deployed, leaving it unset
// preserves the existing direct-node routing behavior.
const PUBLIC_INGEST_HOST = String(process.env.PUBLIC_INGEST_HOST || "")
  .trim()
  .replace(/^\[|\]$/g, "");
const PUBLIC_INGEST_RTMP_SCHEME =
  String(process.env.PUBLIC_INGEST_RTMP_SCHEME || "rtmps")
    .trim()
    .toLowerCase() === "rtmp"
    ? "rtmp"
    : "rtmps";
const PUBLIC_INGEST_RTMP_PORT = Math.max(
  1,
  Math.min(65535, Number(process.env.PUBLIC_INGEST_RTMP_PORT || 1936)),
);
const PUBLIC_INGEST_SRT_PORT = Math.max(
  1,
  Math.min(65535, Number(process.env.PUBLIC_INGEST_SRT_PORT || 10080)),
);
// Phase 5F.5 intentionally does not unlock live direct-ingest migration. A
// stable hostname is only the public contract; an active publisher still needs
// a physically validated routing/connection-handoff layer before migration can
// be automated safely.

function normalizeIngestHost(value) {
  const host = String(value || "")
    .trim()
    .replace(/^\[|\]$/g, "");
  if (!host || /[\s\/?#]/.test(host)) return null;
  return host;
}

function formatIngestAuthority(host, port, defaultPort = null) {
  const cleanHost = normalizeIngestHost(host);
  if (!cleanHost) return null;
  const bracketed = cleanHost.includes(":") ? `[${cleanHost}]` : cleanHost;
  return defaultPort && Number(port) === Number(defaultPort)
    ? bracketed
    : `${bracketed}:${port}`;
}

function buildChannelIngestRouting(channel = {}, node = null) {
  const streamKey = String(channel.stream_key || "").trim();
  const stableHost = normalizeIngestHost(PUBLIC_INGEST_HOST);
  const directHost = normalizeIngestHost(node?.public_ip || node?.hostname);
  const useStableGateway = Boolean(stableHost);
  const host = stableHost || directHost;

  let rtmpServer = null;
  let srtPublishUrl = null;
  if (host) {
    if (useStableGateway) {
      const defaultRtmpPort =
        PUBLIC_INGEST_RTMP_SCHEME === "rtmps" ? 443 : 1935;
      const authority = formatIngestAuthority(
        host,
        PUBLIC_INGEST_RTMP_PORT,
        defaultRtmpPort,
      );
      rtmpServer = `${PUBLIC_INGEST_RTMP_SCHEME}://${authority}/live`;
      const srtAuthority = formatIngestAuthority(host, PUBLIC_INGEST_SRT_PORT);
      srtPublishUrl = streamKey
        ? `srt://${srtAuthority}?streamid=#!::r=live/${streamKey},m=publish`
        : null;
    } else {
      const authority = formatIngestAuthority(host, 1935, 1935);
      rtmpServer = `rtmp://${authority}/live`;
      const srtAuthority = formatIngestAuthority(host, 10080);
      srtPublishUrl = streamKey
        ? `srt://${srtAuthority}?streamid=#!::r=live/${streamKey},m=publish`
        : null;
    }
  }

  return {
    media_node_id: channel.media_node_id || node?.id || null,
    media_node_name: channel.media_node_name || node?.name || null,
    routing_mode: useStableGateway
      ? "stable_gateway"
      : host
        ? "direct_node"
        : "unavailable",
    stable_gateway_configured: useStableGateway,
    direct_ingest_migration_enabled: false,
    ingest_host: host || null,
    rtmp_server: rtmpServer,
    srt_publish_url: srtPublishUrl,
    assignment_status:
      channel.media_node_id || node?.id ? "assigned" : "unassigned",
  };
}

// Media-node heartbeat. MEDIA_NODE_ID <= 0 disables local node registration.
const MEDIA_NODE_ID = Number(process.env.MEDIA_NODE_ID || 0);
const MEDIA_NODE_HEARTBEAT_INTERVAL_MS = Math.max(
  5000,
  Number(process.env.MEDIA_NODE_HEARTBEAT_INTERVAL_MS || 30000),
);

const MEDIA_NODE_AGENT_PORT = Math.max(
  1,
  Number(process.env.MEDIA_NODE_AGENT_PORT || 5091),
);
const MEDIA_NODE_AGENT_TOKEN = String(
  process.env.MEDIA_NODE_AGENT_TOKEN || "",
).trim();

// Phase 5G.2 — node-aware SRS webhook authentication.
// Rolling-safe default: legacy co-located Node01 hooks remain accepted while
// SRS is transitioned. Remote nodes must always present node_id + a dedicated
// SRS_WEBHOOK_TOKEN_<nodeId>. Set SRS_WEBHOOK_AUTH_REQUIRED=true only after
// every production SRS instance has been switched to authenticated hook URLs.
const SRS_WEBHOOK_AUTH_REQUIRED =
  String(process.env.SRS_WEBHOOK_AUTH_REQUIRED || "false")
    .trim()
    .toLowerCase() === "true";

function resolveSrsWebhookToken(nodeId) {
  const id = Number(nodeId || 0);
  if (!Number.isInteger(id) || id <= 0) return null;

  const specific = String(process.env[`SRS_WEBHOOK_TOKEN_${id}`] || "").trim();
  if (specific) return specific;

  if (id === MEDIA_NODE_ID) {
    return String(process.env.SRS_WEBHOOK_TOKEN || "").trim() || null;
  }

  return null;
}

function timingSafeSecretEqual(expectedValue, receivedValue) {
  const expected = Buffer.from(String(expectedValue || ""), "utf8");
  const received = Buffer.from(String(receivedValue || ""), "utf8");
  if (!expected.length || expected.length !== received.length) return false;
  return crypto.timingSafeEqual(expected, received);
}

// Phase 5G.3B — authenticated control-plane resolver for the stable ingest
// gateway. This credential is deliberately independent from Admin JWTs,
// public API keys, Media Node Agent tokens, and SRS webhook credentials.
const INGEST_GATEWAY_TOKEN = String(
  process.env.INGEST_GATEWAY_TOKEN || "",
).trim();
const INGEST_GATEWAY_TARGET_RTMP_PORT = Math.max(
  1,
  Math.min(65535, Number(process.env.INGEST_GATEWAY_TARGET_RTMP_PORT || 1935)),
);
const INGEST_GATEWAY_TARGET_SRT_PORT = Math.max(
  1,
  Math.min(65535, Number(process.env.INGEST_GATEWAY_TARGET_SRT_PORT || 10080)),
);

function authenticateIngestGateway(req, res, next) {
  if (INGEST_GATEWAY_TOKEN.length < 32) {
    console.error(
      "[INGEST-GATEWAY] Resolver unavailable: INGEST_GATEWAY_TOKEN is not configured with at least 32 characters.",
    );
    return res.status(503).json({
      ok: false,
      allowed: false,
      reason: "gateway_auth_not_configured",
    });
  }

  const authHeader = String(req.get("authorization") || "").trim();
  const bearerMatch = authHeader.match(/^Bearer\s+(.+)$/i);
  const receivedToken = String(
    bearerMatch?.[1] || req.get("x-nlm-ingest-gateway-token") || "",
  ).trim();

  if (!timingSafeSecretEqual(INGEST_GATEWAY_TOKEN, receivedToken)) {
    console.warn("[INGEST-GATEWAY] Rejected unauthorized resolver request.");
    return res.status(403).json({
      ok: false,
      allowed: false,
      reason: "invalid_gateway_credential",
    });
  }

  return next();
}

function ingestGatewayDeny(res, status, reason) {
  return res.status(status).json({
    ok: true,
    allowed: false,
    reason,
  });
}

const SRS_WEBHOOK_LEGACY_ALLOW_ANY_SOURCE =
  String(process.env.SRS_WEBHOOK_LEGACY_ALLOW_ANY_SOURCE || "false")
    .trim()
    .toLowerCase() === "true";

function isPrivateOrLoopbackAddress(address) {
  let ip = String(address || "").trim().toLowerCase();
  if (ip.startsWith("::ffff:")) ip = ip.slice(7);
  if (ip === "::1" || ip === "localhost") return true;
  if (/^(fc|fd)[0-9a-f]{2}:/.test(ip)) return true; // IPv6 ULA (docker v6)
  const m = ip.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (!m) return false;
  const [a, b] = [Number(m[1]), Number(m[2])];
  if (a === 127 || a === 10) return true;
  if (a === 172 && b >= 16 && b <= 31) return true;
  if (a === 192 && b === 168) return true;
  return false;
}

function isTrustedLegacySrsWebhookSource(req) {
  if (SRS_WEBHOOK_LEGACY_ALLOW_ANY_SOURCE) return true;
  // Anything relayed by nginx carries these headers; SRS never sets them.
  if (req.get("x-forwarded-for") || req.get("x-real-ip")) return false;
  return isPrivateOrLoopbackAddress(req.socket?.remoteAddress);
}

function authenticateSrsWebhook(req) {
  const rawNodeId =
    req.get("x-nlm-media-node-id") ||
    req.query?.node_id ||
    req.body?.media_node_id ||
    "";
  const nodeId = Number(rawNodeId || 0);

  // SRS cannot attach arbitrary HTTP headers to http_hooks, so the deployment
  // package may use query parameters. Tests/internal callers can use headers.
  const receivedToken = String(
    req.get("x-nlm-srs-webhook-token") ||
      req.query?.token ||
      req.body?.webhook_token ||
      "",
  ).trim();

  const identitySupplied = rawNodeId !== "" || receivedToken !== "";
  if (!identitySupplied && !SRS_WEBHOOK_AUTH_REQUIRED) {
    // QA fix (2026-12): legacy (token-less) hooks used to be accepted from
    // ANYONE, including through the public nginx vhost. A single
    // unauthenticated POST to /api/srs/on_unpublish with a known stream key
    // could end a live broadcast and stop all of its restream targets. The
    // co-located SRS container calls host.docker.internal:5000 directly, so
    // legacy hooks are now only accepted from loopback/private addresses
    // that did NOT arrive through the reverse proxy.
    if (!isTrustedLegacySrsWebhookSource(req)) {
      return { ok: false, status: 403, reason: "legacy_hook_untrusted_source" };
    }
    return { ok: true, legacy: true, nodeId: null };
  }

  if (!Number.isInteger(nodeId) || nodeId <= 0) {
    return { ok: false, status: 403, reason: "invalid_node_identity" };
  }

  const expectedToken = resolveSrsWebhookToken(nodeId);
  if (
    !expectedToken ||
    expectedToken.length < 32 ||
    !timingSafeSecretEqual(expectedToken, receivedToken)
  ) {
    return { ok: false, status: 403, reason: "invalid_node_credential" };
  }

  return { ok: true, legacy: false, nodeId };
}

function rejectInvalidSrsWebhook(res, auth, eventName) {
  console.warn(
    `[SRS-WEBHOOK] Rejected ${eventName}: ${auth?.reason || "unauthorized"}`,
  );
  return res.status(auth?.status || 403).json({ code: 403 });
}

function srsWebhookOwnsChannel(auth, channel) {
  if (!auth || auth.legacy) return true;
  return Number(channel?.media_node_id || 0) === Number(auth.nodeId);
}
const MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS = Math.max(
  500,
  Number(process.env.MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS || 2500),
);
const MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE =
  String(process.env.MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE || "false")
    .trim()
    .toLowerCase() === "true";

// Phase 5A.2 — Stream Target execution on the channel's assigned Media Node.
// Default OFF for a controlled rolling deployment. Once the Media Node Agent
// has been restarted onto the 5A.2a code and validated, set this to true and
// restart only the backend to activate node-aware Stream Target workers.
const STREAM_TARGET_MEDIA_NODE_EXECUTION_ENABLED =
  String(process.env.STREAM_TARGET_MEDIA_NODE_EXECUTION_ENABLED || "false")
    .trim()
    .toLowerCase() === "true";

let mediaNodeHeartbeat = null;

// Phase 5F.4 — detect Media Node Agent process-generation changes without
// persisting a second source of truth. Agent boot IDs are opaque, in-memory
// restart signals; durable workload intent remains in the existing database.
const MEDIA_NODE_AGENT_GENERATION_POLL_MS = Math.max(
  5000,
  Number(process.env.MEDIA_NODE_AGENT_GENERATION_POLL_MS || 10000),
);
const mediaNodeAgentBootIds = new Map();
let mediaNodeAgentGenerationTimer = null;
let mediaNodeAgentReconcileInProgress = false;

// Internal Stream Target receiver allow-list.
//
// /internal-target is deliberately NOT a general-purpose ingest application.
// A publish is accepted only when its stream key belongs to an enabled target
// and that target points at one of the explicitly trusted receiver endpoints.
//
// Loopback RTMP/RTMPS on :1935 preserves the original local test/relay path.
// The dedicated trusted RTMPS gateway is configurable so production does not
// need to weaken this check or permit arbitrary external RTMP(S) receivers.
const INTERNAL_TARGET_TRUSTED_RTMPS_HOST = String(
  process.env.INTERNAL_TARGET_TRUSTED_RTMPS_HOST ||
    "rtmps-test.nolimitsmedia.com",
)
  .trim()
  .toLowerCase();

const INTERNAL_TARGET_TRUSTED_RTMPS_PORT = String(
  process.env.INTERNAL_TARGET_TRUSTED_RTMPS_PORT || "1936",
).trim();

const streamLogId = (streamKey) => {
  const value = String(streamKey || "");
  if (!value) return "[none]";
  return `[key:${crypto.createHash("sha256").update(value).digest("hex").slice(0, 10)}]`;
};

const redactStreamKeyFromText = (value, streamKey) => {
  const text = String(value ?? "");
  const key = String(streamKey || "");
  if (!key) return text;
  return text.split(key).join(streamLogId(key));
};

const isAllowedInternalTargetDestination = (destinationUrl, protocol) => {
  try {
    const parsed = new URL(String(destinationUrl || "").trim());
    const configuredProtocol = String(protocol || "rtmp")
      .trim()
      .toLowerCase();
    const urlProtocol = parsed.protocol.replace(/:$/, "").toLowerCase();
    const hostname = parsed.hostname.toLowerCase();
    const port = parsed.port || (urlProtocol === "rtmps" ? "443" : "1935");
    const pathname = parsed.pathname.replace(/\/+$/, "") || "/";

    if (!["rtmp", "rtmps"].includes(urlProtocol)) return false;
    if (!["rtmp", "rtmps"].includes(configuredProtocol)) return false;
    if (configuredProtocol !== urlProtocol) return false;
    if (pathname !== "/internal-target") return false;

    const isLoopback =
      (hostname === "127.0.0.1" || hostname === "localhost") && port === "1935";

    const isTrustedRtmpsGateway =
      urlProtocol === "rtmps" &&
      hostname === INTERNAL_TARGET_TRUSTED_RTMPS_HOST &&
      port === INTERNAL_TARGET_TRUSTED_RTMPS_PORT;

    return isLoopback || isTrustedRtmpsGateway;
  } catch {
    return false;
  }
};
// Internal SRS endpoints. RTMP remains the publish/output transport for
// encoded renditions, while FFmpeg consumers read the raw broadcast through
// SRS's local HLS endpoint. Live production testing on 2026-08-07 confirmed
// that local/public RTMP playback can complete the TCP/RTMP connection yet
// deliver no media frames, while the raw SRS HLS feed immediately exposes
// healthy H.264/AAC media to ffprobe/FFmpeg.
const SRS_INTERNAL_HLS_BASE_URL =
  process.env.SRS_INTERNAL_HLS_BASE_URL || "http://127.0.0.1:8080";
const API_PUBLIC_URL = process.env.API_PUBLIC_URL || `http://localhost:${PORT}`;
const RECORDINGS_ROOT = process.env.RECORDINGS_ROOT || "C:/nlm-srs/recordings";
const RECORDINGS_LIVE_ROOT = path.join(RECORDINGS_ROOT, "live");
// Where DVR writes the bitrate-capped transcode's recordings (see
// autoCapBitrateStream) — this is now the OFFICIAL source for archived
// recordings, since it reflects what viewers actually watched (the
// enforced/capped bitrate), not whatever the raw encoder pushed.
const RECORDINGS_LIVE_CAPPED_ROOT = path.join(RECORDINGS_ROOT, "live_capped");
const BUNNY_STORAGE_ZONE = process.env.BUNNY_STORAGE_ZONE || "";
const BUNNY_STORAGE_HOSTNAME = process.env.BUNNY_STORAGE_HOSTNAME || "";
const BUNNY_STORAGE_API_KEY = process.env.BUNNY_STORAGE_API_KEY || "";
const BUNNY_RECORDINGS_CDN_URL = process.env.BUNNY_RECORDINGS_CDN_URL || "";

// Dedicated Bunny pull zone for HLS/ABR delivery ONLY (separate from
// whatever fronts the general /api/* surface) — Bunny's Token
// Authentication is zone-wide (blocks every unsigned request through a
// zone), so it can't be turned on for a zone that also carries unrelated,
// unsigned API traffic like login/admin. See bunny-signed-urls.md.
const HLS_CDN_HOSTNAME = process.env.HLS_CDN_HOSTNAME || "";
// Per-broadcast session tag added to segment/key/CMAF URLs. Letters only:
// Bunny's "Query string vary parameters" list accepts letters and digits
// only, and the zone must vary on THIS parameter (and not on token/expires)
// so each broadcast gets its own cache entry while viewers still share it.
// The old name "_s" is still accepted on requests during the switchover.
const SESSION_QS_PARAM = "nlmsid";
const BUNNY_HLS_TOKEN_KEY = process.env.BUNNY_HLS_TOKEN_KEY || "";
// Phase 4.1 — rolling HLS DVR origin window.
const HLS_DVR_WINDOW_SECONDS = Math.max(
  60,
  Number(process.env.HLS_DVR_WINDOW_SECONDS || 30 * 60),
);

// Phase 4.3.1 — actual viewer-delivered HLS rendition bitrate telemetry.
//
// SRS `kbps.recv_30s` is useful transport/server telemetry, but it can be much
// higher than the bitrate a viewer actually receives from HLS. The Live Monitor
// therefore samples the latest media-segment *sizes* and durations and reports
// both numbers separately.
//
// This deliberately does NOT download whole .ts files on every dashboard poll:
// - cached for 20 seconds per rendition
// - samples only the latest 5 completed segments
// - uses HTTP Range (bytes=0-0) and Content-Range/Content-Length to learn the
//   object size without transferring the media payload
const HLS_BITRATE_SAMPLE_TTL_MS = Math.max(
  5000,
  Number(process.env.HLS_BITRATE_SAMPLE_TTL_MS || 20000),
);
const HLS_BITRATE_SAMPLE_SEGMENTS = Math.max(
  2,
  Math.min(10, Number(process.env.HLS_BITRATE_SAMPLE_SEGMENTS || 5)),
);
const hlsBitrateSampleCache = new Map();

const parseHlsMediaEntries = (playlistText = "") => {
  const entries = [];
  let duration = null;

  for (const rawLine of String(playlistText || "").split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;

    if (line.startsWith("#EXTINF:")) {
      const parsed = Number(line.slice("#EXTINF:".length).split(",", 1)[0]);
      duration = Number.isFinite(parsed) && parsed > 0 ? parsed : null;
      continue;
    }

    if (!line.startsWith("#") && duration != null) {
      entries.push({ duration, uri: line });
      duration = null;
    }
  }

  return entries;
};

const resolveHlsUrl = (baseUrl, childOrSegment) => {
  try {
    return new URL(childOrSegment, baseUrl).toString();
  } catch {
    return null;
  }
};

const getRemoteObjectSize = async (url) => {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 5000);

  try {
    const response = await fetch(url, {
      method: "GET",
      headers: { Range: "bytes=0-0" },
      cache: "no-store",
      signal: controller.signal,
    });

    const contentRange = response.headers.get("content-range");
    const contentLength = response.headers.get("content-length");

    // We only need headers. Cancel the body immediately so a server that
    // ignores Range does not cause the monitor to download an entire segment.
    try {
      await response.body?.cancel();
    } catch {
      // non-fatal
    }

    if (!response.ok && response.status !== 206) return null;

    if (contentRange) {
      const match = contentRange.match(/\/(\d+)\s*$/);
      if (match) return Number(match[1]);
    }

    const parsedLength = Number(contentLength);
    return Number.isFinite(parsedLength) && parsedLength > 0
      ? parsedLength
      : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timeout);
  }
};

const sampleHlsDeliveredBitrate = async (streamName) => {
  const cacheKey = String(streamName || "");
  if (!cacheKey) return null;

  const cached = hlsBitrateSampleCache.get(cacheKey);
  if (cached && Date.now() - cached.sampled_at_ms < HLS_BITRATE_SAMPLE_TTL_MS) {
    return cached.value;
  }

  const wrapperUrl =
    `${SRS_INTERNAL_HLS_BASE_URL.replace(/\/$/, "")}/live/` +
    `${encodeURIComponent(cacheKey)}.m3u8`;

  try {
    const wrapperResponse = await fetch(wrapperUrl, {
      cache: "no-store",
      signal: AbortSignal.timeout(5000),
    });
    if (!wrapperResponse.ok) return cached?.value || null;

    const wrapperText = await wrapperResponse.text();

    // SRS may return a wrapper playlist whose only media line points to the
    // real hls_ctx-bound media playlist. If EXTINF is already present, the
    // wrapper itself is the media playlist.
    let mediaUrl = wrapperUrl;
    let mediaText = wrapperText;

    if (!/^#EXTINF:/m.test(wrapperText)) {
      const child = wrapperText
        .split(/\r?\n/)
        .map((line) => line.trim())
        .find((line) => line && !line.startsWith("#"));

      if (!child) return cached?.value || null;

      mediaUrl = resolveHlsUrl(wrapperUrl, child);
      if (!mediaUrl) return cached?.value || null;

      const mediaResponse = await fetch(mediaUrl, {
        cache: "no-store",
        signal: AbortSignal.timeout(5000),
      });
      if (!mediaResponse.ok) return cached?.value || null;
      mediaText = await mediaResponse.text();
    }

    const entries = parseHlsMediaEntries(mediaText).slice(
      -HLS_BITRATE_SAMPLE_SEGMENTS,
    );

    if (entries.length < 2) return cached?.value || null;

    const samples = await Promise.all(
      entries.map(async (entry) => {
        const segmentUrl = resolveHlsUrl(mediaUrl, entry.uri);
        if (!segmentUrl) return null;
        const bytes = await getRemoteObjectSize(segmentUrl);
        if (!bytes) return null;
        return { duration: entry.duration, bytes };
      }),
    );

    const valid = samples.filter(Boolean);
    const totalSeconds = valid.reduce((sum, item) => sum + item.duration, 0);
    const totalBytes = valid.reduce((sum, item) => sum + item.bytes, 0);

    if (valid.length < 2 || totalSeconds <= 0 || totalBytes <= 0) {
      return cached?.value || null;
    }

    const value = {
      bitrate_kbps: Math.round((totalBytes * 8) / 1000 / totalSeconds),
      sampled_segments: valid.length,
      sampled_duration_seconds: Math.round(totalSeconds * 100) / 100,
      sampled_at: new Date().toISOString(),
    };

    hlsBitrateSampleCache.set(cacheKey, {
      sampled_at_ms: Date.now(),
      value,
    });

    return value;
  } catch {
    return cached?.value || null;
  }
};

const HLS_TOKEN_TTL_SECONDS = 6 * 60 * 60; // not a hard security boundary —
// bounds how long a dead broadcast's old links keep working; real access
// control is still whatever gates who receives a playbackUrl at all.

// Billing now runs through WHMCS (see whmcs_client.js) — WHMCS_* env vars
// are read directly by that module. Stripe has been fully retired: no
// Stripe keys, webhook, or SDK client remain in this file.
const WHMCS_POLL_INTERVAL_MS = Number(
  process.env.WHMCS_POLL_INTERVAL_MS || 2 * 60 * 1000,
);

// SUPER ADMIN — recent error log (in-memory ring buffer)
// Captures console.error calls so the super-admin dashboard can show
// recent server-side errors without needing external log tooling.
// Resets on server restart — this is a lightweight recent-activity
// view, not a durable audit log.

const RECENT_ERROR_LOG_LIMIT = 100;
const recentErrorLog = [];
const originalConsoleError = console.error.bind(console);
console.error = (...args) => {
  try {
    const message = args
      .map((a) =>
        a instanceof Error
          ? a.message
          : typeof a === "string"
            ? a
            : JSON.stringify(a),
      )
      .join(" ")
      .slice(0, 2000);

    const store = requestContext.getStore();

    recentErrorLog.push({
      message,
      at: new Date().toISOString(),
      organization_id: store?.organization_id ?? null,
      organization_name: store?.organization_name ?? null,
    });
    if (recentErrorLog.length > RECENT_ERROR_LOG_LIMIT) {
      recentErrorLog.shift();
    }
  } catch {
    // never let logging itself crash the app
  }
  originalConsoleError(...args);
};

// ══════════════════════════════════════════
// SLACK ALERTS — for terminal (give-up) failures only, not retryable warns.
// No-op if SLACK_ALERT_WEBHOOK_URL isn't set. Never throws — a failed
// Slack post must never break the actual error-handling path that called it.
// ══════════════════════════════════════════
async function notifySlack(message, context = {}) {
  const webhookUrl = process.env.SLACK_ALERT_WEBHOOK_URL;
  if (!webhookUrl) return;

  try {
    await fetch(webhookUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        text: `:warning: *${message}*\n\`\`\`${JSON.stringify(context, null, 2)}\`\`\``,
      }),
    });
  } catch (err) {
    console.warn("[SLACK] Alert failed to send:", err.message);
  }
}

// ══════════════════════════════════════════
// MAILGUN — outbound email to org admins (plan/quota notices, etc).
// Separate from the existing external Mailgun-based disk/log-error cron
// monitors (which alert websupport@ internally) — this sends TO the
// client organization's own admins, from inside the app. Same
// never-throw, no-op-if-unconfigured philosophy as notifySlack above: a
// failed or unconfigured email must never break the request/job that
// triggered it. Uses the same MAILGUN_ENABLED/MAILGUN_DOMAIN env vars
// already established for this project — confirm MAILGUN_API_KEY and
// MAILGUN_FROM_EMAIL are also set before relying on this in production;
// MAILGUN_REGION defaults to "us" (api.mailgun.net) — set to "eu" for
// api.eu.mailgun.net if this account is EU-region.
async function sendMailgunEmail({ to, subject, text }) {
  if (process.env.MAILGUN_ENABLED !== "true") return false;

  const apiKey = process.env.MAILGUN_API_KEY;
  const domain = process.env.MAILGUN_DOMAIN;
  const fromEmail =
    process.env.MAILGUN_FROM_EMAIL || `no-reply@${domain || ""}`;
  const fromName = process.env.MAILGUN_FROM_NAME || "NLM Streaming Cloud";
  const region = process.env.MAILGUN_REGION === "eu" ? "eu" : "us";
  const baseUrl =
    region === "eu" ? "https://api.eu.mailgun.net" : "https://api.mailgun.net";

  if (!apiKey || !domain || !to) return false;

  try {
    const body = new URLSearchParams({
      from: `${fromName} <${fromEmail}>`,
      to,
      subject,
      text,
    });

    const response = await fetch(`${baseUrl}/v3/${domain}/messages`, {
      method: "POST",
      headers: {
        Authorization: `Basic ${Buffer.from(`api:${apiKey}`).toString("base64")}`,
        "Content-Type": "application/x-www-form-urlencoded",
      },
      body,
      signal: AbortSignal.timeout(10000),
    });

    if (!response.ok) {
      console.warn(`[MAILGUN] Send failed (HTTP ${response.status}) to ${to}`);
      return false;
    }

    return true;
  } catch (err) {
    console.warn("[MAILGUN] Send failed:", err.message);
    return false;
  }
}

// Fetches the email address(es) of an organization's owner/admin
// users — the audience for org-facing notices like storage/bandwidth
// quota alerts. Returns a comma-separated string ready for Mailgun's
// `to` field (Mailgun accepts multiple recipients this way), or null if
// the org somehow has no admin users yet.
async function getOrganizationAdminEmails(organizationId) {
  const result = await pool.query(
    `
    SELECT DISTINCT a.email
    FROM organization_users ou
    JOIN admins a ON a.id = ou.admin_id
    WHERE ou.organization_id = $1
      AND ou.role IN ('owner', 'admin')
      AND a.email IS NOT NULL
    `,
    [organizationId],
  );

  const emails = result.rows.map((r) => r.email).filter(Boolean);
  return emails.length ? emails.join(",") : null;
}

const corsOptions = {
  origin(origin, callback) {
    if (!origin || CORS_ORIGINS.includes(origin)) {
      return callback(null, true);
    }

    // Passing an Error here makes Express treat a simple CORS mismatch as
    // an uncaught server error -- producing a raw, unstyled "Internal
    // Server Error" page instead of just omitting CORS headers. Reject
    // gracefully instead; the browser's own same-origin policy already
    // blocks the response from being read by JS, no need to crash.
    console.error(`CORS blocked origin: ${origin}`);
    return callback(null, false);
  },
  credentials: true,
};

app.use(cors(corsOptions));

// Any CDN or proxy sitting in front of this API (e.g. a Bunny CDN pull
// zone used as an SSL front door) must never cache these responses —
// most of them are per-user/per-organization and caching one response
// could leak it to a different logged-in user. This header tells any
// CDN in the chain not to store or reuse responses.
app.use((req, res, next) => {
  if (req.path.startsWith("/api/")) {
    res.setHeader("Cache-Control", "no-store, private");
  }
  next();
});

// ══════════════════════════════════════════
// SECURITY HEADERS
// Deliberately does NOT set X-Frame-Options or a frame-ancestors CSP
// directive anywhere in this app — the embed player (see embed_routes.js
// and /embed/:token) is specifically designed to be iframed on arbitrary
// third-party client websites; a blanket frame-blocking header here would
// break that feature entirely, not just harden something. If a
// frame-blocking policy is ever wanted for the dashboard/admin surface
// specifically, that belongs on the frontend's own static hosting config
// (DirectAdmin/nginx), not here — this backend can't tell "a dashboard
// request" from "an embed request" at this generic response-header layer.
// HSTS deliberately omits includeSubDomains — not every subdomain under
// nolimitsmedia.com has been confirmed HTTPS-ready; safe to add later
// once that's verified for all of them at once.
app.use((req, res, next) => {
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Referrer-Policy", "strict-origin-when-cross-origin");
  res.setHeader("Strict-Transport-Security", "max-age=31536000");
  res.setHeader(
    "Permissions-Policy",
    "camera=(), microphone=(), geolocation=()",
  );
  next();
});

// ══════════════════════════════════════════
// RATE LIMITING — protects the endpoints most exposed to abuse.
// Keyed by IP by default (express-rate-limit's default), which is
// fine here since these all sit behind Bunny/nginx and the real
// client IP is what matters for throttling abuse.
// ══════════════════════════════════════════
const loginLimiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 10,
  message: {
    ok: false,
    message: "Too many login attempts. Please try again in a few minutes.",
  },
  standardHeaders: true,
  legacyHeaders: false,
});

const signupLimiter = rateLimit({
  windowMs: 60 * 60 * 1000, // 1 hour
  max: 5,
  message: {
    ok: false,
    message: "Too many signup attempts. Please try again later.",
  },
  standardHeaders: true,
  legacyHeaders: false,
});

// QA fix (2026-12): these limits are per public IP, and a whole venue
// (church, school, office, hotel) usually shares ONE public IP. Each viewer
// makes ~6 status polls + ~4 heartbeats per minute on the shared
// statusPollLimiter, so the old 120/min cap started returning 429 to the
// 13th viewer on the same Wi-Fi. Defaults now allow ~60 viewers per IP and
// are tunable without a code change.
const PUBLIC_VIEWER_SESSION_LIMIT_PER_MIN = Math.max(
  30,
  Number(process.env.PUBLIC_VIEWER_SESSION_LIMIT_PER_MIN || 300),
);
const PUBLIC_STATUS_POLL_LIMIT_PER_MIN = Math.max(
  120,
  Number(process.env.PUBLIC_STATUS_POLL_LIMIT_PER_MIN || 600),
);

const publicEngagementLimiter = rateLimit({
  windowMs: 60 * 1000, // 1 minute
  max: PUBLIC_VIEWER_SESSION_LIMIT_PER_MIN,
  message: {
    ok: false,
    message: "Too many requests. Please slow down.",
  },
  standardHeaders: true,
  legacyHeaders: false,
});
// Status-polling endpoints — legitimately hit every few seconds by every
// active player (see POLL_WHEN_LIVE_MS/heartbeat intervals elsewhere in
// this file). Deliberately much more generous than publicEngagementLimiter
// (a per-user-action limiter) so several real viewers behind the same
// office/NAT IP don't get falsely throttled just for watching.
const statusPollLimiter = rateLimit({
  windowMs: 60 * 1000, // 1 minute
  max: PUBLIC_STATUS_POLL_LIMIT_PER_MIN,
  message: {
    ok: false,
    message: "Too many requests. Please slow down.",
  },
  standardHeaders: true,
  legacyHeaders: false,
});

app.use(express.json());

/*
|--------------------------------------------------------------------------
| PHASE 2 — PUBLIC PLAYBACK IDs (2026-10-20)
|--------------------------------------------------------------------------
| channels.stream_key is the ingest credential. Viewers now use
| channels.playback_id ("pb_" + 32 hex, see playback_id_schema.js) instead.
|
| Three cooperating pieces keep the existing HLS/ABR/CMAF/session/segment
| routes untouched:
|   1. Inbound: the middleware below finds a playback ID in a viewer-facing
|      path (or the one body field that carries the identifier) and rewrites
|      it to the stream key before the existing route matches.
|   2. Signing: appendBunnyToken() signs the playback-ID form of every path
|      while a playback alias is active, so Bunny Token Auth validates the
|      URL the viewer actually requests.
|   3. Outbound: res.send/res.end replace the stream key with the playback ID
|      in text responses (manifests, JSON, SDP), so it never reaches viewers.
|
| Legacy stream-key URLs keep working while LEGACY_STREAM_KEY_PLAYBACK is not
| "false" (default: enabled). Their responses are rewritten to playback IDs
| too, and every legacy hit is counted (GET /api/admin/playback/legacy-usage)
| so the flag can be turned off once old links stop being used.
*/
const LEGACY_STREAM_KEY_PLAYBACK_ENABLED =
  String(process.env.LEGACY_STREAM_KEY_PLAYBACK ?? "true")
    .trim()
    .toLowerCase() !== "false";
const PLAYBACK_ALIAS_CACHE_TTL_MS = 30 * 1000;
const PLAYBACK_ALIAS_NEGATIVE_TTL_MS = 10 * 1000;
const PLAYBACK_ALIAS_CACHE_MAX_ENTRIES = 5000;
// Outbound rewriting replaces every occurrence of the key in a response
// body. Very short legacy keys could collide with ordinary text, so they are
// translated inbound but never rewritten outbound (and their URLs are signed
// in their original form, keeping Bunny tokens consistent).
const PLAYBACK_ALIAS_MIN_KEY_LENGTH = 12;
const PLAYBACK_ALIAS_ROUTE_PREFIXES = [
  "/api/public/watch/",
  "/api/hls/",
  "/api/abr/",
  "/api/cmaf/",
  "/api/whep/",
  "/api/public/viewers/start",
  "/api/player/error-report",
];
const PLAYBACK_ALIAS_BODY_FIELDS = {
  "/api/public/viewers/start": "stream_key",
  "/api/player/error-report": "streamKey",
};
const PLAYBACK_ALIAS_TEXT_CONTENT_TYPE = /mpegurl|json|sdp|text|xml/i;
const PLAYBACK_RENDITION_SUFFIX_PATTERN = /_(?:top|\d{3,4}p)$/;

const playbackAliasStorage = new AsyncLocalStorage();
const playbackAliasCache = new Map(); // "id:<pid>" | "key:<key>" -> { alias, at }
const legacyPlaybackUsage = {
  since: new Date().toISOString(),
  total: 0,
  lastLoggedTotal: 0,
  byRoute: new Map(),
};

function playbackAliasFromRow(row) {
  if (!row?.stream_key || !row?.playback_id) return null;
  const streamKey = String(row.stream_key);
  return {
    streamKey,
    playbackId: String(row.playback_id),
    channelId: row.id,
    organizationId: row.organization_id,
    channelName: row.name || null,
    swapOutbound: streamKey.length >= PLAYBACK_ALIAS_MIN_KEY_LENGTH,
  };
}

function readPlaybackAliasCache(cacheKey) {
  const entry = playbackAliasCache.get(cacheKey);
  if (!entry) return undefined;
  const ttl = entry.alias
    ? PLAYBACK_ALIAS_CACHE_TTL_MS
    : PLAYBACK_ALIAS_NEGATIVE_TTL_MS;
  if (Date.now() - entry.at > ttl) {
    playbackAliasCache.delete(cacheKey);
    return undefined;
  }
  return entry.alias;
}

function writePlaybackAliasCache(cacheKey, alias) {
  if (playbackAliasCache.size >= PLAYBACK_ALIAS_CACHE_MAX_ENTRIES) {
    playbackAliasCache.clear();
  }
  const at = Date.now();
  playbackAliasCache.set(cacheKey, { alias, at });
  if (alias) {
    playbackAliasCache.set(`id:${alias.playbackId}`, { alias, at });
    playbackAliasCache.set(`key:${alias.streamKey}`, { alias, at });
  }
}

// Call after anything that changes a channel's stream_key or playback_id.
function invalidatePlaybackAliasCache() {
  playbackAliasCache.clear();
}

async function lookupPlaybackAliasById(playbackId) {
  if (!isPlaybackId(playbackId)) return null;
  const cacheKey = `id:${playbackId}`;
  const cached = readPlaybackAliasCache(cacheKey);
  if (cached !== undefined) return cached;
  const result = await pool.query(
    `SELECT c.id, c.name, c.stream_key, c.playback_id, c.organization_id
       FROM channels c
      WHERE c.playback_id = $1
      LIMIT 1`,
    [playbackId],
  );
  const alias = playbackAliasFromRow(result.rows[0]);
  writePlaybackAliasCache(cacheKey, alias);
  return alias;
}

async function lookupPlaybackAliasByStreamKey(streamKey) {
  const key = String(streamKey || "").trim();
  if (!key || key.length > 255) return null;
  const cacheKey = `key:${key}`;
  const cached = readPlaybackAliasCache(cacheKey);
  if (cached !== undefined) return cached;
  const result = await pool.query(
    `SELECT c.id, c.name, c.stream_key, c.playback_id, c.organization_id
       FROM channels c
      WHERE c.stream_key = $1
      LIMIT 1`,
    [key],
  );
  const alias = playbackAliasFromRow(result.rows[0]);
  writePlaybackAliasCache(cacheKey, alias);
  return alias;
}

// Legacy URLs can name either the source key or an ABR rendition stream
// ("<key>_720p"); both belong to the same channel.
async function lookupPlaybackAliasForLegacyIdentifier(identifier) {
  const exact = await lookupPlaybackAliasByStreamKey(identifier);
  if (exact) return exact;
  const base = String(identifier || "").replace(
    PLAYBACK_RENDITION_SUFFIX_PATTERN,
    "",
  );
  if (base && base !== identifier) {
    return lookupPlaybackAliasByStreamKey(base);
  }
  return null;
}

function getCurrentPlaybackAlias() {
  return playbackAliasStorage.getStore() || null;
}

function swapStreamKeyForPlaybackId(text, alias) {
  if (
    typeof text !== "string" ||
    !alias?.swapOutbound ||
    !alias.streamKey ||
    alias.streamKey === alias.playbackId ||
    !text.includes(alias.streamKey)
  ) {
    return text;
  }
  return text.split(alias.streamKey).join(alias.playbackId);
}

function runWithPlaybackAlias(alias, fn) {
  return alias ? playbackAliasStorage.run(alias, fn) : fn();
}

function safeDecodePathSegment(segment) {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

// Position of the identifier in each legacy viewer route.
function extractLegacyPlaybackIdentifier(pathname) {
  const parts = String(pathname || "")
    .split("/")
    .filter(Boolean)
    .map(safeDecodePathSegment);
  if (parts[0] !== "api") return null;
  if (parts[1] === "public" && parts[2] === "watch") return parts[3] || null;
  if (parts[1] === "hls") {
    if (parts[2] === "session") return parts[3] || null;
    if (parts[2] === "seg") return parts[4] || null;
    if (parts[2] === "key") return null;
    if (parts.length === 3 && parts[2].endsWith(".m3u8")) {
      return parts[2].slice(0, -".m3u8".length) || null;
    }
    return null;
  }
  if (parts[1] === "abr" || parts[1] === "cmaf" || parts[1] === "whep") {
    return parts[2] || null;
  }
  return null;
}

function legacyPlaybackRouteLabel(pathname) {
  const parts = String(pathname || "")
    .split("/")
    .filter(Boolean);
  if (parts[1] === "public") return `public/${parts[2] || ""}`;
  if (parts[1] === "hls" && ["session", "seg"].includes(parts[2])) {
    return `hls/${parts[2]}`;
  }
  if (parts[1] === "player") return "player/error-report";
  return parts[1] || "unknown";
}

function recordLegacyPlaybackUsage(pathname) {
  const label = legacyPlaybackRouteLabel(pathname);
  legacyPlaybackUsage.total += 1;
  legacyPlaybackUsage.byRoute.set(
    label,
    (legacyPlaybackUsage.byRoute.get(label) || 0) + 1,
  );
}

const legacyPlaybackUsageLogTimer = setInterval(
  () => {
    if (legacyPlaybackUsage.total === legacyPlaybackUsage.lastLoggedTotal) {
      return;
    }
    const delta =
      legacyPlaybackUsage.total - legacyPlaybackUsage.lastLoggedTotal;
    legacyPlaybackUsage.lastLoggedTotal = legacyPlaybackUsage.total;
    console.log(
      `[PLAYBACK-ID] Legacy stream-key playback requests: +${delta} in the last 10 min (total ${legacyPlaybackUsage.total} since ${legacyPlaybackUsage.since}).`,
    );
  },
  10 * 60 * 1000,
);
legacyPlaybackUsageLogTimer.unref?.();

function installPlaybackAliasResponseRewrite(res, alias) {
  if (!alias?.swapOutbound) return;

  const originalSend = res.send;
  res.send = function playbackAliasSend(body) {
    if (typeof body === "string") {
      body = swapStreamKeyForPlaybackId(body, alias);
    } else if (Buffer.isBuffer(body)) {
      const contentType = String(this.getHeader("Content-Type") || "");
      if (PLAYBACK_ALIAS_TEXT_CONTENT_TYPE.test(contentType)) {
        const text = body.toString("utf8");
        if (text.includes(alias.streamKey)) {
          body = Buffer.from(swapStreamKeyForPlaybackId(text, alias), "utf8");
        }
      }
    }
    return originalSend.call(this, body);
  };

  const originalEnd = res.end;
  res.end = function playbackAliasEnd(chunk, ...rest) {
    if (typeof chunk === "string" && chunk.includes(alias.streamKey)) {
      chunk = swapStreamKeyForPlaybackId(chunk, alias);
      if (!this.headersSent && this.getHeader("Content-Length") != null) {
        const encoding = typeof rest[0] === "string" ? rest[0] : "utf8";
        this.setHeader("Content-Length", Buffer.byteLength(chunk, encoding));
      }
    }
    return originalEnd.call(this, chunk, ...rest);
  };
}

app.use(async (req, res, next) => {
  const pathname = req.path || "";
  if (
    !PLAYBACK_ALIAS_ROUTE_PREFIXES.some((prefix) => pathname.startsWith(prefix))
  ) {
    return next();
  }

  try {
    const pathIds = [
      ...new Set(pathname.match(PLAYBACK_ID_SEARCH_PATTERN) || []),
    ];
    const bodyField = PLAYBACK_ALIAS_BODY_FIELDS[pathname] || null;
    const bodyValue =
      bodyField && req.body && typeof req.body[bodyField] === "string"
        ? req.body[bodyField].trim()
        : "";
    const bodyIds = bodyValue && isPlaybackId(bodyValue) ? [bodyValue] : [];
    const ids = [...new Set([...pathIds, ...bodyIds])];

    if (ids.length > 1) {
      return res.status(400).json({
        ok: false,
        message: "Invalid playback identifier",
      });
    }

    let alias = null;

    if (ids.length === 1) {
      alias = await lookupPlaybackAliasById(ids[0]);
      if (!alias) {
        return res.status(404).json({
          ok: false,
          message: "Stream not found",
        });
      }
      if (pathIds.length) {
        req.url = req.url.split(ids[0]).join(alias.streamKey);
      }
      if (bodyIds.length) {
        req.body[bodyField] = alias.streamKey;
      }
    } else {
      const legacyIdentifier =
        extractLegacyPlaybackIdentifier(pathname) || bodyValue || null;
      if (legacyIdentifier) {
        alias = await lookupPlaybackAliasForLegacyIdentifier(legacyIdentifier);
        if (alias) {
          if (!LEGACY_STREAM_KEY_PLAYBACK_ENABLED) {
            return res.status(404).json({
              ok: false,
              message: "Stream not found",
            });
          }
          recordLegacyPlaybackUsage(pathname);
        }
      }
    }

    if (!alias) return next();

    res.locals.playbackAlias = alias;
    res.locals.playbackAliasVia = ids.length ? "playback_id" : "stream_key";
    installPlaybackAliasResponseRewrite(res, alias);
    return playbackAliasStorage.run(alias, () => next());
  } catch (error) {
    // A lookup failure must never take viewer routes down: fall through to
    // the unmodified route (an unresolved playback ID simply 404s there).
    console.error("[PLAYBACK-ID] Alias resolution failed:", error.message);
    return next();
  }
});

const io = new Server(server, {
  cors: {
    origin: CORS_ORIGINS,
    methods: ["GET", "POST"],
    credentials: true,
  },
});

app.get("/", (req, res) => {
  res.json({ message: "NLM Streaming Manager API is running" });
});

app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    service: "nlm-streaming-manager",
    time: new Date().toISOString(),
  });
});

/*
|--------------------------------------------------------------------------
| AUTH
|--------------------------------------------------------------------------
*/

const generateToken = (admin) => {
  return jwt.sign(
    {
      id: admin.id,
      email: admin.email,
      role: admin.role,
    },
    process.env.JWT_SECRET,
    { expiresIn: "24h" },
  );
};

const authenticateAdmin = (req, res, next) => {
  try {
    const authHeader = req.headers.authorization;

    if (!authHeader) {
      return res.status(401).json({
        ok: false,
        message: "No token provided",
      });
    }

    const token = authHeader.split(" ")[1];
    const decoded = jwt.verify(token, process.env.JWT_SECRET, {
      algorithms: ["HS256"],
    });

    req.admin = decoded;
    next();
  } catch (error) {
    return res.status(401).json({
      ok: false,
      message: "Invalid or expired token",
    });
  }
};

const requireRole = (...allowedRoles) => {
  return (req, res, next) => {
    if (!req.admin || !allowedRoles.includes(req.admin.role)) {
      return res.status(403).json({
        ok: false,
        message: "You do not have permission to perform this action",
      });
    }

    next();
  };
};

app.post(
  "/api/auth/register",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { name, email, password, role } = req.body;

      if (!name || !email || !password) {
        return res.status(400).json({
          ok: false,
          message: "Name, email, and password are required",
        });
      }

      const passwordHash = await bcrypt.hash(password, 10);

      const result = await pool.query(
        `
        INSERT INTO admins (name, email, password_hash, role)
        VALUES ($1, $2, $3, $4)
        RETURNING id, name, email, role, created_at
        `,
        [name, email, passwordHash, role || "admin"],
      );

      res.json({
        ok: true,
        admin: result.rows[0],
      });
    } catch (error) {
      console.error("Register error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to register admin",
        error: error.message,
      });
    }
  },
);

app.post("/api/auth/login", loginLimiter, async (req, res) => {
  try {
    const email = String(req.body.email || "")
      .trim()
      .toLowerCase();
    const password = String(req.body.password || "");

    if (!email || !password) {
      return res.status(400).json({
        ok: false,
        message: "Email and password are required",
      });
    }

    const result = await pool.query(
      `
      SELECT *
      FROM admins
      WHERE LOWER(email) = $1
      LIMIT 1
      `,
      [email],
    );

    const admin = result.rows[0];

    if (!admin) {
      return res.status(401).json({
        ok: false,
        message: "Invalid email or password",
      });
    }

    const isMatch = await bcrypt.compare(password, admin.password_hash);

    if (!isMatch) {
      return res.status(401).json({
        ok: false,
        message: "Invalid email or password",
      });
    }

    const token = generateToken(admin);

    res.json({
      ok: true,
      token,
      admin: {
        id: admin.id,
        name: admin.name,
        email: admin.email,
        role: admin.role,
      },
    });
  } catch (error) {
    console.error("Login error:", error);

    res.status(500).json({
      ok: false,
      message: "Failed to login",
      error: error.message,
    });
  }
});

app.get("/api/auth/me", authenticateAdmin, async (req, res) => {
  try {
    const result = await pool.query(
      `
      SELECT id, name, email, role, created_at
      FROM admins
      WHERE id = $1
      `,
      [req.admin.id],
    );

    if (!result.rows[0]) {
      return res.status(404).json({
        ok: false,
        message: "Admin not found",
      });
    }

    const organizations = await getAdminOrganizations(req.admin.id);

    res.json({
      ok: true,
      admin: result.rows[0],
      organizations,
      currentOrganization: organizations[0] || null,
    });
  } catch (error) {
    console.error("Auth me error:", error);

    res.status(500).json({
      ok: false,
      message: "Failed to fetch admin profile",
    });
  }
});

/*
|--------------------------------------------------------------------------
| ORGANIZATIONS / MULTI-TENANT FOUNDATION
|--------------------------------------------------------------------------
*/

const cleanOrgText = (value, maxLength = 255) => {
  return String(value || "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, maxLength);
};

const slugifyOrganization = (value) => {
  const base = String(value || "organization")
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");

  return base || "organization";
};

// Generates a cryptographically random, guaranteed-unique stream key.
//
// PHASE 2 (secure stream keys): previously this derived the key from the
// org/channel name (e.g. "one-church-d690c4"), which is predictable —
// anyone who knows (or guesses) an org's name is most of the way to
// guessing its ingest credential. Keys are now a random alphanumeric
// string (letters + numbers only — no dashes/underscores, matching the
// "sk_<random letters and numbers>" format from the roadmap spec) built
// from crypto.randomBytes()/crypto.randomInt() and never derived from any
// human-readable input.
//
// Already auto-generated at the moment an account/channel is created — all
// three existing call sites (public signup, WHMCS/client onboarding, and
// manual "Create Channel") call this same function immediately when the
// row is inserted, so no separate "generate after signup" step is needed;
// this just changes what that automatic generation produces. The
// `baseText` parameter is kept (but ignored) so those call sites don't
// need to change.
const STREAM_KEY_ALPHABET =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

const randomAlphanumeric = (length) => {
  let out = "";
  for (let i = 0; i < length; i++) {
    out += STREAM_KEY_ALPHABET[crypto.randomInt(STREAM_KEY_ALPHABET.length)];
  }
  return out;
};

const generateUniqueStreamKey = async (_baseText) => {
  for (let attempt = 0; attempt < 10; attempt++) {
    const candidate = `sk_${randomAlphanumeric(32)}`;

    const existing = await pool.query(
      `SELECT id FROM channels WHERE stream_key = $1 LIMIT 1`,
      [candidate],
    );

    if (!existing.rows[0]) {
      return candidate;
    }
  }

  // Astronomically unlikely to be reached, but fall back to a longer
  // random key rather than ever returning a colliding one.
  return `sk_${randomAlphanumeric(48)}`;
};

const slugifyRecording = (value) => {
  const base = String(value || "recording")
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");

  return base || "recording";
};

const ensureUniqueRecordingSlug = async (baseValue, existingId = null) => {
  const baseSlug = slugifyRecording(baseValue);
  let slug = baseSlug;
  let counter = 2;

  while (true) {
    const result = existingId
      ? await pool.query(
          `SELECT id FROM recordings WHERE public_slug = $1 AND id <> $2 LIMIT 1`,
          [slug, existingId],
        )
      : await pool.query(
          `SELECT id FROM recordings WHERE public_slug = $1 LIMIT 1`,
          [slug],
        );

    if (!result.rows[0]) return slug;

    slug = `${baseSlug}-${counter}`;
    counter += 1;
  }
};

const ensureUniqueOrganizationSlug = async (name, existingId = null) => {
  const baseSlug = slugifyOrganization(name);
  let slug = baseSlug;
  let counter = 2;

  while (true) {
    const params = existingId ? [slug, existingId] : [slug];
    const query = existingId
      ? "SELECT id FROM organizations WHERE slug = $1 AND id <> $2 LIMIT 1"
      : "SELECT id FROM organizations WHERE slug = $1 LIMIT 1";

    const result = await pool.query(query, params);

    if (!result.rows[0]) return slug;

    slug = `${baseSlug}-${counter}`;
    counter += 1;
  }
};

// Provisions a dedicated Bunny pull zone + storage zone for a brand-new
// organization, and saves the results onto its organizations row. Called
// AFTER an organization already exists and its creation transaction has
// committed — deliberately not inside that transaction, since an external
// API call has no place holding a DB transaction open.
//
// Deliberately non-fatal: if Bunny provisioning fails (account API not
// configured, Bunny outage, etc.), this logs and returns without
// throwing — a brand-new customer's signup should never be blocked by a
// CDN-provisioning hiccup. The organization simply falls back to the
// shared platform zone (same as all pre-existing/grandfathered orgs)
// until provisioning is retried.
const provisionBunnyZonesForNewOrganization = async (organization) => {
  if (!bunny.isBunnyAccountConfigured()) {
    console.log(
      `[BUNNY-PROVISION] Skipping org ${organization.id} (${organization.name}) — BUNNY_ACCOUNT_API_KEY not configured, will use the shared platform zone.`,
    );
    return;
  }

  try {
    const zones = await bunny.provisionBunnyZonesForOrganization(
      organization.slug,
    );

    await pool.query(
      `
      UPDATE organizations
      SET bunny_pull_zone_id = $1,
          bunny_pull_zone_hostname = $2,
          bunny_storage_zone_id = $3,
          bunny_storage_zone_name = $4,
          bunny_storage_zone_hostname = $5,
          bunny_storage_zone_password = $6,
          bunny_recordings_pull_zone_id = $7,
          bunny_recordings_cdn_url = $8,
          bunny_provisioned_at = NOW(),
          updated_at = NOW()
      WHERE id = $9
      `,
      [
        zones.pullZoneId,
        zones.pullZoneHostname,
        zones.storageZoneId,
        zones.storageZoneName,
        zones.storageZoneHostname,
        zones.storageZonePassword,
        zones.recordingsPullZoneId,
        zones.recordingsCdnUrl,
        organization.id,
      ],
    );

    console.log(
      `[BUNNY-PROVISION] Created dedicated zones for org ${organization.id} (${organization.name}): pull=${zones.pullZoneHostname}, storage=${zones.storageZoneName}, recordingsCdn=${zones.recordingsCdnUrl}`,
    );
  } catch (err) {
    console.error(
      `[BUNNY-PROVISION] Failed to provision Bunny zones for org ${organization.id} (${organization.name}):`,
      err.message,
    );
  }
};

const ensureOrganizationTables = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS organizations (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) NOT NULL,
      slug VARCHAR(255) UNIQUE NOT NULL,
      logo_url TEXT,
      primary_color VARCHAR(40) DEFAULT '#0d6efd',
      custom_domain VARCHAR(255),
      subscription_plan VARCHAR(80) DEFAULT 'starter',
      is_active BOOLEAN DEFAULT TRUE,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS organization_users (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
      admin_id INTEGER NOT NULL REFERENCES admins(id) ON DELETE CASCADE,
      role VARCHAR(40) DEFAULT 'owner',
      created_at TIMESTAMPTZ DEFAULT NOW(),
      UNIQUE (organization_id, admin_id)
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS organization_settings (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER NOT NULL UNIQUE REFERENCES organizations(id) ON DELETE CASCADE,
      watch_page_title VARCHAR(255),
      logo_url TEXT,
      primary_color VARCHAR(40) DEFAULT '#0d6efd',
      secondary_color VARCHAR(40) DEFAULT '#fd9d00',
      donation_url TEXT,
      custom_css TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE organizations
    ADD COLUMN IF NOT EXISTS bunny_pull_zone_id VARCHAR(40),
    ADD COLUMN IF NOT EXISTS bunny_pull_zone_hostname VARCHAR(255),
    ADD COLUMN IF NOT EXISTS bunny_storage_zone_id VARCHAR(40),
    ADD COLUMN IF NOT EXISTS bunny_storage_zone_name VARCHAR(255),
    ADD COLUMN IF NOT EXISTS bunny_storage_zone_hostname VARCHAR(255),
    ADD COLUMN IF NOT EXISTS bunny_storage_zone_password TEXT,
    ADD COLUMN IF NOT EXISTS bunny_recordings_pull_zone_id VARCHAR(40),
    ADD COLUMN IF NOT EXISTS bunny_recordings_cdn_url VARCHAR(255),
    ADD COLUMN IF NOT EXISTS bunny_provisioned_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS transcoding_override BOOLEAN
  `);
  // transcoding_override: NULL (default) means "use the plan's default";
  // TRUE/FALSE lets a specific org be opted in or out of ABR/transcoding
  // independent of its plan — for staging a rollout to one or two willing
  // orgs before widening it to every Deluxe/Premium org at once, without
  // needing to change anything about their actual plan/billing.

  const defaultOrgResult = await pool.query(`
    INSERT INTO organizations (name, slug, primary_color, subscription_plan)
    VALUES ('No Limits Media', 'no-limits-media', '#0d6efd', 'internal')
    ON CONFLICT (slug) DO UPDATE
      SET updated_at = NOW()
    RETURNING *
  `);

  const defaultOrg = defaultOrgResult.rows[0];

  await pool.query(
    `
    INSERT INTO organization_settings (
      organization_id,
      watch_page_title,
      primary_color,
      secondary_color
    )
    VALUES ($1, 'NLM Streaming', '#0d6efd', '#fd9d00')
    ON CONFLICT (organization_id) DO NOTHING
    `,
    [defaultOrg.id],
  );

  await pool.query(`
    ALTER TABLE channels
    ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id)
  `);

  await pool.query(`
    ALTER TABLE recordings
    ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id)
  `);

  await pool.query(`
    ALTER TABLE scheduled_streams
    ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id)
  `);

  await pool.query(
    `UPDATE channels SET organization_id = $1 WHERE organization_id IS NULL`,
    [defaultOrg.id],
  );
  await pool.query(
    `UPDATE recordings SET organization_id = $1 WHERE organization_id IS NULL`,
    [defaultOrg.id],
  );
  await pool.query(
    `UPDATE scheduled_streams SET organization_id = $1 WHERE organization_id IS NULL`,
    [defaultOrg.id],
  );

  return defaultOrg;
};

const getDefaultOrganization = async () => {
  const result = await pool.query(
    `
    SELECT *
    FROM organizations
    WHERE slug = 'no-limits-media'
    LIMIT 1
    `,
  );

  return result.rows[0];
};

const getAdminOrganizations = async (adminId) => {
  const result = await pool.query(
    `
    SELECT
      o.*,
      ou.role AS membership_role
    FROM organization_users ou
    JOIN organizations o ON o.id = ou.organization_id
    WHERE ou.admin_id = $1
      AND o.is_active = TRUE
    ORDER BY o.name ASC
    `,
    [adminId],
  );

  return result.rows;
};

const resolveOrganizationForRequest = async (req, res, next) => {
  try {
    const requestedId =
      req.headers["x-organization-id"] || req.query.organization_id;

    if (!req.admin?.id) {
      // Every route that uses this middleware runs authenticateAdmin first.
      // Fail closed if that ever stops being true instead of falling through
      // to a default tenant for an unauthenticated caller.
      return res.status(401).json({
        ok: false,
        message: "Authentication required",
      });
    }

    if (!requestedId) {
      // Phase 1 security fix (2026-10-20): only super_admin keeps the
      // historical fallback to the house "no-limits-media" organization.
      // Previously every authenticated admin who omitted x-organization-id
      // (for example a direct API call) was handed that organization without
      // a membership check. Client admins now resolve to their own first
      // membership, matching /api/auth/me's currentOrganization (same
      // getAdminOrganizations() ordering), so the dashboard's first requests
      // before Topbar persists an organization keep working.
      if (req.admin.role === "super_admin") {
        const defaultOrg = await getDefaultOrganization();
        req.organization = defaultOrg || null;
      } else {
        const memberships = await getAdminOrganizations(req.admin.id);
        if (!memberships[0]) {
          return res.status(403).json({
            ok: false,
            message: "You do not have access to any active organization",
          });
        }
        req.organization = memberships[0];
      }
      return requestContext.run(
        {
          organization_id: req.organization?.id ?? null,
          organization_name: req.organization?.name ?? null,
        },
        next,
      );
    }

    // super_admin can step into any organization's view for support
    // purposes — they aren't a real member of every client org, so the
    // membership join below would otherwise 403 them out of every
    // per-org page (Channels, Recordings, Live Monitor, etc.).
    if (req.admin?.role === "super_admin") {
      const orgResult = await pool.query(
        `SELECT o.*, 'owner' AS membership_role
         FROM organizations o
         WHERE o.id = $1 AND o.is_active = TRUE
         LIMIT 1`,
        [requestedId],
      );

      if (!orgResult.rows[0]) {
        return res.status(404).json({
          ok: false,
          message: "Organization not found",
        });
      }

      req.organization = orgResult.rows[0];
      return requestContext.run(
        {
          organization_id: req.organization?.id ?? null,
          organization_name: req.organization?.name ?? null,
        },
        next,
      );
    }

    const result = await pool.query(
      `
      SELECT o.*, ou.role AS membership_role
      FROM organizations o
      JOIN organization_users ou ON ou.organization_id = o.id
      WHERE o.id = $1
        AND ou.admin_id = $2
        AND o.is_active = TRUE
      LIMIT 1
      `,
      [requestedId, req.admin.id],
    );

    if (!result.rows[0]) {
      return res.status(403).json({
        ok: false,
        message: "You do not have access to this organization",
      });
    }

    req.organization = result.rows[0];
    requestContext.run(
      {
        organization_id: req.organization?.id ?? null,
        organization_name: req.organization?.name ?? null,
      },
      next,
    );
  } catch (error) {
    console.error("Resolve organization error:", error);
    res.status(500).json({
      ok: false,
      message: "Failed to resolve organization",
      error: error.message,
    });
  }
};

const requireOrganizationRole = (...allowedRoles) => {
  return (req, res, next) => {
    if (req.admin?.role === "super_admin") {
      return next();
    }

    const membershipRole = req.organization?.membership_role;

    if (!membershipRole || !allowedRoles.includes(membershipRole)) {
      return res.status(403).json({
        ok: false,
        message: "You do not have permission for this tenant",
      });
    }

    return next();
  };
};

// Shared tenant-safe channel lookup used by channel feature routes such as
// recording toggles, file-as-live broadcast, and manual recording clips.
// This helper was referenced by those routes but was missing from server.js,
// causing repeated ReferenceError / HTTP 500 responses.
const getOwnedChannel = async (channelId, organizationId) => {
  const id = Number(channelId);
  const orgId = Number(organizationId);

  if (
    !Number.isInteger(id) ||
    id <= 0 ||
    !Number.isInteger(orgId) ||
    orgId <= 0
  ) {
    return null;
  }

  const result = await queryWithRetry(
    `SELECT *
     FROM channels
     WHERE id = $1
       AND organization_id = $2
     LIMIT 1`,
    [id, orgId],
  );

  return result.rows[0] || null;
};

const getOrganizationIdForStreamKey = async (streamKey) => {
  const cleanStreamKey = String(streamKey || "")
    .trim()
    .slice(0, 255);

  if (!cleanStreamKey) {
    const defaultOrg = await getDefaultOrganization();
    return defaultOrg?.id || null;
  }

  const lookupQueries = [
    {
      sql: "SELECT organization_id FROM channels WHERE stream_key = $1 AND organization_id IS NOT NULL LIMIT 1",
      values: [cleanStreamKey],
    },
    {
      sql: "SELECT organization_id FROM scheduled_streams WHERE stream_key = $1 AND organization_id IS NOT NULL ORDER BY created_at DESC LIMIT 1",
      values: [cleanStreamKey],
    },
  ];

  for (const query of lookupQueries) {
    const result = await pool.query(query.sql, query.values);
    if (result.rows[0]?.organization_id) return result.rows[0].organization_id;
  }

  const defaultOrg = await getDefaultOrganization();
  return defaultOrg?.id || null;
};

const organizationScopedRoom = (prefix, organizationId, streamKey) => {
  return `${prefix}:org:${organizationId || "default"}:${streamKey}`;
};

/*
|--------------------------------------------------------------------------
| SAAS PLANS / SUBSCRIPTIONS
|--------------------------------------------------------------------------
*/

// Feature values below were corrected against the business's actual
// marketing feature-grid (confirmed with the user), which differed from
// the numbers this array previously held on several dimensions (channels,
// storage, bitrate were all wrong; CDN bandwidth, egress bandwidth, TV
// channel, recording, 30-min rewind, and reduced latency weren't tracked
// at all). These are our own internal entitlement flags — unlike price/
// name/description, WHMCS has no concept of them, so PLAN_DEFINITIONS
// stays the authoritative source and these ARE re-synced to the DB on
// every restart (see the DO UPDATE SET below), unlike the WHMCS-owned
// fields.
const PLAN_DEFINITIONS = [
  {
    key: "starter",
    name: "Essential",
    // This price is ONLY used the very first time this plan_key is
    // inserted into the DB — see the comment above the upsert in
    // ensureSubscriptionTables. Set to match WHMCS's actual currently
    // configured price (Essential Streaming Solution, confirmed in
    // WHMCS's Pricing tab) rather than an arbitrary display number, so
    // the fallback is correct even before the first successful live
    // pricing fetch.
    monthly_price_cents: 7999,
    // Hardcoded fallback description, used until a real one is written
    // into WHMCS's Product Short Description field and live-fetched (see
    // the whmcs_description handling in ensureSubscriptionTables — this
    // only backfills a NULL/empty value, never overwrites a real fetched
    // one).
    description:
      "Get live in minutes with 1 channel, 250GB CDN bandwidth, and everything you need for reliable HLS streaming.",
    max_channels: 1,
    max_admins: 2,
    max_storage_gb: 0,
    max_cdn_bandwidth_gb: 250,
    max_egress_bandwidth_gb: 100,
    max_bitrate_kbps: 4000,
    tv_channel_enabled: false,
    recording_enabled: false,
    rewind_enabled: false,
    reduced_latency_enabled: false,
    transcoding_enabled: false,
    analytics_enabled: false,
    custom_domain_enabled: false,
    priority_support_enabled: false,
  },
  {
    key: "pro",
    name: "Deluxe",
    // Matches WHMCS's Deluxe Streaming Solution price — see note above.
    monthly_price_cents: 9999,
    description:
      "Scale up with 3 channels, TV channel delivery, recording, 30-minute rewind, and reduced-latency streaming.",
    max_channels: 3,
    max_admins: 8,
    max_storage_gb: 50,
    max_cdn_bandwidth_gb: 500,
    max_egress_bandwidth_gb: 250,
    max_bitrate_kbps: 10000,
    tv_channel_enabled: true,
    recording_enabled: true,
    rewind_enabled: true,
    reduced_latency_enabled: true,
    transcoding_enabled: true,
    analytics_enabled: true,
    custom_domain_enabled: false,
    priority_support_enabled: false,
  },
  {
    key: "enterprise",
    name: "Premium",
    // Matches WHMCS's Premium Streaming Solution price — see note above.
    monthly_price_cents: 13999,
    description:
      "Our full-featured tier — 5 channels, 1TB CDN bandwidth, recording, rewind, reduced latency, and priority support.",
    max_channels: 5,
    max_admins: 50,
    max_storage_gb: 100,
    max_cdn_bandwidth_gb: 1000,
    max_egress_bandwidth_gb: 350,
    max_bitrate_kbps: 15000,
    tv_channel_enabled: true,
    recording_enabled: true,
    rewind_enabled: true,
    reduced_latency_enabled: true,
    transcoding_enabled: true,
    analytics_enabled: true,
    custom_domain_enabled: true,
    priority_support_enabled: true,
  },
  {
    key: "internal",
    name: "Internal",
    monthly_price_cents: 0,
    description: "",
    max_channels: 999,
    max_admins: 999,
    max_storage_gb: 9999,
    max_cdn_bandwidth_gb: 99999,
    max_egress_bandwidth_gb: 99999,
    max_bitrate_kbps: 50000,
    tv_channel_enabled: true,
    recording_enabled: true,
    rewind_enabled: true,
    reduced_latency_enabled: true,
    transcoding_enabled: true,
    analytics_enabled: true,
    custom_domain_enabled: true,
    priority_support_enabled: true,
  },
];

const ensureSubscriptionTables = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS plans (
      id SERIAL PRIMARY KEY,
      plan_key VARCHAR(80) UNIQUE NOT NULL,
      name VARCHAR(120) NOT NULL,
      monthly_price_cents INTEGER DEFAULT 0,
      max_channels INTEGER DEFAULT 1,
      max_admins INTEGER DEFAULT 2,
      max_storage_gb INTEGER DEFAULT 25,
      max_cdn_bandwidth_gb INTEGER DEFAULT 0,
      max_egress_bandwidth_gb INTEGER DEFAULT 0,
      max_bitrate_kbps INTEGER DEFAULT 6000,
      tv_channel_enabled BOOLEAN DEFAULT FALSE,
      recording_enabled BOOLEAN DEFAULT FALSE,
      rewind_enabled BOOLEAN DEFAULT FALSE,
      reduced_latency_enabled BOOLEAN DEFAULT FALSE,
      transcoding_enabled BOOLEAN DEFAULT FALSE,
      analytics_enabled BOOLEAN DEFAULT FALSE,
      custom_domain_enabled BOOLEAN DEFAULT FALSE,
      priority_support_enabled BOOLEAN DEFAULT FALSE,
      stripe_price_id VARCHAR(255),
      is_active BOOLEAN DEFAULT TRUE,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS subscriptions (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER NOT NULL UNIQUE REFERENCES organizations(id) ON DELETE CASCADE,
      plan_key VARCHAR(80) NOT NULL DEFAULT 'starter',
      status VARCHAR(40) NOT NULL DEFAULT 'trialing',
      trial_ends_at TIMESTAMPTZ DEFAULT (NOW() + INTERVAL '14 days'),
      current_period_start TIMESTAMPTZ DEFAULT NOW(),
      current_period_end TIMESTAMPTZ DEFAULT (NOW() + INTERVAL '30 days'),
      stripe_customer_id VARCHAR(255),
      stripe_subscription_id VARCHAR(255),
      cancel_at_period_end BOOLEAN DEFAULT FALSE,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  // Stripe columns above are kept as-is (harmless, historical) rather than
  // dropped — this is a "replace going forward" migration, not a data-loss
  // one. All new writes go to the whmcs_* columns added below.
  await pool.query(`
    ALTER TABLE plans
    ADD COLUMN IF NOT EXISTS stripe_price_id VARCHAR(255),
    ADD COLUMN IF NOT EXISTS whmcs_product_id VARCHAR(40),
    ADD COLUMN IF NOT EXISTS whmcs_description TEXT,
    ADD COLUMN IF NOT EXISTS max_cdn_bandwidth_gb INTEGER DEFAULT 0,
    ADD COLUMN IF NOT EXISTS max_egress_bandwidth_gb INTEGER DEFAULT 0,
    ADD COLUMN IF NOT EXISTS tv_channel_enabled BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS recording_enabled BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS rewind_enabled BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS reduced_latency_enabled BOOLEAN DEFAULT FALSE
  `);

  await pool.query(`
    ALTER TABLE subscriptions
    ADD COLUMN IF NOT EXISTS whmcs_client_id VARCHAR(40),
    ADD COLUMN IF NOT EXISTS whmcs_order_id VARCHAR(40),
    ADD COLUMN IF NOT EXISTS whmcs_invoice_id VARCHAR(40)
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS processed_whmcs_orders (
      whmcs_order_id VARCHAR(40) PRIMARY KEY,
      organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
      outcome VARCHAR(40) NOT NULL,
      processed_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  // Records both the in-app notification shown to admins AND the history
  // used to decide when a repeat bitrate violation escalates to a kick
  // (see BITRATE_ESCALATION_THRESHOLD / pollBitrateCompliance below) — one
  // table serves both purposes rather than keeping separate ones in sync.
  await pool.query(`
    CREATE TABLE IF NOT EXISTS plan_alerts (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER REFERENCES organizations(id) ON DELETE CASCADE,
      channel_id INTEGER REFERENCES channels(id) ON DELETE SET NULL,
      alert_type VARCHAR(60) NOT NULL,
      message TEXT NOT NULL,
      observed_bitrate_kbps INTEGER,
      plan_bitrate_kbps INTEGER,
      acknowledged BOOLEAN DEFAULT FALSE,
      acknowledged_at TIMESTAMPTZ,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  // overage_bytes: only set for the 100%+ storage_quota_exceeded tier —
  // this is the queryable field a billing report pulls from to know how
  // much to charge, since the storage policy is warn+allow-overage+bill,
  // not block or auto-delete. email_sent/email_sent_at track whether the
  // Mailgun send actually succeeded for this alert row, independent of
  // whether it's been acknowledged in-app — a billing report should trust
  // this over "acknowledged", since an org can acknowledge without ever
  // having received the email (Mailgun down, bad address, etc).
  await pool.query(`
    ALTER TABLE plan_alerts
    ADD COLUMN IF NOT EXISTS overage_bytes BIGINT,
    ADD COLUMN IF NOT EXISTS email_sent BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS email_sent_at TIMESTAMPTZ
  `);

  // One-time correction: earlier deploys seeded plans with an arbitrary
  // $29/$79/$199 pricing scheme that was never actually reconciled against
  // WHMCS's real configured prices. Since the upsert below no longer
  // touches monthly_price_cents on conflict (see comment above the loop),
  // those wrong values would otherwise stay stuck on existing rows forever
  // — this brings them in line with WHMCS once, the first time this runs
  // against a DB that still has the old numbers. Safe to run repeatedly:
  // a no-op once the values already match.
  await pool.query(`
    UPDATE plans SET monthly_price_cents = 7999, updated_at = NOW()
    WHERE plan_key = 'starter' AND monthly_price_cents = 2900
  `);
  await pool.query(`
    UPDATE plans SET monthly_price_cents = 9999, updated_at = NOW()
    WHERE plan_key = 'pro' AND monthly_price_cents = 7900
  `);
  await pool.query(`
    UPDATE plans SET monthly_price_cents = 13999, updated_at = NOW()
    WHERE plan_key = 'enterprise' AND monthly_price_cents = 19900
  `);

  for (const plan of PLAN_DEFINITIONS) {
    const stripePriceId = getStripePriceIdForPlan(plan.key);
    const whmcsProductId = whmcs.getWhmcsProductIdForPlan(plan.key);

    // monthly_price_cents is intentionally NOT re-seeded from
    // PLAN_DEFINITIONS on conflict below (see `= plans.monthly_price_cents`
    // in the DO UPDATE) — WHMCS is the real source of truth for price, and
    // /api/public/plans keeps this column updated as a write-through cache
    // of the last known live price. If this upsert overwrote it with the
    // hardcoded fallback on every restart, that cache would be wiped
    // constantly. PLAN_DEFINITIONS' price is only ever used for a brand
    // new plan_key's first insert, or if the row doesn't exist yet.
    await pool.query(
      `
      INSERT INTO plans (
        plan_key,
        name,
        monthly_price_cents,
        max_channels,
        max_admins,
        max_storage_gb,
        max_cdn_bandwidth_gb,
        max_egress_bandwidth_gb,
        max_bitrate_kbps,
        tv_channel_enabled,
        recording_enabled,
        rewind_enabled,
        reduced_latency_enabled,
        transcoding_enabled,
        analytics_enabled,
        custom_domain_enabled,
        priority_support_enabled,
        stripe_price_id,
        whmcs_product_id,
        is_active
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, TRUE)
      ON CONFLICT (plan_key)
      DO UPDATE SET
        name = EXCLUDED.name,
        monthly_price_cents = plans.monthly_price_cents,
        max_channels = EXCLUDED.max_channels,
        max_admins = EXCLUDED.max_admins,
        max_storage_gb = EXCLUDED.max_storage_gb,
        max_cdn_bandwidth_gb = EXCLUDED.max_cdn_bandwidth_gb,
        max_egress_bandwidth_gb = EXCLUDED.max_egress_bandwidth_gb,
        max_bitrate_kbps = EXCLUDED.max_bitrate_kbps,
        tv_channel_enabled = EXCLUDED.tv_channel_enabled,
        recording_enabled = EXCLUDED.recording_enabled,
        rewind_enabled = EXCLUDED.rewind_enabled,
        reduced_latency_enabled = EXCLUDED.reduced_latency_enabled,
        transcoding_enabled = EXCLUDED.transcoding_enabled,
        analytics_enabled = EXCLUDED.analytics_enabled,
        custom_domain_enabled = EXCLUDED.custom_domain_enabled,
        priority_support_enabled = EXCLUDED.priority_support_enabled,
        stripe_price_id = EXCLUDED.stripe_price_id,
        whmcs_product_id = EXCLUDED.whmcs_product_id,
        is_active = TRUE,
        updated_at = NOW()
      `,
      [
        plan.key,
        plan.name,
        plan.monthly_price_cents,
        plan.max_channels,
        plan.max_admins,
        plan.max_storage_gb,
        plan.max_cdn_bandwidth_gb,
        plan.max_egress_bandwidth_gb,
        plan.max_bitrate_kbps,
        plan.tv_channel_enabled,
        plan.recording_enabled,
        plan.rewind_enabled,
        plan.reduced_latency_enabled,
        plan.transcoding_enabled,
        plan.analytics_enabled,
        plan.custom_domain_enabled,
        plan.priority_support_enabled,
        stripePriceId || null,
        whmcsProductId || null,
      ],
    );

    // Hardcoded fallback description ("for the meantime", per user) — only
    // fills in an empty value. Never overwrites a real description once
    // one has been fetched live from WHMCS (see the /api/public/plans
    // overlay), so this naturally stops mattering the moment real WHMCS
    // copy exists.
    if (plan.description) {
      await pool.query(
        `
        UPDATE plans
        SET whmcs_description = $1, updated_at = NOW()
        WHERE plan_key = $2 AND (whmcs_description IS NULL OR whmcs_description = '')
        `,
        [plan.description, plan.key],
      );
    }
  }

  await pool.query(`
    INSERT INTO subscriptions (organization_id, plan_key, status)
    SELECT id, COALESCE(subscription_plan, 'starter'), 'active'
    FROM organizations
    ON CONFLICT (organization_id) DO NOTHING
  `);
};

const ensurePendingSignupsTable = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS pending_signups (
      id SERIAL PRIMARY KEY,
      checkout_session_id VARCHAR(255) UNIQUE,
      stripe_customer_id VARCHAR(255),
      plan_key VARCHAR(80) NOT NULL,
      organization_name VARCHAR(255) NOT NULL,
      client_name VARCHAR(255) NOT NULL,
      client_email VARCHAR(255) NOT NULL,
      password_hash TEXT NOT NULL,
      stream_key VARCHAR(255) NOT NULL,
      primary_color VARCHAR(40) DEFAULT '#0d6efd',
      secondary_color VARCHAR(40) DEFAULT '#fd9d00',
      donation_url TEXT,
      status VARCHAR(40) DEFAULT 'pending',
      organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
      admin_id INTEGER REFERENCES admins(id) ON DELETE SET NULL,
      channel_id INTEGER REFERENCES channels(id) ON DELETE SET NULL,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      completed_at TIMESTAMPTZ,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE pending_signups
    ADD COLUMN IF NOT EXISTS stripe_customer_id VARCHAR(255),
    ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS admin_id INTEGER REFERENCES admins(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS channel_id INTEGER REFERENCES channels(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS completed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW()
  `);
};

// Known feature flags and their defaults. Any flag not yet in the DB
// falls back to this default, so existing hardcoded behavior is
// preserved until a super_admin explicitly changes it.
const FEATURE_FLAG_DEFAULTS = {
  members_page: {
    enabled: false,
    description: "Show the Members page in the sidebar nav.",
  },
  public_replay_features: {
    enabled: false,
    description:
      "Public replay watch page, library access, and Publish/Unpublish/Edit Metadata on recordings.",
  },
};

const ensureFeatureFlagsTable = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS feature_flags (
      key VARCHAR(80) PRIMARY KEY,
      enabled BOOLEAN NOT NULL DEFAULT FALSE,
      description TEXT,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
};

const ensureNotificationPreferencesTable = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS notification_preferences (
      admin_id INTEGER PRIMARY KEY REFERENCES admins(id) ON DELETE CASCADE,
      stream_live BOOLEAN NOT NULL DEFAULT TRUE,
      chat_needs_moderation BOOLEAN NOT NULL DEFAULT FALSE,
      recording_processed BOOLEAN NOT NULL DEFAULT FALSE,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
};

const getFeatureFlags = async () => {
  const result = await pool.query(`SELECT key, enabled FROM feature_flags`);
  const stored = new Map(result.rows.map((r) => [r.key, r.enabled]));

  const flags = {};
  for (const [key, def] of Object.entries(FEATURE_FLAG_DEFAULTS)) {
    flags[key] = stored.has(key) ? stored.get(key) : def.enabled;
  }
  return flags;
};

// Completes a pending_signups row once WHMCS confirms the matching order
// is active/paid. Unlike the old Stripe flow (keyed off a checkout_session_id
// baked into the session before payment), WHMCS's hosted order form means
// the customer never touches our backend before paying — so matching is
// done by the poller on client_email + plan_key instead (see
// pollWhmcsBilling below), and this function is called with the already
// -matched pending row plus the WHMCS identifiers it should be stamped with.
// Safe automatic media-node placement for a NEW channel (2026-10-21: shared
// by the Channels page, the Client Onboarding Wizard and WHMCS signups).
// Only a fresh, healthy, enabled, non-draining node with remaining stream
// capacity may receive a newly-created channel; existing assignments are never
// moved. Returns null when no node qualifies (same as before).
//
// Why it matters: with authenticated SRS webhooks, on_publish only accepts a
// channel whose media_node_id equals the publishing node, so a channel created
// without a node can never go live. The wizard and WHMCS signup used to insert
// channels without one.
// `db` may be the pool or a transaction client.
async function selectMediaNodeIdForNewChannel(db = pool) {
  const staleAfterSeconds = Math.max(
    60,
    Math.ceil((MEDIA_NODE_HEARTBEAT_INTERVAL_MS / 1000) * 3),
  );
  const nodeResult = await db.query(
    `
        SELECT
          mn.id,
          COUNT(c.id)::int AS assigned_channels,
          mn.active_streams,
          mn.max_streams
        FROM media_nodes mn
        LEFT JOIN channels c ON c.media_node_id = mn.id
        WHERE mn.is_enabled = TRUE
          AND mn.is_draining = FALSE
          AND mn.status = 'online'
          AND mn.srs_healthy IS TRUE
          AND mn.api_healthy IS TRUE
          AND mn.last_heartbeat_at IS NOT NULL
          AND mn.last_heartbeat_at >= NOW() - ($1 * INTERVAL '1 second')
          AND (
            mn.max_streams IS NULL
            OR mn.max_streams <= 0
            OR mn.active_streams < mn.max_streams
          )
        GROUP BY mn.id
        ORDER BY
          CASE
            WHEN mn.max_streams IS NULL OR mn.max_streams <= 0 THEN 0
            ELSE mn.active_streams::numeric / mn.max_streams
          END ASC,
          COUNT(c.id) ASC,
          mn.id ASC
        LIMIT 1
    `,
    [staleAfterSeconds],
  );
  return nodeResult.rows[0]?.id || null;
}

const completePendingSignupFromWhmcs = async (
  pending,
  { whmcsClientId, whmcsOrderId, whmcsInvoiceId, nextDueDate } = {},
) => {
  if (!pending) return null;

  if (pending.status === "completed" && pending.organization_id) {
    return pending;
  }

  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const existingAdmin = await client.query(
      `SELECT id FROM admins WHERE email = $1 LIMIT 1`,
      [pending.client_email],
    );

    if (existingAdmin.rows[0]) {
      await client.query(
        `
        UPDATE pending_signups
        SET status = 'failed',
            updated_at = NOW()
        WHERE id = $1
        `,
        [pending.id],
      );

      await client.query("COMMIT");

      console.error(
        `Pending signup failed because email already exists: ${pending.client_email}`,
      );
      return null;
    }

    const slug = await ensureUniqueOrganizationSlug(pending.organization_name);

    const organizationResult = await client.query(
      `
      INSERT INTO organizations (
        name,
        slug,
        primary_color,
        subscription_plan,
        is_active
      )
      VALUES ($1, $2, $3, $4, TRUE)
      RETURNING *
      `,
      [
        pending.organization_name,
        slug,
        pending.primary_color || "#0d6efd",
        pending.plan_key,
      ],
    );

    const organization = organizationResult.rows[0];

    await client.query(
      `
      INSERT INTO organization_settings (
        organization_id,
        watch_page_title,
        primary_color,
        secondary_color,
        donation_url
      )
      VALUES ($1, $2, $3, $4, $5)
      ON CONFLICT (organization_id) DO NOTHING
      `,
      [
        organization.id,
        organization.name,
        pending.primary_color || "#0d6efd",
        pending.secondary_color || "#fd9d00",
        pending.donation_url || null,
      ],
    );

    const adminResult = await client.query(
      `
      INSERT INTO admins (name, email, password_hash, role)
      VALUES ($1, $2, $3, 'operator')
      RETURNING id, name, email, role, created_at
      `,
      [pending.client_name, pending.client_email, pending.password_hash],
    );

    const admin = adminResult.rows[0];

    await client.query(
      `
      INSERT INTO organization_users (organization_id, admin_id, role)
      VALUES ($1, $2, 'owner')
      ON CONFLICT (organization_id, admin_id) DO NOTHING
      `,
      [organization.id, admin.id],
    );

    const signupMediaNodeId = await selectMediaNodeIdForNewChannel(client);
    const channelResult = await client.query(
      `
      INSERT INTO channels (organization_id, name, stream_key, description, media_node_id)
      VALUES ($1, $2, $3, $4, $5)
      RETURNING *
      `,
      [
        organization.id,
        `${organization.name} Main`,
        pending.stream_key,
        "Primary livestream channel",
        signupMediaNodeId,
      ],
    );

    const periodStart = new Date();
    const periodEnd = nextDueDate ? new Date(nextDueDate) : null;

    await client.query(
      `
      INSERT INTO subscriptions (
        organization_id,
        plan_key,
        status,
        current_period_start,
        current_period_end,
        whmcs_client_id,
        whmcs_order_id,
        whmcs_invoice_id
      )
      VALUES ($1, $2, 'active', $3, $4, $5, $6, $7)
      ON CONFLICT (organization_id)
      DO UPDATE SET
        plan_key = EXCLUDED.plan_key,
        status = 'active',
        current_period_start = EXCLUDED.current_period_start,
        current_period_end = COALESCE(EXCLUDED.current_period_end, subscriptions.current_period_end),
        whmcs_client_id = EXCLUDED.whmcs_client_id,
        whmcs_order_id = EXCLUDED.whmcs_order_id,
        whmcs_invoice_id = EXCLUDED.whmcs_invoice_id,
        updated_at = NOW()
      `,
      [
        organization.id,
        pending.plan_key,
        periodStart,
        periodEnd,
        whmcsClientId || null,
        whmcsOrderId || null,
        whmcsInvoiceId || null,
      ],
    );

    const completedResult = await client.query(
      `
      UPDATE pending_signups
      SET status = 'completed',
          organization_id = $1,
          admin_id = $2,
          channel_id = $3,
          completed_at = NOW(),
          updated_at = NOW()
      WHERE id = $4
      RETURNING *
      `,
      [organization.id, admin.id, channelResult.rows[0].id, pending.id],
    );

    await client.query("COMMIT");

    console.log(
      `Completed paid signup for ${pending.client_email} / ${organization.name}`,
    );

    // Fire-and-forget from the caller's perspective (this function itself
    // still awaits it so provisioning happens promptly, but a failure here
    // is logged and swallowed, not thrown — see the function's own
    // comment for why).
    await provisionBunnyZonesForNewOrganization(organization);

    return completedResult.rows[0];
  } catch (error) {
    await client.query("ROLLBACK");
    console.error("Complete pending signup error:", error);
    throw error;
  } finally {
    client.release();
  }
};

const getOrganizationSubscriptionSummary = async (organizationId) => {
  const result = await pool.query(
    `
    SELECT
      s.id AS subscription_id,
      o.id AS organization_id,
      COALESCE(s.plan_key, o.subscription_plan, 'starter') AS plan_key,
      s.status,
      s.trial_ends_at,
      s.current_period_start,
      s.current_period_end,
      s.cancel_at_period_end,
      s.stripe_customer_id,
      s.stripe_subscription_id,
      s.whmcs_client_id,
      s.whmcs_order_id,
      s.whmcs_invoice_id,
      p.name AS plan_name,
      p.monthly_price_cents,
      p.max_channels,
      p.max_admins,
      p.max_storage_gb,
      p.max_cdn_bandwidth_gb,
      p.max_egress_bandwidth_gb,
      p.max_bitrate_kbps,
      p.tv_channel_enabled,
      p.recording_enabled,
      p.rewind_enabled,
      p.reduced_latency_enabled,
      p.transcoding_enabled,
      p.analytics_enabled,
      p.custom_domain_enabled,
      p.priority_support_enabled,
      COALESCE(channel_usage.count, 0)::int AS used_channels,
      COALESCE(member_usage.count, 0)::int AS used_admins,
      COALESCE(storage_usage.total_bytes, 0)::bigint AS used_storage_bytes
    FROM organizations o
    LEFT JOIN subscriptions s ON s.organization_id = o.id
    JOIN plans p ON p.plan_key = COALESCE(s.plan_key, o.subscription_plan, 'starter')
    LEFT JOIN (
      SELECT organization_id, COUNT(*) AS count
      FROM channels
      WHERE organization_id = $1
      GROUP BY organization_id
    ) channel_usage ON channel_usage.organization_id = o.id
    LEFT JOIN (
      SELECT organization_id, COUNT(*) AS count
      FROM organization_users
      WHERE organization_id = $1
      GROUP BY organization_id
    ) member_usage ON member_usage.organization_id = o.id
    LEFT JOIN (
      SELECT organization_id, SUM(file_size_bytes) AS total_bytes
      FROM recordings
      WHERE organization_id = $1
      GROUP BY organization_id
    ) storage_usage ON storage_usage.organization_id = o.id
    WHERE o.id = $1
    LIMIT 1
    `,
    [organizationId],
  );

  return result.rows[0] || null;
};

const ensureSubscriptionForOrganization = async (
  organizationId,
  planKey = "starter",
) => {
  await pool.query(
    `
    INSERT INTO subscriptions (organization_id, plan_key, status)
    VALUES ($1, $2, 'active')
    ON CONFLICT (organization_id) DO NOTHING
    `,
    [organizationId, planKey || "starter"],
  );

  return getOrganizationSubscriptionSummary(organizationId);
};

const getStripePriceIdForPlan = (planKey) => {
  const normalized = String(planKey || "").toLowerCase();

  const priceMap = {
    starter: process.env.STRIPE_STARTER_PRICE_ID,
    pro: process.env.STRIPE_PRO_PRICE_ID,
    enterprise: process.env.STRIPE_ENTERPRISE_PRICE_ID,
  };

  return priceMap[normalized] || null;
};

const getPlanKeyForStripePriceId = (priceId) => {
  if (!priceId) return null;

  const entries = [
    ["starter", process.env.STRIPE_STARTER_PRICE_ID],
    ["pro", process.env.STRIPE_PRO_PRICE_ID],
    ["enterprise", process.env.STRIPE_ENTERPRISE_PRICE_ID],
  ];

  const match = entries.find(([, configuredPriceId]) => {
    return configuredPriceId && configuredPriceId === priceId;
  });

  return match?.[0] || null;
};

// Applies a WHMCS order's current state to an already-existing
// organization's subscription row (the "existing client upgrades/renews"
// path — as opposed to completePendingSignupFromWhmcs, which is the
// "brand new signup" path). Used by both the poller and the manual
// /api/subscription/refresh endpoint.
const syncWhmcsOrgSubscription = async (
  organizationId,
  {
    planKey,
    whmcsStatus,
    whmcsClientId,
    whmcsOrderId,
    whmcsInvoiceId,
    nextDueDate,
  },
) => {
  if (!organizationId) return null;

  const status = whmcs.mapWhmcsStatusToSubscriptionStatus(whmcsStatus);

  if (planKey) {
    await pool.query(
      `
      UPDATE organizations
      SET subscription_plan = $1,
          updated_at = NOW()
      WHERE id = $2
      `,
      [planKey, organizationId],
    );
  }

  const result = await pool.query(
    `
    INSERT INTO subscriptions (
      organization_id,
      plan_key,
      status,
      current_period_start,
      current_period_end,
      whmcs_client_id,
      whmcs_order_id,
      whmcs_invoice_id
    )
    VALUES ($1, $2, $3, NOW(), $4, $5, $6, $7)
    ON CONFLICT (organization_id)
    DO UPDATE SET
      plan_key = COALESCE($2, subscriptions.plan_key),
      status = $3,
      current_period_end = COALESCE($4, subscriptions.current_period_end),
      whmcs_client_id = COALESCE($5, subscriptions.whmcs_client_id),
      whmcs_order_id = COALESCE($6, subscriptions.whmcs_order_id),
      whmcs_invoice_id = COALESCE($7, subscriptions.whmcs_invoice_id),
      updated_at = NOW()
    RETURNING *
    `,
    [
      organizationId,
      planKey || null,
      status,
      nextDueDate ? new Date(nextDueDate) : null,
      whmcsClientId || null,
      whmcsOrderId || null,
      whmcsInvoiceId || null,
    ],
  );

  return result.rows[0];
};

// ══════════════════════════════════════════
// WHMCS BILLING POLLER
// Since checkout happens entirely on WHMCS's own hosted cart, our app has
// no inbound signal when someone pays. This runs on an interval (see the
// setInterval call near server startup) and pulls WHMCS's own order list
// instead, matching each new active order to either a pending_signups row
// (brand new customer) or an existing admin's organization (plan
// upgrade/renewal), and provisioning/syncing accordingly.
//
// Idempotency: processed_whmcs_orders records every order id this poller
// has already acted on, so re-running the same order on the next cycle
// (which will happen constantly, since GetOrders always returns recent
// orders) is a no-op.
// ══════════════════════════════════════════
const pollWhmcsBilling = async () => {
  if (!whmcs.isWhmcsConfigured()) return;

  try {
    const orders = await whmcs.getOrders({ limitNum: 50, status: "Active" });

    for (const order of orders) {
      const orderId = String(order.id);

      const alreadyProcessed = await pool.query(
        `SELECT 1 FROM processed_whmcs_orders WHERE whmcs_order_id = $1 LIMIT 1`,
        [orderId],
      );
      if (alreadyProcessed.rows[0]) continue;

      // GetOrders nests line items differently across WHMCS versions —
      // handle both a single product object and an array of them.
      const rawProducts = order.lineitems?.lineitem
        ? Array.isArray(order.lineitems.lineitem)
          ? order.lineitems.lineitem
          : [order.lineitems.lineitem]
        : [];

      const productLine = rawProducts.find((item) =>
        whmcs.getPlanKeyForWhmcsProductId(item.relid || item.pid),
      );

      const planKey = productLine
        ? whmcs.getPlanKeyForWhmcsProductId(
            productLine.relid || productLine.pid,
          )
        : null;

      if (!planKey) {
        // Not one of our recognized plan products (could be a one-off
        // WHMCS product unrelated to this app) — nothing for us to do.
        await pool.query(
          `INSERT INTO processed_whmcs_orders (whmcs_order_id, outcome) VALUES ($1, 'skipped_unrecognized_product') ON CONFLICT DO NOTHING`,
          [orderId],
        );
        continue;
      }

      let clientEmail = null;
      try {
        const clientDetails = await whmcs.getClientDetails(order.userid);
        clientEmail = String(clientDetails.email || "").toLowerCase();
      } catch (clientErr) {
        console.error(
          `[WHMCS-POLL] Failed to fetch client ${order.userid} for order ${orderId}:`,
          clientErr.message,
        );
      }

      if (!clientEmail) {
        await pool.query(
          `INSERT INTO processed_whmcs_orders (whmcs_order_id, outcome) VALUES ($1, 'skipped_no_client_email') ON CONFLICT DO NOTHING`,
          [orderId],
        );
        continue;
      }

      // 1) Brand-new signup: does a pending_signups row match this email + plan?
      const pendingResult = await pool.query(
        `
        SELECT * FROM pending_signups
        WHERE client_email = $1 AND plan_key = $2 AND status = 'pending'
        LIMIT 1
        `,
        [clientEmail, planKey],
      );

      if (pendingResult.rows[0]) {
        try {
          const completed = await completePendingSignupFromWhmcs(
            pendingResult.rows[0],
            {
              whmcsClientId: order.userid,
              whmcsOrderId: orderId,
              nextDueDate: productLine?.nextduedate,
            },
          );

          await pool.query(
            `INSERT INTO processed_whmcs_orders (whmcs_order_id, organization_id, outcome) VALUES ($1, $2, 'provisioned_new_signup') ON CONFLICT DO NOTHING`,
            [orderId, completed?.organization_id || null],
          );
        } catch (provisionErr) {
          console.error(
            `[WHMCS-POLL] Failed to provision pending signup for order ${orderId}:`,
            provisionErr.message,
          );
        }
        continue;
      }

      // 2) Existing customer upgrading/renewing: match by admin email.
      const adminResult = await pool.query(
        `
        SELECT ou.organization_id
        FROM admins a
        JOIN organization_users ou ON ou.admin_id = a.id AND ou.role = 'owner'
        WHERE a.email = $1
        LIMIT 1
        `,
        [clientEmail],
      );

      const organizationId = adminResult.rows[0]?.organization_id;

      if (organizationId) {
        await syncWhmcsOrgSubscription(organizationId, {
          planKey,
          whmcsStatus: order.status,
          whmcsClientId: order.userid,
          whmcsOrderId: orderId,
          nextDueDate: productLine?.nextduedate,
        });

        await pool.query(
          `INSERT INTO processed_whmcs_orders (whmcs_order_id, organization_id, outcome) VALUES ($1, $2, 'synced_existing_org') ON CONFLICT DO NOTHING`,
          [orderId, organizationId],
        );
        continue;
      }

      // Neither a pending signup nor an existing org owner matched this
      // email — likely a manual/unrelated WHMCS sale. Flag it and move on;
      // don't loop retrying forever on something we can't resolve.
      console.error(
        `[WHMCS-POLL] Order ${orderId} (plan ${planKey}, client ${clientEmail}) has no matching pending signup or organization — needs manual review.`,
      );
      await pool.query(
        `INSERT INTO processed_whmcs_orders (whmcs_order_id, outcome) VALUES ($1, 'unmatched_needs_manual_review') ON CONFLICT DO NOTHING`,
        [orderId],
      );
    }
  } catch (error) {
    console.error("[WHMCS-POLL] Billing poll failed:", error.message);
  }
};

// ══════════════════════════════════════════
// BITRATE COMPLIANCE MONITOR
// Church/ministry live streaming is the primary use case here, so a hard
// disconnect over a first-time bitrate mistake (e.g. a volunteer's OBS
// misconfigured) is the wrong customer experience — this monitors and
// WARNS first, only escalating to an actual kick after repeat sustained
// violations. See the chat discussion this was built from for the
// reasoning behind that choice over a harder transcode-based cap.
//
// Polls SRS's stream list ONCE per cycle (not once per stream — SRS
// returns every active stream's stats in a single call), so this scales
// to many concurrent orgs streaming at once (e.g. a Sunday morning peak)
// without added per-stream cost.
// ══════════════════════════════════════════
const BITRATE_POLL_INTERVAL_MS = 20 * 1000;
const BITRATE_GRACE_MULTIPLIER = 1.1; // 10% grace over the plan's cap
const BITRATE_SUSTAINED_MS = 5 * 60 * 1000; // must stay over cap this long to count as one violation
const BITRATE_VIOLATION_WINDOW_DAYS = 30; // just for informational "seen N times" context now

// In-memory only — tracks how long each currently-live stream has been
// continuously over its cap. Deliberately not persisted: only a violation
// that actually crosses the sustained-duration threshold gets written to
// plan_alerts, so a brief blip never touches the DB at all.
const bitrateOverCapTracker = new Map(); // stream_key -> { since: ms timestamp, recorded: bool }
const unmappedStreamsLogged = new Set(); // stream_key -> already logged "no matching plan" once

// This is now INFORMATIONAL ONLY — no kick, ever. Now that the hard cap
// (autoCapBitrateStream) actually enforces the ceiling regardless of what
// the source encoder pushes, there's nothing left for a raw-source
// bitrate check to protect against: a customer literally cannot exceed
// their plan's delivered bitrate anymore, so disconnecting them for their
// encoder setting alone would serve no purpose — and would kill the
// working capped transcode too, since it reads from that same raw
// connection. This just lets them know their encoder is set higher than
// their plan needs, so they can save their own upload bandwidth.
const recordBitrateViolation = async ({
  organizationId,
  channelId,
  streamName,
  observedKbps,
  capKbps,
}) => {
  const priorCountResult = await pool.query(
    `
    SELECT COUNT(*)::int AS count
    FROM plan_alerts
    WHERE organization_id = $1
      AND alert_type = 'bitrate_warning'
      AND created_at > NOW() - INTERVAL '${BITRATE_VIOLATION_WINDOW_DAYS} days'
    `,
    [organizationId],
  );

  const timesSeen = (priorCountResult.rows[0]?.count || 0) + 1;

  const message = `Stream "${streamName}"'s encoder is set to ~${Math.round(observedKbps / 1000)}Mbps, higher than your plan's ${Math.round(capKbps / 1000)}Mbps limit. We're automatically capping the delivered stream to stay within your plan, so viewers aren't affected — but lowering your encoder's bitrate to match would save your own upload bandwidth.${timesSeen > 1 ? ` (Seen ${timesSeen} times in the last ${BITRATE_VIOLATION_WINDOW_DAYS} days.)` : ""}`;

  await pool.query(
    `
    INSERT INTO plan_alerts (
      organization_id, channel_id, alert_type, message,
      observed_bitrate_kbps, plan_bitrate_kbps
    )
    VALUES ($1, $2, 'bitrate_warning', $3, $4, $5)
    `,
    [
      organizationId,
      channelId || null,
      message,
      Math.round(observedKbps),
      capKbps,
    ],
  );

  console.log(
    `[BITRATE] Informational notice recorded for org ${organizationId}, stream ${streamName} (seen ${timesSeen}x in ${BITRATE_VIOLATION_WINDOW_DAYS}d)`,
  );
};

// Real bug found and fixed 2026-08-03: the three call sites below each
// hardcoded a check for streamKey.endsWith("_720p")/"_480p" specifically —
// when the bitrate-cap fold introduced a THIRD rendition label ("top"),
// none of them were updated, so ffmpeg's own republish of the "top"
// rendition fell through to normal on_publish validation, found no
// matching channel row for "{streamKey}_top", and got REJECTED (403) by
// our own webhook — meaning it could never actually start, so
// master.m3u8's checkPlaylist never found it and viewers got a manifest
// with zero levels ("no levels found in manifest", confirmed live via an
// Essential-tier org). Centralizing this check in one place so adding or
// renaming a rendition label in the future can't silently break this
// again the same way.
const ABR_RENDITION_SUFFIX_PATTERN = /_(top|720p|480p)$/;
const isAbrRenditionStreamKey = (streamKey) =>
  ABR_RENDITION_SUFFIX_PATTERN.test(streamKey || "");

const pollBitrateCompliance = async () => {
  try {
    const response = await fetch(`${SRS_API_URL}/api/v1/streams/?count=1000`);
    if (!response.ok) return;

    const data = await response.json();
    const activeStreams = (data.streams || []).filter((s) => {
      if (!s.publish?.active) return false;
      // Only check the raw ingest app — live_capped (retired) and the
      // ABR rendition variants (top/720p/480p) all re-publish under the
      // same base stream name and would otherwise be double-counted or
      // confuse which bitrate is "real". NOTE: the exact field SRS uses
      // for app name in this response (`s.app`) isn't confirmed against a
      // live payload — if this ever silently stops catching real streams,
      // check the actual field name here.
      if (s.app && s.app !== "live") return false;
      if (isAbrRenditionStreamKey(s.name)) return false;
      return true;
    });

    if (!activeStreams.length) {
      bitrateOverCapTracker.clear();
      return;
    }

    const streamNames = activeStreams.map((s) => s.name);
    const channelResult = await pool.query(
      `
      SELECT c.stream_key, c.id AS channel_id, c.organization_id, p.max_bitrate_kbps
      FROM channels c
      JOIN organizations o ON o.id = c.organization_id
      LEFT JOIN subscriptions s ON s.organization_id = c.organization_id
      JOIN plans p ON p.plan_key = COALESCE(s.plan_key, o.subscription_plan, 'starter')
      WHERE c.stream_key = ANY($1::text[])
      `,
      [streamNames],
    );

    const infoByStreamKey = new Map(
      channelResult.rows.map((row) => [row.stream_key, row]),
    );

    const liveStreamNames = new Set(streamNames);
    // Clear tracking for any stream that's no longer live, so a fresh
    // session always starts its sustained-duration count from zero.
    for (const key of bitrateOverCapTracker.keys()) {
      if (!liveStreamNames.has(key)) bitrateOverCapTracker.delete(key);
    }
    for (const key of unmappedStreamsLogged) {
      if (!liveStreamNames.has(key)) unmappedStreamsLogged.delete(key);
    }

    for (const stream of activeStreams) {
      const info = infoByStreamKey.get(stream.name);
      if (!info || !info.max_bitrate_kbps) {
        if (!unmappedStreamsLogged.has(stream.name)) {
          console.log(
            `[BITRATE] Stream "${stream.name}" is live but has no matching channel/plan cap — skipping compliance check for it.`,
          );
          unmappedStreamsLogged.add(stream.name);
        }
        continue;
      }

      const observedKbps = Number(stream.kbps?.recv_30s || 0);
      const capKbps = Number(info.max_bitrate_kbps);
      const isOverCap = observedKbps > capKbps * BITRATE_GRACE_MULTIPLIER;

      if (!isOverCap) {
        bitrateOverCapTracker.delete(stream.name);
        continue;
      }

      const tracked = bitrateOverCapTracker.get(stream.name);

      if (!tracked) {
        bitrateOverCapTracker.set(stream.name, {
          since: Date.now(),
          recorded: false,
        });
        continue;
      }

      if (tracked.recorded) continue; // already actioned this sustained streak

      if (Date.now() - tracked.since < BITRATE_SUSTAINED_MS) continue; // not sustained long enough yet

      tracked.recorded = true;

      await recordBitrateViolation({
        organizationId: info.organization_id,
        channelId: info.channel_id,
        streamName: stream.name,
        observedKbps,
        capKbps,
      });
    }
  } catch (err) {
    console.error("[BITRATE] Compliance poll failed:", err.message);
  }
};

const ACTIVE_SUBSCRIPTION_STATUSES = new Set(["active", "trialing"]);

const requireActiveSubscription = async (req, res, next) => {
  try {
    if (!req.organization?.id) {
      return res.status(400).json({
        ok: false,
        code: "ORGANIZATION_REQUIRED",
        message: "Please select an organization.",
      });
    }

    const subscription = await ensureSubscriptionForOrganization(
      req.organization.id,
      req.organization.subscription_plan || "starter",
    );

    if (!subscription) {
      return res.status(402).json({
        ok: false,
        code: "SUBSCRIPTION_REQUIRED",
        message: "No subscription was found for this organization.",
      });
    }

    if (
      subscription.status &&
      !ACTIVE_SUBSCRIPTION_STATUSES.has(subscription.status)
    ) {
      return res.status(402).json({
        ok: false,
        code: "SUBSCRIPTION_INACTIVE",
        message: "This organization’s subscription is not active.",
        subscription,
      });
    }

    req.subscription = subscription;
    next();
  } catch (error) {
    console.error("Active subscription check error:", error);
    res.status(500).json({
      ok: false,
      code: "SUBSCRIPTION_CHECK_FAILED",
      message: "Failed to verify the organization subscription.",
      error: error.message,
    });
  }
};

const requirePlanFeature = (featureKey) => {
  return async (req, res, next) => {
    try {
      if (!req.organization?.id) {
        return res.status(400).json({
          ok: false,
          code: "ORGANIZATION_REQUIRED",
          message: "Please select an organization.",
        });
      }

      const subscription =
        req.subscription ||
        (await ensureSubscriptionForOrganization(
          req.organization.id,
          req.organization.subscription_plan || "starter",
        ));

      if (!subscription) {
        return res.status(402).json({
          ok: false,
          code: "SUBSCRIPTION_REQUIRED",
          message: "No subscription was found for this organization.",
        });
      }

      if (
        subscription.status &&
        !ACTIVE_SUBSCRIPTION_STATUSES.has(subscription.status)
      ) {
        return res.status(402).json({
          ok: false,
          code: "SUBSCRIPTION_INACTIVE",
          message: "This organization’s subscription is not active.",
          subscription,
        });
      }

      if (!subscription[featureKey]) {
        return res.status(403).json({
          ok: false,
          code: "PLAN_FEATURE_REQUIRED",
          feature: featureKey,
          message: `Your ${subscription.plan_name} plan does not include this feature.`,
          subscription,
        });
      }

      req.subscription = subscription;
      next();
    } catch (error) {
      console.error(`Plan feature check failed (${featureKey}):`, error);
      res.status(500).json({
        ok: false,
        code: "SUBSCRIPTION_CHECK_FAILED",
        message: "Failed to verify the plan entitlement.",
        error: error.message,
      });
    }
  };
};

const enforceChannelLimit = async (req, res, next) => {
  try {
    const summary = await ensureSubscriptionForOrganization(
      req.organization.id,
      req.organization.subscription_plan || "starter",
    );

    if (!summary) return next();

    if (summary.status && !ACTIVE_SUBSCRIPTION_STATUSES.has(summary.status)) {
      return res.status(402).json({
        ok: false,
        code: "SUBSCRIPTION_INACTIVE",
        message: "This tenant subscription is not active.",
        subscription: summary,
      });
    }

    if (
      Number(summary.used_channels || 0) >= Number(summary.max_channels || 0)
    ) {
      return res.status(402).json({
        ok: false,
        code: "CHANNEL_LIMIT_REACHED",
        message: `Your ${summary.plan_name} plan allows ${summary.max_channels} channel(s). Upgrade the plan to add more channels.`,
        subscription: summary,
      });
    }

    req.subscription = summary;
    next();
  } catch (error) {
    console.error("Plan limit check error:", error);
    res.status(500).json({
      ok: false,
      message: "Failed to check subscription limits",
      error: error.message,
    });
  }
};

app.get("/api/public/plans", async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT
        *,
        CASE
          WHEN whmcs_product_id IS NOT NULL AND whmcs_product_id <> '' THEN TRUE
          ELSE FALSE
        END AS whmcs_configured
      FROM plans
      WHERE is_active = TRUE
        AND plan_key <> 'internal'
      ORDER BY monthly_price_cents ASC
    `);

    let plans = result.rows;

    // WHMCS is the source of truth for price, not our own plans table —
    // that table previously drifted out of sync with what WHMCS actually
    // charges (a real incident: this app advertised $29/$79/$199 while
    // WHMCS billed $79.99/$99.99/$139.99 for the same products). Fetch
    // live pricing here and write it back to the DB so monthly_price_cents
    // always reflects "last known real price" — used as the fallback on
    // any request where the live WHMCS call fails (e.g. while its IP
    // allow-list is still pending for this server).
    if (whmcs.isWhmcsConfigured()) {
      try {
        const pids = plans.map((p) => p.whmcs_product_id).filter(Boolean);
        const liveDetails = await whmcs.getProductsDetails(pids);

        plans = await Promise.all(
          plans.map(async (plan) => {
            const details = liveDetails[String(plan.whmcs_product_id)];
            if (!details) return plan;

            const liveCents = details.monthlyPriceCents;
            // Prefer the short description for display; fall back to the
            // long description if only that's filled in. Both are blank
            // strings, not null, when nothing's configured in WHMCS yet.
            const liveDescription =
              details.shortDescription || details.description || "";

            // WHMCS's real product name, e.g. "Essential Streaming
            // Solution" — strip the repetitive "Streaming Solution" suffix
            // to match the short-form naming already used in the
            // business's own marketing (Essential/Deluxe/Premium), rather
            // than showing the full WHMCS string verbatim on the card.
            const liveName = details.name
              ? details.name.replace(/\s+Streaming Solution$/i, "").trim()
              : "";

            const priceChanged =
              liveCents && liveCents !== plan.monthly_price_cents;
            const descriptionChanged =
              liveDescription !== (plan.whmcs_description || "");
            const nameChanged = liveName && liveName !== plan.name;

            if (!priceChanged && !descriptionChanged && !nameChanged)
              return plan;

            await pool.query(
              `
              UPDATE plans
              SET monthly_price_cents = COALESCE($1, monthly_price_cents),
                  whmcs_description = $2,
                  name = COALESCE(NULLIF($3, ''), name),
                  updated_at = NOW()
              WHERE plan_key = $4
              `,
              [liveCents || null, liveDescription, liveName, plan.plan_key],
            );

            return {
              ...plan,
              monthly_price_cents: liveCents || plan.monthly_price_cents,
              whmcs_description: liveDescription,
              name: liveName || plan.name,
            };
          }),
        );
      } catch (whmcsError) {
        console.error(
          "[WHMCS] Live pricing/description fetch failed, serving last-known values:",
          whmcsError.message,
        );
      }
    }

    res.json({ ok: true, plans });
  } catch (error) {
    console.error("Get public plans error:", error);
    res.status(500).json({ ok: false, message: "Failed to load plans" });
  }
});

app.get(
  "/api/subscription/current",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const subscription = await ensureSubscriptionForOrganization(
        req.organization.id,
        req.organization.subscription_plan || "starter",
      );

      res.json({ ok: true, subscription });
    } catch (error) {
      console.error("Get current subscription error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to fetch subscription",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/subscription/checkout",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const planKey = cleanOrgText(req.body.plan_key || "starter", 80);

      if (!whmcs.isWhmcsCheckoutReadyForPlan(planKey)) {
        return res.status(501).json({
          ok: false,
          message:
            "WHMCS checkout is not configured for this plan. Add WHMCS API keys and product IDs to the server .env.",
        });
      }

      const planResult = await pool.query(
        `SELECT * FROM plans WHERE plan_key = $1 AND is_active = TRUE AND plan_key <> 'internal' LIMIT 1`,
        [planKey],
      );

      const plan = planResult.rows[0];

      if (!plan) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid plan selected" });
      }

      // Nothing to create ahead of time here — WHMCS's own hosted cart
      // collects payment. The poller (pollWhmcsBilling) picks up the paid
      // order afterwards and matches it back to this organization by the
      // logged-in admin's email address.
      const checkoutUrl = whmcs.buildWhmcsCheckoutUrl(plan.plan_key, {
        email: req.admin.email,
        firstName: req.admin.name,
      });

      if (!checkoutUrl) {
        return res.status(501).json({
          ok: false,
          message: "WHMCS_CART_URL is not configured in the server .env.",
        });
      }

      res.json({ ok: true, checkout_url: checkoutUrl });
    } catch (error) {
      console.error("Create subscription checkout error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to build WHMCS checkout link",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/subscription/portal",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const portalUrl = whmcs.getWhmcsClientAreaUrl();

      if (!portalUrl) {
        return res.status(501).json({
          ok: false,
          message:
            "WHMCS_CLIENT_AREA_URL is not configured in the server .env.",
        });
      }

      // WHMCS's client area handles its own login (by the client's email),
      // so we just send them there rather than minting a session ourselves.
      res.json({ ok: true, portal_url: portalUrl });
    } catch (error) {
      console.error("Create billing portal error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to open WHMCS client area",
        error: error.message,
      });
    }
  },
);

app.get(
  "/api/subscription/invoices",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      if (!whmcs.isWhmcsConfigured()) {
        return res.status(501).json({
          ok: false,
          message: "WHMCS invoice history is not configured.",
        });
      }

      const subscription = await ensureSubscriptionForOrganization(
        req.organization.id,
        req.organization.subscription_plan || "starter",
      );

      if (!subscription?.whmcs_client_id) {
        return res.json({ ok: true, invoices: [] });
      }

      const whmcsInvoices = await whmcs.getInvoices({
        userId: subscription.whmcs_client_id,
        limitNum: 12,
      });

      const clientAreaUrl = whmcs.getWhmcsClientAreaUrl();

      const formattedInvoices = (whmcsInvoices || []).map((invoice) => ({
        id: invoice.id,
        number: invoice.id,
        status: String(invoice.status || "").toLowerCase(),
        amount_paid:
          invoice.status === "Paid"
            ? Math.round(Number(invoice.total || 0) * 100)
            : 0,
        currency: "usd",
        hosted_invoice_url: clientAreaUrl
          ? `${clientAreaUrl.replace(/\/clientarea\.php$/, "")}/viewinvoice.php?id=${invoice.id}`
          : null,
        invoice_pdf: null,
        created: invoice.date || null,
        due_date: invoice.duedate || null,
        period_start: invoice.date || null,
        period_end: invoice.duedate || null,
      }));

      res.json({ ok: true, invoices: formattedInvoices });
    } catch (error) {
      console.error("Get subscription invoices error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to load invoice history",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/subscription/refresh",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const subscription = await ensureSubscriptionForOrganization(
        req.organization.id,
        req.organization.subscription_plan || "starter",
      );

      if (whmcs.isWhmcsConfigured() && subscription?.whmcs_client_id) {
        const products = await whmcs.getClientsProducts(
          subscription.whmcs_client_id,
        );

        // If this client has more than one product, prefer whichever one
        // matches a known plan and is currently active.
        const match =
          products.find(
            (p) =>
              whmcs.getPlanKeyForWhmcsProductId(p.pid) &&
              String(p.status).toLowerCase() === "active",
          ) || products.find((p) => whmcs.getPlanKeyForWhmcsProductId(p.pid));

        if (match) {
          await syncWhmcsOrgSubscription(req.organization.id, {
            planKey: whmcs.getPlanKeyForWhmcsProductId(match.pid),
            whmcsStatus: match.status,
            whmcsClientId: subscription.whmcs_client_id,
            whmcsOrderId: match.orderid,
            nextDueDate: match.nextduedate,
          });
        }
      }

      const refreshed = await getOrganizationSubscriptionSummary(
        req.organization.id,
      );

      res.json({ ok: true, subscription: refreshed });
    } catch (error) {
      console.error("Refresh subscription error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to refresh subscription from WHMCS",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/organizations/:id/subscription",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { id } = req.params;
      const planKey = cleanOrgText(req.body.plan_key || "starter", 80);
      const status = ["active", "trialing", "past_due", "canceled"].includes(
        req.body.status,
      )
        ? req.body.status
        : "active";

      const planResult = await pool.query(
        `SELECT plan_key FROM plans WHERE plan_key = $1 AND is_active = TRUE LIMIT 1`,
        [planKey],
      );

      if (!planResult.rows[0]) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid plan selected" });
      }

      await pool.query(
        `
        UPDATE organizations
        SET subscription_plan = $1,
            updated_at = NOW()
        WHERE id = $2
        `,
        [planKey, id],
      );

      await pool.query(
        `
        INSERT INTO subscriptions (organization_id, plan_key, status)
        VALUES ($1, $2, $3)
        ON CONFLICT (organization_id)
        DO UPDATE SET
          plan_key = EXCLUDED.plan_key,
          status = EXCLUDED.status,
          updated_at = NOW()
        `,
        [id, planKey, status],
      );

      const subscription = await getOrganizationSubscriptionSummary(id);
      res.json({ ok: true, subscription });
    } catch (error) {
      console.error("Update subscription error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to update subscription",
        error: error.message,
      });
    }
  },
);

app.post("/api/public/signup", signupLimiter, async (req, res) => {
  try {
    const planKey = cleanOrgText(req.body.plan_key || "starter", 80);
    const organizationName = cleanOrgText(req.body.organization_name, 255);
    const clientName = cleanOrgText(req.body.client_name, 255);
    const clientEmail = cleanOrgText(req.body.client_email, 255).toLowerCase();
    const clientPassword = String(req.body.client_password || "");
    const primaryColor = cleanOrgText(req.body.primary_color || "#0d6efd", 40);
    const secondaryColor = cleanOrgText(
      req.body.secondary_color || "#fd9d00",
      40,
    );
    const donationUrl = cleanOrgText(req.body.donation_url, 1000) || null;

    if (!organizationName || !clientName || !clientEmail || !clientPassword) {
      return res.status(400).json({
        ok: false,
        message: "Organization name, name, email, and password are required",
      });
    }

    if (!clientEmail.includes("@")) {
      return res
        .status(400)
        .json({ ok: false, message: "Please enter a valid email address" });
    }

    if (clientPassword.length < 6) {
      return res
        .status(400)
        .json({ ok: false, message: "Password must be at least 6 characters" });
    }

    const planResult = await pool.query(
      `SELECT * FROM plans WHERE plan_key = $1 AND is_active = TRUE AND plan_key <> 'internal' LIMIT 1`,
      [planKey],
    );

    const plan = planResult.rows[0];

    if (!plan) {
      return res
        .status(400)
        .json({ ok: false, message: "Invalid plan selected" });
    }

    if (!whmcs.isWhmcsCheckoutReadyForPlan(plan.plan_key)) {
      return res.status(501).json({
        ok: false,
        message:
          "WHMCS checkout is not configured for this plan. Add WHMCS API keys and product IDs to the server .env.",
      });
    }

    const existingAdmin = await pool.query(
      `SELECT id FROM admins WHERE email = $1 LIMIT 1`,
      [clientEmail],
    );

    if (existingAdmin.rows[0]) {
      return res.status(409).json({
        ok: false,
        message:
          "An account with this email already exists. Please log in or use a different email.",
      });
    }

    const streamKey = await generateUniqueStreamKey(organizationName);
    const passwordHash = await bcrypt.hash(clientPassword, 10);

    // Unlike the old Stripe flow, there's no checkout_session_id to key
    // off of yet — the customer is about to leave our app entirely and
    // pay on WHMCS's hosted cart. pollWhmcsBilling() matches this row back
    // up afterwards by client_email + plan_key once WHMCS reports the
    // order active/paid, so we key this upsert on the email instead.
    await pool.query(
      `
      INSERT INTO pending_signups (
        checkout_session_id,
        plan_key,
        organization_name,
        client_name,
        client_email,
        password_hash,
        stream_key,
        primary_color,
        secondary_color,
        donation_url,
        status
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'pending')
      ON CONFLICT (checkout_session_id)
      DO UPDATE SET
        plan_key = EXCLUDED.plan_key,
        organization_name = EXCLUDED.organization_name,
        client_name = EXCLUDED.client_name,
        password_hash = EXCLUDED.password_hash,
        stream_key = EXCLUDED.stream_key,
        primary_color = EXCLUDED.primary_color,
        secondary_color = EXCLUDED.secondary_color,
        donation_url = EXCLUDED.donation_url,
        status = 'pending',
        updated_at = NOW()
      `,
      [
        // client_email doubles as our synthetic "checkout session id" key
        // since it's unique per pending signup and known before checkout.
        `whmcs:${clientEmail}`,
        plan.plan_key,
        organizationName,
        clientName,
        clientEmail,
        passwordHash,
        streamKey,
        primaryColor,
        secondaryColor,
        donationUrl,
      ],
    );

    const checkoutUrl = whmcs.buildWhmcsCheckoutUrl(plan.plan_key, {
      email: clientEmail,
      firstName: clientName,
    });

    res.json({
      ok: true,
      requires_checkout: true,
      checkout_url: checkoutUrl,
    });
  } catch (error) {
    console.error("Public signup error:", error);

    res.status(500).json({
      ok: false,
      message: "Failed to start paid signup checkout",
      error: error.message,
    });
  }
});

app.get("/api/organizations", authenticateAdmin, async (req, res) => {
  try {
    let organizations;

    if (req.admin.role === "super_admin") {
      const result = await pool.query(`
        SELECT o.*, 'owner' AS membership_role
        FROM organizations o
        ORDER BY o.created_at DESC
      `);

      organizations = result.rows;
    } else {
      organizations = await getAdminOrganizations(req.admin.id);
    }

    res.json({
      ok: true,
      organizations,
    });
  } catch (error) {
    console.error("Get organizations error:", error);

    res.status(500).json({
      ok: false,
      message: "Failed to fetch organizations",
      error: error.message,
    });
  }
});

app.post(
  "/api/organizations",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const name = cleanOrgText(req.body.name, 255);
      const logoUrl = cleanOrgText(req.body.logo_url, 1000);
      const primaryColor = cleanOrgText(
        req.body.primary_color || "#0d6efd",
        40,
      );
      const customDomain = cleanOrgText(req.body.custom_domain, 255);
      const subscriptionPlan = cleanOrgText(
        req.body.subscription_plan || "starter",
        80,
      );

      if (!name) {
        return res.status(400).json({
          ok: false,
          message: "Organization name is required",
        });
      }

      const slug = await ensureUniqueOrganizationSlug(req.body.slug || name);

      const result = await pool.query(
        `
        INSERT INTO organizations (
          name,
          slug,
          logo_url,
          primary_color,
          custom_domain,
          subscription_plan,
          is_active
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        RETURNING *
        `,
        [
          name,
          slug,
          logoUrl || null,
          primaryColor,
          customDomain || null,
          subscriptionPlan,
          req.body.is_active !== false,
        ],
      );

      const organization = result.rows[0];

      await pool.query(
        `
        INSERT INTO organization_settings (
          organization_id,
          watch_page_title,
          logo_url,
          primary_color,
          secondary_color,
          donation_url
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (organization_id) DO NOTHING
        `,
        [
          organization.id,
          organization.name,
          organization.logo_url,
          organization.primary_color,
          req.body.secondary_color || "#fd9d00",
          req.body.donation_url || null,
        ],
      );

      await ensureSubscriptionForOrganization(
        organization.id,
        subscriptionPlan,
      );

      await pool.query(
        `
        INSERT INTO organization_users (organization_id, admin_id, role)
        VALUES ($1, $2, 'owner')
        ON CONFLICT (organization_id, admin_id) DO NOTHING
        `,
        [organization.id, req.admin.id],
      );

      await provisionBunnyZonesForNewOrganization(organization);

      res.json({
        ok: true,
        organization,
      });
    } catch (error) {
      console.error("Create organization error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to create organization",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/organizations/:id",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { id } = req.params;
      const name = cleanOrgText(req.body.name, 255);
      const logoUrl = cleanOrgText(req.body.logo_url, 1000);
      const primaryColor = cleanOrgText(
        req.body.primary_color || "#0d6efd",
        40,
      );
      const customDomain = cleanOrgText(req.body.custom_domain, 255);
      const subscriptionPlan = cleanOrgText(
        req.body.subscription_plan || "starter",
        80,
      );

      if (!name) {
        return res.status(400).json({
          ok: false,
          message: "Organization name is required",
        });
      }

      const slug = await ensureUniqueOrganizationSlug(
        req.body.slug || name,
        id,
      );

      const result = await pool.query(
        `
        UPDATE organizations
        SET name = $1,
            slug = $2,
            logo_url = $3,
            primary_color = $4,
            custom_domain = $5,
            subscription_plan = $6,
            is_active = $7,
            updated_at = NOW()
        WHERE id = $8
        RETURNING *
        `,
        [
          name,
          slug,
          logoUrl || null,
          primaryColor,
          customDomain || null,
          subscriptionPlan,
          req.body.is_active !== false,
          id,
        ],
      );

      if (!result.rows[0]) {
        return res.status(404).json({
          ok: false,
          message: "Organization not found",
        });
      }

      res.json({
        ok: true,
        organization: result.rows[0],
      });
    } catch (error) {
      console.error("Update organization error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to update organization",
        error: error.message,
      });
    }
  },
);

app.get(
  "/api/organizations/:id/settings",
  authenticateAdmin,
  async (req, res) => {
    try {
      const { id } = req.params;

      if (req.admin.role !== "super_admin") {
        const access = await pool.query(
          `
          SELECT id
          FROM organization_users
          WHERE organization_id = $1
            AND admin_id = $2
          LIMIT 1
          `,
          [id, req.admin.id],
        );

        if (!access.rows[0]) {
          return res.status(403).json({
            ok: false,
            message: "You do not have access to this organization",
          });
        }
      }

      const result = await pool.query(
        `
        SELECT *
        FROM organization_settings
        WHERE organization_id = $1
        LIMIT 1
        `,
        [id],
      );

      res.json({
        ok: true,
        settings: result.rows[0] || null,
      });
    } catch (error) {
      console.error("Get organization settings error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to fetch organization settings",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/organizations/:id/settings",
  authenticateAdmin,
  // ← REMOVED: requireRole("super_admin", "admin")
  async (req, res) => {
    try {
      const { id } = req.params;

      if (req.admin.role !== "super_admin") {
        const access = await pool.query(
          `
          SELECT id
          FROM organization_users
          WHERE organization_id = $1
            AND admin_id = $2
            AND role IN ('owner', 'admin', 'operator')
          `, // ← CHANGED: added 'operator' to the role list
          [id, req.admin.id],
        );

        if (!access.rows[0]) {
          return res.status(403).json({
            ok: false,
            message: "You do not have permission to update this organization",
          });
        }
      }

      // ↓ Everything below is UNCHANGED — copy from your existing file ↓
      const result = await pool.query(
        `
        INSERT INTO organization_settings (
          organization_id,
          watch_page_title,
          logo_url,
          primary_color,
          secondary_color,
          donation_url,
          custom_css
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (organization_id)
        DO UPDATE SET
          watch_page_title = EXCLUDED.watch_page_title,
          logo_url = EXCLUDED.logo_url,
          primary_color = EXCLUDED.primary_color,
          secondary_color = EXCLUDED.secondary_color,
          donation_url = EXCLUDED.donation_url,
          custom_css = EXCLUDED.custom_css,
          updated_at = NOW()
        RETURNING *
        `,
        [
          id,
          cleanOrgText(req.body.watch_page_title, 255),
          cleanOrgText(req.body.logo_url, 1000) || null,
          cleanOrgText(req.body.primary_color || "#0d6efd", 40),
          cleanOrgText(req.body.secondary_color || "#fd9d00", 40),
          cleanOrgText(req.body.donation_url, 1000) || null,
          req.body.custom_css || null,
        ],
      );

      res.json({
        ok: true,
        settings: result.rows[0],
      });
    } catch (error) {
      console.error("Update organization settings error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to update organization settings",
        error: error.message,
      });
    }
  },
);

// Lets a super_admin opt one specific org into (or out of) ABR/transcoding
// independent of its plan — for staging a rollout to a willing test org
// before widening transcoding_enabled to every Deluxe/Premium org at once.
// override: true/false pins it explicitly; null clears it back to
// following the plan's default (see transcoding_override column).
app.patch(
  "/api/admin/organizations/:id/transcoding-override",
  authenticateAdmin,
  async (req, res) => {
    if (req.admin.role !== "super_admin") {
      return res.status(403).json({
        ok: false,
        message: "Only super admins can set a per-org transcoding override",
      });
    }

    const { id } = req.params;
    const { override } = req.body;

    if (override !== null && typeof override !== "boolean") {
      return res.status(400).json({
        ok: false,
        message:
          "override must be true, false, or null (null clears it and falls back to the plan default)",
      });
    }

    try {
      const result = await pool.query(
        `UPDATE organizations SET transcoding_override = $1, updated_at = NOW()
         WHERE id = $2 RETURNING id, name, transcoding_override`,
        [override, id],
      );

      if (!result.rows[0]) {
        return res
          .status(404)
          .json({ ok: false, message: "Organization not found" });
      }

      console.log(
        `[ADMIN] transcoding_override for org ${result.rows[0].name} (${id}) set to ${
          override === null ? "null (plan default)" : override
        } by ${req.admin.email || req.admin.id}`,
      );

      res.json({ ok: true, organization: result.rows[0] });
    } catch (err) {
      res.status(500).json({ ok: false, message: err.message });
    }
  },
);

app.get("/api/organizations/:id/users", authenticateAdmin, async (req, res) => {
  try {
    const { id } = req.params;

    if (req.admin.role !== "super_admin") {
      const callerMembership = await pool.query(
        `SELECT role FROM organization_users WHERE organization_id = $1 AND admin_id = $2`,
        [id, req.admin.id],
      );
      if (!callerMembership.rows[0]) {
        return res.status(403).json({
          ok: false,
          message: "You do not have access to this organization's team",
        });
      }
    }

    const result = await pool.query(
      `
        SELECT
          ou.id,
          ou.organization_id,
          ou.admin_id,
          ou.role,
          ou.created_at,
          a.name,
          a.email,
          a.role AS global_role
        FROM organization_users ou
        JOIN admins a ON a.id = ou.admin_id
        WHERE ou.organization_id = $1
        ORDER BY ou.created_at DESC
        `,
      [id],
    );

    res.json({
      ok: true,
      users: result.rows,
    });
  } catch (error) {
    console.error("Get organization users error:", error);

    res.status(500).json({
      ok: false,
      message: "Failed to fetch organization users",
      error: error.message,
    });
  }
});

app.post(
  "/api/organizations/:id/users",
  authenticateAdmin,
  async (req, res) => {
    try {
      const { id } = req.params;
      const email = cleanOrgText(req.body.email, 255).toLowerCase();
      const name = cleanOrgText(req.body.name, 150);
      const role = ["owner", "admin", "operator", "viewer"].includes(
        req.body.role,
      )
        ? req.body.role
        : "operator";

      if (!email) {
        return res.status(400).json({
          ok: false,
          message: "User email is required",
        });
      }

      // Only super_admin, or an owner/admin OF THIS SPECIFIC organization,
      // may invite teammates into it.
      if (req.admin.role !== "super_admin") {
        const callerMembership = await pool.query(
          `SELECT role FROM organization_users WHERE organization_id = $1 AND admin_id = $2`,
          [id, req.admin.id],
        );
        if (!["owner", "admin"].includes(callerMembership.rows[0]?.role)) {
          return res.status(403).json({
            ok: false,
            message: "You do not have permission to manage this team",
          });
        }
      }

      const existingMembership = await pool.query(
        `SELECT ou.id
         FROM organization_users ou
         JOIN admins a ON a.id = ou.admin_id
         WHERE ou.organization_id = $1
           AND a.email = $2
         LIMIT 1`,
        [id, email],
      );

      // Role changes for an existing member do not consume another seat.
      if (!existingMembership.rows[0]) {
        const organizationResult = await pool.query(
          `SELECT subscription_plan FROM organizations WHERE id = $1 LIMIT 1`,
          [id],
        );

        const subscription = await ensureSubscriptionForOrganization(
          id,
          organizationResult.rows[0]?.subscription_plan || "starter",
        );

        if (
          subscription?.status &&
          !ACTIVE_SUBSCRIPTION_STATUSES.has(subscription.status)
        ) {
          return res.status(402).json({
            ok: false,
            code: "SUBSCRIPTION_INACTIVE",
            message: "This organization’s subscription is not active.",
            subscription,
          });
        }

        if (
          Number(subscription?.used_admins || 0) >=
          Number(subscription?.max_admins || 0)
        ) {
          return res.status(402).json({
            ok: false,
            code: "ADMIN_LIMIT_REACHED",
            message: `Your ${subscription?.plan_name || "current"} plan allows ${subscription?.max_admins || 0} organization user(s). Upgrade the plan to add another teammate.`,
            subscription,
          });
        }
      }

      let adminResult = await pool.query(
        `SELECT id FROM admins WHERE email = $1 LIMIT 1`,
        [email],
      );

      let tempPassword = null;

      if (!adminResult.rows[0]) {
        // No account exists yet for this email — create one, since
        // there's no email-invite flow. Temp password is returned once
        // so the inviter can share it directly with their teammate.
        tempPassword = Math.random().toString(36).slice(-10);
        const passwordHash = await bcrypt.hash(tempPassword, 10);

        adminResult = await pool.query(
          `
          INSERT INTO admins (name, email, password_hash, role)
          VALUES ($1, $2, $3, 'admin')
          RETURNING id
          `,
          [name || email.split("@")[0], email, passwordHash],
        );
      }

      const result = await pool.query(
        `
        INSERT INTO organization_users (organization_id, admin_id, role)
        VALUES ($1, $2, $3)
        ON CONFLICT (organization_id, admin_id)
        DO UPDATE SET role = EXCLUDED.role
        RETURNING *
        `,
        [id, adminResult.rows[0].id, role],
      );

      res.json({
        ok: true,
        membership: result.rows[0],
        temp_password: tempPassword,
      });
    } catch (error) {
      console.error("Add organization user error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to add organization user",
        error: error.message,
      });
    }
  },
);

app.delete(
  "/api/organizations/:organizationId/users/:adminId",
  authenticateAdmin,
  async (req, res) => {
    try {
      const { organizationId, adminId } = req.params;

      if (String(adminId) === String(req.admin.id)) {
        return res.status(400).json({
          ok: false,
          message: "You cannot remove yourself from the team",
        });
      }

      if (req.admin.role !== "super_admin") {
        const callerMembership = await pool.query(
          `SELECT role FROM organization_users WHERE organization_id = $1 AND admin_id = $2`,
          [organizationId, req.admin.id],
        );
        if (!["owner", "admin"].includes(callerMembership.rows[0]?.role)) {
          return res.status(403).json({
            ok: false,
            message: "You do not have permission to manage this team",
          });
        }
      }

      await pool.query(
        `
        DELETE FROM organization_users
        WHERE organization_id = $1
          AND admin_id = $2
        `,
        [organizationId, adminId],
      );

      res.json({
        ok: true,
        message: "Organization user removed",
      });
    } catch (error) {
      console.error("Remove organization user error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to remove organization user",
        error: error.message,
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| CLIENT ONBOARDING WIZARD
|--------------------------------------------------------------------------
*/

app.post(
  "/api/onboarding/client",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    const client = await pool.connect();

    try {
      const organizationName = cleanOrgText(req.body.organization_name, 255);
      const organizationSlugInput = cleanOrgText(
        req.body.organization_slug,
        255,
      );
      const logoUrl = cleanOrgText(req.body.logo_url, 1000);
      const primaryColor = cleanOrgText(
        req.body.primary_color || "#0d6efd",
        40,
      );
      const secondaryColor = cleanOrgText(
        req.body.secondary_color || "#fd9d00",
        40,
      );
      const customDomain = cleanOrgText(req.body.custom_domain, 255);
      const subscriptionPlan = cleanOrgText(
        req.body.subscription_plan || "starter",
        80,
      );

      const clientName = cleanOrgText(req.body.client_name, 255);
      const clientEmail = cleanOrgText(
        req.body.client_email,
        255,
      ).toLowerCase();
      const clientPassword = String(req.body.client_password || "");
      const clientGlobalRole = ["admin", "operator"].includes(
        req.body.client_global_role,
      )
        ? req.body.client_global_role
        : "operator";
      const organizationRole = [
        "owner",
        "admin",
        "operator",
        "viewer",
      ].includes(req.body.organization_role)
        ? req.body.organization_role
        : "operator";

      const channelName = cleanOrgText(req.body.channel_name, 255);
      const channelDescription = cleanOrgText(
        req.body.channel_description,
        1000,
      );

      if (!organizationName || !clientName || !clientEmail) {
        return res.status(400).json({
          ok: false,
          message:
            "Organization name, client name, and client email are required",
        });
      }

      if (!clientEmail.includes("@")) {
        return res.status(400).json({
          ok: false,
          message: "Please enter a valid client email address",
        });
      }

      await client.query("BEGIN");

      const slug = await ensureUniqueOrganizationSlug(
        organizationSlugInput || organizationName,
      );

      const organizationResult = await client.query(
        `
        INSERT INTO organizations (
          name,
          slug,
          logo_url,
          primary_color,
          custom_domain,
          subscription_plan,
          is_active
        )
        VALUES ($1, $2, $3, $4, $5, $6, TRUE)
        RETURNING *
        `,
        [
          organizationName,
          slug,
          logoUrl || null,
          primaryColor,
          customDomain || null,
          subscriptionPlan,
        ],
      );

      const organization = organizationResult.rows[0];

      const settingsResult = await client.query(
        `
        INSERT INTO organization_settings (
          organization_id,
          watch_page_title,
          logo_url,
          primary_color,
          secondary_color,
          donation_url
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (organization_id)
        DO UPDATE SET
          watch_page_title = EXCLUDED.watch_page_title,
          logo_url = EXCLUDED.logo_url,
          primary_color = EXCLUDED.primary_color,
          secondary_color = EXCLUDED.secondary_color,
          donation_url = EXCLUDED.donation_url,
          updated_at = NOW()
        RETURNING *
        `,
        [
          organization.id,
          req.body.watch_page_title || organization.name,
          logoUrl || null,
          primaryColor,
          secondaryColor,
          cleanOrgText(req.body.donation_url, 1000) || null,
        ],
      );

      await client.query(
        `
        INSERT INTO subscriptions (organization_id, plan_key, status)
        VALUES ($1, $2, 'active')
        ON CONFLICT (organization_id) DO UPDATE SET
          plan_key = EXCLUDED.plan_key,
          status = EXCLUDED.status,
          updated_at = NOW()
        `,
        [organization.id, subscriptionPlan],
      );

      const existingAdminResult = await client.query(
        `
        SELECT id, name, email, role
        FROM admins
        WHERE email = $1
        LIMIT 1
        `,
        [clientEmail],
      );

      let clientAdmin = existingAdminResult.rows[0];
      let adminCreated = false;

      if (!clientAdmin) {
        if (!clientPassword || clientPassword.length < 6) {
          await client.query("ROLLBACK");

          return res.status(400).json({
            ok: false,
            message:
              "Client password is required and must be at least 6 characters",
          });
        }

        const passwordHash = await bcrypt.hash(clientPassword, 10);

        const adminResult = await client.query(
          `
          INSERT INTO admins (name, email, password_hash, role)
          VALUES ($1, $2, $3, $4)
          RETURNING id, name, email, role, created_at
          `,
          [clientName, clientEmail, passwordHash, clientGlobalRole],
        );

        clientAdmin = adminResult.rows[0];
        adminCreated = true;
      }

      const membershipResult = await client.query(
        `
        INSERT INTO organization_users (organization_id, admin_id, role)
        VALUES ($1, $2, $3)
        ON CONFLICT (organization_id, admin_id)
        DO UPDATE SET role = EXCLUDED.role
        RETURNING *
        `,
        [organization.id, clientAdmin.id, organizationRole],
      );

      const ownerMembershipResult = await client.query(
        `
        INSERT INTO organization_users (organization_id, admin_id, role)
        VALUES ($1, $2, 'owner')
        ON CONFLICT (organization_id, admin_id)
        DO UPDATE SET role = 'owner'
        RETURNING *
        `,
        [organization.id, req.admin.id],
      );

      const streamKey = await generateUniqueStreamKey(
        channelName || organizationName,
      );

      const wizardMediaNodeId = await selectMediaNodeIdForNewChannel(client);
      const channelResult = await client.query(
        `
        INSERT INTO channels (
          organization_id,
          name,
          stream_key,
          description,
          media_node_id
        )
        VALUES ($1, $2, $3, $4, $5)
        RETURNING *
        `,
        [
          organization.id,
          channelName || `${organization.name} Main`,
          streamKey,
          channelDescription || "Primary livestream channel",
          wizardMediaNodeId,
        ],
      );

      await client.query("COMMIT");
      await provisionBunnyZonesForNewOrganization(organization);
      // The ingest links (RTMP server / SRT URL) come from the assigned media
      // node's public address; without it they fell back to "localhost".
      const wizardMediaNode = wizardMediaNodeId
        ? (
            await pool.query(
              `SELECT id, name, public_ip, hostname FROM media_nodes WHERE id = $1`,
              [wizardMediaNodeId],
            )
          ).rows[0] || null
        : null;

      // Phase 2: share the public playback ID, never the stream key (the
      // ingest credential). The old playback URL pointed at a raw /hls/ route
      // that does not exist and also contained the key.
      const publicPlaybackRef = channelResult.rows[0]?.playback_id || streamKey;
      const watchUrl = `${CLIENT_URL.replace(/\/$/, "")}/watch/${publicPlaybackRef}`;
      const playbackUrl = `${API_PUBLIC_URL.replace(/\/$/, "")}/api/hls/${publicPlaybackRef}.m3u8`;

      res.json({
        ok: true,
        message: "Client onboarded successfully",
        organization,
        settings: settingsResult.rows[0],
        admin: clientAdmin,
        adminCreated,
        membership: membershipResult.rows[0],
        ownerMembership: ownerMembershipResult.rows[0],
        channel: channelResult.rows[0],
        links: (() => {
          const routing = buildChannelIngestRouting(
            channelResult.rows[0],
            wizardMediaNode,
          );
          return {
            watch_url: watchUrl,
            playback_url: playbackUrl,
            rtmp_server: routing.rtmp_server || "rtmp://localhost/live",
            stream_key: streamKey,
            srt_url:
              routing.srt_publish_url ||
              `srt://localhost:10080?streamid=#!::r=live/${streamKey},m=publish`,
            ingest_routing: routing,
          };
        })(),
      });
    } catch (error) {
      await client.query("ROLLBACK");
      console.error("Client onboarding error:", error);

      if (error.code === "23505") {
        return res.status(409).json({
          ok: false,
          message:
            "A record already exists with the same organization slug, email, or stream key",
          error: error.message,
        });
      }

      res.status(500).json({
        ok: false,
        message: "Failed to onboard client",
        error: error.message,
      });
    } finally {
      client.release();
    }
  },
);

/*
|--------------------------------------------------------------------------
| ADMINS / USERS MANAGEMENT
|--------------------------------------------------------------------------
*/

const ADMIN_ROLES = ["super_admin", "admin", "operator"];

const normalizeAdminRole = (role) => {
  if (!role) return "admin";
  return ADMIN_ROLES.includes(role) ? role : null;
};

const getSuperAdminCount = async () => {
  const result = await pool.query(
    `
    SELECT COUNT(*)::int AS count
    FROM admins
    WHERE role = 'super_admin'
    `,
  );

  return result.rows[0]?.count || 0;
};

// ══════════════════════════════════════════
// SUPER ADMIN DASHBOARD — cross-organization overview
// super_admin only. Not scoped to a single organization on purpose.
// ══════════════════════════════════════════
app.get(
  "/api/admin/overview",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      // Run the independent summary reads concurrently. Each query retries one
      // transient Railway proxy failure before the request is allowed to fail.
      const [
        orgCounts,
        channelCount,
        adminsByRole,
        recordingsTotals,
        channelsResult,
        recentRecordings,
      ] = await Promise.all([
        queryWithRetry(
          `SELECT COUNT(*)::int AS total,
                    COUNT(*) FILTER (WHERE is_active)::int AS active
             FROM organizations`,
        ),
        queryWithRetry(`SELECT COUNT(*)::int AS total FROM channels`),
        queryWithRetry(
          `SELECT role, COUNT(*)::int AS count FROM admins GROUP BY role`,
        ),
        queryWithRetry(
          `SELECT COUNT(*)::int AS total_recordings,
                    COALESCE(SUM(file_size_bytes), 0)::bigint AS total_bytes
             FROM recordings`,
        ),
        queryWithRetry(
          `SELECT c.stream_key, c.name AS channel_name, c.live_started_at,
                    o.id AS organization_id, o.name AS organization_name
             FROM channels c
             JOIN organizations o ON o.id = c.organization_id`,
        ),
        queryWithRetry(
          `SELECT r.id, r.filename, r.mp4_filename, r.created_at,
                    r.file_size_bytes, c.name AS channel_name,
                    o.name AS organization_name
             FROM recordings r
             LEFT JOIN channels c ON c.id = r.channel_id
             LEFT JOIN organizations o ON o.id = r.organization_id
             ORDER BY r.created_at DESC
             LIMIT 10`,
        ),
      ]);

      const channelByStreamKey = new Map(
        channelsResult.rows.map((row) => [String(row.stream_key), row]),
      );

      let liveStreams = [];
      let srsAvailable = true;

      try {
        const srsResponse = await fetch(
          `${SRS_API_URL}/api/v1/streams/?count=1000`,
          {
            signal: AbortSignal.timeout(5000),
          },
        );
        if (!srsResponse.ok) {
          throw new Error(`SRS responded ${srsResponse.status}`);
        }
        const srsData = await srsResponse.json();

        liveStreams = await Promise.all(
          (srsData.streams || [])
            .filter((stream) => channelByStreamKey.has(stream.name))
            .map(async (stream) => {
              const channel = channelByStreamKey.get(stream.name);
              const viewerMetrics = await getViewerMetricsForStream(
                stream.name,
                null,
              );
              const uptimeSeconds =
                stream.publish?.active && channel.live_started_at
                  ? Math.max(
                      0,
                      Math.floor(
                        (Date.now() -
                          new Date(channel.live_started_at).getTime()) /
                          1000,
                      ),
                    )
                  : 0;

              return {
                stream_key: stream.name,
                channel_name: channel.channel_name,
                organization_id: channel.organization_id,
                organization_name: channel.organization_name,
                active: Boolean(stream.publish?.active),
                viewers: viewerMetrics.active_viewers,
                kbps: Number(stream.kbps?.recv_30s || 0),
                uptime_seconds: uptimeSeconds,
              };
            }),
        );
      } catch (srsError) {
        console.warn(
          "Super admin overview: SRS temporarily unavailable:",
          srsError.message,
        );
        srsAvailable = false;
      }

      const activeLiveStreams = liveStreams.filter((stream) => stream.active);

      return res.json({
        ok: true,
        srs_available: srsAvailable,
        organizations: orgCounts.rows[0],
        channels: { total: channelCount.rows[0].total },
        admins_by_role: adminsByRole.rows,
        storage: {
          total_recordings: recordingsTotals.rows[0].total_recordings,
          total_bytes: Number(recordingsTotals.rows[0].total_bytes),
        },
        live_streams: activeLiveStreams,
        totals: {
          active_streams: activeLiveStreams.length,
          live_viewers: activeLiveStreams.reduce(
            (sum, stream) => sum + Number(stream.viewers || 0),
            0,
          ),
          incoming_kbps: activeLiveStreams.reduce(
            (sum, stream) => sum + Number(stream.kbps || 0),
            0,
          ),
        },
        recent_recordings: recentRecordings.rows,
      });
    } catch (error) {
      console.error("Get admin overview error after retry:", error);

      return res.status(503).json({
        ok: false,
        message:
          "The platform overview is temporarily unavailable. Please try again shortly.",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// SUPER ADMIN DASHBOARD — recent server error log
// ══════════════════════════════════════════
app.get(
  "/api/admin/error-log",
  authenticateAdmin,
  requireRole("super_admin"),
  (req, res) => {
    const filterOrgId = req.query.organization_id
      ? String(req.query.organization_id)
      : null;

    const filtered = filterOrgId
      ? recentErrorLog.filter((e) => String(e.organization_id) === filterOrgId)
      : recentErrorLog;

    res.json({
      ok: true,
      errors: [...filtered].reverse(),
      total_unfiltered: recentErrorLog.length,
    });
  },
);

// ══════════════════════════════════════════
// SUPER ADMIN DASHBOARD — server health
// Real data from Node's os module + a disk usage check.
// ══════════════════════════════════════════
function getServerStatusSnapshot() {
  const totalMem = os.totalmem();
  const freeMem = os.freemem();
  const usedMem = totalMem - freeMem;
  const loadAvg = os.loadavg();
  const cpuCount = os.cpus().length;

  let disk = null;
  try {
    const dfOutput = execSync("df -k / | tail -1").toString().trim();
    const parts = dfOutput.split(/\s+/);
    const totalKb = Number(parts[1] || 0);
    const usedKb = Number(parts[2] || 0);
    const availKb = Number(parts[3] || 0);
    disk = {
      total_bytes: totalKb * 1024,
      used_bytes: usedKb * 1024,
      available_bytes: availKb * 1024,
      used_percent: totalKb ? Math.round((usedKb / totalKb) * 100) : null,
    };
  } catch (diskError) {
    console.error("Server status: disk check failed:", diskError.message);
  }

  return {
    uptime_seconds: Math.floor(os.uptime()),
    process_uptime_seconds: Math.floor(process.uptime()),
    cpu_count: cpuCount,
    load_avg: { "1m": loadAvg[0], "5m": loadAvg[1], "15m": loadAvg[2] },
    memory: {
      total_bytes: totalMem,
      used_bytes: usedMem,
      free_bytes: freeMem,
      used_percent: Math.round((usedMem / totalMem) * 100),
    },
    disk,
  };
}

app.get(
  "/api/admin/server-status",
  authenticateAdmin,
  requireRole("super_admin"),
  (req, res) => {
    try {
      res.json({ ok: true, ...getServerStatusSnapshot() });
    } catch (error) {
      console.error("Get server status error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to load server status",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// MEDIA NODE REGISTRY — cluster/control-plane visibility
// Read-only in this phase. Heartbeats update media_nodes; this endpoint turns
// those rows into a super-admin cluster view and derives an effective status
// from heartbeat freshness without mutating the stored heartbeat record.
// ══════════════════════════════════════════
app.get(
  "/api/admin/media-nodes",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const result = await queryWithRetry(`
        SELECT
          id,
          name,
          hostname,
          host(public_ip) AS public_ip,
          private_ip::text AS private_ip,
          region,
          role,
          status,
          is_enabled,
          is_draining,
          max_streams,
          active_streams,
          cpu_percent,
          memory_percent,
          disk_percent,
          load_1m,
          ffmpeg_processes,
          srs_healthy,
          api_healthy,
          last_heartbeat_at,
          last_error,
          metadata,
          created_at,
          updated_at,
          (
            SELECT COUNT(*)::int FROM channels c
            WHERE c.media_node_id = media_nodes.id
          ) AS assigned_channels,
          CASE
            WHEN last_heartbeat_at IS NULL THEN NULL
            ELSE GREATEST(
              0,
              FLOOR(EXTRACT(EPOCH FROM (NOW() - last_heartbeat_at)))
            )::int
          END AS heartbeat_age_seconds
        FROM media_nodes
        ORDER BY
          is_enabled DESC,
          is_draining ASC,
          name ASC,
          id ASC
      `);

      const staleAfterSeconds = Math.max(
        60,
        Math.ceil((MEDIA_NODE_HEARTBEAT_INTERVAL_MS / 1000) * 3),
      );

      let nodes = result.rows.map((node) => {
        const heartbeatAge =
          node.heartbeat_age_seconds == null
            ? null
            : Number(node.heartbeat_age_seconds);

        // Runtime health and placement/maintenance state are intentionally
        // separate. A healthy draining node is still ONLINE for existing
        // streams; it is simply ineligible for new placement.
        let runtimeStatus = node.status || "offline";

        if (!node.is_enabled) {
          runtimeStatus = "disabled";
        } else if (heartbeatAge == null || heartbeatAge > staleAfterSeconds) {
          runtimeStatus = "offline";
        } else if (
          node.srs_healthy === false ||
          node.api_healthy === false ||
          node.status === "degraded"
        ) {
          runtimeStatus = "degraded";
        } else {
          runtimeStatus = "online";
        }

        const maxStreams = Number(node.max_streams || 0);
        const activeStreams = Number(node.active_streams || 0);

        return {
          ...node,
          id: Number(node.id),
          max_streams: maxStreams,
          active_streams: activeStreams,
          cpu_percent:
            node.cpu_percent == null ? null : Number(node.cpu_percent),
          memory_percent:
            node.memory_percent == null ? null : Number(node.memory_percent),
          disk_percent:
            node.disk_percent == null ? null : Number(node.disk_percent),
          load_1m: node.load_1m == null ? null : Number(node.load_1m),
          ffmpeg_processes: Number(node.ffmpeg_processes || 0),
          assigned_channels: Number(node.assigned_channels || 0),
          heartbeat_age_seconds: heartbeatAge,
          runtime_status: runtimeStatus,
          effective_status: runtimeStatus,
          placement_status: !node.is_enabled
            ? "disabled"
            : node.is_draining
              ? "draining"
              : maxStreams > 0 && activeStreams >= maxStreams
                ? "at_capacity"
                : runtimeStatus === "online"
                  ? "eligible"
                  : "unavailable",
          capacity_percent:
            maxStreams > 0
              ? Math.min(100, Math.round((activeStreams / maxStreams) * 100))
              : null,
          remaining_capacity:
            maxStreams > 0 ? Math.max(0, maxStreams - activeStreams) : null,
          at_capacity: maxStreams > 0 ? activeStreams >= maxStreams : false,
          placement_eligible:
            node.is_enabled === true &&
            node.is_draining !== true &&
            runtimeStatus === "online" &&
            (maxStreams <= 0 || activeStreams < maxStreams),
        };
      });

      // Phase 4B: probe each explicitly configured/co-located agent using a
      // short timeout. Failure is reported as agent connectivity state and does
      // not fail the Media Nodes registry endpoint.
      nodes = await Promise.all(
        nodes.map(async (node) => {
          let connection = null;
          try {
            connection = resolveAgentConnection(node, {
              localNodeId: MEDIA_NODE_ID,
              localPort: MEDIA_NODE_AGENT_PORT,
              localToken: MEDIA_NODE_AGENT_TOKEN,
              allowInsecureRemote: MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE,
            });
          } catch (error) {
            return {
              ...node,
              agent: {
                configured: false,
                token_configured: false,
                reachable: false,
                healthy: false,
                transport: null,
                error: error.message,
              },
            };
          }

          if (!connection.configured) {
            return {
              ...node,
              agent: {
                configured: false,
                token_configured: connection.tokenConfigured,
                reachable: false,
                healthy: false,
                transport: null,
                error: null,
              },
            };
          }

          if (!connection.tokenConfigured) {
            return {
              ...node,
              agent: {
                configured: true,
                token_configured: false,
                reachable: false,
                healthy: false,
                transport: connection.transport,
                error: "Media Node Agent token is not configured for this node",
              },
            };
          }

          try {
            const response = await getAgentHealth({
              baseUrl: connection.baseUrl,
              token: connection.token,
              timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
              expectedNodeId: node.id,
            });
            return {
              ...node,
              agent: {
                configured: true,
                token_configured: true,
                reachable: true,
                healthy:
                  response.data?.ok === true &&
                  response.data?.api_healthy === true,
                transport: connection.transport,
                version: response.data?.agent_version || null,
                response_ms: response.response_ms,
                srs_healthy: response.data?.srs_healthy ?? null,
                active_streams: Number(response.data?.active_streams || 0),
                ffmpeg_processes: Number(response.data?.ffmpeg_processes || 0),
                error: response.data?.last_error || null,
              },
            };
          } catch (error) {
            return {
              ...node,
              agent: {
                configured: true,
                token_configured: true,
                reachable: false,
                healthy: false,
                transport: connection.transport,
                error: error.message,
              },
            };
          }
        }),
      );

      const summary = nodes.reduce(
        (acc, node) => {
          acc.total += 1;
          if (node.is_enabled) acc.enabled += 1;
          if (node.effective_status === "online") acc.online += 1;
          if (node.effective_status === "degraded") acc.degraded += 1;
          if (node.effective_status === "offline") acc.offline += 1;
          if (node.is_draining) acc.draining += 1;
          if (node.placement_eligible) acc.placement_eligible += 1;
          if (node.at_capacity) acc.at_capacity += 1;
          if (node.agent?.configured) acc.agent_configured += 1;
          if (node.agent?.reachable) acc.agent_reachable += 1;
          if (node.agent?.healthy) acc.agent_healthy += 1;
          acc.active_streams += node.active_streams || 0;
          acc.total_capacity += node.max_streams || 0;
          acc.ffmpeg_processes += node.ffmpeg_processes || 0;
          return acc;
        },
        {
          total: 0,
          enabled: 0,
          online: 0,
          degraded: 0,
          offline: 0,
          draining: 0,
          placement_eligible: 0,
          at_capacity: 0,
          agent_configured: 0,
          agent_reachable: 0,
          agent_healthy: 0,
          active_streams: 0,
          total_capacity: 0,
          ffmpeg_processes: 0,
        },
      );

      res.json({
        ok: true,
        stale_after_seconds: staleAfterSeconds,
        summary,
        nodes,
      });
    } catch (error) {
      console.error("Get media nodes error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to load media nodes",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// MEDIA NODE AGENT — Phase 4B read-only control-plane bridge
// Super Admin only. No start/stop/migrate/execute operations exist here.
// ══════════════════════════════════════════
const MEDIA_NODE_AGENT_ROUTE_MAP = {
  health: "/v1/health",
  capabilities: "/v1/capabilities",
  streams: "/v1/streams",
  ffmpeg: "/v1/processes/ffmpeg",
};

app.get(
  "/api/admin/media-nodes/:id/agent/:resource",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id);
      const agentPath = MEDIA_NODE_AGENT_ROUTE_MAP[req.params.resource];
      if (!Number.isInteger(nodeId) || nodeId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid media node id" });
      }
      if (!agentPath) {
        return res
          .status(404)
          .json({ ok: false, message: "Unknown Media Node Agent resource" });
      }

      const nodeResult = await queryWithRetry(
        `SELECT id, name, hostname, host(public_ip) AS public_ip,
                private_ip::text AS private_ip, metadata
         FROM media_nodes WHERE id = $1`,
        [nodeId],
      );
      const node = nodeResult.rows[0];
      if (!node) {
        return res
          .status(404)
          .json({ ok: false, message: "Media node not found" });
      }

      const connection = resolveAgentConnection(node, {
        localNodeId: MEDIA_NODE_ID,
        localPort: MEDIA_NODE_AGENT_PORT,
        localToken: MEDIA_NODE_AGENT_TOKEN,
        allowInsecureRemote: MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE,
      });
      if (!connection.configured) {
        return res.status(409).json({
          ok: false,
          message: "Media Node Agent is not configured for this node",
        });
      }
      if (!connection.tokenConfigured) {
        return res.status(409).json({
          ok: false,
          message: "Media Node Agent token is not configured for this node",
        });
      }

      const response = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: agentPath,
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });

      res.json({
        ok: true,
        node: { id: Number(node.id), name: node.name },
        agent_response_ms: response.response_ms,
        resource: req.params.resource,
        data: response.data,
      });
    } catch (error) {
      console.error("Media Node Agent proxy error:", error.message);
      const status =
        error?.status === 401
          ? 502
          : error?.code === "AGENT_TIMEOUT"
            ? 504
            : 502;
      res.status(status).json({
        ok: false,
        message: "Media Node Agent request failed",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// MEDIA NODE CONTROLLED JOBS — Phase 4D.4B
// Super Admin only. Synthetic probes remain available, plus read-only real
// media probes for an assigned channel and for a configured Pull Source.
// Browser callers never provide stream keys, source URLs, commands or FFmpeg args.
// ══════════════════════════════════════════
async function getMediaNodeAgentConnectionForControl(nodeId) {
  const nodeResult = await queryWithRetry(
    `SELECT id, name, hostname, host(public_ip) AS public_ip,
            private_ip::text AS private_ip, metadata
     FROM media_nodes WHERE id = $1`,
    [nodeId],
  );
  const node = nodeResult.rows[0];
  if (!node) {
    const e = new Error("Media node not found");
    e.status = 404;
    throw e;
  }
  const connection = resolveAgentConnection(node, {
    localNodeId: MEDIA_NODE_ID,
    localPort: MEDIA_NODE_AGENT_PORT,
    localToken: MEDIA_NODE_AGENT_TOKEN,
    allowInsecureRemote: MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE,
  });
  if (!connection.configured || !connection.tokenConfigured) {
    const e = new Error(
      "Media Node Agent is not fully configured for this node",
    );
    e.status = 409;
    throw e;
  }
  return { node, connection };
}

app.post(
  "/api/admin/media-nodes/:id/jobs",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id);
      if (!Number.isInteger(nodeId) || nodeId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid media node id" });
      }

      if (
        !req.body ||
        typeof req.body !== "object" ||
        Array.isArray(req.body)
      ) {
        return res.status(400).json({
          ok: false,
          message: "Job body must be an object",
        });
      }

      const allowedTypes = new Set([
        "ffmpeg_probe",
        "ffmpeg_stop_probe",
        "live_stream_probe",
        "pull_source_probe",
        "pull_source_start",
      ]);
      const jobType = req.body.type;
      if (!allowedTypes.has(jobType)) {
        return res.status(400).json({
          ok: false,
          message:
            "Phase 4D.4E permits ffmpeg_probe, ffmpeg_stop_probe, live_stream_probe, pull_source_probe, or pull_source_start",
        });
      }

      const allowedKeys =
        jobType === "live_stream_probe"
          ? new Set(["type", "request_id", "channel_id"])
          : jobType === "pull_source_probe" || jobType === "pull_source_start"
            ? new Set(["type", "request_id", "source_id", "channel_id"])
            : new Set(["type", "request_id"]);

      const unknownKeys = Object.keys(req.body).filter(
        (key) => !allowedKeys.has(key),
      );
      if (unknownKeys.length) {
        return res.status(400).json({
          ok: false,
          message: `Unsupported job fields: ${unknownKeys.join(", ")}`,
        });
      }

      const requestId =
        req.body.request_id == null ? null : String(req.body.request_id).trim();
      if (requestId && !/^[A-Za-z0-9._:-]{1,128}$/.test(requestId)) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid request_id" });
      }

      const { node, connection } =
        await getMediaNodeAgentConnectionForControl(nodeId);

      let agentBody = { type: jobType, request_id: requestId };

      if (jobType === "pull_source_probe" || jobType === "pull_source_start") {
        const sourceId = Number(req.body.source_id);
        const channelId = Number(req.body.channel_id);

        if (!Number.isInteger(sourceId) || sourceId <= 0) {
          return res
            .status(400)
            .json({ ok: false, message: "Invalid source_id" });
        }
        if (!Number.isInteger(channelId) || channelId <= 0) {
          return res
            .status(400)
            .json({ ok: false, message: "Invalid channel_id" });
        }

        const sourceResult = await queryWithRetry(
          `SELECT ps.id, ps.channel_id, ps.organization_id, ps.protocol,
                  ps.source_url, ps.enabled, ps.status, ps.is_running,
                  ps.is_active_source, ps.auto_reconnect,
                  c.media_node_id, c.stream_key, c.is_live,
                  COALESCE(f.enabled, FALSE) AS failover_enabled
           FROM channel_pull_sources ps
           JOIN channels c
             ON c.id = ps.channel_id
            AND c.organization_id = ps.organization_id
           LEFT JOIN channel_source_failover f
             ON f.channel_id = ps.channel_id
            AND f.organization_id = ps.organization_id
           WHERE ps.id = $1
             AND ps.channel_id = $2
           LIMIT 1`,
          [sourceId, channelId],
        );
        const source = sourceResult.rows[0];

        if (!source) {
          return res
            .status(404)
            .json({ ok: false, message: "Pull Source not found" });
        }
        if (Number(source.media_node_id) !== nodeId) {
          return res.status(409).json({
            ok: false,
            message:
              "Pull Source channel is not assigned to the requested media node",
          });
        }
        if (!source.enabled) {
          return res.status(409).json({
            ok: false,
            message: `Pull Source must be enabled before running ${jobType}`,
          });
        }

        const protocol = String(source.protocol || "")
          .trim()
          .toLowerCase()
          .replace(/-/g, "_");
        if (
          ![
            "rtmp",
            "rtmps",
            "rtsp",
            "srt",
            "hls",
            "http_flv",
            "mpegts_udp",
            "mpegts_tcp",
            "rist",
          ].includes(protocol)
        ) {
          return res.status(409).json({
            ok: false,
            message:
              "Pull Source protocol is not supported for controlled node execution",
          });
        }

        const sourceUrl = decryptSourceUrl(source.source_url);
        if (!sourceUrl || String(sourceUrl).length > 4096) {
          return res.status(409).json({
            ok: false,
            message:
              "Pull Source URL could not be resolved for controlled node execution",
          });
        }

        // Re-run the production Pull Source URL/SSRF validation immediately
        // before handing the decrypted endpoint to the assigned node. Browser
        // callers never provide or receive source_url or stream_key.
        await pullSourceManager.validateSourceUrl(sourceUrl, protocol);

        const streamKey = String(source.stream_key || "").trim();
        if (!/^[A-Za-z0-9_-]{1,255}$/.test(streamKey)) {
          return res.status(409).json({
            ok: false,
            message:
              "Channel stream key is not valid for controlled node execution",
          });
        }

        if (jobType === "pull_source_start") {
          if (source.is_running === true || source.is_active_source === true) {
            return res.status(409).json({
              ok: false,
              message:
                "Pull Source is already active in the production Pull Source manager",
            });
          }

          // First publisher wins. Phase 4D.4B must never collide with OBS, a
          // local Pull Source worker, or another publisher on the canonical key.
          if (await pullSourceManager.isSrsStreamLive(streamKey)) {
            return res.status(409).json({
              ok: false,
              message:
                "Channel already has a live publisher. Stop OBS/the existing publisher before controlled pull_source_start.",
            });
          }

          // A new authoritative remote start begins a fresh source lifecycle.
          // Clear any short-lived stop-intent marker from a prior operator stop
          // so a later unrelated unpublish is not misclassified as intentional.
          clearPullSourceIntentionalStop(source.channel_id);
        }

        const reconnectBaseMs = Math.max(
          1000,
          Math.min(
            60000,
            Number(process.env.PULL_SOURCE_RECONNECT_DELAY_MS || 3000),
          ),
        );
        const reconnectMaxMs = Math.max(
          reconnectBaseMs,
          Math.min(
            300000,
            Number(process.env.PULL_SOURCE_MAX_RECONNECT_DELAY_MS || 30000),
          ),
        );
        const reconnectJitter = Math.max(
          0,
          Math.min(
            0.5,
            Number(process.env.PULL_SOURCE_RECONNECT_JITTER_PERCENT || 0.15),
          ),
        );
        const reconnectPolicy = {
          // 4D.4E lets the node execute retries only when the central control
          // plane authorizes auto-reconnect and HA is disabled. HA-enabled
          // failure/recovery remains intentionally deferred to 4D.4F.
          enabled:
            jobType === "pull_source_start" &&
            source.auto_reconnect === true &&
            source.failover_enabled !== true,
          base_delay_ms: reconnectBaseMs,
          max_delay_ms: reconnectMaxMs,
          jitter_percent: reconnectJitter,
        };

        agentBody = {
          type: jobType,
          request_id: requestId,
          source_id: sourceId,
          channel_id: channelId,
          protocol,
          source_url: sourceUrl,
          ...(jobType === "pull_source_start"
            ? { stream_key: streamKey, reconnect_policy: reconnectPolicy }
            : {}),
        };
      } else if (jobType === "live_stream_probe") {
        const channelId = Number(req.body.channel_id);
        if (!Number.isInteger(channelId) || channelId <= 0) {
          return res
            .status(400)
            .json({ ok: false, message: "Invalid channel_id" });
        }

        const channelResult = await queryWithRetry(
          `SELECT id, name, stream_key, media_node_id, is_live
           FROM channels
           WHERE id = $1
           LIMIT 1`,
          [channelId],
        );
        const channel = channelResult.rows[0];

        if (!channel) {
          return res
            .status(404)
            .json({ ok: false, message: "Channel not found" });
        }
        if (Number(channel.media_node_id) !== nodeId) {
          return res.status(409).json({
            ok: false,
            message: "Channel is not assigned to the requested media node",
          });
        }
        if (channel.is_live !== true) {
          return res.status(409).json({
            ok: false,
            message: "Channel must be live before running live_stream_probe",
          });
        }

        const streamKey = String(channel.stream_key || "").trim();
        if (!/^[A-Za-z0-9_-]{1,255}$/.test(streamKey)) {
          return res.status(409).json({
            ok: false,
            message: "Channel stream key is not valid for controlled probing",
          });
        }

        agentBody = {
          type: jobType,
          request_id: requestId,
          channel_id: channelId,
          stream_key: streamKey,
        };
      }

      const response = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: "/v1/jobs",
        method: "POST",
        body: agentBody,
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });

      res.status(202).json({
        ok: true,
        node: { id: Number(node.id), name: node.name },
        agent_response_ms: response.response_ms,
        data: response.data,
      });
    } catch (error) {
      console.error("Media Node job create error:", error.message);
      res
        .status(error.status || (error.code === "AGENT_TIMEOUT" ? 504 : 502))
        .json({
          ok: false,
          message: "Media Node job request failed",
          error: error.message,
        });
    }
  },
);

app.get(
  "/api/admin/media-nodes/:id/jobs/:jobId",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id),
        jobId = String(req.params.jobId || "");
      if (
        !Number.isInteger(nodeId) ||
        nodeId <= 0 ||
        !/^[0-9a-f-]{36}$/i.test(jobId)
      )
        return res
          .status(400)
          .json({ ok: false, message: "Invalid node or job id" });
      const { node, connection } =
        await getMediaNodeAgentConnectionForControl(nodeId);
      const response = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/jobs/${jobId}`,
        method: "GET",
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });
      res.json({
        ok: true,
        node: { id: Number(node.id), name: node.name },
        agent_response_ms: response.response_ms,
        data: response.data,
      });
    } catch (error) {
      console.error("Media Node job status error:", error.message);
      res
        .status(error.status || (error.code === "AGENT_TIMEOUT" ? 504 : 502))
        .json({
          ok: false,
          message: "Media Node job status failed",
          error: error.message,
        });
    }
  },
);

app.get(
  "/api/admin/media-nodes/:id/pull-sources/:sourceId/runtime-status",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id);
      const sourceId = Number(req.params.sourceId);
      if (!Number.isInteger(nodeId) || nodeId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid media node id" });
      }
      if (!Number.isInteger(sourceId) || sourceId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid source_id" });
      }

      const sourceResult = await queryWithRetry(
        `SELECT ps.id, ps.channel_id, ps.organization_id, ps.name, ps.protocol,
                ps.enabled, ps.status, ps.is_running, ps.is_active_source,
                ps.health_status, ps.last_health_check_at, ps.reconnect_count,
                ps.auto_reconnect, c.name AS channel_name, c.media_node_id, c.is_live,
                COALESCE(f.enabled, FALSE) AS failover_enabled
         FROM channel_pull_sources ps
         JOIN channels c
           ON c.id = ps.channel_id
          AND c.organization_id = ps.organization_id
         LEFT JOIN channel_source_failover f
           ON f.channel_id = ps.channel_id
          AND f.organization_id = ps.organization_id
         WHERE ps.id = $1
         LIMIT 1`,
        [sourceId],
      );
      const source = sourceResult.rows[0];
      if (!source) {
        return res
          .status(404)
          .json({ ok: false, message: "Pull Source not found" });
      }
      if (Number(source.media_node_id) !== nodeId) {
        return res.status(409).json({
          ok: false,
          message:
            "Pull Source channel is not assigned to the requested media node",
        });
      }

      const { node, connection } =
        await getMediaNodeAgentConnectionForControl(nodeId);
      const response = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/pull-sources/${sourceId}/status`,
        method: "GET",
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });

      const runtime = response.data?.runtime || {};
      // Defense in depth: the canonical stream key is an internal credential-like
      // routing value and must never be returned by this browser-facing endpoint.
      if (
        runtime?.canonical_publish &&
        typeof runtime.canonical_publish === "object"
      ) {
        delete runtime.canonical_publish.stream_name;
      }
      const agentActive = runtime.active === true;
      const dbActive =
        source.is_running === true || source.is_active_source === true;
      let reconciliationState = "aligned_stopped";
      if (agentActive && dbActive) reconciliationState = "aligned_running";
      else if (agentActive && !dbActive)
        reconciliationState = "agent_running_db_stale";
      else if (!agentActive && dbActive)
        reconciliationState = "db_running_agent_stale";

      res.json({
        ok: true,
        node: { id: Number(node.id), name: node.name },
        agent_response_ms: response.response_ms,
        source: {
          id: Number(source.id),
          channel_id: Number(source.channel_id),
          organization_id: Number(source.organization_id),
          name: source.name,
          protocol: source.protocol,
          enabled: source.enabled === true,
          database_status: source.status,
          database_is_running: source.is_running === true,
          database_is_active_source: source.is_active_source === true,
          database_health_status: source.health_status,
          last_health_check_at: source.last_health_check_at,
          reconnect_count: Number(source.reconnect_count || 0),
          auto_reconnect: source.auto_reconnect === true,
          ha_enabled: source.failover_enabled === true,
          channel_name: source.channel_name,
          channel_is_live: source.is_live === true,
        },
        runtime,
        reconciliation: {
          state: reconciliationState,
          aligned: reconciliationState.startsWith("aligned_"),
          agent_is_authoritative_for_process: true,
          database_mutated: false,
        },
        agent: {
          version: response.data?.agent_version || null,
          pid: response.data?.pid || null,
          timestamp: response.data?.timestamp || null,
        },
      });
    } catch (error) {
      console.error("Pull Source runtime status error:", error.message);
      res
        .status(error.status || (error.code === "AGENT_TIMEOUT" ? 504 : 502))
        .json({
          ok: false,
          message: "Pull Source runtime status failed",
          error: error.message,
        });
    }
  },
);

// Phase 4D.4D — authoritative Pull Source stop.
// The control plane validates DB ownership/node assignment, marks intentional
// broadcast end BEFORE terminating media, asks the assigned node agent to stop
// only the matching persistent Pull Source worker, waits for process exit, and
// only then finalizes durable Pull Source/ownership state. HA-aware remote stop
// is intentionally deferred to 4D.4F, so this route refuses channels with HA
// enabled rather than allowing the legacy local HA monitor to re-promote a
// source behind the remote execution controller.
app.post(
  "/api/admin/media-nodes/:id/pull-sources/:sourceId/stop",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    let markedChannelId = null;
    try {
      const nodeId = Number(req.params.id);
      const sourceId = Number(req.params.sourceId);
      if (!Number.isInteger(nodeId) || nodeId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid media node id" });
      }
      if (!Number.isInteger(sourceId) || sourceId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid source_id" });
      }
      if (
        req.body &&
        (typeof req.body !== "object" ||
          Array.isArray(req.body) ||
          Object.keys(req.body).length > 0)
      ) {
        return res.status(400).json({
          ok: false,
          message:
            "Authoritative Pull Source stop does not accept request fields",
        });
      }

      const sourceResult = await queryWithRetry(
        `SELECT ps.id, ps.channel_id, ps.organization_id, ps.name, ps.protocol,
                ps.enabled, ps.status, ps.is_running, ps.is_active_source,
                ps.health_status, c.name AS channel_name, c.media_node_id,
                COALESCE(f.enabled, FALSE) AS failover_enabled
         FROM channel_pull_sources ps
         JOIN channels c
           ON c.id = ps.channel_id
          AND c.organization_id = ps.organization_id
         LEFT JOIN channel_source_failover f
           ON f.channel_id = ps.channel_id
          AND f.organization_id = ps.organization_id
         WHERE ps.id = $1
         LIMIT 1`,
        [sourceId],
      );
      const source = sourceResult.rows[0];
      if (!source) {
        return res
          .status(404)
          .json({ ok: false, message: "Pull Source not found" });
      }
      if (Number(source.media_node_id) !== nodeId) {
        return res.status(409).json({
          ok: false,
          message:
            "Pull Source channel is not assigned to the requested media node",
        });
      }

      if (source.failover_enabled === true) {
        return res.status(409).json({
          ok: false,
          code: "ha_integration_pending",
          message:
            "Phase 4D.4E still intentionally blocks authoritative remote stop while Pull Source HA is enabled. Disable HA for controlled validation; HA-aware remote stop is Phase 4D.4F.",
        });
      }

      const { node, connection } =
        await getMediaNodeAgentConnectionForControl(nodeId);

      markedChannelId = Number(source.channel_id);
      markPullSourceIntentionalStop(
        markedChannelId,
        "authoritative_remote_pull_source_stop",
      );

      const stopResponse = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/pull-sources/${sourceId}/stop`,
        method: "POST",
        body: { channel_id: Number(source.channel_id) },
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });

      // Do not claim durable stopped state while the node still owns a process.
      // SIGTERM normally exits immediately; the agent has a 5s SIGKILL fallback.
      const stopWaitDeadline = Date.now() + 7000;
      let runtimeResponse = null;
      while (Date.now() < stopWaitDeadline) {
        runtimeResponse = await requestMediaNodeAgent({
          baseUrl: connection.baseUrl,
          token: connection.token,
          path: `/v1/pull-sources/${sourceId}/status`,
          method: "GET",
          timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
          expectedNodeId: node.id,
        });
        const runtime = runtimeResponse.data?.runtime || {};
        if (runtime.active !== true && runtime.process_alive !== true) break;
        await new Promise((resolve) => setTimeout(resolve, 250));
      }

      const runtime = runtimeResponse?.data?.runtime || {};
      if (
        runtime?.canonical_publish &&
        typeof runtime.canonical_publish === "object"
      ) {
        delete runtime.canonical_publish.stream_name;
      }
      const stopped = runtime.active !== true && runtime.process_alive !== true;

      if (!stopped) {
        return res.status(202).json({
          ok: true,
          node: { id: Number(node.id), name: node.name },
          source: {
            id: Number(source.id),
            channel_id: Number(source.channel_id),
            name: source.name,
          },
          state: "stop_in_progress",
          database_mutated: false,
          agent_stop: stopResponse.data,
          runtime,
        });
      }

      await pullSourceManager.finalizeRemoteStop(source, {
        clearActive: true,
        reason: "authoritative_remote_stop",
      });

      const finalDbResult = await queryWithRetry(
        `SELECT id, channel_id, status, is_running, is_active_source,
                health_status, stopped_at, last_error, last_error_code
         FROM channel_pull_sources
         WHERE id = $1
         LIMIT 1`,
        [sourceId],
      );
      const finalSource = finalDbResult.rows[0] || null;

      return res.status(200).json({
        ok: true,
        node: { id: Number(node.id), name: node.name },
        agent_response_ms: stopResponse.response_ms,
        source: finalSource
          ? {
              id: Number(finalSource.id),
              channel_id: Number(finalSource.channel_id),
              status: finalSource.status,
              is_running: finalSource.is_running === true,
              is_active_source: finalSource.is_active_source === true,
              health_status: finalSource.health_status,
              stopped_at: finalSource.stopped_at,
              last_error: finalSource.last_error,
              last_error_code: finalSource.last_error_code,
            }
          : null,
        state: "stopped",
        database_mutated: true,
        agent_stop: stopResponse.data,
        runtime,
      });
    } catch (error) {
      if (markedChannelId) clearPullSourceIntentionalStop(markedChannelId);
      console.error("Authoritative Pull Source stop error:", error.message);
      res
        .status(error.status || (error.code === "AGENT_TIMEOUT" ? 504 : 502))
        .json({
          ok: false,
          message: "Authoritative Pull Source stop failed",
          error: error.message,
        });
    }
  },
);

app.post(
  "/api/admin/media-nodes/:id/jobs/:jobId/stop",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id),
        jobId = String(req.params.jobId || "");
      if (
        !Number.isInteger(nodeId) ||
        nodeId <= 0 ||
        !/^[0-9a-f-]{36}$/i.test(jobId)
      )
        return res
          .status(400)
          .json({ ok: false, message: "Invalid node or job id" });
      const { node, connection } =
        await getMediaNodeAgentConnectionForControl(nodeId);
      const response = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/jobs/${jobId}`,
        method: "POST",
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });
      res.status(202).json({
        ok: true,
        node: { id: Number(node.id), name: node.name },
        agent_response_ms: response.response_ms,
        data: response.data,
      });
    } catch (error) {
      console.error("Media Node job stop error:", error.message);
      res
        .status(error.status || (error.code === "AGENT_TIMEOUT" ? 504 : 502))
        .json({
          ok: false,
          message: "Media Node job stop failed",
          error: error.message,
        });
    }
  },
);

// ══════════════════════════════════════════
// MEDIA NODE AGENT TRANSPORT SETTINGS — Phase 4C
// Stores only the non-secret agent URL in media_nodes.metadata.agent_url.
// Per-node bearer credentials stay in environment variables:
// MEDIA_NODE_AGENT_TOKEN_<nodeId>. The local node may continue using the
// existing MEDIA_NODE_AGENT_TOKEN fallback.
// ══════════════════════════════════════════
app.patch(
  "/api/admin/media-nodes/:id/agent-settings",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id);
      if (!Number.isInteger(nodeId) || nodeId <= 0) {
        return res
          .status(400)
          .json({ ok: false, message: "Invalid media node id" });
      }

      if (!Object.prototype.hasOwnProperty.call(req.body || {}, "agent_url")) {
        return res.status(400).json({
          ok: false,
          message:
            "Provide agent_url. Use null or an empty string to clear it.",
        });
      }

      const nodeResult = await queryWithRetry(
        `SELECT id, name, hostname, host(public_ip) AS public_ip,
                private_ip::text AS private_ip, metadata
         FROM media_nodes WHERE id = $1`,
        [nodeId],
      );
      const node = nodeResult.rows[0];
      if (!node) {
        return res
          .status(404)
          .json({ ok: false, message: "Media node not found" });
      }

      const rawAgentUrl = String(req.body.agent_url || "").trim();
      const normalizedAgentUrl = rawAgentUrl
        ? validateAgentBaseUrlForNode(node, rawAgentUrl, {
            localNodeId: MEDIA_NODE_ID,
            allowInsecureRemote: MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE,
          })
        : null;

      const updated = await pool.query(
        `UPDATE media_nodes
         SET metadata = CASE
           WHEN $2::text IS NULL THEN COALESCE(metadata, '{}'::jsonb) - 'agent_url'
           ELSE jsonb_set(
             COALESCE(metadata, '{}'::jsonb),
             '{agent_url}',
             to_jsonb($2::text),
             true
           )
         END,
         updated_at = NOW()
         WHERE id = $1
         RETURNING id, name, hostname, host(public_ip) AS public_ip,
                   private_ip::text AS private_ip, metadata, updated_at`,
        [nodeId, normalizedAgentUrl],
      );

      const updatedNode = updated.rows[0];
      const connection = resolveAgentConnection(updatedNode, {
        localNodeId: MEDIA_NODE_ID,
        localPort: MEDIA_NODE_AGENT_PORT,
        localToken: MEDIA_NODE_AGENT_TOKEN,
        allowInsecureRemote: MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE,
      });

      res.json({
        ok: true,
        node: {
          id: Number(updatedNode.id),
          name: updatedNode.name,
          agent_url: normalizedAgentUrl,
          agent_transport: connection.transport,
          token_configured: connection.tokenConfigured,
        },
        message: normalizedAgentUrl
          ? `${updatedNode.name} agent transport updated.`
          : `${updatedNode.name} explicit agent URL cleared.`,
      });
    } catch (error) {
      console.error("Update Media Node Agent transport error:", error);
      res.status(400).json({
        ok: false,
        message: "Failed to update Media Node Agent transport",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// MEDIA NODE CAPACITY + MAINTENANCE CONTROLS
//
// Control-plane only in this phase:
// - draining excludes the node from NEW automatic/manual placement
// - existing channel assignments are preserved
// - existing live streams are not stopped or migrated
// - disabling is blocked while streams are active
// - max_streams is an admission/placement capacity signal; raw SRS ingest
//   enforcement is intentionally left for the later node-agent/admission phase.
// ══════════════════════════════════════════
app.patch(
  "/api/admin/media-nodes/:id/settings",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const nodeId = Number(req.params.id);
      if (!Number.isInteger(nodeId) || nodeId <= 0) {
        return res.status(400).json({
          ok: false,
          message: "Media node id must be a positive integer.",
        });
      }

      const currentResult = await pool.query(
        `SELECT id, name, status, is_enabled, is_draining, max_streams,
                active_streams, last_heartbeat_at
         FROM media_nodes
         WHERE id = $1`,
        [nodeId],
      );
      const current = currentResult.rows[0];

      if (!current) {
        return res.status(404).json({
          ok: false,
          message: "Media node not found.",
        });
      }

      const updates = [];
      const values = [];

      if (Object.prototype.hasOwnProperty.call(req.body || {}, "max_streams")) {
        const maxStreams = Number(req.body.max_streams);
        if (
          !Number.isInteger(maxStreams) ||
          maxStreams < 1 ||
          maxStreams > 10000
        ) {
          return res.status(400).json({
            ok: false,
            message: "max_streams must be an integer between 1 and 10000.",
          });
        }

        if (maxStreams < Number(current.active_streams || 0)) {
          return res.status(409).json({
            ok: false,
            message:
              "max_streams cannot be lower than the node's current active stream count.",
          });
        }

        values.push(maxStreams);
        updates.push(`max_streams = $${values.length}`);
      }

      if (Object.prototype.hasOwnProperty.call(req.body || {}, "is_draining")) {
        if (typeof req.body.is_draining !== "boolean") {
          return res.status(400).json({
            ok: false,
            message: "is_draining must be true or false.",
          });
        }

        values.push(req.body.is_draining);
        updates.push(`is_draining = $${values.length}`);
      }

      if (Object.prototype.hasOwnProperty.call(req.body || {}, "is_enabled")) {
        if (typeof req.body.is_enabled !== "boolean") {
          return res.status(400).json({
            ok: false,
            message: "is_enabled must be true or false.",
          });
        }

        if (
          req.body.is_enabled === false &&
          Number(current.active_streams || 0) > 0
        ) {
          return res.status(409).json({
            ok: false,
            message:
              "Cannot disable a media node while it has active streams. Drain it first and wait for streams to finish.",
          });
        }

        values.push(req.body.is_enabled);
        updates.push(`is_enabled = $${values.length}`);
      }

      if (updates.length === 0) {
        return res.status(400).json({
          ok: false,
          message:
            "Provide at least one of: max_streams, is_draining, is_enabled.",
        });
      }

      values.push(nodeId);
      const updatedResult = await pool.query(
        `UPDATE media_nodes
         SET ${updates.join(", ")}, updated_at = NOW()
         WHERE id = $${values.length}
         RETURNING id, name, hostname, host(public_ip) AS public_ip, region,
                   status, is_enabled, is_draining, max_streams, active_streams,
                   cpu_percent, memory_percent, disk_percent, load_1m,
                   ffmpeg_processes, srs_healthy, api_healthy,
                   last_heartbeat_at, last_error, metadata, updated_at`,
        values,
      );

      const node = updatedResult.rows[0];

      res.json({
        ok: true,
        node: {
          ...node,
          id: Number(node.id),
          max_streams: Number(node.max_streams || 0),
          active_streams: Number(node.active_streams || 0),
          maintenance_mode: node.is_draining ? "draining" : "normal",
        },
        message: node.is_draining
          ? `${node.name} is draining. Existing streams remain untouched; new placement is blocked.`
          : `${node.name} settings updated.`,
      });
    } catch (error) {
      console.error("Update media node settings error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to update media node settings.",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// SUPER ADMIN DASHBOARD — trend history (Platform Overview graphs)
// A periodic snapshot job, separate from the live getServerStatusSnapshot()
// above — that one only ever answers "right now"; this is what lets the
// dashboard show a trend line instead of a single current-moment gauge.
// ══════════════════════════════════════════
// Phase 5D.5 — durable stream-level health transition history.
// Current runtime/analyzer state remains authoritative; this table stores only
// meaningful transitions so historical incident review does not depend on the
// Live Monitor page being open. Raw stream keys and URLs are never persisted.
async function ensureStreamHealthHistoryTable(pool) {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS stream_health_history (
      id BIGSERIAL PRIMARY KEY,
      organization_id INTEGER NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
      channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
      broadcast_started_at TIMESTAMPTZ NOT NULL,
      broadcast_generation INTEGER NOT NULL DEFAULT 0,
      event_type VARCHAR(60) NOT NULL,
      monitor_status VARCHAR(30) NOT NULL DEFAULT 'unknown',
      monitor_score INTEGER,
      media_status VARCHAR(30) NOT NULL DEFAULT 'unknown',
      media_score INTEGER,
      media_pending BOOLEAN NOT NULL DEFAULT FALSE,
      operational_state VARCHAR(30) NOT NULL DEFAULT 'unknown',
      operational_severity VARCHAR(20) NOT NULL DEFAULT 'info',
      attention_required BOOLEAN NOT NULL DEFAULT FALSE,
      reason_code VARCHAR(100),
      issue_count INTEGER NOT NULL DEFAULT 0,
      critical_count INTEGER NOT NULL DEFAULT 0,
      warning_count INTEGER NOT NULL DEFAULT 0,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_stream_health_channel_created
    ON stream_health_history (channel_id, created_at DESC)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_stream_health_org_created
    ON stream_health_history (organization_id, created_at DESC)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_stream_health_broadcast
    ON stream_health_history (channel_id, broadcast_started_at, created_at DESC)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_stream_health_attention
    ON stream_health_history (organization_id, attention_required, created_at DESC)
  `);
}

async function ensureServerMetricsHistoryTable(pool) {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS server_metrics_history (
      id SERIAL PRIMARY KEY,
      recorded_at TIMESTAMPTZ DEFAULT NOW(),
      cpu_percent INTEGER,
      mem_used_percent INTEGER,
      disk_used_percent INTEGER,
      live_stream_count INTEGER,
      live_viewer_count INTEGER,
      incoming_kbps INTEGER
    )
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_server_metrics_history_recorded_at
    ON server_metrics_history (recorded_at)
  `);
}

const SERVER_METRICS_COLLECTION_INTERVAL_MS = 5 * 60 * 1000; // 5 minutes
const SERVER_METRICS_RETENTION_DAYS = 30;

async function collectServerMetricsSnapshot() {
  try {
    const status = getServerStatusSnapshot();
    // Same formula the dashboard frontend already uses for the CPU gauge —
    // computed here too so the stored history matches what a viewer sees
    // live, rather than drifting from load-average alone.
    const cpuPercent = Math.min(
      100,
      Math.round(
        ((status.load_avg?.["1m"] || 0) / (status.cpu_count || 1)) * 100,
      ),
    );

    // Live stream count + incoming bitrate, straight from SRS — mirrors
    // getActiveStreamsSnapshot()'s approach (channel-scoped, not raw SRS
    // noise) without paying for a full per-stream viewer-metrics lookup on
    // every 5-minute tick.
    let liveStreamCount = 0;
    let incomingKbps = 0;
    try {
      const channelsResult = await pool.query(
        `SELECT stream_key FROM channels`,
      );
      const knownStreamKeys = new Set(
        channelsResult.rows.map((row) => String(row.stream_key)),
      );
      const srsResponse = await fetch(
        `${SRS_API_URL}/api/v1/streams/?count=1000`,
        {
          signal: AbortSignal.timeout(5000),
        },
      );
      if (srsResponse.ok) {
        const srsData = await srsResponse.json();
        const active = (srsData.streams || []).filter(
          (s) => s.publish?.active && knownStreamKeys.has(s.name),
        );
        liveStreamCount = active.length;
        incomingKbps = active.reduce(
          (sum, s) => sum + Number(s.kbps?.recv_30s || 0),
          0,
        );
      }
    } catch (srsError) {
      console.warn(
        "Server metrics snapshot: SRS unavailable:",
        srsError.message,
      );
    }

    // Platform-wide concurrent viewers — same 45-second "active" window
    // used everywhere else viewer counts are computed, so this stays
    // consistent with what the rest of the dashboard already shows.
    let liveViewerCount = 0;
    try {
      const viewerResult = await pool.query(
        `SELECT COUNT(*)::int AS count
         FROM viewer_sessions
         WHERE ended_at IS NULL AND last_seen_at >= NOW() - INTERVAL '45 seconds'`,
      );
      liveViewerCount = viewerResult.rows[0]?.count || 0;
    } catch (viewerError) {
      console.warn(
        "Server metrics snapshot: viewer count query failed:",
        viewerError.message,
      );
    }

    await pool.query(
      `INSERT INTO server_metrics_history
         (cpu_percent, mem_used_percent, disk_used_percent, live_stream_count, live_viewer_count, incoming_kbps)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [
        cpuPercent,
        status.memory?.used_percent ?? null,
        status.disk?.used_percent ?? null,
        liveStreamCount,
        liveViewerCount,
        Math.round(incomingKbps),
      ],
    );

    // Prune in the same tick rather than a separate cron — cheap at this
    // volume (one row per 5 minutes) and keeps retention self-contained.
    await pool.query(
      `DELETE FROM server_metrics_history
       WHERE recorded_at < NOW() - INTERVAL '${SERVER_METRICS_RETENTION_DAYS} days'`,
    );
  } catch (error) {
    console.error("collectServerMetricsSnapshot failed:", error.message);
  }
}

app.get(
  "/api/admin/server-metrics-history",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const rangeParam = String(req.query.range || "24h");
      const rangeInterval =
        rangeParam === "7d"
          ? "7 days"
          : rangeParam === "30d"
            ? "30 days"
            : "24 hours";

      const result = await pool.query(
        `SELECT recorded_at, cpu_percent, mem_used_percent, disk_used_percent,
                live_stream_count, live_viewer_count, incoming_kbps
         FROM server_metrics_history
         WHERE recorded_at >= NOW() - INTERVAL '${rangeInterval}'
         ORDER BY recorded_at ASC`,
      );

      res.json({ ok: true, range: rangeParam, points: result.rows });
    } catch (error) {
      console.error("Get server metrics history error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to load server metrics history",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// FEATURE FLAGS
// Read: any authenticated user, since the app's own UI needs to know
// current flag states to decide what to render.
// Write: super_admin only.
// ══════════════════════════════════════════
app.get("/api/feature-flags", authenticateAdmin, async (req, res) => {
  try {
    const flags = await getFeatureFlags();
    res.json({ ok: true, flags });
  } catch (error) {
    console.error("Get feature flags error:", error);
    res.status(500).json({
      ok: false,
      message: "Failed to load feature flags",
      error: error.message,
    });
  }
});

app.get(
  "/api/admin/feature-flags",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const flags = await getFeatureFlags();
      const withMeta = Object.entries(FEATURE_FLAG_DEFAULTS).map(
        ([key, def]) => ({
          key,
          enabled: flags[key],
          description: def.description,
        }),
      );
      res.json({ ok: true, flags: withMeta });
    } catch (error) {
      console.error("Get admin feature flags error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to load feature flags",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/admin/feature-flags/:key",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { key } = req.params;
      const enabled = Boolean(req.body.enabled);

      if (!FEATURE_FLAG_DEFAULTS[key]) {
        return res.status(404).json({
          ok: false,
          message: "Unknown feature flag",
        });
      }

      await pool.query(
        `
        INSERT INTO feature_flags (key, enabled, description)
        VALUES ($1, $2, $3)
        ON CONFLICT (key) DO UPDATE
        SET enabled = EXCLUDED.enabled, updated_at = NOW()
        `,
        [key, enabled, FEATURE_FLAG_DEFAULTS[key].description],
      );

      res.json({ ok: true, key, enabled });
    } catch (error) {
      console.error("Update feature flag error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to update feature flag",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// INTEGRATION HEALTH — live checks, not just static config display
// ══════════════════════════════════════════
async function getIntegrationHealthSnapshot() {
  const results = {};

  // SRS
  try {
    const started = Date.now();
    const srsRes = await fetch(`${SRS_API_URL}/api/v1/streams/?count=1000`, {
      signal: AbortSignal.timeout(5000),
    });
    results.srs = {
      ok: srsRes.ok,
      status: srsRes.ok ? "Online" : `HTTP ${srsRes.status}`,
      latency_ms: Date.now() - started,
    };
  } catch (err) {
    results.srs = { ok: false, status: err.message, latency_ms: null };
  }

  // Bunny Storage
  if (!BUNNY_STORAGE_API_KEY || !BUNNY_STORAGE_HOSTNAME) {
    results.bunny = { ok: false, status: "Not configured", latency_ms: null };
  } else {
    try {
      const started = Date.now();
      const bunnyRes = await fetch(
        `https://${BUNNY_STORAGE_HOSTNAME}/${BUNNY_STORAGE_ZONE}/`,
        {
          method: "GET",
          headers: { AccessKey: BUNNY_STORAGE_API_KEY },
          signal: AbortSignal.timeout(5000),
        },
      );
      // Bunny returns 200/401/404 depending on zone contents — any
      // response (not a network failure) means the credentials and
      // hostname are at least reachable.
      results.bunny = {
        ok: bunnyRes.status !== 401 && bunnyRes.status !== 403,
        status:
          bunnyRes.status === 401 || bunnyRes.status === 403
            ? "Auth failed — check API key"
            : "Online",
        latency_ms: Date.now() - started,
      };
    } catch (err) {
      results.bunny = { ok: false, status: err.message, latency_ms: null };
    }
  }

  // WHMCS
  if (!whmcs.isWhmcsConfigured()) {
    results.whmcs = {
      ok: false,
      status: "Not configured",
      latency_ms: null,
    };
  } else {
    try {
      const started = Date.now();
      await whmcs.callWhmcsApi("GetOrders", { limitnum: 1 });
      results.whmcs = {
        ok: true,
        status: "Online",
        latency_ms: Date.now() - started,
      };
    } catch (err) {
      results.whmcs = { ok: false, status: err.message, latency_ms: null };
    }
  }

  // Database (if we got this far, pool is working, but confirm with a
  // trivial query so this stays consistent with the others)
  try {
    const started = Date.now();
    await pool.query("SELECT 1");
    results.database = {
      ok: true,
      status: "Online",
      latency_ms: Date.now() - started,
    };
  } catch (err) {
    results.database = { ok: false, status: err.message, latency_ms: null };
  }

  return results;
}

app.get(
  "/api/admin/integration-health",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    const results = await getIntegrationHealthSnapshot();
    res.json({ ok: true, integrations: results });
  },
);

// Org-scoped: an org's own admins see their own plan-limit alerts
// (bitrate warnings/kicks, and any future plan-enforcement notices) on
// their dashboard.
app.get(
  "/api/organization/alerts",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT * FROM plan_alerts
        WHERE organization_id = $1 AND acknowledged = FALSE
        ORDER BY created_at DESC
        LIMIT 20
        `,
        [req.organization.id],
      );

      res.json({ ok: true, alerts: result.rows });
    } catch (error) {
      console.error("Get organization alerts error:", error);
      res.status(500).json({ ok: false, message: "Failed to load alerts" });
    }
  },
);

app.post(
  "/api/organization/alerts/:id/acknowledge",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      await pool.query(
        `
        UPDATE plan_alerts
        SET acknowledged = TRUE, acknowledged_at = NOW()
        WHERE id = $1 AND organization_id = $2
        `,
        [req.params.id, req.organization.id],
      );

      res.json({ ok: true });
    } catch (error) {
      console.error("Acknowledge alert error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to acknowledge alert" });
    }
  },
);

// Platform-wide: super_admin sees recent alerts across every organization,
// for the Super Admin Dashboard.
app.get(
  "/api/admin/plan-alerts",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT pa.*, o.name AS organization_name
        FROM plan_alerts pa
        JOIN organizations o ON o.id = pa.organization_id
        ORDER BY pa.created_at DESC
        LIMIT 50
        `,
      );

      res.json({ ok: true, alerts: result.rows });
    } catch (error) {
      console.error("Get admin plan alerts error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to load plan alerts" });
    }
  },
);

// Storage overage report for billing — per-org peak overage within a date
// range, for whoever's cutting invoices to reference when billing for
// storage used past an org's plan limit. This is deliberately a report,
// not an automated charge: no WHMCS write happens here, since usage-based
// billing wasn't set up as part of the storage policy (warn + allow
// overage + bill manually later). `days` defaults to 30 (a billing-cycle
// window); peak (not sum) overage per org is reported, since overage_bytes
// on each alert row already reflects usage AT THAT MOMENT, not a delta —
// summing them would double-count the same overage across multiple
// cooldown-spaced alerts.
app.get(
  "/api/admin/storage-overage-report",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const days = Math.max(1, Number(req.query.days) || 30);

      const result = await pool.query(
        `
        SELECT
          pa.organization_id,
          o.name AS organization_name,
          MAX(pa.overage_bytes) AS peak_overage_bytes,
          COUNT(*) AS alert_count,
          MIN(pa.created_at) AS first_alert_at,
          MAX(pa.created_at) AS last_alert_at,
          BOOL_OR(pa.email_sent) AS was_notified
        FROM plan_alerts pa
        JOIN organizations o ON o.id = pa.organization_id
        WHERE pa.alert_type = 'storage_quota_warning'
          AND pa.created_at > NOW() - ($1::text || ' days')::interval
        GROUP BY pa.organization_id, o.name
        ORDER BY peak_overage_bytes DESC
        `,
        [days],
      );

      res.json({
        ok: true,
        days,
        organizations: result.rows.map((row) => ({
          organization_id: row.organization_id,
          organization_name: row.organization_name,
          peak_overage_gb: Number(
            (Number(row.peak_overage_bytes || 0) / 1024 ** 3).toFixed(2),
          ),
          alert_count: Number(row.alert_count),
          first_alert_at: row.first_alert_at,
          last_alert_at: row.last_alert_at,
          was_notified: row.was_notified,
        })),
      });
    } catch (error) {
      console.error("Storage overage report error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to load storage overage report" });
    }
  },
);

app.get(
  "/api/admins",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT id, name, email, role, created_at
        FROM admins
        ORDER BY created_at DESC
        `,
      );

      res.json({
        ok: true,
        admins: result.rows,
      });
    } catch (error) {
      console.error("Get admins error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to fetch admins",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/admins",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { name, email, password, role } = req.body;
      const normalizedRole = normalizeAdminRole(role);

      if (!name || !email || !password) {
        return res.status(400).json({
          ok: false,
          message: "Name, email, and password are required",
        });
      }

      if (!normalizedRole) {
        return res.status(400).json({
          ok: false,
          message: "Invalid role selected",
        });
      }

      const passwordHash = await bcrypt.hash(password, 10);

      const result = await pool.query(
        `
        INSERT INTO admins (name, email, password_hash, role)
        VALUES ($1, $2, $3, $4)
        RETURNING id, name, email, role, created_at
        `,
        [name.trim(), email.trim().toLowerCase(), passwordHash, normalizedRole],
      );

      res.json({
        ok: true,
        admin: result.rows[0],
      });
    } catch (error) {
      console.error("Create admin error:", error);

      if (error.code === "23505") {
        return res.status(409).json({
          ok: false,
          message: "An admin with this email already exists",
        });
      }

      res.status(500).json({
        ok: false,
        message: "Failed to create admin",
        error: error.message,
      });
    }
  },
);

app.put("/api/admins/me/profile", authenticateAdmin, async (req, res) => {
  try {
    const { name, email, password } = req.body;
    const adminId = req.admin.id;

    if (!name || !email) {
      return res.status(400).json({
        ok: false,
        message: "Name and email are required",
      });
    }

    let result;

    if (password) {
      if (password.length < 6) {
        return res.status(400).json({
          ok: false,
          message: "Password must be at least 6 characters",
        });
      }

      const passwordHash = await bcrypt.hash(password, 10);

      result = await pool.query(
        `
          UPDATE admins
          SET name = $1,
              email = $2,
              password_hash = $3
          WHERE id = $4
          RETURNING id, name, email, role, created_at
          `,
        [name.trim(), email.trim().toLowerCase(), passwordHash, adminId],
      );
    } else {
      result = await pool.query(
        `
          UPDATE admins
          SET name = $1,
              email = $2
          WHERE id = $3
          RETURNING id, name, email, role, created_at
          `,
        [name.trim(), email.trim().toLowerCase(), adminId],
      );
    }

    res.json({
      ok: true,
      admin: result.rows[0],
    });
  } catch (error) {
    console.error("Self-update profile error:", error);

    if (error.code === "23505") {
      return res.status(409).json({
        ok: false,
        message: "An admin with this email already exists",
      });
    }

    res.status(500).json({
      ok: false,
      message: "Failed to update profile",
      error: error.message,
    });
  }
});

// ══════════════════════════════════════════
// NOTIFICATION PREFERENCES
// Self-scoped — every admin manages their own. NOTE: this stores the
// preference only. There is no email-sending integration wired up yet
// (no SMTP/SendGrid/etc. configured on this server), so toggling these
// on does not currently trigger any emails — it just records intent
// for when that integration is added.
// ══════════════════════════════════════════
app.get(
  "/api/admins/me/notification-preferences",
  authenticateAdmin,
  async (req, res) => {
    try {
      const result = await pool.query(
        `SELECT * FROM notification_preferences WHERE admin_id = $1`,
        [req.admin.id],
      );

      const prefs = result.rows[0] || {
        stream_live: true,
        chat_needs_moderation: false,
        recording_processed: false,
      };

      res.json({ ok: true, preferences: prefs });
    } catch (error) {
      console.error("Get notification preferences error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to load notification preferences",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/admins/me/notification-preferences",
  authenticateAdmin,
  async (req, res) => {
    try {
      const streamLive = Boolean(req.body.stream_live);
      const chatNeedsModeration = Boolean(req.body.chat_needs_moderation);
      const recordingProcessed = Boolean(req.body.recording_processed);

      const result = await pool.query(
        `
        INSERT INTO notification_preferences
          (admin_id, stream_live, chat_needs_moderation, recording_processed)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (admin_id) DO UPDATE
        SET stream_live = EXCLUDED.stream_live,
            chat_needs_moderation = EXCLUDED.chat_needs_moderation,
            recording_processed = EXCLUDED.recording_processed,
            updated_at = NOW()
        RETURNING *
        `,
        [req.admin.id, streamLive, chatNeedsModeration, recordingProcessed],
      );

      res.json({ ok: true, preferences: result.rows[0] });
    } catch (error) {
      console.error("Update notification preferences error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to update notification preferences",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/admins/:id",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { id } = req.params;
      const { name, email, password, role } = req.body;
      const normalizedRole = normalizeAdminRole(role);

      if (!name || !email) {
        return res.status(400).json({
          ok: false,
          message: "Name and email are required",
        });
      }

      if (!normalizedRole) {
        return res.status(400).json({
          ok: false,
          message: "Invalid role selected",
        });
      }

      const existingResult = await pool.query(
        `
        SELECT id, role
        FROM admins
        WHERE id = $1
        `,
        [id],
      );

      const existingAdmin = existingResult.rows[0];

      if (!existingAdmin) {
        return res.status(404).json({
          ok: false,
          message: "Admin not found",
        });
      }

      if (
        existingAdmin.role === "super_admin" &&
        normalizedRole !== "super_admin"
      ) {
        const superAdminCount = await getSuperAdminCount();

        if (superAdminCount <= 1) {
          return res.status(400).json({
            ok: false,
            message: "You must keep at least one super admin account",
          });
        }
      }

      let result;

      if (password) {
        const passwordHash = await bcrypt.hash(password, 10);

        result = await pool.query(
          `
          UPDATE admins
          SET name = $1,
              email = $2,
              password_hash = $3,
              role = $4
          WHERE id = $5
          RETURNING id, name, email, role, created_at
          `,
          [
            name.trim(),
            email.trim().toLowerCase(),
            passwordHash,
            normalizedRole,
            id,
          ],
        );
      } else {
        result = await pool.query(
          `
          UPDATE admins
          SET name = $1,
              email = $2,
              role = $3
          WHERE id = $4
          RETURNING id, name, email, role, created_at
          `,
          [name.trim(), email.trim().toLowerCase(), normalizedRole, id],
        );
      }

      res.json({
        ok: true,
        admin: result.rows[0],
      });
    } catch (error) {
      console.error("Update admin error:", error);

      if (error.code === "23505") {
        return res.status(409).json({
          ok: false,
          message: "An admin with this email already exists",
        });
      }

      res.status(500).json({
        ok: false,
        message: "Failed to update admin",
        error: error.message,
      });
    }
  },
);

app.delete(
  "/api/admins/:id",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { id } = req.params;

      if (Number(id) === Number(req.admin.id)) {
        return res.status(400).json({
          ok: false,
          message: "You cannot delete your own account while logged in",
        });
      }

      const existingResult = await pool.query(
        `
        SELECT id, role
        FROM admins
        WHERE id = $1
        `,
        [id],
      );

      const existingAdmin = existingResult.rows[0];

      if (!existingAdmin) {
        return res.status(404).json({
          ok: false,
          message: "Admin not found",
        });
      }

      if (existingAdmin.role === "super_admin") {
        const superAdminCount = await getSuperAdminCount();

        if (superAdminCount <= 1) {
          return res.status(400).json({
            ok: false,
            message: "You must keep at least one super admin account",
          });
        }
      }

      await pool.query(
        `
        DELETE FROM admins
        WHERE id = $1
        `,
        [id],
      );

      res.json({
        ok: true,
        message: "Admin deleted successfully",
      });
    } catch (error) {
      console.error("Delete admin error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to delete admin",
        error: error.message,
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| SCHEDULED STREAMS
|--------------------------------------------------------------------------
*/

const ensureScheduledStreamsTable = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS scheduled_streams (
      id SERIAL PRIMARY KEY,
      channel_id INTEGER NULL,
      title VARCHAR(255) NOT NULL,
      stream_key VARCHAR(255) NOT NULL,
      description TEXT,
      scheduled_start TIMESTAMPTZ NOT NULL,
      scheduled_end TIMESTAMPTZ NULL,
      timezone VARCHAR(100) DEFAULT 'America/Los_Angeles',
      status VARCHAR(40) DEFAULT 'scheduled',
      created_by INTEGER NULL,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  // Phase 3.1 — durable scheduler state. These columns make automation
  // idempotent across PM2/backend restarts and keep execution results visible.
  await pool.query(`
    ALTER TABLE scheduled_streams
      ADD COLUMN IF NOT EXISTS automation_enabled BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS automation_start_targets BOOLEAN DEFAULT TRUE,
      ADD COLUMN IF NOT EXISTS automation_stop_targets BOOLEAN DEFAULT TRUE,
      ADD COLUMN IF NOT EXISTS automation_started_at TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS automation_ended_at TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS automation_last_checked_at TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS automation_last_error TEXT,
      ADD COLUMN IF NOT EXISTS automation_attempts INTEGER DEFAULT 0
  `);
};

// Convert a browser datetime-local value in an explicit IANA timezone to a
// real UTC Date. scheduled_streams stores TIMESTAMPTZ, so the scheduler must
// not depend on the backend host/database timezone.
const parseScheduledDateTime = (value, timeZone = "America/Los_Angeles") => {
  if (!value) return null;

  const text = String(value).trim();

  // Already contains an explicit zone/offset — trust it.
  if (/[zZ]$|[+-]\d{2}:\d{2}$/.test(text)) {
    const direct = new Date(text);
    if (Number.isNaN(direct.getTime())) {
      throw new Error(`Invalid scheduled date/time: ${text}`);
    }
    return direct;
  }

  const match = text.match(
    /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?$/,
  );
  if (!match) {
    throw new Error(`Invalid scheduled date/time: ${text}`);
  }

  const [, y, mo, d, h, mi, s = "00"] = match;
  const parts = {
    year: Number(y),
    month: Number(mo),
    day: Number(d),
    hour: Number(h),
    minute: Number(mi),
    second: Number(s),
  };

  // Validate the IANA timezone before doing conversion.
  let formatter;
  try {
    formatter = new Intl.DateTimeFormat("en-US", {
      timeZone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23",
    });
  } catch {
    throw new Error(`Invalid timezone: ${timeZone}`);
  }

  const desiredUtcLike = Date.UTC(
    parts.year,
    parts.month - 1,
    parts.day,
    parts.hour,
    parts.minute,
    parts.second,
  );

  let candidate = desiredUtcLike;

  // Two passes are enough to resolve the zone offset for normal dates and
  // accommodate DST offset changes around the candidate.
  for (let pass = 0; pass < 2; pass += 1) {
    const formattedParts = formatter.formatToParts(new Date(candidate));
    const map = Object.fromEntries(
      formattedParts
        .filter((item) => item.type !== "literal")
        .map((item) => [item.type, item.value]),
    );

    const representedUtcLike = Date.UTC(
      Number(map.year),
      Number(map.month) - 1,
      Number(map.day),
      Number(map.hour),
      Number(map.minute),
      Number(map.second),
    );

    candidate += desiredUtcLike - representedUtcLike;
  }

  const result = new Date(candidate);
  if (Number.isNaN(result.getTime())) {
    throw new Error(`Invalid scheduled date/time: ${text}`);
  }
  return result;
};

const getPublicWatchBranding = async (organizationId) => {
  if (!organizationId) {
    return {
      organization: null,
      settings: null,
      branding: {
        name: "NLM Streaming",
        title: "NLM Streaming",
        logo_url: null,
        primary_color: "#0d6efd",
        secondary_color: "#fd9d00",
        donation_url: null,
        custom_css: null,
      },
    };
  }

  const result = await pool.query(
    `
    SELECT
      o.id,
      o.name,
      o.slug,
      o.logo_url AS organization_logo_url,
      o.primary_color AS organization_primary_color,
      o.custom_domain,
      os.watch_page_title,
      os.logo_url AS settings_logo_url,
      os.primary_color AS settings_primary_color,
      os.secondary_color,
      os.donation_url,
      os.custom_css
    FROM organizations o
    LEFT JOIN organization_settings os ON os.organization_id = o.id
    WHERE o.id = $1
      AND o.is_active = TRUE
    LIMIT 1
    `,
    [organizationId],
  );

  const row = result.rows[0];

  if (!row) {
    return {
      organization: null,
      settings: null,
      branding: {
        name: "NLM Streaming",
        title: "NLM Streaming",
        logo_url: null,
        primary_color: "#0d6efd",
        secondary_color: "#fd9d00",
        donation_url: null,
        custom_css: null,
      },
    };
  }

  const logoUrl = row.settings_logo_url || row.organization_logo_url || null;
  const primaryColor =
    row.settings_primary_color || row.organization_primary_color || "#0d6efd";
  const secondaryColor = row.secondary_color || "#fd9d00";
  const title = row.watch_page_title || row.name || "NLM Streaming";

  return {
    organization: {
      id: row.id,
      name: row.name,
      slug: row.slug,
      custom_domain: row.custom_domain,
    },
    settings: {
      watch_page_title: row.watch_page_title,
      logo_url: logoUrl,
      primary_color: primaryColor,
      secondary_color: secondaryColor,
      donation_url: row.donation_url,
      custom_css: row.custom_css,
    },
    branding: {
      name: row.name,
      title,
      logo_url: logoUrl,
      primary_color: primaryColor,
      secondary_color: secondaryColor,
      donation_url: row.donation_url,
      custom_css: row.custom_css,
    },
  };
};

/*
|--------------------------------------------------------------------------
| VIEWER ANALYTICS
|--------------------------------------------------------------------------
*/

const ensureViewerAnalyticsTables = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS viewer_sessions (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
      stream_key VARCHAR(255) NOT NULL,
      viewer_id VARCHAR(255) NOT NULL,
      session_token VARCHAR(255) UNIQUE NOT NULL,
      ip_address VARCHAR(100),
      user_agent TEXT,
      referrer TEXT,
      started_at TIMESTAMPTZ DEFAULT NOW(),
      last_seen_at TIMESTAMPTZ DEFAULT NOW(),
      ended_at TIMESTAMPTZ,
      duration_seconds INTEGER DEFAULT 0,
      device_type VARCHAR(80),
      browser_name VARCHAR(120),
      os_name VARCHAR(120),
      country_code VARCHAR(10),
      country_name VARCHAR(120),
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE viewer_sessions
    ADD COLUMN IF NOT EXISTS device_type VARCHAR(80),
    ADD COLUMN IF NOT EXISTS browser_name VARCHAR(120),
    ADD COLUMN IF NOT EXISTS os_name VARCHAR(120),
    ADD COLUMN IF NOT EXISTS country_code VARCHAR(10),
    ADD COLUMN IF NOT EXISTS country_name VARCHAR(120)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_viewer_sessions_stream_key
    ON viewer_sessions (stream_key)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_viewer_sessions_organization_id
    ON viewer_sessions (organization_id)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_viewer_sessions_last_seen_at
    ON viewer_sessions (last_seen_at)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_viewer_sessions_tab_lookup
    ON viewer_sessions (organization_id, stream_key, viewer_id, last_seen_at DESC)
  `);
};

const ensureReplayAnalyticsTables = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS replay_sessions (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
      recording_id INTEGER REFERENCES recordings(id) ON DELETE CASCADE,
      public_slug VARCHAR(255) NOT NULL,
      viewer_id VARCHAR(255) NOT NULL,
      session_token VARCHAR(255) UNIQUE NOT NULL,
      ip_address VARCHAR(100),
      user_agent TEXT,
      referrer TEXT,
      started_at TIMESTAMPTZ DEFAULT NOW(),
      last_seen_at TIMESTAMPTZ DEFAULT NOW(),
      ended_at TIMESTAMPTZ,
      current_time_seconds INTEGER DEFAULT 0,
      max_position_seconds INTEGER DEFAULT 0,
      watched_seconds INTEGER DEFAULT 0,
      completed BOOLEAN DEFAULT FALSE,
      device_type VARCHAR(80),
      browser_name VARCHAR(120),
      os_name VARCHAR(120),
      country_code VARCHAR(10),
      country_name VARCHAR(120),
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE replay_sessions
    ADD COLUMN IF NOT EXISTS device_type VARCHAR(80),
    ADD COLUMN IF NOT EXISTS browser_name VARCHAR(120),
    ADD COLUMN IF NOT EXISTS os_name VARCHAR(120),
    ADD COLUMN IF NOT EXISTS country_code VARCHAR(10),
    ADD COLUMN IF NOT EXISTS country_name VARCHAR(120),
    ADD COLUMN IF NOT EXISTS last_event_type VARCHAR(80),
    ADD COLUMN IF NOT EXISTS last_playback_rate NUMERIC DEFAULT 1,
    ADD COLUMN IF NOT EXISTS heartbeat_count INTEGER DEFAULT 0
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_replay_sessions_recording_id
    ON replay_sessions (recording_id)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_replay_sessions_organization_id
    ON replay_sessions (organization_id)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_replay_sessions_public_slug
    ON replay_sessions (public_slug)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_replay_sessions_started_at
    ON replay_sessions (started_at)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_replay_sessions_viewer_progress
    ON replay_sessions (viewer_id, recording_id, last_seen_at DESC)
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_replay_sessions_continue_lookup
    ON replay_sessions (viewer_id, last_seen_at DESC)
  `);
};

const makeSessionToken = () => {
  return `${Date.now()}-${Math.random().toString(36).slice(2)}-${Math.random()
    .toString(36)
    .slice(2)}`;
};

const getRequestIpAddress = (req) => {
  return (
    req.headers["cf-connecting-ip"] ||
    req.headers["x-real-ip"] ||
    req.headers["x-forwarded-for"]?.split(",")?.[0]?.trim() ||
    req.socket?.remoteAddress ||
    null
  );
};

const getCountryNameFromCode = (countryCode) => {
  const code = String(countryCode || "")
    .trim()
    .toUpperCase();

  const countries = {
    PH: "Philippines",
    US: "United States",
    CA: "Canada",
    GB: "United Kingdom",
    AU: "Australia",
    NZ: "New Zealand",
    SG: "Singapore",
    AE: "United Arab Emirates",
    SA: "Saudi Arabia",
    JP: "Japan",
    KR: "South Korea",
    IN: "India",
    ID: "Indonesia",
    MY: "Malaysia",
  };

  if (!code) return "Local / Unknown";
  if (["127", "::1", "LOCAL"].includes(code)) return "Local / Unknown";
  return countries[code] || code;
};

const getRequestCountryCode = (req, ipAddress = "") => {
  const headerCountry =
    req.headers["cf-ipcountry"] ||
    req.headers["x-vercel-ip-country"] ||
    req.headers["x-country-code"] ||
    req.headers["cloudfront-viewer-country"];

  if (headerCountry) return String(headerCountry).trim().toUpperCase();

  const ip = String(ipAddress || "").toLowerCase();
  if (
    !ip ||
    ip.includes("127.0.0.1") ||
    ip.includes("::1") ||
    ip.includes("localhost")
  ) {
    return "LOCAL";
  }

  return "UNKNOWN";
};

const getDeviceInfoFromUserAgent = (userAgent = "") => {
  const ua = String(userAgent || "");

  if (UAParser && ua) {
    try {
      const parser = new UAParser(ua);
      const parsed = parser.getResult();
      const deviceTypeRaw = parsed?.device?.type || "";
      const browserName = parsed?.browser?.name || "Unknown";
      const browserVersion = parsed?.browser?.major || "";
      const osName = parsed?.os?.name || "Unknown";
      const osVersion = parsed?.os?.version || "";

      let deviceType = "Desktop";
      if (deviceTypeRaw === "mobile") deviceType = "Mobile";
      else if (deviceTypeRaw === "tablet") deviceType = "Tablet";
      else if (deviceTypeRaw === "smarttv") deviceType = "Smart TV";
      else if (deviceTypeRaw === "console") deviceType = "Console";
      else if (deviceTypeRaw === "wearable") deviceType = "Wearable";
      else if (/bot|crawler|spider|preview/i.test(ua))
        deviceType = "Bot / Preview";

      return {
        deviceType,
        browserName: browserVersion
          ? `${browserName} ${browserVersion}`
          : browserName,
        osName: osVersion ? `${osName} ${osVersion}` : osName,
      };
    } catch {
      // Fallback below.
    }
  }

  const lower = ua.toLowerCase();

  let deviceType = "Desktop";
  if (/ipad|tablet|kindle|silk|playbook/i.test(ua)) deviceType = "Tablet";
  else if (/mobi|iphone|android.*mobile|windows phone/i.test(ua))
    deviceType = "Mobile";
  else if (/smart-tv|smarttv|appletv|roku|crkey|hbbtv/i.test(ua))
    deviceType = "Smart TV";
  else if (/bot|crawler|spider|preview/i.test(ua)) deviceType = "Bot / Preview";
  else if (!ua) deviceType = "Unknown";

  let browserName = "Unknown";
  if (lower.includes("edg/")) browserName = "Edge";
  else if (lower.includes("opr/") || lower.includes("opera"))
    browserName = "Opera";
  else if (lower.includes("samsungbrowser")) browserName = "Samsung Internet";
  else if (lower.includes("chrome/") && !lower.includes("chromium"))
    browserName = "Chrome";
  else if (lower.includes("safari/") && !lower.includes("chrome/"))
    browserName = "Safari";
  else if (lower.includes("firefox/")) browserName = "Firefox";

  let osName = "Unknown";
  if (lower.includes("windows")) osName = "Windows";
  else if (lower.includes("android")) osName = "Android";
  else if (/iphone|ipad|ipod/i.test(ua)) osName = "iOS / iPadOS";
  else if (lower.includes("mac os") || lower.includes("macintosh"))
    osName = "macOS";
  else if (lower.includes("linux")) osName = "Linux";

  return { deviceType, browserName, osName };
};

const getViewerMetricsForStream = async (streamKey, organizationId = null) => {
  const params = organizationId ? [streamKey, organizationId] : [streamKey];

  const activeWhere = organizationId
    ? `
      stream_key = $1
      AND organization_id = $2
      AND ended_at IS NULL
      AND last_seen_at >= NOW() - INTERVAL '45 seconds'
    `
    : `
      stream_key = $1
      AND ended_at IS NULL
      AND last_seen_at >= NOW() - INTERVAL '45 seconds'
    `;

  const totalWhere = organizationId
    ? `stream_key = $1 AND organization_id = $2`
    : `stream_key = $1`;

  const [activeResult, totalResult, peakResult] = await Promise.all([
    pool.query(
      `
      SELECT COUNT(*)::int AS count
      FROM viewer_sessions
      WHERE ${activeWhere}
      `,
      params,
    ),
    pool.query(
      `
      SELECT COUNT(*)::int AS total_sessions,
             COUNT(DISTINCT viewer_id)::int AS unique_viewers,
             COALESCE(SUM(duration_seconds), 0)::int AS total_watch_seconds
      FROM viewer_sessions
      WHERE ${totalWhere}
      `,
      params,
    ),
    pool.query(
      `
      SELECT COALESCE(MAX(active_viewers), 0)::int AS peak_viewers
      FROM (
        SELECT
          DATE_TRUNC('minute', last_seen_at) AS minute_bucket,
          COUNT(*)::int AS active_viewers
        FROM viewer_sessions
        WHERE ${totalWhere}
        GROUP BY minute_bucket
      ) minute_peaks
      `,
      params,
    ),
  ]);

  return {
    active_viewers: activeResult.rows[0]?.count || 0,
    total_sessions: totalResult.rows[0]?.total_sessions || 0,
    unique_viewers: totalResult.rows[0]?.unique_viewers || 0,
    total_watch_seconds: totalResult.rows[0]?.total_watch_seconds || 0,
    peak_viewers: peakResult.rows[0]?.peak_viewers || 0,
  };
};

const closeStaleViewerSessions = async () => {
  await pool.query(`
    UPDATE viewer_sessions
    SET ended_at = last_seen_at,
        duration_seconds = GREATEST(
          duration_seconds,
          EXTRACT(EPOCH FROM (last_seen_at - started_at))::int
        )
    WHERE ended_at IS NULL
      AND last_seen_at < NOW() - INTERVAL '2 minutes'
  `);
};

app.post(
  "/api/public/viewers/start",
  publicEngagementLimiter,
  async (req, res) => {
    try {
      const streamKey = cleanOrgText(req.body.stream_key, 255);
      const viewerId =
        cleanOrgText(req.body.viewer_id, 255) || makeSessionToken();

      if (!streamKey) {
        return res.status(400).json({
          ok: false,
          message: "Stream key is required",
        });
      }

      await closeStaleViewerSessions();

      const organizationId = await getOrganizationIdForStreamKey(streamKey);
      const userAgent = req.headers["user-agent"] || null;
      const referrer = req.headers.referer || req.headers.referrer || null;
      const ipAddress = getRequestIpAddress(req);
      const deviceInfo = getDeviceInfoFromUserAgent(userAgent);
      const countryCode = getRequestCountryCode(req, ipAddress);
      const countryName = getCountryNameFromCode(countryCode);

      /*
       * Reuse only a currently-active browser-tab session.
       * Do not revive old ended/inactive rows because that can inflate watch time
       * after a stream stops, a test reset runs, or a viewer returns much later.
       */
      const existingSession = await pool.query(
        `
      SELECT *
      FROM viewer_sessions
      WHERE stream_key = $1
        AND viewer_id = $2
        AND organization_id = $3
        AND ended_at IS NULL
        AND last_seen_at >= NOW() - INTERVAL '2 minutes'
      ORDER BY last_seen_at DESC
      LIMIT 1
      `,
        [streamKey, viewerId, organizationId],
      );

      let session = existingSession.rows[0];

      if (session) {
        const refreshedSession = await pool.query(
          `
        UPDATE viewer_sessions
        SET last_seen_at = NOW(),
            ended_at = NULL,
            duration_seconds = EXTRACT(EPOCH FROM (NOW() - started_at))::int,
            ip_address = COALESCE($2, ip_address),
            user_agent = COALESCE($3, user_agent),
            referrer = COALESCE($4, referrer),
            device_type = COALESCE($5, device_type),
            browser_name = COALESCE($6, browser_name),
            os_name = COALESCE($7, os_name),
            country_code = COALESCE($8, country_code),
            country_name = COALESCE($9, country_name)
        WHERE id = $1
        RETURNING *
        `,
          [
            session.id,
            ipAddress,
            userAgent,
            referrer,
            deviceInfo.deviceType,
            deviceInfo.browserName,
            deviceInfo.osName,
            countryCode,
            countryName,
          ],
        );

        session = refreshedSession.rows[0];
      } else {
        const sessionToken = makeSessionToken();

        const result = await pool.query(
          `
        INSERT INTO viewer_sessions (
          organization_id,
          stream_key,
          viewer_id,
          session_token,
          ip_address,
          user_agent,
          referrer,
          device_type,
          browser_name,
          os_name,
          country_code,
          country_name
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        RETURNING *
        `,
          [
            organizationId,
            streamKey,
            viewerId,
            sessionToken,
            ipAddress,
            userAgent,
            referrer,
            deviceInfo.deviceType,
            deviceInfo.browserName,
            deviceInfo.osName,
            countryCode,
            countryName,
          ],
        );

        session = result.rows[0];
      }

      const metrics = await getViewerMetricsForStream(
        streamKey,
        organizationId,
      );

      io.to(
        organizationScopedRoom("analytics", organizationId, streamKey),
      ).emit("analytics:viewers", {
        stream_key: streamKey,
        ...metrics,
      });

      res.json({
        ok: true,
        session: {
          id: session.id,
          session_token: session.session_token,
          viewer_id: session.viewer_id,
        },
        metrics,
      });
    } catch (error) {
      console.error("Start viewer session error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to start viewer session",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/public/viewers/heartbeat",
  statusPollLimiter,
  async (req, res) => {
    try {
      const sessionToken = cleanOrgText(req.body.session_token, 255);

      if (!sessionToken) {
        return res.status(400).json({
          ok: false,
          message: "Session token is required",
        });
      }

      const result = await pool.query(
        `
      UPDATE viewer_sessions
      SET last_seen_at = NOW(),
          duration_seconds = EXTRACT(EPOCH FROM (NOW() - started_at))::int
      WHERE session_token = $1
        AND ended_at IS NULL
      RETURNING organization_id, stream_key
      `,
        [sessionToken],
      );

      if (!result.rows[0]) {
        return res.status(404).json({
          ok: false,
          message: "Viewer session not found",
        });
      }

      const row = result.rows[0];
      const metrics = await getViewerMetricsForStream(
        row.stream_key,
        row.organization_id,
      );

      res.json({ ok: true, metrics });
    } catch (error) {
      console.error("Viewer heartbeat error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to update viewer heartbeat",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/public/viewers/end",
  publicEngagementLimiter,
  async (req, res) => {
    try {
      const sessionToken = cleanOrgText(req.body.session_token, 255);

      if (!sessionToken) {
        return res.json({ ok: true });
      }

      const result = await pool.query(
        `
      UPDATE viewer_sessions
      SET ended_at = NOW(),
          last_seen_at = NOW(),
          duration_seconds = EXTRACT(EPOCH FROM (NOW() - started_at))::int
      WHERE session_token = $1
        AND ended_at IS NULL
      RETURNING organization_id, stream_key
      `,
        [sessionToken],
      );

      if (result.rows[0]) {
        const row = result.rows[0];
        const metrics = await getViewerMetricsForStream(
          row.stream_key,
          row.organization_id,
        );

        io.to(
          organizationScopedRoom(
            "analytics",
            row.organization_id,
            row.stream_key,
          ),
        ).emit("analytics:viewers", {
          stream_key: row.stream_key,
          ...metrics,
        });
      }

      res.json({ ok: true });
    } catch (error) {
      console.error("End viewer session error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to end viewer session",
        error: error.message,
      });
    }
  },
);

const getRequestedTenantIdForAnalytics = (req) => {
  return req.headers["x-organization-id"] || req.query.organization_id || null;
};

const requireAnalyticsTenant = (req, res) => {
  if (!req.organization?.id) {
    res.status(400).json({
      ok: false,
      message: "Please select a tenant before loading analytics.",
    });
    return false;
  }

  if (
    req.admin?.role === "super_admin" &&
    !getRequestedTenantIdForAnalytics(req)
  ) {
    res.status(400).json({
      ok: false,
      message: "Please select a tenant before loading analytics.",
    });
    return false;
  }

  return true;
};

app.get(
  "/api/analytics/summary",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireActiveSubscription,
  requirePlanFeature("analytics_enabled"),
  async (req, res) => {
    try {
      if (!requireAnalyticsTenant(req, res)) return;

      await closeStaleViewerSessions();

      const days = Math.min(Math.max(Number(req.query.days || 7), 1), 90);

      const analyticsParams = [req.organization.id, days];

      const summaryResult = await pool.query(
        `
        WITH scoped_sessions AS (
          SELECT vs.*
          FROM viewer_sessions vs
          JOIN channels c
            ON c.stream_key = vs.stream_key
           AND c.organization_id = $1
          WHERE vs.organization_id = $1
            AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        )
        SELECT
          COUNT(*)::int AS total_sessions,
          COUNT(DISTINCT viewer_id)::int AS unique_viewers,
          COALESCE(SUM(duration_seconds), 0)::int AS total_watch_seconds,
          COALESCE(AVG(NULLIF(duration_seconds, 0)), 0)::int AS avg_watch_seconds
        FROM scoped_sessions
        `,
        analyticsParams,
      );

      const streamsResult = await pool.query(
        `
        WITH scoped_sessions AS (
          SELECT vs.*
          FROM viewer_sessions vs
          JOIN channels c
            ON c.stream_key = vs.stream_key
           AND c.organization_id = $1
          WHERE vs.organization_id = $1
            AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        ),
        stream_totals AS (
          SELECT
            stream_key,
            COUNT(*)::int AS total_sessions,
            COUNT(DISTINCT viewer_id)::int AS unique_viewers,
            COALESCE(SUM(duration_seconds), 0)::int AS total_watch_seconds,
            COALESCE(AVG(NULLIF(duration_seconds, 0)), 0)::int AS avg_watch_seconds,
            MAX(started_at) AS last_viewed_at
          FROM scoped_sessions
          GROUP BY stream_key
        ),
        stream_peaks AS (
          SELECT
            stream_key,
            COALESCE(MAX(active_viewers), 0)::int AS peak_viewers
          FROM (
            SELECT
              stream_key,
              DATE_TRUNC('minute', last_seen_at) AS minute_bucket,
              COUNT(*)::int AS active_viewers
            FROM scoped_sessions
            GROUP BY stream_key, minute_bucket
          ) minute_peaks
          GROUP BY stream_key
        )
        SELECT
          st.stream_key,
          st.total_sessions,
          st.unique_viewers,
          st.total_watch_seconds,
          st.avg_watch_seconds,
          st.last_viewed_at,
          COALESCE(sp.peak_viewers, 0)::int AS peak_viewers
        FROM stream_totals st
        LEFT JOIN stream_peaks sp ON sp.stream_key = st.stream_key
        ORDER BY st.total_sessions DESC, st.last_viewed_at DESC
        LIMIT 25
        `,
        analyticsParams,
      );

      const dailyResult = await pool.query(
        `
        WITH scoped_sessions AS (
          SELECT vs.*
          FROM viewer_sessions vs
          JOIN channels c
            ON c.stream_key = vs.stream_key
           AND c.organization_id = $1
          WHERE vs.organization_id = $1
            AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        )
        SELECT
          DATE_TRUNC('day', started_at)::date AS day,
          COUNT(*)::int AS total_sessions,
          COUNT(DISTINCT viewer_id)::int AS unique_viewers,
          COALESCE(SUM(duration_seconds), 0)::int AS total_watch_seconds
        FROM scoped_sessions
        GROUP BY day
        ORDER BY day ASC
        `,
        analyticsParams,
      );

      const activeResult = await pool.query(
        `
        SELECT
          vs.stream_key,
          COUNT(*)::int AS active_viewers
        FROM viewer_sessions vs
        JOIN channels c
          ON c.stream_key = vs.stream_key
         AND c.organization_id = $1
        WHERE vs.organization_id = $1
          AND vs.ended_at IS NULL
          AND vs.last_seen_at >= NOW() - INTERVAL '45 seconds'
        GROUP BY vs.stream_key
        ORDER BY active_viewers DESC
        `,
        [req.organization.id],
      );

      const timelineResult = await pool.query(
        `
        WITH scoped_sessions AS (
          SELECT vs.*
          FROM viewer_sessions vs
          JOIN channels c
            ON c.stream_key = vs.stream_key
           AND c.organization_id = $1
          WHERE vs.organization_id = $1
            AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        ),
        buckets AS (
          SELECT generate_series(
            DATE_TRUNC('hour', NOW() - ($2::text || ' days')::interval),
            DATE_TRUNC('hour', NOW()),
            INTERVAL '1 hour'
          ) AS bucket
        )
        SELECT
          b.bucket,
          COALESCE(COUNT(s.id), 0)::int AS active_viewers,
          COALESCE(COUNT(DISTINCT s.viewer_id), 0)::int AS unique_viewers
        FROM buckets b
        LEFT JOIN scoped_sessions s
          ON s.started_at <= b.bucket
         AND COALESCE(s.ended_at, s.last_seen_at, NOW()) >= b.bucket
        GROUP BY b.bucket
        ORDER BY b.bucket ASC
        `,
        analyticsParams,
      );

      const watchTrendResult = await pool.query(
        `
        WITH scoped_sessions AS (
          SELECT vs.*
          FROM viewer_sessions vs
          JOIN channels c
            ON c.stream_key = vs.stream_key
           AND c.organization_id = $1
          WHERE vs.organization_id = $1
            AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        )
        SELECT
          DATE_TRUNC('day', started_at)::date AS day,
          COALESCE(SUM(duration_seconds), 0)::int AS total_watch_seconds,
          COALESCE(AVG(NULLIF(duration_seconds, 0)), 0)::int AS avg_watch_seconds
        FROM scoped_sessions
        GROUP BY day
        ORDER BY day ASC
        `,
        analyticsParams,
      );

      const retentionResult = await pool.query(
        `
        WITH scoped_sessions AS (
          SELECT vs.*
          FROM viewer_sessions vs
          JOIN channels c
            ON c.stream_key = vs.stream_key
           AND c.organization_id = $1
          WHERE vs.organization_id = $1
            AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        )
        SELECT
          CASE
            WHEN duration_seconds < 30 THEN 'Under 30s'
            WHEN duration_seconds < 60 THEN '30s–1m'
            WHEN duration_seconds < 300 THEN '1m–5m'
            WHEN duration_seconds < 900 THEN '5m–15m'
            WHEN duration_seconds < 1800 THEN '15m–30m'
            ELSE '30m+'
          END AS bucket,
          CASE
            WHEN duration_seconds < 30 THEN 1
            WHEN duration_seconds < 60 THEN 2
            WHEN duration_seconds < 300 THEN 3
            WHEN duration_seconds < 900 THEN 4
            WHEN duration_seconds < 1800 THEN 5
            ELSE 6
          END AS sort_order,
          COUNT(*)::int AS sessions
        FROM scoped_sessions
        GROUP BY bucket, sort_order
        ORDER BY sort_order ASC
        `,
        analyticsParams,
      );

      const rawDeviceSessionResult = await pool.query(
        `
        SELECT
          COALESCE(NULLIF(vs.device_type, ''), 'Unknown') AS device_type,
          COALESCE(NULLIF(vs.browser_name, ''), 'Unknown') AS browser_name,
          COALESCE(NULLIF(vs.os_name, ''), 'Unknown') AS os_name,
          vs.user_agent,
          vs.viewer_id,
          COALESCE(vs.duration_seconds, 0)::int AS watch_seconds
        FROM viewer_sessions vs
        JOIN channels c
          ON c.stream_key = vs.stream_key
         AND c.organization_id = $1
        WHERE vs.organization_id = $1
          AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        `,
        analyticsParams,
      );

      const deviceBuckets = new Map();

      for (const row of rawDeviceSessionResult.rows) {
        const parsedInfo = getDeviceInfoFromUserAgent(row.user_agent || "");
        const hasUsableDevice =
          row.device_type &&
          row.browser_name &&
          row.os_name &&
          row.device_type !== "Unknown" &&
          row.browser_name !== "Unknown" &&
          row.os_name !== "Unknown";

        const deviceType = hasUsableDevice
          ? row.device_type
          : parsedInfo.deviceType;
        const browserName = hasUsableDevice
          ? row.browser_name
          : parsedInfo.browserName;
        const osName = hasUsableDevice ? row.os_name : parsedInfo.osName;

        const key = `${deviceType}|||${browserName}|||${osName}`;
        const existing = deviceBuckets.get(key) || {
          device_type: deviceType || "Unknown",
          browser_name: browserName || "Unknown",
          os_name: osName || "Unknown",
          sessions: 0,
          unique_viewers_set: new Set(),
          total_watch_seconds: 0,
        };

        existing.sessions += 1;
        if (row.viewer_id) existing.unique_viewers_set.add(row.viewer_id);
        existing.total_watch_seconds += Number(row.watch_seconds || 0);
        deviceBuckets.set(key, existing);
      }

      const deviceResult = {
        rows: Array.from(deviceBuckets.values())
          .map((item) => ({
            device_type: item.device_type,
            browser_name: item.browser_name,
            os_name: item.os_name,
            sessions: item.sessions,
            unique_viewers: item.unique_viewers_set.size,
            total_watch_seconds: item.total_watch_seconds,
          }))
          .sort((a, b) => {
            if (b.sessions !== a.sessions) return b.sessions - a.sessions;
            return b.total_watch_seconds - a.total_watch_seconds;
          })
          .slice(0, 12),
      };

      const rawGeographySessionResult = await pool.query(
        `
        SELECT
          COALESCE(NULLIF(vs.country_code, ''), 'UNKNOWN') AS country_code,
          COALESCE(NULLIF(vs.country_name, ''), 'Local / Unknown') AS country_name,
          vs.viewer_id,
          COALESCE(vs.duration_seconds, 0)::int AS watch_seconds
        FROM viewer_sessions vs
        JOIN channels c
          ON c.stream_key = vs.stream_key
         AND c.organization_id = $1
        WHERE vs.organization_id = $1
          AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        `,
        analyticsParams,
      );

      const geographyBuckets = new Map();

      for (const row of rawGeographySessionResult.rows) {
        const countryCode = row.country_code || "UNKNOWN";
        const countryName = row.country_name || "Local / Unknown";
        const key = `${countryCode}|||${countryName}`;

        const existing = geographyBuckets.get(key) || {
          country_code: countryCode,
          country_name: countryName,
          sessions: 0,
          unique_viewers_set: new Set(),
          total_watch_seconds: 0,
        };

        existing.sessions += 1;
        if (row.viewer_id) existing.unique_viewers_set.add(row.viewer_id);
        existing.total_watch_seconds += Number(row.watch_seconds || 0);
        geographyBuckets.set(key, existing);
      }

      const geographyResult = {
        rows: Array.from(geographyBuckets.values())
          .map((item) => ({
            country_code: item.country_code,
            country_name: item.country_name,
            sessions: item.sessions,
            unique_viewers: item.unique_viewers_set.size,
            total_watch_seconds: item.total_watch_seconds,
          }))
          .sort((a, b) => {
            if (b.sessions !== a.sessions) return b.sessions - a.sessions;
            return b.total_watch_seconds - a.total_watch_seconds;
          })
          .slice(0, 12),
      };

      res.json({
        ok: true,
        days,
        summary: summaryResult.rows[0] || {
          total_sessions: 0,
          unique_viewers: 0,
          total_watch_seconds: 0,
          avg_watch_seconds: 0,
        },
        streams: streamsResult.rows,
        daily: dailyResult.rows,
        active_streams: activeResult.rows,
        viewer_timeline: timelineResult.rows,
        watch_time_trend: watchTrendResult.rows,
        retention: retentionResult.rows,
        devices: deviceResult.rows,
        geography: geographyResult.rows,
      });
    } catch (error) {
      console.error("Analytics summary error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to load analytics summary",
        error: error.message,
      });
    }
  },
);

const escapeCsvValue = (value) => {
  if (value === null || value === undefined) return "";
  const text = String(value);
  if (/[",\n\r]/.test(text)) {
    return `"${text.replace(/"/g, '""')}"`;
  }
  return text;
};

app.get(
  "/api/analytics/export.csv",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireActiveSubscription,
  requirePlanFeature("analytics_enabled"),
  async (req, res) => {
    try {
      if (!requireAnalyticsTenant(req, res)) return;

      await closeStaleViewerSessions();

      const days = Math.min(Math.max(Number(req.query.days || 7), 1), 90);

      const result = await pool.query(
        `
        SELECT
          vs.stream_key,
          vs.viewer_id,
          vs.started_at,
          vs.last_seen_at,
          vs.ended_at,
          vs.duration_seconds,
          vs.device_type,
          vs.browser_name,
          vs.os_name,
          vs.country_code,
          vs.country_name,
          vs.ip_address,
          vs.referrer
        FROM viewer_sessions vs
        JOIN channels c
          ON c.stream_key = vs.stream_key
         AND c.organization_id = $1
        WHERE vs.organization_id = $1
          AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        ORDER BY vs.started_at DESC
        `,
        [req.organization.id, days],
      );

      const rows = [
        [
          "stream_key",
          "viewer_id",
          "started_at",
          "last_seen_at",
          "ended_at",
          "duration_seconds",
          "device_type",
          "browser_name",
          "os_name",
          "country_code",
          "country_name",
          "ip_address",
          "referrer",
        ],
        ...result.rows.map((row) => [
          row.stream_key,
          row.viewer_id,
          row.started_at ? new Date(row.started_at).toISOString() : "",
          row.last_seen_at ? new Date(row.last_seen_at).toISOString() : "",
          row.ended_at ? new Date(row.ended_at).toISOString() : "",
          row.duration_seconds || 0,
          row.device_type || "",
          row.browser_name || "",
          row.os_name || "",
          row.country_code || "",
          row.country_name || "",
          row.ip_address || "",
          row.referrer || "",
        ]),
      ];

      const csv = rows
        .map((row) => row.map(escapeCsvValue).join(","))
        .join("\n");

      res.setHeader("Content-Type", "text/csv; charset=utf-8");
      res.setHeader(
        "Content-Disposition",
        `attachment; filename="viewer-analytics-${days}d.csv"`,
      );
      res.send(csv);
    } catch (error) {
      console.error("Analytics CSV export error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to export analytics CSV",
        error: error.message,
      });
    }
  },
);

const getPublicWatchStatus = async (streamKey) => {
  let activeStream = null;
  const organizationId = await getOrganizationIdForStreamKey(streamKey);

  // Reduced-latency and ABR/transcoding plan flags — previously wired into
  // this response but found missing on a fresh audit against the actual
  // deployed server.js (WatchPage.jsx defaults both to false when the API
  // doesn't send them, so this silently disabled reduced latency and ABR
  // for every organization, not just some). Uses the same LEFT JOIN +
  // COALESCE(s.plan_key, o.subscription_plan, 'starter') pattern already
  // proven correct in getOrgMaxBitrateKbps, rather than
  // getOrganizationSubscriptionSummary's plain JOIN, since that function
  // returns null entirely for an org with no subscriptions row yet.
  let reducedLatencyEnabled = false;
  let transcodingEnabled = false;
  let rewindEnabled = false;
  if (organizationId) {
    try {
      const planFlagsResult = await pool.query(
        `
        SELECT p.reduced_latency_enabled,
               p.rewind_enabled,
               COALESCE(o.transcoding_override, p.transcoding_enabled) AS transcoding_enabled
        FROM organizations o
        LEFT JOIN subscriptions s ON s.organization_id = o.id
        JOIN plans p ON p.plan_key = COALESCE(s.plan_key, o.subscription_plan, 'starter')
        WHERE o.id = $1
        `,
        [organizationId],
      );
      reducedLatencyEnabled = Boolean(
        planFlagsResult.rows[0]?.reduced_latency_enabled,
      );
      transcodingEnabled = Boolean(
        planFlagsResult.rows[0]?.transcoding_enabled,
      );
      rewindEnabled = Boolean(planFlagsResult.rows[0]?.rewind_enabled);
      // Essential-tier orgs don't have the `transcoding_enabled` plan flag
      // set, but as of the ABR-rendition-ladder fold (2026-08-03) they DO
      // get a real single-rung rendition (see getRenditionPlanForOrg) —
      // route them through /api/abr/ same as Deluxe/Premium rather than
      // the plain /api/hls/ path, which no longer has anything special
      // publishing to it for a plan'd org.
      if (!transcodingEnabled) {
        const capKbps = await getOrgMaxBitrateKbps(organizationId);
        transcodingEnabled = Boolean(capKbps);
      }
    } catch (planErr) {
      console.error("Watch status plan flags lookup error:", planErr.message);
    }
  }

  // SRS is the authoritative source for whether a broadcast is live.
  // The database flag is bookkeeping and may become stale if an unpublish
  // webhook is delayed or missed. Keeping SRS authoritative prevents the
  // Watch Page and embed player from remaining on "Preparing stream" while
  // no raw publisher actually exists.
  let channelState = null;
  try {
    const channelResult = await pool.query(
      `SELECT id, stream_key, name, is_live, live_started_at,
              EXTRACT(EPOCH FROM (NOW() - live_started_at))::int AS uptime_seconds
       FROM channels
       WHERE stream_key = $1 AND organization_id = $2
       LIMIT 1`,
      [streamKey, organizationId],
    );
    channelState = channelResult.rows[0] || null;
  } catch (dbErr) {
    console.warn("DB watch-state lookup failed:", dbErr.message);
  }

  let srsReachable = false;
  let rawSrsStream = null;

  try {
    const response = await fetch(
      `${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`,
      { signal: AbortSignal.timeout(4000) },
    );

    if (response.ok) {
      srsReachable = true;
      const data = await response.json();
      rawSrsStream = (data.streams || []).find(
        (stream) =>
          stream.name === streamKey &&
          stream.publish?.active &&
          !isAbrRenditionStreamKey(stream.name),
      );
    }
  } catch (srsErr) {
    console.debug(
      `[WATCH-STATUS] Unable to verify SRS state for ${streamLogId(streamKey)}:`,
      srsErr.message,
    );
  }

  if (rawSrsStream) {
    const liveStartedAtMs = channelState?.live_started_at
      ? new Date(channelState.live_started_at).getTime()
      : Date.now();

    activeStream = {
      ...rawSrsStream,
      encoderGeneration: bitrateCapEncoderGeneration.get(streamKey) || 0,
      broadcastGeneration: bitrateCapGeneration.get(streamKey) || 0,
      liveStartedAtMs,
    };

    if (!channelState?.is_live) {
      pool
        .query(
          `UPDATE channels
           SET is_live = TRUE,
               live_started_at = COALESCE(live_started_at, NOW())
           WHERE stream_key = $1 AND organization_id = $2`,
          [streamKey, organizationId],
        )
        .catch((error) =>
          console.debug(
            `[WATCH-STATUS] Failed to repair live DB state for ${streamLogId(streamKey)}:`,
            error.message,
          ),
        );
    }
  } else if (srsReachable) {
    // A Pull Source failover/failback can briefly remove the canonical SRS
    // publisher even though the logical broadcast is still alive. Before
    // repairing the DB to "offline", ask the HA controller whether recovery is
    // actively expected. If it is, preserve the original broadcast identity
    // (especially live_started_at) so DVR viewers are not kicked into a brand
    // new session while Primary/Backup switches underneath them.
    let preserveForHandoff = false;

    if (channelState?.is_live && channelState?.id) {
      try {
        const handoff = await getPullSourceHandoffState(channelState.id);
        const intentionalStop = getPullSourceIntentionalStop(channelState.id);

        preserveForHandoff =
          !intentionalStop &&
          ((handoff.enabled &&
            handoff.managedSession &&
            handoff.enabledReconnectSources > 0) ||
            isStreamHandoffStabilizing(streamKey));
      } catch (handoffError) {
        console.debug(
          `[WATCH-STATUS] Could not inspect Pull Source HA state for ${streamLogId(streamKey)}:`,
          handoffError.message,
        );
      }
    }

    if (preserveForHandoff && channelState?.is_live) {
      activeStream = {
        name: channelState.stream_key,
        publish: {
          active: true,
          active_age: channelState.uptime_seconds || 0,
        },
        clients: 0,
        kbps: { recv_30s: 0 },
        source: "ha_recovery",
        recovering: true,
        encoderGeneration: bitrateCapEncoderGeneration.get(streamKey) || 0,
        broadcastGeneration: bitrateCapGeneration.get(streamKey) || 0,
        liveStartedAtMs: channelState.live_started_at
          ? new Date(channelState.live_started_at).getTime()
          : 0,
      };

      console.debug(
        `[WATCH-STATUS] Preserving live state for ${streamLogId(streamKey)}; Pull Source HA recovery is active.`,
      );
    } else if (channelState?.is_live) {
      // SRS is reachable, the canonical publisher is genuinely absent, and no
      // HA recovery is expected. This is a real/stale offline marker.
      pool
        .query(
          `UPDATE channels
           SET is_live = FALSE, live_started_at = NULL
           WHERE stream_key = $1 AND organization_id = $2`,
          [streamKey, organizationId],
        )
        .catch((error) =>
          console.debug(
            `[WATCH-STATUS] Failed to clear stale DB state for ${streamLogId(streamKey)}:`,
            error.message,
          ),
        );
    }
  } else if (channelState?.is_live) {
    // Only fall back to the DB when SRS itself could not be reached. This
    // preserves service during a brief SRS API/network hiccup without letting
    // a stale DB flag override a successful SRS "offline" result.
    activeStream = {
      name: channelState.stream_key,
      publish: {
        active: true,
        active_age: channelState.uptime_seconds || 0,
      },
      clients: 0,
      kbps: { recv_30s: 0 },
      source: "db_fallback",
      encoderGeneration: bitrateCapEncoderGeneration.get(streamKey) || 0,
      broadcastGeneration: bitrateCapGeneration.get(streamKey) || 0,
      liveStartedAtMs: channelState.live_started_at
        ? new Date(channelState.live_started_at).getTime()
        : 0,
    };
  }

  const scheduleResult = await pool.query(
    `
    SELECT *
    FROM scheduled_streams
    WHERE stream_key = $1
      AND organization_id = $2
      AND status IN ('scheduled', 'live')
      AND scheduled_start >= NOW() - INTERVAL '6 hours'
    ORDER BY scheduled_start ASC
    LIMIT 1
    `,
    [streamKey, organizationId],
  );

  const brandingData = await getPublicWatchBranding(organizationId);
  const viewerMetrics = await getViewerMetricsForStream(
    streamKey,
    organizationId,
  );

  // If this organization has its own dedicated Bunny pull zone (see the
  // per-org zone provisioning work), the watch page should route through
  // it instead of the shared platform CDN — same backend /api/hls/ proxy
  // logic either way (it's origin-agnostic), just a different front door.
  // null here means "use the shared default", which the frontend already
  // falls back to.
  // hlsBaseUrl: where HLS/ABR playback URLs are built against. Defaults to
  // the shared dedicated HLS_CDN_HOSTNAME zone (Token Authentication lives
  // here); an org with its OWN dedicated Bunny zone overrides it.
  //
  // rtcBaseUrl: WHEP (WebRTC) signaling base — deliberately NOT defaulted
  // to HLS_CDN_HOSTNAME. That zone has Token Authentication on, and WHEP's
  // POST to /rtc/v1/whep/ isn't signed (out of scope for this pass) — if
  // WhepPlayer inherited the HLS zone's hostname, its signaling requests
  // would start getting 403'd by Bunny. null here means "frontend falls
  // back to the general API host", same as hlsBaseUrl always used to.
  let hlsBaseUrl = HLS_CDN_HOSTNAME ? `https://${HLS_CDN_HOSTNAME}` : null;
  let rtcBaseUrl = null;
  try {
    const orgZoneResult = await pool.query(
      `SELECT bunny_pull_zone_hostname FROM organizations WHERE id = $1`,
      [organizationId],
    );
    const hostname = orgZoneResult.rows[0]?.bunny_pull_zone_hostname;
    if (hostname) {
      hlsBaseUrl = `https://${hostname}`;
      rtcBaseUrl = `https://${hostname}`;
    }
  } catch (zoneErr) {
    console.error("Watch status zone lookup error:", zoneErr.message);
  }

  // Signed query string for the TOP-LEVEL manifest URL the frontend builds
  // (WatchPage.jsx appends this to /api/hls/:streamKey.m3u8 or
  // /api/abr/:streamKey/master.m3u8) — everything downstream of that
  // request (nested manifests, segments) is signed by the manifest-rewrite
  // logic in the proxy routes themselves, not here.
  const hlsUrlPath = transcodingEnabled
    ? `/api/abr/${streamKey}/master.m3u8`
    : `/api/hls/${streamKey}.m3u8`;
  const hlsAuthQs = appendBunnyToken(hlsUrlPath);

  // Report readiness through the same public status object used by both the
  // React Watch Page and the standalone iframe. This keeps both surfaces from
  // requesting the ABR master while the raw source is live but renditions are
  // still initializing.
  let abrReady = !transcodingEnabled && Boolean(activeStream);
  let playbackReady = Boolean(activeStream);

  if (activeStream && transcodingEnabled && organizationId) {
    try {
      const renditionPlan = await getRenditionPlanForOrg(
        organizationId,
        streamKey,
      );
      for (const rendition of renditionPlan) {
        const upstreamUrl =
          `${SRS_INTERNAL_HLS_BASE_URL.replace(/\/$/, "")}/live/` +
          `${streamKey}_${rendition.label}.m3u8`;
        const initialized = await fetchInitializedHlsPlaylist(upstreamUrl);
        if (initialized.ok) {
          abrReady = true;
          break;
        }
      }
    } catch (readinessError) {
      console.debug(
        `[WATCH-STATUS] ABR readiness check failed for ${streamLogId(streamKey)}:`,
        readinessError.message,
      );
    }
    playbackReady = abrReady;
  }

  // Phase 5B.8b — advertise reduced-latency CMAF only when the current
  // broadcast has a live, current-generation worker that has completed
  // startup and still has a usable fMP4 presentation on disk. The CMAF
  // watchdog remains the authority for progress/stall detection; this public
  // status check deliberately does not duplicate its timeout policy.
  let cmafReady = false;
  let cmafAuthQs = "";

  if (activeStream && reducedLatencyEnabled) {
    try {
      const cmafState = activeCmafProcesses.get(streamKey);
      const currentGeneration = bitrateCapGeneration.get(streamKey);

      const workerReady = Boolean(
        cmafState &&
        cmafState.proc?.exitCode === null &&
        cmafState.readyAt &&
        cmafState.generation === currentGeneration,
      );

      if (workerReady) {
        const cmafSnapshot = getCmafReadinessSnapshot(
          getCmafOutputDir(streamKey),
        );
        cmafReady = Boolean(cmafSnapshot.ready);
      }

      if (cmafReady) {
        const cmafUrlPath = `/api/cmaf/${streamKey}/index.m3u8`;
        cmafAuthQs = appendBunnyToken(cmafUrlPath);
      }
    } catch (cmafStatusError) {
      // CMAF is an optional preferred playback path. Any readiness inspection
      // failure must fail closed to the existing TS-HLS/ABR path rather than
      // making the public Watch status endpoint fail.
      cmafReady = false;
      cmafAuthQs = "";
      console.debug(
        `[WATCH-STATUS] CMAF readiness check failed for ${streamLogId(streamKey)}:`,
        cmafStatusError.message,
      );
    }
  }

  return {
    organization_id: organizationId,
    organization: brandingData.organization,
    settings: brandingData.settings,
    branding: brandingData.branding,
    isLive: Boolean(activeStream),
    abrReady,
    playbackReady,
    stream: activeStream || null,
    schedule: scheduleResult.rows[0] || null,
    viewerMetrics,
    hlsBaseUrl,
    rtcBaseUrl,
    hlsAuthQs,
    cmafReady,
    cmafAuthQs,
    reducedLatencyEnabled,
    transcodingEnabled,
    rewindEnabled,
    rewindWindowSeconds: rewindEnabled ? HLS_DVR_WINDOW_SECONDS : 0,
  };
};

app.get("/api/public/watch/:streamKey", statusPollLimiter, async (req, res) => {
  try {
    const { streamKey } = req.params;
    const status = await getPublicWatchStatus(streamKey);
    const alias = res.locals.playbackAlias || null;

    // Phase 2 deploy safety: tokens are normally signed for the playback-ID
    // path (that is what the current client requests). A request that used a
    // legacy /watch/<stream_key> address may come from an OLDER cached
    // WatchPage bundle that builds the top-level manifest URL from the
    // address-bar key, so hlsAuthQs/cmafAuthQs are re-signed for the key path
    // in that case. The current client always uses playbackHlsAuthQs /
    // playbackCmafAuthQs together with playbackId. Tokens contain no key.
    const tokenCompat = {};
    if (alias?.swapOutbound) {
      tokenCompat.playbackHlsAuthQs = status.hlsAuthQs || "";
      tokenCompat.playbackCmafAuthQs = status.cmafAuthQs || "";
      if (res.locals.playbackAliasVia === "stream_key") {
        const signForKeyPath = (urlPath) =>
          playbackAliasStorage.exit(() => appendBunnyToken(urlPath));
        if (status.hlsAuthQs) {
          tokenCompat.hlsAuthQs = signForKeyPath(
            status.transcodingEnabled
              ? `/api/abr/${alias.streamKey}/master.m3u8`
              : `/api/hls/${alias.streamKey}.m3u8`,
          );
        }
        if (status.cmafAuthQs) {
          tokenCompat.cmafAuthQs = signForKeyPath(
            `/api/cmaf/${alias.streamKey}/index.m3u8`,
          );
        }
      }
    }

    res.json({
      ok: true,
      ...status,
      ...tokenCompat,
      // Phase 2: the client builds every playback URL from playbackId (and
      // replaces a legacy /watch/<stream_key> address with it). null when no
      // outbound alias applies, so the client keeps using its URL value.
      playbackId: alias?.swapOutbound ? alias.playbackId : null,
      channelName: alias?.channelName || null,
    });
  } catch (error) {
    console.error("Public watch status error:", error);

    res.status(500).json({
      ok: false,
      message: "Failed to load stream status",
      error: error.message,
    });
  }
});

// Phase 2: WebRTC (WHEP) playback through the backend. The browser used to POST
// its SDP offer straight to SRS (/rtc/v1/whep/?stream=<stream_key>), which put
// the ingest credential in every viewer's network log. The playback-alias
// middleware has already translated the playback ID in this path to the
// stream key; SRS is reached on its local API address only. Media still flows
// directly between the browser and SRS over UDP 8000.
app.post(
  "/api/whep/:streamKey",
  statusPollLimiter,
  express.text({ type: ["application/sdp", "text/plain"], limit: "256kb" }),
  async (req, res) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Cache-Control", "no-store");
    const alias = res.locals.playbackAlias || null;
    if (!alias) {
      return res.status(404).type("text/plain").send("Stream not found");
    }
    const offer = typeof req.body === "string" ? req.body : "";
    if (!offer.trim().startsWith("v=0")) {
      return res.status(400).type("text/plain").send("Invalid SDP offer");
    }
    try {
      const upstream = await fetch(
        `${SRS_API_URL.replace(/\/$/, "")}/rtc/v1/whep/?app=live&stream=${encodeURIComponent(alias.streamKey)}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/sdp" },
          body: offer,
          signal: AbortSignal.timeout(10000),
        },
      );
      const answer = await upstream.text();
      if (!upstream.ok || !answer.trim().startsWith("v=0")) {
        return res
          .status(upstream.status === 404 ? 404 : 502)
          .type("text/plain")
          .send("WebRTC playback unavailable");
      }
      return res.status(201).type("application/sdp").send(answer);
    } catch (error) {
      console.error(
        `[WHEP-PROXY] ${streamLogId(alias.streamKey)} failed:`,
        error.message,
      );
      return res
        .status(502)
        .type("text/plain")
        .send("WebRTC playback unavailable");
    }
  },
);

/*
|--------------------------------------------------------------------------
| IMPORT FROM WHMCS (super admin, 2026-10-26)
|--------------------------------------------------------------------------
| Connects clients who bought StreamControl in WHMCS before using the app.
| Logic and safety checks live in whmcs_link_service.js (shared with
| link-whmcs-client.js). Read-only towards WHMCS: nothing is written there.
*/
function sendWhmcsLinkError(res, error, fallbackMessage) {
  const status = Number(error?.status) || 500;
  if (status >= 500)
    console.error(`[WHMCS-LINK] ${fallbackMessage}:`, error?.message);
  return res.status(status).json({
    ok: false,
    message: status >= 500 ? fallbackMessage : error.message,
    ...(error?.serviceIds ? { service_ids: error.serviceIds } : {}),
    ...(error?.preview ? { preview: error.preview } : {}),
  });
}

app.get(
  "/api/admin/whmcs/clients",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    if (!whmcs.isWhmcsConfigured()) {
      return res
        .status(503)
        .json({ ok: false, message: "WHMCS is not configured on this server" });
    }
    try {
      const clients = await whmcsLinkService.listStreamControlClients({
        pool,
        whmcs,
      });
      res.json({ ok: true, clients });
    } catch (error) {
      sendWhmcsLinkError(res, error, "Failed to load WHMCS clients");
    }
  },
);

app.post(
  "/api/admin/whmcs/link/preview",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    if (!whmcs.isWhmcsConfigured()) {
      return res
        .status(503)
        .json({ ok: false, message: "WHMCS is not configured on this server" });
    }
    try {
      const preview = await whmcsLinkService.previewLink({
        pool,
        whmcs,
        organization: req.body?.organization_id ?? req.body?.organization,
        whmcsClientId: req.body?.whmcs_client_id,
        serviceId: req.body?.service_id || null,
      });
      res.json({ ok: true, preview });
    } catch (error) {
      sendWhmcsLinkError(res, error, "Failed to preview the WHMCS link");
    }
  },
);

app.post(
  "/api/admin/whmcs/link",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    if (!whmcs.isWhmcsConfigured()) {
      return res
        .status(503)
        .json({ ok: false, message: "WHMCS is not configured on this server" });
    }
    try {
      const { preview, after } = await whmcsLinkService.applyLink({
        pool,
        whmcs,
        organization: req.body?.organization_id ?? req.body?.organization,
        whmcsClientId: req.body?.whmcs_client_id,
        serviceId: req.body?.service_id || null,
        force: req.body?.force === true,
      });
      console.log(
        `[WHMCS-LINK] Admin ${req.admin?.id} linked org ${after.organization_id} to WHMCS client ${after.whmcs_client_id} (plan ${after.plan_key}, ${after.status})${preview.blocked ? " — FORCED past: " + preview.problems.join("; ") : ""}`,
      );
      res.json({ ok: true, preview, after });
    } catch (error) {
      sendWhmcsLinkError(res, error, "Failed to link the WHMCS client");
    }
  },
);

// Phase 2: how many viewer requests still use legacy stream-key URLs since
// this process started. Turn LEGACY_STREAM_KEY_PLAYBACK=false only once this
// stays flat.
app.get(
  "/api/admin/playback/legacy-usage",
  authenticateAdmin,
  requireRole("super_admin"),
  (req, res) => {
    res.json({
      ok: true,
      legacy_stream_key_playback_enabled: LEGACY_STREAM_KEY_PLAYBACK_ENABLED,
      since: legacyPlaybackUsage.since,
      total: legacyPlaybackUsage.total,
      by_route: Object.fromEntries(legacyPlaybackUsage.byRoute),
    });
  },
);

app.get(
  "/api/schedules",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
      SELECT ss.*, c.name AS channel_name
      FROM scheduled_streams ss
      LEFT JOIN channels c ON c.id = ss.channel_id
      WHERE ss.organization_id = $1
      ORDER BY ss.scheduled_start ASC
      `,
        [req.organization.id],
      );

      res.json({
        ok: true,
        schedules: result.rows,
      });
    } catch (error) {
      console.error("Get schedules error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to fetch scheduled streams",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/schedules",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  async (req, res) => {
    try {
      const {
        channel_id,
        title,
        stream_key,
        description,
        scheduled_start,
        scheduled_end,
        timezone,
        status,
        automation_enabled,
        automation_start_targets,
        automation_stop_targets,
      } = req.body;

      if (!title || !stream_key || !scheduled_start) {
        return res.status(400).json({
          ok: false,
          message: "Title, stream key, and scheduled start are required",
        });
      }

      const result = await pool.query(
        `
        INSERT INTO scheduled_streams (
          organization_id,
          channel_id,
          title,
          stream_key,
          description,
          scheduled_start,
          scheduled_end,
          timezone,
          status,
          created_by,
          automation_enabled,
          automation_start_targets,
          automation_stop_targets
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        RETURNING *
        `,
        [
          req.organization.id,
          channel_id || null,
          title.trim(),
          stream_key.trim(),
          description || null,
          parseScheduledDateTime(
            scheduled_start,
            timezone || "America/Los_Angeles",
          ),
          scheduled_end
            ? parseScheduledDateTime(
                scheduled_end,
                timezone || "America/Los_Angeles",
              )
            : null,
          timezone || "America/Los_Angeles",
          status || "scheduled",
          req.admin.id,
          Boolean(automation_enabled),
          automation_start_targets !== false,
          automation_stop_targets !== false,
        ],
      );

      res.json({
        ok: true,
        schedule: result.rows[0],
      });
    } catch (error) {
      console.error("Create schedule error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to create scheduled stream",
        error: error.message,
      });
    }
  },
);

app.put(
  "/api/schedules/:id",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  async (req, res) => {
    try {
      const { id } = req.params;
      const {
        channel_id,
        title,
        stream_key,
        description,
        scheduled_start,
        scheduled_end,
        timezone,
        status,
        automation_enabled,
        automation_start_targets,
        automation_stop_targets,
      } = req.body;

      if (!title || !stream_key || !scheduled_start) {
        return res.status(400).json({
          ok: false,
          message: "Title, stream key, and scheduled start are required",
        });
      }

      const result = await pool.query(
        `
        UPDATE scheduled_streams
        SET channel_id = $1,
            title = $2,
            stream_key = $3,
            description = $4,
            scheduled_start = $5,
            scheduled_end = $6,
            timezone = $7,
            status = $8,
            automation_enabled = $9,
            automation_start_targets = $10,
            automation_stop_targets = $11,
            automation_started_at = CASE
              WHEN $9 = FALSE THEN NULL
              WHEN scheduled_start IS DISTINCT FROM $5 OR status IN ('ended', 'cancelled') THEN NULL
              ELSE automation_started_at
            END,
            automation_ended_at = CASE
              WHEN $9 = FALSE THEN NULL
              WHEN scheduled_end IS DISTINCT FROM $6 OR status IN ('ended', 'cancelled') THEN NULL
              ELSE automation_ended_at
            END,
            automation_last_error = CASE
              WHEN scheduled_start IS DISTINCT FROM $5
                OR scheduled_end IS DISTINCT FROM $6
                OR $9 = FALSE
              THEN NULL
              ELSE automation_last_error
            END,
            updated_at = NOW()
        WHERE id = $12
          AND organization_id = $13
        RETURNING *
        `,
        [
          channel_id || null,
          title.trim(),
          stream_key.trim(),
          description || null,
          parseScheduledDateTime(
            scheduled_start,
            timezone || "America/Los_Angeles",
          ),
          scheduled_end
            ? parseScheduledDateTime(
                scheduled_end,
                timezone || "America/Los_Angeles",
              )
            : null,
          timezone || "America/Los_Angeles",
          status || "scheduled",
          Boolean(automation_enabled),
          automation_start_targets !== false,
          automation_stop_targets !== false,
          id,
          req.organization.id,
        ],
      );

      if (!result.rows[0]) {
        return res.status(404).json({
          ok: false,
          message: "Scheduled stream not found",
        });
      }

      res.json({
        ok: true,
        schedule: result.rows[0],
      });
    } catch (error) {
      console.error("Update schedule error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to update scheduled stream",
        error: error.message,
      });
    }
  },
);

app.delete(
  "/api/schedules/:id",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin"),
  async (req, res) => {
    try {
      const { id } = req.params;

      await pool.query(
        `
        DELETE FROM scheduled_streams
        WHERE id = $1
          AND organization_id = $2
        `,
        [id, req.organization.id],
      );

      res.json({
        ok: true,
        message: "Scheduled stream deleted successfully",
      });
    } catch (error) {
      console.error("Delete schedule error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to delete scheduled stream",
        error: error.message,
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| SRS STREAMS
|--------------------------------------------------------------------------
*/

// Phase 5D.5 — tenant-scoped durable stream health history.
// This is historical evidence only; /api/srs/streams remains authoritative for
// the current live state.
app.get(
  "/api/channels/:channelId/stream-health-history",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );

      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      const requestedLimit = Number(req.query?.limit || 100);
      const limit = Math.max(
        1,
        Math.min(200, Number.isFinite(requestedLimit) ? requestedLimit : 100),
      );
      const attentionOnly =
        String(req.query?.attention || "").toLowerCase() === "true" ||
        String(req.query?.attention || "") === "1";

      const result = await queryWithRetry(
        `SELECT id, organization_id, channel_id, broadcast_started_at,
                broadcast_generation, event_type, monitor_status, monitor_score,
                media_status, media_score, media_pending, operational_state,
                operational_severity, attention_required, reason_code,
                issue_count, critical_count, warning_count, created_at
         FROM stream_health_history
         WHERE channel_id = $1
           AND organization_id = $2
           AND ($3::boolean = false OR attention_required = true)
         ORDER BY created_at DESC, id DESC
         LIMIT $4`,
        [channel.id, req.organization.id, attentionOnly, limit],
      );

      return res.json({
        ok: true,
        channel: { id: channel.id, name: channel.name },
        count: result.rows.length,
        limit,
        attention_only: attentionOnly,
        events: result.rows,
      });
    } catch (error) {
      console.error("Stream Health History Error:", error);
      return res.status(500).json({
        ok: false,
        message: "Failed to fetch stream health history",
      });
    }
  },
);

app.get(
  "/api/srs/streams",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const response = await fetch(`${SRS_API_URL}/api/v1/streams/?count=1000`);

      if (!response.ok) {
        throw new Error(`SRS API responded with ${response.status}`);
      }

      const data = await response.json();

      const allowedResult = await pool.query(
        `SELECT id, name, stream_key, playback_id, live_started_at
         FROM channels
         WHERE organization_id = $1`,
        [req.organization.id],
      );

      const allowedStreamKeys = new Set(
        allowedResult.rows.map((row) => String(row.stream_key)),
      );

      const channelByStreamKey = new Map(
        allowedResult.rows.map((row) => [String(row.stream_key), row]),
      );

      const liveStartedAtByKey = new Map(
        allowedResult.rows.map((row) => [
          String(row.stream_key),
          row.live_started_at,
        ]),
      );

      // Phase 4.3 — resolve organization-wide monitor context once per poll
      // instead of issuing extra DB queries for every active stream.
      let monitorPlan = null;
      try {
        monitorPlan = await getOrganizationSubscriptionSummary(
          req.organization.id,
        );
      } catch (planError) {
        console.debug(
          "[LIVE-MONITOR] Subscription summary unavailable:",
          planError.message,
        );
      }

      let renditionPlan = [];
      try {
        renditionPlan = await getRenditionPlanForOrg(req.organization.id);
      } catch (renditionError) {
        console.debug(
          "[LIVE-MONITOR] Rendition plan unavailable:",
          renditionError.message,
        );
      }

      let monitorTargets = [];
      try {
        const targetResult = await queryWithRetry(
          `SELECT sd.*
           FROM social_destinations sd
           JOIN channels c ON c.id = sd.channel_id
           WHERE c.organization_id = $1
           ORDER BY sd.channel_id ASC, sd.id ASC`,
          [req.organization.id],
        );
        monitorTargets = targetResult.rows || [];
      } catch (targetError) {
        console.debug(
          "[LIVE-MONITOR] Stream targets unavailable:",
          targetError.message,
        );
      }

      const targetsByChannelId = new Map();
      for (const target of monitorTargets) {
        const channelId = Number(target.channel_id);
        if (!targetsByChannelId.has(channelId)) {
          targetsByChannelId.set(channelId, []);
        }
        targetsByChannelId.get(channelId).push(target);
      }

      const allSrsStreams = data.streams || [];
      const srsStreamByName = new Map(
        allSrsStreams.map((item) => [String(item.name), item]),
      );

      const filteredStreams = allSrsStreams.filter((stream) => {
        return (
          allowedStreamKeys.size === 0 || allowedStreamKeys.has(stream.name)
        );
      });

      const streams = await Promise.all(
        filteredStreams.map(async (stream) => {
          const viewerMetrics = await getViewerMetricsForStream(
            stream.name,
            req.organization.id,
          );

          const liveStartedAt = liveStartedAtByKey.get(String(stream.name));
          const uptimeSeconds =
            stream.publish?.active && liveStartedAt
              ? Math.max(
                  0,
                  Math.floor(
                    (Date.now() - new Date(liveStartedAt).getTime()) / 1000,
                  ),
                )
              : 0;

          const isPrimaryLiveInput =
            stream.publish?.active && String(stream.app || "live") === "live";

          let mediaAnalysis = null;
          if (isPrimaryLiveInput) {
            const analyzerStream = {
              ...stream,
              uptime_seconds: uptimeSeconds,
            };
            scheduleLiveStreamAnalysis({
              stream: analyzerStream,
              internalHlsBaseUrl: SRS_INTERNAL_HLS_BASE_URL,
            });
            mediaAnalysis = getCachedStreamAnalysis(analyzerStream);
          }

          const channel = channelByStreamKey.get(String(stream.name)) || null;

          const renditions = await Promise.all(
            fitRenditionsForStream(
              renditionPlan || [],
              String(stream.name),
            ).map(async (planned) => {
              const renditionName = `${stream.name}_${planned.label}`;
              const actual = srsStreamByName.get(renditionName) || null;
              const isLive = Boolean(actual?.publish?.active);

              // Transport/server rate and viewer-delivered HLS rate are
              // intentionally separate. Use HLS as the primary operator
              // bitrate when a sample is available.
              const hlsSample = isLive
                ? await sampleHlsDeliveredBitrate(renditionName)
                : null;
              const transportBitrateKbps = Number(actual?.kbps?.recv_30s || 0);
              const hlsBitrateKbps = Number(hlsSample?.bitrate_kbps || 0);

              return {
                label: planned.label,
                name: renditionName,
                planned_bitrate_kbps: Number(planned.bitrateKbps || 0),
                planned_resolution: planned.resolution || null,
                live: isLive,

                // Backward-compatible field: now prefers the real delivered
                // HLS bitrate, falling back to SRS transport telemetry while
                // the sampler is warming up.
                bitrate_kbps:
                  hlsBitrateKbps > 0 ? hlsBitrateKbps : transportBitrateKbps,

                hls_bitrate_kbps: hlsBitrateKbps,
                transport_bitrate_kbps: transportBitrateKbps,
                hls_bitrate_sampled_segments: Number(
                  hlsSample?.sampled_segments || 0,
                ),
                hls_bitrate_sampled_duration_seconds: Number(
                  hlsSample?.sampled_duration_seconds || 0,
                ),
                hls_bitrate_sampled_at: hlsSample?.sampled_at || null,

                frames: Number(actual?.frames || 0),
                clients: Number(actual?.clients || 0),
                video: actual?.video
                  ? {
                      codec: actual.video.codec || null,
                      profile: actual.video.profile || null,
                      width: Number(actual.video.width || 0),
                      height: Number(actual.video.height || 0),
                    }
                  : null,
                audio: actual?.audio
                  ? {
                      codec: actual.audio.codec || null,
                      sample_rate: Number(actual.audio.sample_rate || 0),
                      channels: Number(
                        actual.audio.channel || actual.audio.channels || 0,
                      ),
                    }
                  : null,
              };
            }),
          );

          const rawTargets = channel
            ? targetsByChannelId.get(Number(channel.id)) || []
            : [];

          const targets = rawTargets.map((target) => {
            const runtime = streamTargetManager.getRuntimeState(target.id);
            const status =
              runtime?.runtime_status ||
              runtime?.status ||
              target.status ||
              (target.is_running ? "streaming" : "stopped");

            return {
              id: target.id,
              name: target.name || target.platform || `Target ${target.id}`,
              platform: target.platform || null,
              target_type: target.target_type || null,
              protocol: target.protocol || null,
              enabled: Boolean(target.enabled),
              auto_start: Boolean(target.auto_start),
              auto_reconnect: Boolean(target.auto_reconnect),
              status,
              is_running: Boolean(
                runtime?.is_running ?? target.is_running ?? false,
              ),
              bitrate_kbps: Number(
                runtime?.current_bitrate_kbps ??
                  target.current_bitrate_kbps ??
                  0,
              ),
              dropped_frames: Number(
                runtime?.dropped_frames ?? target.dropped_frames ?? 0,
              ),
              reconnect_count: Number(
                runtime?.reconnect_count ?? target.reconnect_count ?? 0,
              ),
              uptime_seconds: Number(runtime?.uptime_seconds || 0),
              last_error: target.last_error
                ? String(target.last_error).slice(0, 500)
                : null,
            };
          });

          const monitorIssues = [];
          const analysisHealth = mediaAnalysis?.health || null;
          const hls = mediaAnalysis?.hls || {};

          if (uptimeSeconds >= 35 && hls.reachable === false) {
            monitorIssues.push({
              severity: "critical",
              code: "hls_unavailable",
              title: "HLS delivery unavailable",
              message:
                "The ingest is live, but the HLS playlist is not reachable.",
            });
          } else if (
            uptimeSeconds >= 35 &&
            hls.reachable === true &&
            hls.fresh === false
          ) {
            monitorIssues.push({
              severity: "warning",
              code: "hls_stale",
              title: "HLS playlist is stale",
              message:
                "The HLS playlist is reachable but has not refreshed recently.",
            });
          }

          for (const rendition of renditions) {
            if (uptimeSeconds >= 35 && !rendition.live) {
              monitorIssues.push({
                severity: "warning",
                code: `rendition_${rendition.label}_offline`,
                title: `${rendition.label} rendition unavailable`,
                message:
                  "The source is live but this planned ABR rendition is not currently publishing.",
              });
            }
          }

          for (const target of targets) {
            if (target.status === "reconnecting") {
              monitorIssues.push({
                severity: "warning",
                code: `target_${target.id}_reconnecting`,
                title: `${target.name} is reconnecting`,
                message:
                  target.last_error ||
                  "The output target lost its connection and is retrying automatically.",
              });
            } else if (
              target.last_error &&
              !target.is_running &&
              target.enabled &&
              target.auto_start
            ) {
              monitorIssues.push({
                severity: "warning",
                code: `target_${target.id}_error`,
                title: `${target.name} has a delivery error`,
                message: target.last_error,
              });
            }
          }

          let monitorStatus = analysisHealth?.status || "unknown";
          if (monitorIssues.some((issue) => issue.severity === "critical")) {
            monitorStatus = "critical";
          } else if (
            monitorIssues.some((issue) => issue.severity === "warning") &&
            monitorStatus !== "critical"
          ) {
            monitorStatus = "warning";
          } else if (
            monitorStatus === "unknown" &&
            uptimeSeconds >= 35 &&
            Number(stream.kbps?.recv_30s || 0) > 0
          ) {
            monitorStatus = "healthy";
          }

          const dvrEnabled = Boolean(monitorPlan?.rewind_enabled);
          const readyRenditions = renditions.filter((item) => item.live);
          const operational = buildUnifiedOperationalHealth({
            streamKey: stream.name,
            generation: bitrateCapGeneration.get(stream.name) || 0,
            uptimeSeconds,
            sourceLive: Boolean(stream.publish?.active),
            hls,
            renditions,
          });

          const mediaWarnings = Array.isArray(mediaAnalysis?.warnings)
            ? mediaAnalysis.warnings
            : [];
          const mediaWarningCountBySeverity = mediaWarnings.reduce(
            (counts, warning) => {
              const severity = String(
                warning?.severity || "warning",
              ).toLowerCase();
              if (severity === "critical") counts.critical += 1;
              else if (severity === "warning") counts.warning += 1;
              return counts;
            },
            { critical: 0, warning: 0 },
          );

          const monitor = {
            status: monitorStatus,
            score: analysisHealth?.score ?? null,
            media: {
              status: analysisHealth?.status || "unknown",
              score: analysisHealth?.score ?? null,
              pending: Boolean(mediaAnalysis?.pending),
              analyzed_at: mediaAnalysis?.analyzed_at || null,
              analyzer_source: mediaAnalysis?.analyzer_source || "pending",
              probe_ok: Boolean(mediaAnalysis?.probe_ok),
              warning_count: mediaWarnings.length,
              critical_count: mediaWarningCountBySeverity.critical,
              warning_count_by_severity: mediaWarningCountBySeverity,
            },
            operational,
            source: {
              live: Boolean(stream.publish?.active),
              bitrate_kbps: Number(stream.kbps?.recv_30s || 0),
              uptime_seconds: uptimeSeconds,
              frames: Number(stream.frames || 0),
              srs_clients: Number(stream.clients || 0),
            },
            delivery: {
              hls_reachable:
                hls.reachable == null ? null : Boolean(hls.reachable),
              hls_fresh: hls.fresh == null ? null : Boolean(hls.fresh),
              abr_ready:
                renditions.length > 0
                  ? readyRenditions.length === renditions.length
                  : Boolean(stream.publish?.active),
              ready_renditions: readyRenditions.length,
              planned_renditions: renditions.length,
              dvr_enabled: dvrEnabled,
              dvr_window_seconds: dvrEnabled ? HLS_DVR_WINDOW_SECONDS : 0,
            },
            renditions,
            targets,
            issues: monitorIssues.slice(0, 12),
            generated_at: new Date().toISOString(),
          };

          return {
            ...stream,
            channel_id: channel?.id || null,
            playback_id: channel?.playback_id || null,
            channel_name: channel?.name || null,
            srs_clients: Number(stream.clients || 0),
            clients: viewerMetrics.active_viewers,
            viewerMetrics,
            uptime_seconds: uptimeSeconds,
            mediaAnalysis,
            monitor,
            encoderGeneration:
              bitrateCapEncoderGeneration.get(stream.name) || 0,
            broadcastGeneration: bitrateCapGeneration.get(stream.name) || 0,
            liveStartedAtMs: liveStartedAt
              ? new Date(liveStartedAt).getTime()
              : 0,
          };
        }),
      );

      res.json({
        ok: true,
        srs_available: true,
        streams,
      });
    } catch (error) {
      // SRS not reachable - fall back to DB is_live
      try {
        const liveResult = await pool.query(
          `SELECT stream_key, name, live_started_at,
                  EXTRACT(EPOCH FROM (NOW() - live_started_at))::int AS uptime_seconds
           FROM channels WHERE organization_id = $1 AND is_live = TRUE`,
          [req.organization.id],
        );
        const dbStreams = liveResult.rows.map((ch) => ({
          id: ch.stream_key,
          name: ch.stream_key,
          publish: { active: true, active_age: ch.uptime_seconds || 0 },
          clients: 0,
          kbps: { recv_30s: 0 },
          frames: 0,
          source: "db_webhook",
          encoderGeneration:
            bitrateCapEncoderGeneration.get(ch.stream_key) || 0,
          liveStartedAtMs: ch.live_started_at
            ? new Date(ch.live_started_at).getTime()
            : 0,
        }));
        return res.json({
          ok: true,
          srs_available: false,
          streams: dbStreams,
          message: "Stream status from DB webhook.",
        });
      } catch (dbErr) {
        console.warn("SRS and DB fallback both failed:", dbErr.message);
      }
      res.json({
        ok: true,
        srs_available: false,
        streams: [],
        message: "SRS not reachable.",
      });
    }
  },
);

// ── Helper: get plan limits for an org ────────────────────────────
async function getOrgStreamingPlan(organizationId) {
  try {
    // Previously queried a `subscription_plans` table that — confirmed via
    // a direct DB check — does not exist at all ("relation does not
    // exist"). Its error was silently swallowed by the catch below,
    // meaning EVERY organization got transcoding_enabled: false and
    // max_concurrent_streams: 1 regardless of actual plan, on every single
    // broadcast — a real, live bug (e.g. a Premium org with 5 channels
    // could never have more than 1 simultaneously live). Fixed to use the
    // real `plans` table with the same safe LEFT JOIN + COALESCE fallback
    // used elsewhere. max_channels doubles as the concurrent-live-stream
    // ceiling since there's no separate "concurrent streams" concept
    // anywhere else in the plan model — a plan's channel count is what it
    // can have live at once.
    const result = await pool.query(
      `
      SELECT
        COALESCE(s.plan_key, o.subscription_plan, 'starter') AS plan_key,
        COALESCE(o.transcoding_override, p.transcoding_enabled) AS transcoding_enabled,
        p.reduced_latency_enabled,
        p.max_channels,
        p.max_channels AS max_concurrent_streams
      FROM organizations o
      LEFT JOIN subscriptions s ON s.organization_id = o.id
      JOIN plans p ON p.plan_key = COALESCE(s.plan_key, o.subscription_plan, 'starter')
      WHERE o.id = $1
      `,
      [organizationId],
    );
    return (
      result.rows[0] || {
        transcoding_enabled: false,
        reduced_latency_enabled: false,
        max_concurrent_streams: 1,
      }
    );
  } catch (err) {
    console.error(
      `[PLAN] Failed to look up streaming plan for org ${organizationId}, defaulting to most restrictive limits:`,
      err.message,
    );
    return {
      transcoding_enabled: false,
      reduced_latency_enabled: false,
      max_concurrent_streams: 1,
    };
  }
}

// ── Helper: count currently live streams for an org ───────────────
// Phase 3 (2026-10-20): stale is_live cleanup that cannot touch a broadcast
// which is still running. A channel is reset only when ALL of these hold:
//   - it has been flagged live for over 2 hours (unchanged threshold),
//   - it is not the stream publishing right now,
//   - this node's SRS lists no active publisher for its stream key,
//   - it is assigned to this media node (or unassigned): other nodes' streams
//     never appear in the local SRS list, so they must not be judged here.
// If the SRS publisher list cannot be read, nothing is reset (fail safe).
async function resetStaleLiveFlags(currentStreamKey = "") {
  let activePublishers;
  try {
    const response = await fetch(
      `${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`,
      { signal: AbortSignal.timeout(3000), cache: "no-store" },
    );
    if (!response.ok) throw new Error(`SRS API HTTP ${response.status}`);
    const data = await response.json();
    activePublishers = (data.streams || [])
      .filter((stream) => stream.app === "live" && stream.publish?.active)
      .map((stream) => String(stream.name));
  } catch (error) {
    console.warn(
      `[LIVE-STATE] Skipped stale is_live cleanup; SRS publisher list unavailable: ${error.message}`,
    );
    return 0;
  }

  // Channels inside an encoder-reconnect / HA grace window are deliberately
  // still is_live while SRS shows no publisher; never clear those here.
  const protectedKeys = [
    ...activePublishers,
    ...streamTargetHandoffStops.keys(),
  ].map(String);

  const result = await pool.query(
    `UPDATE channels SET is_live = FALSE, live_started_at = NULL
      WHERE is_live = TRUE
        AND live_started_at < NOW() - INTERVAL '2 hours'
        AND stream_key <> $1
        AND NOT (stream_key = ANY($2::text[]))
        AND (media_node_id IS NULL OR media_node_id = $3)
      RETURNING id`,
    [String(currentStreamKey || ""), protectedKeys, MEDIA_NODE_ID || null],
  );
  if (result.rowCount) {
    console.log(
      `[LIVE-STATE] Cleared stale is_live on ${result.rowCount} channel(s) with no active SRS publisher: ${result.rows
        .map((row) => row.id)
        .join(", ")}`,
    );
  }
  return result.rowCount || 0;
}

async function getActiveLiveCount(organizationId, excludeStreamKey = null) {
  const result = await pool.query(
    `SELECT COUNT(*)::int AS count
     FROM channels
     WHERE organization_id = $1
       AND is_live = TRUE
       AND ($2::text IS NULL OR stream_key <> $2)`,
    [organizationId, excludeStreamKey],
  );
  return result.rows[0]?.count || 0;
}

// ── Helper: auto-transcode using FFmpeg ───────────────────────────
// Same exec()-to-spawn() fix as autoCapBitrateStream below applies here
// too — exec() buffers all output in memory and kills the process once
// that buffer fills, which any long-running ffmpeg process will
// eventually hit. This pre-existed the bitrate-cap work but shares the
// identical flaw, so it's fixed here at the same time.
const activeTranscodeProcesses = new Map(); // key: `${streamKey}:${label}`
const transcodeStartupLocks = new Map(); // key -> broadcast generation currently starting
const transcodeRetryCount = new Map(); // key: `${streamKey}:${label}`
const MAX_TRANSCODE_RETRIES = 10;

// Phase 5D.2d — observational ABR lifecycle state. This map never starts,
// stops, or retries FFmpeg; the existing ABR controller remains authoritative.
// It only remembers enough per-broadcast history for Live Monitor to distinguish
// first startup from recovery after a rendition was previously healthy.
const abrRenditionLifecycle = new Map(); // key: `${streamKey}:${label}`

function getAbrRenditionLifecycle(streamKey, label, generation, create = true) {
  const key = `${streamKey}:${label}`;
  let state = abrRenditionLifecycle.get(key);

  if (!state || state.generation !== generation) {
    if (!create) return null;
    state = {
      generation,
      started_at: null,
      ready_at: null,
      last_ready_at: null,
      recovery_started_at: null,
      last_failure_at: null,
      last_failure_code: null,
      retry_exhausted_at: null,
    };
    abrRenditionLifecycle.set(key, state);
  }

  return state;
}

function markAbrRenditionStarted(streamKey, label, generation) {
  const state = getAbrRenditionLifecycle(streamKey, label, generation);
  const now = new Date().toISOString();
  if (!state.started_at) state.started_at = now;
  if (state.ready_at && !state.recovery_started_at) {
    state.recovery_started_at = now;
  }
  return state;
}

function markAbrRenditionReady(streamKey, label, generation) {
  const state = getAbrRenditionLifecycle(streamKey, label, generation);
  const now = new Date().toISOString();
  if (!state.started_at) state.started_at = now;
  if (!state.ready_at) state.ready_at = now;
  state.last_ready_at = now;
  state.recovery_started_at = null;
  state.last_failure_at = null;
  state.last_failure_code = null;
  state.retry_exhausted_at = null;
  return state;
}

function markAbrRenditionRecovery(streamKey, label, generation, code = null) {
  const state = getAbrRenditionLifecycle(streamKey, label, generation);
  const now = new Date().toISOString();
  if (state.ready_at && !state.recovery_started_at) {
    state.recovery_started_at = now;
  }
  if (code) {
    state.last_failure_at = now;
    state.last_failure_code = code;
  }
  return state;
}

function markAbrRenditionRetryExhausted(streamKey, label, generation) {
  const state = markAbrRenditionRecovery(
    streamKey,
    label,
    generation,
    "retry_exhausted",
  );
  state.retry_exhausted_at = new Date().toISOString();
  return state;
}

function clearAbrRenditionLifecycle(streamKey) {
  for (const key of abrRenditionLifecycle.keys()) {
    if (key.startsWith(`${streamKey}:`)) abrRenditionLifecycle.delete(key);
  }
}

function buildUnifiedOperationalHealth({
  streamKey,
  generation,
  uptimeSeconds,
  sourceLive,
  hls,
  renditions,
}) {
  const nowMs = Date.now();
  const startupGraceSeconds = 35;
  const startupGraceRemainingSeconds = Math.max(
    0,
    startupGraceSeconds - Number(uptimeSeconds || 0),
  );

  if (!sourceLive) {
    return {
      state: "stopped",
      severity: "info",
      attention_required: false,
      reason_code: "source_offline",
      reason: "The source publisher is offline.",
      since: null,
      startup_grace_remaining_seconds: 0,
      recovery_active: false,
    };
  }

  const lifecycle = renditions.map((rendition) => {
    const state = getAbrRenditionLifecycle(
      streamKey,
      rendition.label,
      generation,
    );
    if (rendition.live) {
      markAbrRenditionReady(streamKey, rendition.label, generation);
    } else if (state.ready_at) {
      markAbrRenditionRecovery(streamKey, rendition.label, generation);
    }
    return { rendition, state };
  });

  const missing = lifecycle.filter(({ rendition }) => !rendition.live);
  const readyCount = renditions.length - missing.length;
  const recovering = missing.filter(({ state }) => Boolean(state.ready_at));
  const exhausted = missing.filter(({ state }) =>
    Boolean(state.retry_exhausted_at),
  );
  const hlsUnavailable = hls?.reachable === false || hls?.fresh === false;

  if (
    startupGraceRemainingSeconds > 0 &&
    ((renditions.length > 0 && missing.length > 0) || hlsUnavailable)
  ) {
    return {
      state: "starting",
      severity: "info",
      attention_required: false,
      reason_code: "renditions_initializing",
      reason: "The source is live and ABR renditions are still initializing.",
      since: null,
      startup_grace_remaining_seconds: startupGraceRemainingSeconds,
      recovery_active: false,
    };
  }

  if (exhausted.length > 0 && readyCount === 0 && hlsUnavailable) {
    const since =
      exhausted
        .map(({ state }) => state.retry_exhausted_at)
        .filter(Boolean)
        .sort()[0] || null;
    return {
      state: "failed",
      severity: "critical",
      attention_required: true,
      reason_code: "abr_recovery_exhausted",
      reason: "ABR recovery exhausted while delivery is unavailable.",
      since,
      startup_grace_remaining_seconds: 0,
      recovery_active: false,
    };
  }

  if (recovering.length > 0) {
    const since =
      recovering
        .map(({ state }) => state.recovery_started_at || state.last_failure_at)
        .filter(Boolean)
        .sort()[0] || new Date(nowMs).toISOString();
    const recoveryAgeSeconds = Math.max(
      0,
      Math.floor((nowMs - new Date(since).getTime()) / 1000),
    );

    if (recoveryAgeSeconds < startupGraceSeconds) {
      return {
        state: "recovering",
        severity: "warning",
        attention_required: false,
        reason_code: "abr_recovery_active",
        reason: "A previously ready ABR rendition is being recovered.",
        since,
        startup_grace_remaining_seconds: 0,
        recovery_active: true,
      };
    }

    return {
      state: "degraded",
      severity: "warning",
      attention_required: true,
      reason_code: "abr_recovery_persistent",
      reason:
        "ABR recovery has remained incomplete beyond the normal recovery window.",
      since,
      startup_grace_remaining_seconds: 0,
      recovery_active: true,
    };
  }

  if (missing.length > 0 || hlsUnavailable) {
    return {
      state: "degraded",
      severity: "warning",
      attention_required: true,
      reason_code:
        missing.length > 0 ? "abr_rendition_unavailable" : "delivery_degraded",
      reason:
        missing.length > 0
          ? "The source is live but one or more planned ABR renditions are unavailable."
          : "The source is live but HLS delivery is unavailable or stale.",
      since: null,
      startup_grace_remaining_seconds: 0,
      recovery_active: false,
    };
  }

  return {
    state: "healthy",
    severity: "info",
    attention_required: false,
    reason_code: "operational",
    reason: "Source, ABR, and delivery are operational.",
    since: null,
    startup_grace_remaining_seconds: startupGraceRemainingSeconds,
    recovery_active: false,
  };
}

// Phase 5D.5 — background stream-health history sampler.
// Runs independently of dashboard polling, uses the existing analyzer and
// operational-health builder, and writes transition-only durable history.
const STREAM_HEALTH_HISTORY_INTERVAL_MS = Math.max(
  30000,
  Number(process.env.STREAM_HEALTH_HISTORY_INTERVAL_MS || 30000),
);
let streamHealthHistorySweepInFlight = false;

const clampHealthScore = (value) => {
  if (value == null || value === "") return null;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return null;
  return Math.max(0, Math.min(100, Math.round(parsed)));
};

async function recordStreamHealthEvent({
  channel,
  broadcastStartedAt,
  broadcastGeneration = 0,
  eventType,
  monitorStatus = "unknown",
  monitorScore = null,
  mediaStatus = "unknown",
  mediaScore = null,
  mediaPending = false,
  operationalState = "unknown",
  operationalSeverity = "info",
  attentionRequired = false,
  reasonCode = null,
  issueCount = 0,
  criticalCount = 0,
  warningCount = 0,
}) {
  const channelId = Number(channel?.id);
  const organizationId = Number(channel?.organization_id);
  const startedAt = broadcastStartedAt ? new Date(broadcastStartedAt) : null;

  if (
    !Number.isInteger(channelId) ||
    channelId <= 0 ||
    !Number.isInteger(organizationId) ||
    organizationId <= 0 ||
    !startedAt ||
    Number.isNaN(startedAt.getTime()) ||
    !eventType
  ) {
    return false;
  }

  try {
    const normalized = {
      eventType: String(eventType).slice(0, 60),
      monitorStatus: String(monitorStatus || "unknown").slice(0, 30),
      monitorScore: clampHealthScore(monitorScore),
      mediaStatus: String(mediaStatus || "unknown").slice(0, 30),
      mediaScore: clampHealthScore(mediaScore),
      mediaPending: Boolean(mediaPending),
      operationalState: String(operationalState || "unknown").slice(0, 30),
      operationalSeverity: String(operationalSeverity || "info").slice(0, 20),
      attentionRequired: Boolean(attentionRequired),
      reasonCode: reasonCode ? String(reasonCode).slice(0, 100) : null,
      issueCount: Math.max(0, Number(issueCount || 0)),
      criticalCount: Math.max(0, Number(criticalCount || 0)),
      warningCount: Math.max(0, Number(warningCount || 0)),
    };

    const last = await queryWithRetry(
      `SELECT monitor_status, monitor_score, media_status, media_score,
              media_pending, operational_state, operational_severity,
              attention_required, reason_code, issue_count, critical_count,
              warning_count
       FROM stream_health_history
       WHERE channel_id = $1
         AND organization_id = $2
         AND broadcast_started_at = $3
       ORDER BY id DESC
       LIMIT 1`,
      [channelId, organizationId, startedAt.toISOString()],
    );

    const previous = last.rows[0] || null;
    const duplicateTransition =
      previous &&
      String(previous.monitor_status || "unknown") ===
        normalized.monitorStatus &&
      String(previous.media_status || "unknown") === normalized.mediaStatus &&
      Boolean(previous.media_pending) === normalized.mediaPending &&
      String(previous.operational_state || "unknown") ===
        normalized.operationalState &&
      String(previous.operational_severity || "info") ===
        normalized.operationalSeverity &&
      Boolean(previous.attention_required) === normalized.attentionRequired &&
      String(previous.reason_code || "") ===
        String(normalized.reasonCode || "") &&
      Number(previous.critical_count || 0) === normalized.criticalCount &&
      Number(previous.warning_count || 0) === normalized.warningCount;

    if (duplicateTransition) return false;

    await pool.query(
      `INSERT INTO stream_health_history (
         organization_id, channel_id, broadcast_started_at,
         broadcast_generation, event_type, monitor_status, monitor_score,
         media_status, media_score, media_pending, operational_state,
         operational_severity, attention_required, reason_code, issue_count,
         critical_count, warning_count
       ) VALUES (
         $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17
       )`,
      [
        organizationId,
        channelId,
        startedAt.toISOString(),
        Number.isFinite(Number(broadcastGeneration))
          ? Number(broadcastGeneration)
          : 0,
        normalized.eventType,
        normalized.monitorStatus,
        normalized.monitorScore,
        normalized.mediaStatus,
        normalized.mediaScore,
        normalized.mediaPending,
        normalized.operationalState,
        normalized.operationalSeverity,
        normalized.attentionRequired,
        normalized.reasonCode,
        normalized.issueCount,
        normalized.criticalCount,
        normalized.warningCount,
      ],
    );

    return true;
  } catch (error) {
    console.warn(
      `[STREAM-HEALTH-HISTORY channel=${channelId}] event write skipped:`,
      error?.message || error,
    );
    return false;
  }
}

async function sampleStreamHealthHistory() {
  if (streamHealthHistorySweepInFlight) return;
  streamHealthHistorySweepInFlight = true;

  try {
    const [channelsResult, srsResponse] = await Promise.all([
      queryWithRetry(
        `SELECT id, organization_id, name, stream_key, is_live, live_started_at
         FROM channels
         WHERE organization_id IS NOT NULL`,
      ),
      fetch(`${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`, {
        signal: AbortSignal.timeout(5000),
        cache: "no-store",
      }),
    ]);

    if (!srsResponse.ok) {
      throw new Error(`SRS API responded with ${srsResponse.status}`);
    }

    const srsData = await srsResponse.json();
    const allSrsStreams = Array.isArray(srsData.streams) ? srsData.streams : [];
    const srsByName = new Map(
      allSrsStreams.map((item) => [String(item.name), item]),
    );
    const channelByStreamKey = new Map(
      channelsResult.rows.map((channel) => [
        String(channel.stream_key),
        channel,
      ]),
    );

    const activePrimaryStreams = allSrsStreams.filter((stream) => {
      const channel = channelByStreamKey.get(String(stream.name));
      return (
        channel &&
        stream.publish?.active &&
        String(stream.app || "live") === "live"
      );
    });
    const activeChannelIds = new Set();

    for (const stream of activePrimaryStreams) {
      const channel = channelByStreamKey.get(String(stream.name));
      if (!channel) continue;
      activeChannelIds.add(Number(channel.id));

      // A live_started_at value is the durable broadcast identity. If the SRS
      // publisher appeared before the normal publish hook repaired the DB row,
      // skip this sweep rather than inventing a second identity.
      if (!channel.live_started_at) continue;

      const uptimeSeconds = Math.max(
        0,
        Math.floor(
          (Date.now() - new Date(channel.live_started_at).getTime()) / 1000,
        ),
      );
      const analyzerStream = { ...stream, uptime_seconds: uptimeSeconds };

      let mediaAnalysis = null;
      try {
        mediaAnalysis = await analyzeLiveStream({
          stream: analyzerStream,
          internalHlsBaseUrl: SRS_INTERNAL_HLS_BASE_URL,
        });
      } catch (error) {
        console.debug(
          `[STREAM-HEALTH-HISTORY channel=${channel.id}] analyzer unavailable:`,
          error.message,
        );
      }

      let renditionPlan = [];
      try {
        renditionPlan = await getRenditionPlanForOrg(
          channel.organization_id,
          channel.stream_key,
        );
      } catch (error) {
        console.debug(
          `[STREAM-HEALTH-HISTORY channel=${channel.id}] rendition plan unavailable:`,
          error.message,
        );
      }

      const renditions = renditionPlan.map((planned) => {
        const actual = srsByName.get(`${stream.name}_${planned.label}`) || null;
        return {
          label: planned.label,
          live: Boolean(actual?.publish?.active),
        };
      });

      const analysisHealth = mediaAnalysis?.health || null;
      const hls = mediaAnalysis?.hls || {};
      const monitorIssues = [];

      if (uptimeSeconds >= 35 && hls.reachable === false) {
        monitorIssues.push({ severity: "critical", code: "hls_unavailable" });
      } else if (
        uptimeSeconds >= 35 &&
        hls.reachable === true &&
        hls.fresh === false
      ) {
        monitorIssues.push({ severity: "warning", code: "hls_stale" });
      }

      for (const rendition of renditions) {
        if (uptimeSeconds >= 35 && !rendition.live) {
          monitorIssues.push({
            severity: "warning",
            code: `rendition_${rendition.label}_offline`,
          });
        }
      }

      let monitorStatus = analysisHealth?.status || "unknown";
      if (monitorIssues.some((issue) => issue.severity === "critical")) {
        monitorStatus = "critical";
      } else if (
        monitorIssues.some((issue) => issue.severity === "warning") &&
        monitorStatus !== "critical"
      ) {
        monitorStatus = "warning";
      } else if (
        monitorStatus === "unknown" &&
        uptimeSeconds >= 35 &&
        Number(stream.kbps?.recv_30s || 0) > 0
      ) {
        monitorStatus = "healthy";
      }

      const operational = buildUnifiedOperationalHealth({
        streamKey: stream.name,
        generation: bitrateCapGeneration.get(stream.name) || 0,
        uptimeSeconds,
        sourceLive: true,
        hls,
        renditions,
      });

      const mediaWarnings = Array.isArray(mediaAnalysis?.warnings)
        ? mediaAnalysis.warnings
        : [];
      const criticalCount = mediaWarnings.filter(
        (warning) =>
          String(warning?.severity || "").toLowerCase() === "critical",
      ).length;
      const warningCount = mediaWarnings.filter(
        (warning) =>
          String(warning?.severity || "warning").toLowerCase() === "warning",
      ).length;

      const existing = await queryWithRetry(
        `SELECT id
         FROM stream_health_history
         WHERE channel_id = $1 AND broadcast_started_at = $2
         LIMIT 1`,
        [channel.id, new Date(channel.live_started_at).toISOString()],
      );

      await recordStreamHealthEvent({
        channel,
        broadcastStartedAt: channel.live_started_at,
        broadcastGeneration: bitrateCapGeneration.get(stream.name) || 0,
        eventType: existing.rows[0]
          ? "health_transition"
          : "broadcast_observed",
        monitorStatus,
        monitorScore: analysisHealth?.score ?? null,
        mediaStatus: analysisHealth?.status || "unknown",
        mediaScore: analysisHealth?.score ?? null,
        mediaPending: Boolean(mediaAnalysis?.pending),
        operationalState: operational.state,
        operationalSeverity: operational.severity,
        attentionRequired: operational.attention_required,
        reasonCode: operational.reason_code,
        issueCount: monitorIssues.length,
        criticalCount,
        warningCount,
      });
    }

    // SRS is authoritative for whether a raw publisher is still live. Close
    // the last observed broadcast when it disappears, even if a webhook has
    // already nulled channels.live_started_at. The previous durable row keeps
    // the broadcast identity available without storing the stream key.
    const previousActive = await queryWithRetry(
      `SELECT DISTINCT ON (channel_id)
              id, organization_id, channel_id, broadcast_started_at,
              broadcast_generation, operational_state
       FROM stream_health_history
       ORDER BY channel_id, id DESC`,
    );

    for (const previous of previousActive.rows) {
      if (activeChannelIds.has(Number(previous.channel_id))) continue;
      if (String(previous.operational_state || "") === "stopped") continue;

      const channel = channelsResult.rows.find(
        (item) => Number(item.id) === Number(previous.channel_id),
      );
      if (!channel) continue;

      await recordStreamHealthEvent({
        channel,
        broadcastStartedAt: previous.broadcast_started_at,
        broadcastGeneration: previous.broadcast_generation || 0,
        eventType: "broadcast_stopped",
        monitorStatus: "unknown",
        monitorScore: null,
        mediaStatus: "unknown",
        mediaScore: null,
        mediaPending: false,
        operationalState: "stopped",
        operationalSeverity: "info",
        attentionRequired: false,
        reasonCode: "source_offline",
        issueCount: 0,
        criticalCount: 0,
        warningCount: 0,
      });
    }
  } catch (error) {
    console.warn(
      "[STREAM-HEALTH-HISTORY] background sweep skipped:",
      error?.message || error,
    );
  } finally {
    streamHealthHistorySweepInFlight = false;
  }
}

// ══════════════════════════════════════════
// CMAF / fMP4 HLS PACKAGING — Phase 5B
// ══════════════════════════════════════════
//
// Keep CMAF workers separate from ABR transcoders. ABR workers publish
// renditions back into SRS, while CMAF workers stream-copy the canonical
// H.264/AAC source into fragmented-MP4 HLS files on local storage.
//
// Phase 5B.6d foundation only: no broadcast lifecycle call starts this
// worker yet, so deploying this revision alone does not alter live output.
const activeCmafProcesses = new Map(); // streamKey -> ffmpeg child process
const cmafStartupLocks = new Map(); // streamKey -> broadcast generation
const cmafRetryCount = new Map(); // streamKey -> failed worker attempts
const MAX_CMAF_RETRIES = 10;

const CMAF_OUTPUT_ROOT = process.env.CMAF_OUTPUT_ROOT || "/var/nlm-srs/cmaf";

function getCmafOutputDir(streamKey) {
  const safeStreamKey = String(streamKey || "").replace(
    /[^a-zA-Z0-9._-]/g,
    "_",
  );

  if (!safeStreamKey) {
    throw new Error("Cannot build CMAF output path for an empty stream key");
  }

  return path.join(CMAF_OUTPUT_ROOT, safeStreamKey);
}

function buildCmafFfmpegArgs(streamKey) {
  const input = getInternalHlsSourceUrl(streamKey);
  const outputDir = getCmafOutputDir(streamKey);

  return {
    input,
    outputDir,
    playlistPath: path.join(outputDir, "index.m3u8"),
    args: [
      "-y",
      "-hide_banner",
      "-nostats",
      "-loglevel",
      getFfmpegLogLevel(streamKey),
      "-fflags",
      "+genpts+discardcorrupt",
      "-i",
      input,
      "-map",
      "0:v:0",
      "-map",
      "0:a:0?",
      "-c:v",
      "copy",
      "-tag:v",
      "avc1",
      "-c:a",
      "copy",
      "-tag:a",
      "mp4a",
      "-bsf:a",
      "aac_adtstoasc",
      "-f",
      "hls",
      "-hls_time",
      "2",
      "-hls_list_size",
      "6",
      "-hls_segment_type",
      "fmp4",
      "-hls_fmp4_init_filename",
      "init.mp4",
      "-hls_flags",
      "delete_segments+append_list+independent_segments+program_date_time",
      "-hls_segment_filename",
      path.join(outputDir, "seg-%08d.m4s"),
      path.join(outputDir, "index.m3u8"),
    ],
  };
}

const CMAF_STARTUP_TIMEOUT_MS = Math.max(
  5000,
  Number(process.env.CMAF_STARTUP_TIMEOUT_MS || 20000),
);
const CMAF_PROGRESS_TIMEOUT_MS = Math.max(
  10000,
  Number(process.env.CMAF_PROGRESS_TIMEOUT_MS || 30000),
);
const CMAF_WATCHDOG_INTERVAL_MS = Math.max(
  2000,
  Number(process.env.CMAF_WATCHDOG_INTERVAL_MS || 5000),
);
const CMAF_RETRY_BASE_MS = Math.max(
  1000,
  Number(process.env.CMAF_RETRY_BASE_MS || 3000),
);
const CMAF_AUTO_START_DELAY_MS = Math.max(
  3000,
  Number(process.env.CMAF_AUTO_START_DELAY_MS || 8000),
);

const cmafRetryTimers = new Map(); // streamKey -> pending retry timer
const cmafIntentionalStops = new Set(); // streamKey -> suppress restart after explicit stop

function clearCmafRetryTimer(streamKey) {
  const timer = cmafRetryTimers.get(streamKey);
  if (timer) clearTimeout(timer);
  cmafRetryTimers.delete(streamKey);
}

function clearCmafOutputFiles(outputDir) {
  try {
    fs.mkdirSync(outputDir, { recursive: true });
    for (const name of fs.readdirSync(outputDir)) {
      if (
        name === "index.m3u8" ||
        name === "init.mp4" ||
        /^seg-\d+\.m4s$/i.test(name) ||
        name.endsWith(".tmp")
      ) {
        try {
          fs.unlinkSync(path.join(outputDir, name));
        } catch {
          // Best-effort cleanup. FFmpeg startup will report any real write issue.
        }
      }
    }
  } catch (err) {
    throw new Error(`Unable to prepare CMAF output directory: ${err.message}`);
  }
}

function getCmafReadinessSnapshot(outputDir) {
  const playlistPath = path.join(outputDir, "index.m3u8");
  const initPath = path.join(outputDir, "init.mp4");

  let playlistBytes = 0;
  let playlistMtimeMs = 0;
  let mediaSequence = null;
  let initBytes = 0;
  let newestSegmentMtimeMs = 0;
  let lastSegmentName = "";
  let lastSegmentNumber = -1;
  let segmentCount = 0;

  try {
    const playlistStat = fs.statSync(playlistPath);
    playlistBytes = playlistStat.size;
    playlistMtimeMs = playlistStat.mtimeMs || 0;

    const playlistText = fs.readFileSync(playlistPath, "utf8");
    const mediaSequenceMatch = playlistText.match(
      /^#EXT-X-MEDIA-SEQUENCE:(\d+)\s*$/m,
    );
    if (mediaSequenceMatch) {
      const parsed = Number(mediaSequenceMatch[1]);
      if (Number.isSafeInteger(parsed) && parsed >= 0) mediaSequence = parsed;
    }
  } catch {}

  try {
    initBytes = fs.statSync(initPath).size;
  } catch {}

  try {
    for (const name of fs.readdirSync(outputDir)) {
      const match = name.match(/^seg-(\d+)\.m4s$/i);
      if (!match) continue;
      const stat = fs.statSync(path.join(outputDir, name));
      if (!stat.isFile() || stat.size <= 0) continue;

      segmentCount += 1;
      newestSegmentMtimeMs = Math.max(newestSegmentMtimeMs, stat.mtimeMs || 0);

      const segmentNumber = Number(match[1]);
      if (
        Number.isSafeInteger(segmentNumber) &&
        segmentNumber > lastSegmentNumber
      ) {
        lastSegmentNumber = segmentNumber;
        lastSegmentName = name;
      }
    }
  } catch {}

  return {
    ready: playlistBytes > 0 && initBytes > 0 && segmentCount > 0,
    playlistBytes,
    playlistMtimeMs,
    mediaSequence,
    initBytes,
    segmentCount,
    newestSegmentMtimeMs,
    lastSegmentName,
    lastSegmentNumber,
  };
}

function scheduleCmafRetry(streamKey, generation, reason) {
  if (bitrateCapGeneration.get(streamKey) !== generation) return false;
  if (cmafRetryTimers.has(streamKey)) return false;

  const attempt = (cmafRetryCount.get(streamKey) || 0) + 1;
  cmafRetryCount.set(streamKey, attempt);

  if (attempt > MAX_CMAF_RETRIES) {
    console.error(
      `[CMAF] Giving up for ${streamLogId(streamKey)} after ${MAX_CMAF_RETRIES} retries (${reason}).`,
    );
    return false;
  }

  const delayMs = Math.min(
    30000,
    CMAF_RETRY_BASE_MS * Math.pow(2, attempt - 1),
  );
  console.warn(
    `[CMAF] Scheduling retry ${attempt}/${MAX_CMAF_RETRIES} for ${streamLogId(streamKey)} in ${Math.round(delayMs / 1000)}s (${reason}).`,
  );

  const timer = setTimeout(() => {
    cmafRetryTimers.delete(streamKey);
    if (bitrateCapGeneration.get(streamKey) !== generation) return;
    startCmafPackager(streamKey, generation).catch((err) => {
      console.error(
        `[CMAF] Retry startup failed for ${streamLogId(streamKey)}: ${redactStreamKeyFromText(err.message, streamKey)}`,
      );
    });
  }, delayMs);

  timer.unref?.();
  cmafRetryTimers.set(streamKey, timer);
  return true;
}

async function startCmafPackager(streamKey, generation) {
  if (!streamKey) throw new Error("CMAF packager requires a stream key");
  if (bitrateCapGeneration.get(streamKey) !== generation) return false;

  const existing = activeCmafProcesses.get(streamKey);
  if (existing?.proc?.exitCode === null) return true;

  if (cmafStartupLocks.get(streamKey) === generation) return false;
  cmafStartupLocks.set(streamKey, generation);
  cmafIntentionalStops.delete(streamKey);
  clearCmafRetryTimer(streamKey);

  let proc = null;
  let watchdog = null;
  let startupTimer = null;
  let stderrTail = "";

  try {
    const spec = buildCmafFfmpegArgs(streamKey);
    clearCmafOutputFiles(spec.outputDir);

    if (bitrateCapGeneration.get(streamKey) !== generation) return false;

    console.log(`[CMAF] Starting packager for ${streamLogId(streamKey)}.`);
    proc = spawn("ffmpeg", spec.args, {
      stdio: ["ignore", "ignore", "pipe"],
    });

    const state = {
      proc,
      generation,
      outputDir: spec.outputDir,
      playlistPath: spec.playlistPath,
      startedAt: Date.now(),
      readyAt: null,
      lastProgressAt: Date.now(),
      lastSegmentMtimeMs: 0,
      lastSegmentName: "",
      lastSegmentNumber: -1,
      lastMediaSequence: null,
      lastPlaylistMtimeMs: 0,
      watchdog: null,
    };
    activeCmafProcesses.set(streamKey, state);

    proc.stderr?.on("data", (chunk) => {
      stderrTail = (stderrTail + chunk.toString()).slice(-12000);
    });

    const terminateForHealthFailure = (reason) => {
      const current = activeCmafProcesses.get(streamKey);
      if (!current || current.proc !== proc || proc.exitCode !== null) return;
      console.warn(
        `[CMAF] ${streamLogId(streamKey)} ${reason}; restarting worker.`,
      );
      proc.kill("SIGTERM");
    };

    startupTimer = setTimeout(() => {
      const current = activeCmafProcesses.get(streamKey);
      if (!current || current.proc !== proc || current.readyAt) return;
      terminateForHealthFailure("did not become ready before startup timeout");
    }, CMAF_STARTUP_TIMEOUT_MS);
    startupTimer.unref?.();

    watchdog = setInterval(() => {
      const current = activeCmafProcesses.get(streamKey);
      if (!current || current.proc !== proc || proc.exitCode !== null) return;
      if (bitrateCapGeneration.get(streamKey) !== generation) {
        proc.kill("SIGTERM");
        return;
      }

      const snapshot = getCmafReadinessSnapshot(spec.outputDir);

      if (snapshot.ready && !current.readyAt) {
        // Phase 5B.6i — establish the first ready presentation as the progress
        // baseline. Future watchdog passes must observe actual media movement,
        // rather than treating the files that made the worker ready as new
        // post-readiness progress.
        current.readyAt = Date.now();
        current.lastProgressAt = Date.now();
        current.lastSegmentMtimeMs = snapshot.newestSegmentMtimeMs;
        current.lastSegmentName = snapshot.lastSegmentName;
        current.lastSegmentNumber = snapshot.lastSegmentNumber;
        current.lastMediaSequence = snapshot.mediaSequence;
        current.lastPlaylistMtimeMs = snapshot.playlistMtimeMs;
        cmafRetryCount.set(streamKey, 0);
        if (startupTimer) clearTimeout(startupTimer);
        startupTimer = null;
        console.log(
          `[CMAF] Ready for ${streamLogId(streamKey)} (${snapshot.segmentCount} segment(s)).`,
        );
      } else if (snapshot.ready && current.readyAt) {
        // A playlist rewrite by itself is not proof that media advanced. Count
        // progress only when segment identity/number/mtime or media sequence
        // moves forward. Keeping several independent signals avoids false stall
        // restarts when filesystem timestamp behavior alone is ambiguous.
        const segmentNumberAdvanced =
          snapshot.lastSegmentNumber > current.lastSegmentNumber;
        const segmentNameAdvanced =
          Boolean(snapshot.lastSegmentName) &&
          snapshot.lastSegmentName !== current.lastSegmentName &&
          snapshot.lastSegmentNumber >= current.lastSegmentNumber;
        const segmentMtimeAdvanced =
          snapshot.newestSegmentMtimeMs > current.lastSegmentMtimeMs;
        const mediaSequenceAdvanced =
          snapshot.mediaSequence !== null &&
          (current.lastMediaSequence === null ||
            snapshot.mediaSequence > current.lastMediaSequence);

        if (
          segmentNumberAdvanced ||
          segmentNameAdvanced ||
          segmentMtimeAdvanced ||
          mediaSequenceAdvanced
        ) {
          current.lastProgressAt = Date.now();
          current.lastSegmentMtimeMs = Math.max(
            current.lastSegmentMtimeMs,
            snapshot.newestSegmentMtimeMs,
          );
          if (snapshot.lastSegmentNumber >= current.lastSegmentNumber) {
            current.lastSegmentNumber = snapshot.lastSegmentNumber;
            current.lastSegmentName = snapshot.lastSegmentName;
          }
          if (
            snapshot.mediaSequence !== null &&
            (current.lastMediaSequence === null ||
              snapshot.mediaSequence > current.lastMediaSequence)
          ) {
            current.lastMediaSequence = snapshot.mediaSequence;
          }
        }

        // Retain playlist mtime for diagnostics/baseline visibility, but never
        // use it alone to keep a stalled worker healthy.
        current.lastPlaylistMtimeMs = Math.max(
          current.lastPlaylistMtimeMs,
          snapshot.playlistMtimeMs,
        );
      }

      if (
        current.readyAt &&
        Date.now() - current.lastProgressAt > CMAF_PROGRESS_TIMEOUT_MS
      ) {
        terminateForHealthFailure("stopped producing segment progress");
      }
    }, CMAF_WATCHDOG_INTERVAL_MS);
    watchdog.unref?.();
    state.watchdog = watchdog;

    proc.once("error", (err) => {
      stderrTail = `${stderrTail}\n${err.message}`.slice(-12000);
    });

    proc.once("exit", (code, signal) => {
      if (startupTimer) clearTimeout(startupTimer);
      if (watchdog) clearInterval(watchdog);

      const current = activeCmafProcesses.get(streamKey);
      if (current?.proc === proc) activeCmafProcesses.delete(streamKey);
      if (cmafStartupLocks.get(streamKey) === generation) {
        cmafStartupLocks.delete(streamKey);
      }

      const sameGeneration = bitrateCapGeneration.get(streamKey) === generation;
      const intentionalStop = cmafIntentionalStops.delete(streamKey);
      const cleanTail = redactStreamKeyFromText(stderrTail, streamKey)
        .replace(/\s+/g, " ")
        .trim()
        .slice(-1200);

      if (intentionalStop) {
        console.log(
          `[CMAF] Packager stopped for ${streamLogId(streamKey)} without retry.`,
        );
        return;
      }

      if (!sameGeneration) {
        console.log(
          `[CMAF] Packager exited for superseded ${streamLogId(streamKey)} generation.`,
        );
        return;
      }

      console.warn(
        `[CMAF] Packager exited for ${streamLogId(streamKey)} code=${code} signal=${signal || "none"}` +
          (cleanTail ? ` stderr=${cleanTail}` : ""),
      );
      scheduleCmafRetry(streamKey, generation, "worker exited");
    });

    return true;
  } catch (err) {
    if (startupTimer) clearTimeout(startupTimer);
    if (watchdog) clearInterval(watchdog);
    if (cmafStartupLocks.get(streamKey) === generation) {
      cmafStartupLocks.delete(streamKey);
    }
    if (proc && proc.exitCode === null) proc.kill("SIGTERM");
    scheduleCmafRetry(streamKey, generation, "startup failed");
    throw err;
  }
}

function stopCmafPackager(streamKey, reason = "canonical source ended") {
  cmafStartupLocks.delete(streamKey);
  cmafRetryCount.delete(streamKey);
  clearCmafRetryTimer(streamKey);
  cmafIntentionalStops.add(streamKey);

  const state = activeCmafProcesses.get(streamKey);
  if (!state) {
    cmafIntentionalStops.delete(streamKey);
    return false;
  }

  activeCmafProcesses.delete(streamKey);
  if (state.watchdog) clearInterval(state.watchdog);

  const proc = state.proc;
  if (proc && proc.exitCode === null && !proc.killed) {
    console.log(
      `[CMAF] Stopping packager for ${streamLogId(streamKey)} (${reason}).`,
    );

    proc.kill("SIGTERM");

    const forceKillTimer = setTimeout(() => {
      if (proc.exitCode === null) {
        console.warn(
          `[CMAF] Force-killing packager for ${streamLogId(streamKey)} after graceful shutdown timeout.`,
        );
        proc.kill("SIGKILL");
      }
    }, 5000);

    forceKillTimer.unref?.();
  }

  return true;
}

// NOTE: bitrateCapGeneration, bitrateCapEncoderGeneration, and
// isServerLoadTooHighForNewTranscode are declared further down this file
// but are only ever referenced here from inside function bodies invoked at
// runtime (never at module-load time), so by the time any of these actually
// run, every top-level const below has already been initialized.
// Real bug found via ChatGPT review (2026-08-03): this was called a "full"
// crash dump, but it only ever received `stderrTail` — already capped to
// 50KB in spawnFfmpegVariant below — so on a fast crash it could still
// miss ffmpeg's actual first error line if a lot of encoder-stats output
// came before it. Replaced with a real streaming-to-disk approach: every
// byte ffmpeg writes to stderr is written to this file AS IT ARRIVES, not
// reconstructed from an in-memory tail afterward.
const FFMPEG_CRASH_LOG_DIR = "/tmp/ffmpeg-crash-logs";

const createFfmpegLogFile = (label, streamKey) => {
  try {
    fs.mkdirSync(FFMPEG_CRASH_LOG_DIR, { recursive: true });
    const safeLabel = String(label).replace(/[^a-zA-Z0-9_-]/g, "_");
    const safeStreamKey = streamLogId(streamKey).replace(
      /[^a-zA-Z0-9_-]/g,
      "_",
    );
    const filePath = path.join(
      FFMPEG_CRASH_LOG_DIR,
      `${safeLabel}-${safeStreamKey}-${Date.now()}.log`,
    );
    return { filePath, stream: fs.createWriteStream(filePath, { flags: "a" }) };
  } catch (err) {
    console.error(
      `[FFMPEG-LOG] Unable to create log file for ${label}/${streamLogId(streamKey)}:`,
      err.message,
    );
    return { filePath: null, stream: null };
  }
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// ══════════════════════════════════════════
// SRS SOURCE READINESS GATE (added 2026-08-03, per ChatGPT review)
// Real gap found: retry decisions only ever checked `channels.is_live` in
// our own DB — which stays true through brief encoder reconnects, SRS
// source-setup delays, and other states where the raw stream isn't
// actually readable yet. That's a plausible contributor to ffmpeg's
// "Input/output error" crashes on this input — spawning against a source
// that LOOKS live in our DB but isn't actually delivering media yet.
// This asks SRS itself, not our DB, whether the raw stream is genuinely
// active and has actually received media before we spawn/retry ffmpeg
// against it.
// ══════════════════════════════════════════
async function getSrsRawStream(streamKey) {
  const response = await fetch(`${SRS_API_URL}/api/v1/streams/?count=1000`, {
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok) {
    throw new Error(`SRS streams API returned HTTP ${response.status}`);
  }
  const data = await response.json();
  return (data.streams || []).find(
    (stream) =>
      stream.name === streamKey &&
      (!stream.app || stream.app === "live") &&
      stream.publish?.active,
  );
}

async function waitForSrsRawStreamReady(
  streamKey,
  generation,
  { timeoutMs = 30000, pollMs = 1000 } = {},
) {
  const deadline = Date.now() + timeoutMs;
  let lastReason = "stream not found";
  let previousFrames = null;
  let previousRecvBytes = null;
  let observedAdvancement = false;

  while (Date.now() < deadline) {
    if (bitrateCapGeneration.get(streamKey) !== generation) {
      return {
        ready: false,
        superseded: true,
        reason: "broadcast generation was superseded",
      };
    }

    try {
      const stream = await getSrsRawStream(streamKey);

      if (!stream) {
        previousFrames = null;
        previousRecvBytes = null;
        observedAdvancement = false;
        lastReason = "raw stream is not actively published in SRS";
      } else {
        const recv30s = Number(
          stream.kbps?.recv_30s ?? stream.kbps?.recv30s ?? 0,
        );
        const frames = Number(stream.frames || 0);
        const recvBytes = Number(stream.recv_bytes || 0);
        const hasVideoMetadata = Boolean(stream.video?.codec);
        const hasAudioMetadata = Boolean(stream.audio?.codec);

        if (
          previousFrames !== null &&
          previousRecvBytes !== null &&
          (frames > previousFrames || recvBytes > previousRecvBytes)
        ) {
          observedAdvancement = true;
        }

        previousFrames = frames;
        previousRecvBytes = recvBytes;

        // SRS does not guarantee that its public counters refresh on every
        // one-second API poll. Requiring three consecutive counter increases
        // can therefore keep a healthy OBS source blocked forever. Instead,
        // require valid codec metadata, non-zero media counters/bitrate, and
        // at least one observed advancement during this readiness window.
        const mediaReady =
          hasVideoMetadata &&
          hasAudioMetadata &&
          recv30s > 0 &&
          frames > 0 &&
          recvBytes > 0 &&
          observedAdvancement;

        if (mediaReady) {
          return { ready: true, stream };
        }

        lastReason =
          `waiting for usable codec/media sample ` +
          `(advanced=${observedAdvancement}, recv_30s=${recv30s}kbps, ` +
          `frames=${frames}, video=${stream.video?.codec || "none"}, ` +
          `audio=${stream.audio?.codec || "none"})`;
      }
    } catch (err) {
      lastReason = err.message;
    }

    await sleep(pollMs);
  }

  return { ready: false, superseded: false, reason: lastReason };
}

// SRS may fire on_publish before codec metadata and the first keyframe are
// fully available. waitForSrsRawStreamReady() remains the startup gate; FFmpeg
// then reads the raw broadcast from SRS's local HLS endpoint. This avoids the
// production failure where RTMP playback connected successfully but delivered
// no media frames, while keeping readiness tied to the authoritative SRS
// publisher state rather than merely trusting the database flag.

// Detects an ffmpeg process that spawned successfully but never actually
// starts publishing to SRS — the exact failure mode found 2026-08-05: three
// ffmpeg processes sat alive with 0:00 CPU time for 15+ minutes, never
// exiting and never producing output, which made every existing check
// ("is the process object still alive?") report them as healthy forever.
// Only killing the zombie lets the periodic reconciler notice the rendition
// is genuinely missing and retry — this function does NOT retry itself, to
// avoid duplicating that logic.
const RENDITION_STARTUP_WATCHDOG_MS = 45000;
const RENDITION_STARTUP_POLL_MS = 2000;

async function watchRenditionStartupOrKill(
  retryKey,
  label,
  streamKey,
  proc,
  generation,
) {
  const renditionStreamName = `${streamKey}_${label}`;
  const deadline = Date.now() + RENDITION_STARTUP_WATCHDOG_MS;

  while (Date.now() < deadline) {
    await sleep(RENDITION_STARTUP_POLL_MS);

    // Stop watching if something else already superseded/replaced this attempt.
    if (activeTranscodeProcesses.get(retryKey) !== proc) return;
    if (bitrateCapGeneration.get(streamKey) !== generation) return;
    if (proc.exitCode !== null || proc.killed) return; // exited on its own — normal close handler deals with it

    const activeNow = await getSrsRawStream(renditionStreamName).catch(
      () => null,
    );
    if (activeNow) {
      markAbrRenditionReady(streamKey, label, generation);
      console.log(
        `[Transcode] ${label} confirmed publishing for ${streamLogId(streamKey)}; watchdog standing down.`,
      );
      return;
    }
  }

  if (activeTranscodeProcesses.get(retryKey) !== proc) return;
  if (bitrateCapGeneration.get(streamKey) !== generation) return;
  if (proc.exitCode !== null || proc.killed) return;

  markAbrRenditionRecovery(
    streamKey,
    label,
    generation,
    "startup_watchdog_timeout",
  );
  console.warn(
    `[Transcode] ${label} for ${streamLogId(streamKey)} produced no publish within ${RENDITION_STARTUP_WATCHDOG_MS}ms of spawning (pid ${proc.pid}) — treating as hung and killing it so the reconciler can retry.`,
  );
  activeTranscodeProcesses.delete(retryKey);
  proc.kill("SIGTERM");
  const forceKillTimer = setTimeout(() => {
    if (proc.exitCode === null) {
      console.warn(
        `[Transcode] Force-killing ${streamLogId(streamKey)}/${label} after watchdog SIGTERM timeout.`,
      );
      proc.kill("SIGKILL");
    }
  }, 5000);
  forceKillTimer.unref?.();
}

const spawnFfmpegVariant = async (label, streamKey, args, generation) => {
  const retryKey = `${streamKey}:${label}`;

  // The initial on_publish path, the periodic reconciler, and a delayed crash
  // retry can all notice the same missing rendition at nearly the same time.
  // Only one startup attempt may own a rendition for a broadcast generation.
  // Without this lock, two attempts can both pass readiness, and the later one
  // kills/replaces the healthy process started by the first. SRS then rejects
  // the duplicate publisher with an RTMP Input/output error, creating a retry
  // storm and eventually leaving WatchPage stuck on "Preparing stream".
  const startupGeneration = transcodeStartupLocks.get(retryKey);
  if (startupGeneration === generation) {
    console.debug(
      `[Transcode] ${label} startup already in progress for ${streamLogId(streamKey)}; skipping duplicate request.`,
    );
    return;
  }

  const existingProcess = activeTranscodeProcesses.get(retryKey);
  if (
    existingProcess &&
    existingProcess.exitCode === null &&
    !existingProcess.killed
  ) {
    console.debug(
      `[Transcode] ${label} is already running for ${streamLogId(streamKey)}; skipping duplicate startup.`,
    );
    return;
  }

  transcodeStartupLocks.set(retryKey, generation);

  try {
    // Abandon delayed work from an older OBS/broadcast session.
    if (bitrateCapGeneration.get(streamKey) !== generation) {
      console.log(
        `[Transcode] Skipping superseded ${label} session for ${streamLogId(streamKey)} (a newer broadcast session has since started).`,
      );
      return;
    }

    const readiness = await waitForSrsRawStreamReady(streamKey, generation);
    if (!readiness.ready) {
      if (!readiness.superseded) {
        // This is a recoverable startup race. The periodic ABR reconciler will
        // try again while the raw publisher remains live, so do not place a
        // transient condition in the Super Admin Recent Errors panel.
        console.warn(
          `[Transcode] ${label} startup deferred for ${streamLogId(streamKey)}: raw SRS source is not ready yet — ${readiness.reason}`,
        );
      }
      return;
    }

    // Re-check after the asynchronous readiness wait. Another path may have
    // completed startup while this attempt was waiting.
    const processAfterReadiness = activeTranscodeProcesses.get(retryKey);
    if (
      processAfterReadiness &&
      processAfterReadiness.exitCode === null &&
      !processAfterReadiness.killed
    ) {
      console.debug(
        `[Transcode] ${label} became active for ${streamLogId(streamKey)} while readiness was being checked; skipping duplicate spawn.`,
      );
      return;
    }

    if (isServerLoadTooHighForNewTranscode()) {
      console.warn(
        `[Transcode] Server load too high — deferring ${label} for ${streamLogId(streamKey)}.`,
      );
      return;
    }

    // Close the final readiness-to-spawn race. The source may unpublish after
    // waitForSrsRawStreamReady() succeeds but before FFmpeg is spawned.
    const sourceStillLive = await getSrsRawStream(streamKey).catch((err) => {
      console.warn(
        `[Transcode] Final SRS source check failed for ${label}/${streamLogId(streamKey)}:`,
        err.message,
      );
      return null;
    });

    if (
      !sourceStillLive ||
      bitrateCapGeneration.get(streamKey) !== generation
    ) {
      console.warn(
        `[Transcode] Aborting ${label} startup for ${streamLogId(streamKey)}: source disappeared or broadcast was superseded before FFmpeg spawn.`,
      );
      return;
    }

    // The readiness gate observed the raw source actively delivering media
    // (a single passing check, not repeated confirmations — see
    // waitForSrsRawStreamReady's hasMedia check above). Keep a short buffer
    // so all three rendition subscribers do not attach on the exact same
    // millisecond, without adding unnecessary delay before spawn now that
    // analyzeduration/probesize are back to their smaller, fast-start values.
    await sleep(500);

    if (bitrateCapGeneration.get(streamKey) !== generation) return;

    const processBeforeSpawn = activeTranscodeProcesses.get(retryKey);
    if (
      processBeforeSpawn &&
      processBeforeSpawn.exitCode === null &&
      !processBeforeSpawn.killed
    ) {
      console.debug(
        `[Transcode] ${label} is already active for ${streamLogId(streamKey)}; cancelling duplicate FFmpeg spawn.`,
      );
      return;
    }

    const inputIndex = args.indexOf("-i");
    const configuredInput =
      inputIndex >= 0 && inputIndex + 1 < args.length
        ? String(args[inputIndex + 1])
        : "";

    console.log(
      `[Transcode] Spawning ${label} for ${streamLogId(streamKey)} with media input ` +
        `${JSON.stringify(redactStreamKeyFromText(configuredInput, streamKey))}.`,
    );

    const proc = spawn("ffmpeg", args, {
      stdio: ["ignore", "ignore", "pipe"],
    });
    activeTranscodeProcesses.set(retryKey, proc);
    markAbrRenditionStarted(streamKey, label, generation);

    // The startup lock is no longer needed after the process has been recorded.
    if (transcodeStartupLocks.get(retryKey) === generation) {
      transcodeStartupLocks.delete(retryKey);
    }

    // Guards against the exact hang found 2026-08-05: ffmpeg spawning but
    // never actually publishing, which every other check in this file reads
    // as "healthy" since the process object never exits on its own.
    watchRenditionStartupOrKill(
      retryKey,
      label,
      streamKey,
      proc,
      generation,
    ).catch((err) =>
      console.error(
        `[Transcode] Startup watchdog failed for ${streamLogId(streamKey)}/${label}:`,
        err.message,
      ),
    );

    bitrateCapEncoderGeneration.set(
      streamKey,
      (bitrateCapEncoderGeneration.get(streamKey) || 0) + 1,
    );

    const { filePath: ffmpegLogPath, stream: ffmpegLogStream } =
      createFfmpegLogFile(label, streamKey);

    let stderrTail = "";
    proc.stderr.on("data", (chunk) => {
      const chunkText = chunk.toString();
      const safeChunkText = redactStreamKeyFromText(chunkText, streamKey);
      if (ffmpegLogStream && !ffmpegLogStream.destroyed) {
        ffmpegLogStream.write(safeChunkText);
      }
      stderrTail += safeChunkText;
      if (stderrTail.length > 50000) stderrTail = stderrTail.slice(-50000);
    });

    proc.stderr.on("error", (err) => {
      console.error(
        `[FFMPEG-LOG] stderr read failed for ${label}/${streamLogId(streamKey)}:`,
        err.message,
      );
    });

    proc.on("error", (err) => {
      markAbrRenditionRecovery(streamKey, label, generation, "spawn_error");
      console.error(
        `[Transcode] ${label} failed to spawn for ${streamLogId(streamKey)}:`,
        err.message,
      );
    });

    proc.on("close", async (code, signal) => {
      if (ffmpegLogStream && !ffmpegLogStream.destroyed) {
        ffmpegLogStream.end();
      }

      if (activeTranscodeProcesses.get(retryKey) === proc) {
        activeTranscodeProcesses.delete(retryKey);
      }

      if (code === 0 || code === null) {
        if (ffmpegLogPath) fs.promises.unlink(ffmpegLogPath).catch(() => {});
        return;
      }

      // A newer broadcast session owns this stream now.
      if (bitrateCapGeneration.get(streamKey) !== generation) return;

      // If another legitimate path already installed a replacement process,
      // this old process closing must not start a second retry chain.
      const replacementProcess = activeTranscodeProcesses.get(retryKey);
      if (
        replacementProcess &&
        replacementProcess !== proc &&
        replacementProcess.exitCode === null &&
        !replacementProcess.killed
      ) {
        console.debug(
          `[Transcode] ${label} replacement is already running for ${streamLogId(streamKey)}; suppressing stale retry.`,
        );
        return;
      }

      markAbrRenditionRecovery(streamKey, label, generation, "unexpected_exit");
      console.warn(
        `[Transcode] ${label} exited with code ${code}${signal ? ` (signal ${signal})` : ""} for ${streamLogId(streamKey)} — evaluating retry` +
          (ffmpegLogPath ? ` (full stderr written to ${ffmpegLogPath})` : "") +
          `\n--- ffmpeg stderr (last ~1500 chars) ---\n${stderrTail.slice(-1500)}`,
      );

      try {
        const readinessForRetry = await waitForSrsRawStreamReady(
          streamKey,
          generation,
          { timeoutMs: 15000, pollMs: 1000 },
        );

        if (!readinessForRetry.ready) {
          if (!readinessForRetry.superseded) {
            console.warn(
              `[Transcode] Not retrying ${label} for ${streamLogId(streamKey)}: raw source unavailable in SRS — ${readinessForRetry.reason}`,
            );
          }
          return;
        }

        const processBeforeRetry = activeTranscodeProcesses.get(retryKey);
        if (
          processBeforeRetry &&
          processBeforeRetry.exitCode === null &&
          !processBeforeRetry.killed
        ) {
          console.debug(
            `[Transcode] ${label} recovered through another path for ${streamLogId(streamKey)}; retry cancelled.`,
          );
          return;
        }

        const attempts = (transcodeRetryCount.get(retryKey) || 0) + 1;
        transcodeRetryCount.set(retryKey, attempts);

        if (attempts > MAX_TRANSCODE_RETRIES) {
          markAbrRenditionRetryExhausted(streamKey, label, generation);
          console.error(
            `[Transcode] Giving up on ${label} for ${streamLogId(streamKey)} after ${attempts} failed attempts — the ABR reconciler will continue periodic recovery checks.`,
          );
          notifySlack(`ffmpeg gave up on ABR transcode (${label})`, {
            stream_id: streamLogId(streamKey),
            label,
            attempts,
            timestamp: new Date().toISOString(),
          });
          return;
        }

        console.warn(
          `[Transcode] ${label} ended unexpectedly while source is still live — retrying (attempt ${attempts}/${MAX_TRANSCODE_RETRIES}) for ${streamLogId(streamKey)}`,
        );

        const retryTimer = setTimeout(
          () => spawnFfmpegVariant(label, streamKey, args, generation),
          3000,
        );
        retryTimer.unref?.();
      } catch (err) {
        console.error(
          `[Transcode] Failed readiness check for ${streamLogId(streamKey)} before retrying ${label}:`,
          err.message,
        );
      }
    });
  } finally {
    // Clear only the lock belonging to this exact broadcast generation. A
    // newer OBS session may already have installed its own startup lock.
    if (transcodeStartupLocks.get(retryKey) === generation) {
      transcodeStartupLocks.delete(retryKey);
    }
  }
};

// Input-side resilience for the local SRS HLS source. +genpts/discardcorrupt and
// avoid_negative_ts guard against timestamp irregularities inherited from OBS
// that could otherwise create downstream HLS/MSE discontinuities.
//
// Deliberately NO -rw_timeout here: an internal ffmpeg read/write timeout
// races against the external watchRenditionStartupOrKill() watchdog
// (RENDITION_STARTUP_WATCHDOG_MS, currently 45s) — whichever fires first
// wins, and a shorter internal timeout silently pre-empts the external one
// every time, defeating its clearer logging/reconciler handoff. Confirmed
// live 2026-08-06: adding "-rw_timeout"/"30000000" here caused ffmpeg to
// self-exit at exactly 30s (no SIGTERM in its log) well before the 45s
// external watchdog ever got a chance to act. One hang-detection mechanism
// should own this decision, not two independent timers.
const inputResilienceFlags = [
  "-analyzeduration",
  "3000000",
  "-probesize",
  "1000000",
  "-fflags",
  "+genpts+discardcorrupt",
  "-avoid_negative_ts",
  "make_zero",
];

// Produce a closed, deterministic two-second GOP for the platform's
// supported 30 fps live-ingest profile. This aligns encoder keyframes with
// SRS's two-second HLS fragments and avoids DTS/PTS complexity caused by
// B-frame reordering. The timestamp-based force remains as an additional
// safeguard if an incoming source briefly drifts.
const keyframeAlignmentFlags = [
  "-g",
  "60",
  "-keyint_min",
  "60",
  "-sc_threshold",
  "0",
  "-force_key_frames",
  "expr:gte(t,n_forced*2)",
  "-bf",
  "0",
];

// ══════════════════════════════════════════
// PLAN-DRIVEN ABR RENDITION LADDER (2026-08-03)
// Replaces the old split between autoTranscodeStream (fixed 720p/480p,
// Deluxe/Premium only) and autoCapBitrateStream (a separate bespoke hard-
// cap ffmpeg process for Essential, republishing to a distinct
// "live_capped" app). That split was also the single largest source of
// incidents in this codebase's history (crash-loop investigation, the
// sticky-app-not-resetting bug, the race-tolerance tuning all traced back
// to the bespoke bitrate-cap process specifically).
//
// Every plan now gets a real, bitrate-BOUNDED (-maxrate/-bufsize, not just
// -b:v) rendition ladder built from the exact same proven
// spawnFfmpegVariant path, deliberately matching how Wowza's own
// Transcoder works (every rung is a genuine encode at a paired
// resolution+bitrate) rather than the old "unbounded raw passthrough as
// top rendition" behavior, which also silently didn't enforce the
// bitrate ceilings advertised on the pricing page for Deluxe/Premium.
// Deliberately NO raw/unbounded fallback rendition for any plan — if
// every rendition's ffmpeg process dies at once (has happened — see the
// 2026-08-02 incident notes), that stream is briefly unavailable until
// they recover, same as Wowza, rather than quietly falling back to an
// unbounded stream that undercuts the whole point of a bitrate ceiling.
// ══════════════════════════════════════════

// Essential-tier's single rendition downscales resolution to match its
// bitrate ceiling (rather than keeping full source resolution at a
// starved bitrate) — deliberate choice, matches how a real ABR rung
// pairs resolution+bitrate together instead of the old bitrate-cap
// behavior of capping bitrate alone at whatever resolution the source
// happened to be.
function pickResolutionForBitrate(bitrateKbps) {
  if (bitrateKbps >= 6000) return "1920x1080";
  if (bitrateKbps >= 1800) return "1280x720";
  return "854x480";
}

// ── Source-fitted ABR ladder (2026-10-27) ──────────────────────────────
// The plan ladder always started at 1920x1080 (at the plan's bitrate
// ceiling) regardless of what the encoder actually sent, so a 720p church
// stream was UPSCALED to 1080p: the most expensive encode, no visible gain,
// and more CDN bandwidth for every viewer. The ladder is now fitted to the
// broadcast's real source size:
//   - the top rung never exceeds the source (encoded AT the source size,
//     bitrate capped for that size and never above the plan ceiling);
//   - lower rungs are kept only when genuinely smaller than the source;
//   - 1080p (or larger) sources keep the full plan ladder, unchanged;
//   - if the source size is unknown, the full plan ladder is used (the
//     previous behaviour), so nothing breaks.
// The source size is captured once per broadcast generation (just before
// the encoders start, when SRS already knows it) and every caller — encoder
// start, reconciler, master playlist, status pages — derives the ladder from
// the same stored value, so the playlist always matches what is encoded.
const streamSourceVideo = new Map(); // streamKey -> { width, height, generation }
const SOURCE_TOP_BITRATE_BY_HEIGHT = [
  [900, 5000],
  [720, 3500],
  [540, 2000],
  [0, 1200],
];
function parseResolution(value) {
  const match = /^(\d+)x(\d+)$/.exec(String(value || ""));
  return match ? { width: Number(match[1]), height: Number(match[2]) } : null;
}
function fitRenditionsToSource(renditions, video) {
  const sourceWidth = Number(video?.width) || 0;
  const sourceHeight = Number(video?.height) || 0;
  if (!renditions?.length || sourceWidth <= 0 || sourceHeight <= 0) {
    return renditions || [];
  }
  const even = (n) => Math.max(2, Math.floor(n / 2) * 2);
  const fitted = [];
  for (const rendition of renditions) {
    const size = parseResolution(rendition.resolution);
    if (!size) {
      fitted.push(rendition);
      continue;
    }
    if (rendition.label === "top") {
      if (size.height <= sourceHeight) {
        fitted.push(rendition);
        continue;
      }
      const tierCap = SOURCE_TOP_BITRATE_BY_HEIGHT.find(
        ([minHeight]) => sourceHeight >= minHeight,
      )[1];
      fitted.push({
        ...rendition,
        resolution: `${even(sourceWidth)}x${even(sourceHeight)}`,
        bitrateKbps: Math.min(
          Number(rendition.bitrateKbps) || tierCap,
          tierCap,
        ),
        fittedToSource: true,
      });
      continue;
    }
    if (size.height < sourceHeight) fitted.push(rendition);
  }
  return fitted;
}
function rememberStreamSourceVideo(streamKey, generation, video) {
  const width = Number(video?.width) || 0;
  const height = Number(video?.height) || 0;
  if (!streamKey || width <= 0 || height <= 0) return false;
  streamSourceVideo.set(String(streamKey), { width, height, generation });
  return true;
}
// Fits a plan ladder to this broadcast's stored source size. Entries from an
// earlier broadcast (different generation) are ignored.
function fitRenditionsForStream(renditions, streamKey) {
  const entry = streamKey ? streamSourceVideo.get(String(streamKey)) : null;
  if (!entry) return renditions;
  const currentGeneration = bitrateCapGeneration.get(String(streamKey));
  if (currentGeneration && entry.generation !== currentGeneration) {
    return renditions;
  }
  return fitRenditionsToSource(renditions, entry);
}
async function fetchSrsSourceVideo(streamKey) {
  const response = await fetch(
    `${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`,
    { signal: AbortSignal.timeout(3000) },
  );
  if (!response.ok) return null;
  const payload = await response.json();
  const stream = (payload.streams || []).find(
    (item) => item.name === streamKey && item.publish?.active,
  );
  return stream?.video?.width && stream?.video?.height ? stream.video : null;
}
// Reads the source size from SRS (a few short retries: SRS learns it from
// the first keyframe) and stores it for this generation. Never throws.
async function captureStreamSourceVideo(streamKey, generation) {
  for (let attempt = 0; attempt < 4; attempt += 1) {
    try {
      const video = await fetchSrsSourceVideo(streamKey);
      if (video && rememberStreamSourceVideo(streamKey, generation, video)) {
        return video;
      }
    } catch {
      // fall through to retry
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  console.warn(
    `[ABR] Source size unknown for ${streamLogId(streamKey)}; using the full plan ladder.`,
  );
  return null;
}
async function getRenditionPlanForOrg(organizationId, streamKey = null) {
  const renditions = await getPlanRenditionLadderForOrg(organizationId);
  return streamKey ? fitRenditionsForStream(renditions, streamKey) : renditions;
}
async function getPlanRenditionLadderForOrg(organizationId) {
  const plan = await getOrgStreamingPlan(organizationId);
  const capKbps = await getOrgMaxBitrateKbps(organizationId);

  if (plan.transcoding_enabled) {
    // Deluxe/Premium: full 3-rung ladder. Top rung is now bounded at the
    // org's actual plan bitrate ceiling (10Mb Deluxe / 15Mb Premium)
    // instead of being an unbounded raw passthrough; 720p/480p stay at
    // their existing fixed presets underneath it.
    return [
      {
        label: "top",
        bitrateKbps: capKbps || 3500,
        resolution: "1920x1080",
        transcodingProfileId: DEFAULT_TRANSCODING_PROFILE_ID,
      },
      {
        label: "720p",
        bitrateKbps: 2500,
        resolution: "1280x720",
        transcodingProfileId: DEFAULT_TRANSCODING_PROFILE_ID,
      },
      {
        label: "480p",
        bitrateKbps: 1200,
        resolution: "854x480",
        transcodingProfileId: DEFAULT_TRANSCODING_PROFILE_ID,
      },
    ];
  }

  if (capKbps) {
    // Essential: single rendition, resolution matched to its bitrate
    // ceiling — a one-rung ABR ladder rather than a separate mechanism.
    return [
      {
        label: "top",
        bitrateKbps: capKbps,
        resolution: pickResolutionForBitrate(capKbps),
        transcodingProfileId: DEFAULT_TRANSCODING_PROFILE_ID,
      },
    ];
  }

  return []; // no plan/cap resolved — nothing to spawn
}

// Diagnostic logging (added 2026-08-03, per ChatGPT review): verbose by
// default (cheap, no packet-level spam via -nostats), full debug only for
// streams explicitly listed in FFMPEG_DEBUG_STREAMS (comma-separated
// stream keys) — set via .env + `pm2 restart <name> --update-env`, not
// left on globally, since debug-level ffmpeg output is heavy for a
// long-running healthy stream.
function getFfmpegLogLevel(streamKey) {
  const debugStreams = new Set(
    String(process.env.FFMPEG_DEBUG_STREAMS || "")
      .split(",")
      .map((value) => value.trim())
      .filter(Boolean),
  );
  return debugStreams.has(streamKey)
    ? "repeat+level+debug"
    : "repeat+level+verbose";
}

// Phase 5C.6 — reusable transcoding profile foundation.
// Existing ABR labels and lifecycle stay unchanged. Node 01 has only the
// verified CPU/libx264 profile registered; future hardware profiles must be
// explicitly added only after the media node proves that encoder is usable.
const TRANSCODING_PROFILES = Object.freeze({
  "cpu-h264-balanced": Object.freeze({
    id: "cpu-h264-balanced",
    family: "h264",
    encoder: "libx264",
    preset: "veryfast",
    fps: 30,
    gopSeconds: 2,
    audioCodec: "aac",
    audioBitrateHigh: "128k",
    audioBitrateLow: "96k",
    bufferMultiplier: 2,
  }),
});

const DEFAULT_TRANSCODING_PROFILE_ID = "cpu-h264-balanced";

function getTranscodingProfile(profileId = DEFAULT_TRANSCODING_PROFILE_ID) {
  const requestedId = String(profileId || "").trim();
  return (
    TRANSCODING_PROFILES[requestedId] ||
    TRANSCODING_PROFILES[DEFAULT_TRANSCODING_PROFILE_ID]
  );
}

// Thread limits (2026-10-27 load test). With no -threads, every ABR process
// let x264 and the H.264 decoder start ~1.5x the CPU count in threads
// (~48 each on a 32-thread node), so 10 churches meant ~1,000 threads
// contending for 32 CPUs; one 10-stream run saturated (load 102, dropped
// frames) while a repeat run passed at 61% CPU. Real-time veryfast encoding
// needs far fewer: ~1 core for 720p30. Set ABR_FFMPEG_THREADS=auto in .env
// to restore the previous behaviour (no -threads options) without a deploy.
const ABR_FFMPEG_THREADS_AUTO =
  String(process.env.ABR_FFMPEG_THREADS || "")
    .trim()
    .toLowerCase() === "auto";
function abrThreadFlags(resolution) {
  if (ABR_FFMPEG_THREADS_AUTO) return { decoder: [], encoder: [] };
  const height = Number(String(resolution || "").split("x")[1]) || 0;
  const encoderThreads = height >= 1080 ? 6 : height >= 720 ? 4 : 2;
  return {
    decoder: ["-threads", "2"],
    encoder: ["-threads", String(encoderThreads)],
  };
}

function buildRenditionFfmpegArgs(
  streamKey,
  input,
  output,
  { bitrateKbps, resolution, transcodingProfileId },
) {
  const profile = getTranscodingProfile(transcodingProfileId);
  const threads = abrThreadFlags(resolution);
  const safeBitrateKbps = Math.max(1, Math.round(Number(bitrateKbps) || 1));
  const bufferKbps = Math.max(
    safeBitrateKbps,
    Math.round(safeBitrateKbps * profile.bufferMultiplier),
  );

  return [
    "-y",
    "-hide_banner",
    "-nostats",
    "-loglevel",
    getFfmpegLogLevel(streamKey),
    ...inputResilienceFlags,
    ...threads.decoder,
    "-i",
    input,
    "-map",
    "0:v:0",
    "-map",
    "0:a:0?",
    "-c:v",
    profile.encoder,
    ...threads.encoder,
    "-preset",
    profile.preset,
    ...keyframeAlignmentFlags,
    "-b:v",
    `${safeBitrateKbps}k`,
    "-maxrate",
    `${safeBitrateKbps}k`,
    "-bufsize",
    `${bufferKbps}k`,
    "-s",
    resolution,
    "-c:a",
    profile.audioCodec,
    "-b:a",
    safeBitrateKbps >= 2000
      ? profile.audioBitrateHigh
      : profile.audioBitrateLow,
    "-af",
    "aresample=async=1:first_pts=0",
    "-fps_mode",
    "cfr",
    "-r",
    String(profile.fps),
    "-f",
    "flv",
    output,
  ];
}

function getInternalHlsSourceUrl(streamKey) {
  return (
    `${SRS_INTERNAL_HLS_BASE_URL.replace(/\/$/, "")}/live/` +
    `${encodeURIComponent(streamKey)}.m3u8`
  );
}

// Phase 1 fix (2026-10-20): File Broadcast start and Manual Recording start
// called isSrsStreamLive(), which only ever existed as a private closure inside
// pull_source_service.js, so both routes threw ReferenceError (HTTP 500) on
// their normal path. Same semantics as that helper: true only when the raw
// "live" app publisher is active on this backend's local SRS. Any SRS/API
// failure is reported as "not live" rather than throwing.
async function isSrsStreamLive(streamKey) {
  const key = String(streamKey || "").trim();
  if (!key) return false;
  try {
    const response = await fetch(
      `${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`,
      {
        signal: AbortSignal.timeout(4000),
        cache: "no-store",
      },
    );
    if (!response.ok) return false;
    const data = await response.json();
    return (data.streams || []).some(
      (stream) =>
        stream.name === key &&
        stream.app === "live" &&
        stream.publish?.active === true,
    );
  } catch {
    return false;
  }
}

function spawnRenditionsForStream(streamKey, renditions, generation) {
  // Consume the raw source through SRS's local HLS endpoint. Production
  // verification showed this path immediately exposes valid H.264/AAC media,
  // while local RTMP playback can connect yet remain frame-starved indefinitely.
  const input = getInternalHlsSourceUrl(streamKey);

  renditions.forEach((rendition, index) => {
    const output = `rtmp://127.0.0.1:1935/live/${streamKey}_${rendition.label}`;
    const args = buildRenditionFfmpegArgs(streamKey, input, output, rendition);

    // Stagger subscribers slightly. Starting three HLS readers at precisely
    // the same instant was correlated with the first-session startup failure
    // on this SRS host. Each variant still performs its own readiness check,
    // lock, watchdog, and retry.
    const startDelayMs = index * 1250;
    const timer = setTimeout(() => {
      console.log(
        `[ABR] Starting ${rendition.label} (${rendition.bitrateKbps}kbps, ${rendition.resolution}) for: ${streamKey}`,
      );
      spawnFfmpegVariant(rendition.label, streamKey, args, generation);
    }, startDelayMs);
    timer.unref?.();
  });
}

// Periodic ABR reconciliation. This recovers the exact failure mode where a
// raw source is live but the initial startup path did not leave a running
// rendition process (for example after an SRS/backend restart race). It also
// recovers active broadcasts after the Node process itself restarts.
const abrRecoveryLastAttempt = new Map();
const ABR_RECOVERY_COOLDOWN_MS = 15000;

async function reconcileAbrTranscoders() {
  try {
    const response = await fetch(
      `${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`,
      {
        signal: AbortSignal.timeout(5000),
      },
    );
    if (!response.ok) {
      throw new Error(`SRS streams API returned HTTP ${response.status}`);
    }

    const payload = await response.json();
    const activeStreams = (payload.streams || []).filter(
      (item) => item.publish?.active,
    );
    const activeNames = new Set(activeStreams.map((item) => item.name));
    const rawStreams = activeStreams.filter(
      (item) => !isAbrRenditionStreamKey(item.name),
    );

    for (const raw of rawStreams) {
      const streamKey = raw.name;
      if (!streamKey) continue;

      const channelResult = await pool.query(
        `SELECT organization_id FROM channels WHERE stream_key = $1 LIMIT 1`,
        [streamKey],
      );
      const organizationId = channelResult.rows[0]?.organization_id;
      if (!organizationId) continue;

      let generation = bitrateCapGeneration.get(streamKey);
      if (!generation) {
        generation = 1;
        bitrateCapGeneration.set(streamKey, generation);
      }
      const knownSource = streamSourceVideo.get(String(streamKey));
      if (!knownSource || knownSource.generation !== generation) {
        rememberStreamSourceVideo(streamKey, generation, raw.video);
      }
      const renditions = await getRenditionPlanForOrg(
        organizationId,
        streamKey,
      );
      if (!renditions.length) continue;

      for (const rendition of renditions) {
        const retryKey = `${streamKey}:${rendition.label}`;
        const proc = activeTranscodeProcesses.get(retryKey);
        const processRunning = proc && proc.exitCode === null && !proc.killed;
        const startupInProgress =
          transcodeStartupLocks.get(retryKey) === generation;
        const renditionPublishing = activeNames.has(
          `${streamKey}_${rendition.label}`,
        );

        if (processRunning || startupInProgress || renditionPublishing)
          continue;

        const now = Date.now();
        const lastAttempt = abrRecoveryLastAttempt.get(retryKey) || 0;
        if (now - lastAttempt < ABR_RECOVERY_COOLDOWN_MS) continue;
        abrRecoveryLastAttempt.set(retryKey, now);

        // A reconciler-driven restart begins a fresh retry budget for this
        // missing rendition instead of inheriting a previously exhausted one.
        // Unified health remembers whether this rendition was previously ready,
        // so this can be classified as recovery instead of first startup.
        markAbrRenditionRecovery(streamKey, rendition.label, generation);
        transcodeRetryCount.delete(retryKey);

        const input = getInternalHlsSourceUrl(streamKey);
        const output = `rtmp://127.0.0.1:1935/live/${streamKey}_${rendition.label}`;
        const args = buildRenditionFfmpegArgs(
          streamKey,
          input,
          output,
          rendition,
        );

        console.warn(
          `[ABR-RECOVERY] Raw source ${streamLogId(streamKey)} is live but ${rendition.label} is missing — starting recovery.`,
        );
        spawnFfmpegVariant(rendition.label, streamKey, args, generation);
      }
    }
  } catch (error) {
    console.error("[ABR-RECOVERY] Reconciliation failed:", error.message);
  }
}

// ══════════════════════════════════════════
// BITRATE HARD CAP (real-time transcoding)
// Chosen over the softer "monitor and warn" approach — every stream gets
// forcibly re-encoded down to its plan's exact bitrate ceiling, published
// back into SRS as a second stream under the "live_capped" app. Viewers
// are served this capped copy (see the /api/hls/ proxy above, which tries
// live_capped first and falls back to raw live/ if no cap is running).
//
// Deliberately does NOT track/kill the spawned ffmpeg process explicitly:
// like the existing 720p/480p auto-transcode above, ffmpeg reading from
// the live source exits/retries through shared lifecycle handling once the source
// disconnects or its HLS input becomes unavailable.
// (on_unpublish), so no separate process-lifecycle management is needed.
//
// SAFETY FALLBACK: before spawning a new transcode, checks current server
// load. If the server is already heavily loaded (many concurrent
// transcodes), skips capping for this NEW stream rather than adding more
// load on top of an already-strained server — that stream is served
// uncapped (raw) instead of failing to start at all. This check only runs
// at stream-start; it does not kill already-running transcodes if load
// spikes afterward, since forcibly interrupting an active broadcast to
// relieve load is a worse failure mode than not capping one stream.
const MAX_LOAD_PER_CORE_FOR_NEW_TRANSCODE = 0.85;

const isServerLoadTooHighForNewTranscode = () => {
  const oneMinuteLoad = os.loadavg()[0];
  const coreCount = os.cpus().length || 1;
  const loadPerCore = oneMinuteLoad / coreCount;

  return loadPerCore > MAX_LOAD_PER_CORE_FOR_NEW_TRANSCODE;
};

// Reliable max-bitrate lookup — deliberately NOT reusing
// getOrgStreamingPlan() above, since that queries a `subscription_plans`
// table that's separate from the `plans` table used everywhere else in
// this integration, and isn't confirmed to be kept in sync. Uses the same
// LEFT JOIN + COALESCE fallback already proven correct in the bitrate
// compliance monitor.
const getOrgMaxBitrateKbps = async (organizationId) => {
  const result = await pool.query(
    `
    SELECT p.max_bitrate_kbps
    FROM organizations o
    LEFT JOIN subscriptions s ON s.organization_id = o.id
    JOIN plans p ON p.plan_key = COALESCE(s.plan_key, o.subscription_plan, 'starter')
    WHERE o.id = $1
    `,
    [organizationId],
  );

  return Number(result.rows[0]?.max_bitrate_kbps || 0);
};

// ══════════════════════════════════════════
// Shared generation counters, used by every rendition (regardless of
// plan/label) spawned via spawnFfmpegVariant above.
// ══════════════════════════════════════════

// Tracks which "broadcast session" is current for a given stream_key. A
// fresh on_publish bumps this; any retry chain from a PRIOR session
// checks this before acting and abandons itself if superseded. Without
// this, a brief encoder reconnect (a new on_publish) while an old failed
// transcode's retry chain is still in-flight would let both chains spawn
// ffmpeg processes publishing to the same output name concurrently — a
// real race that was actually happening (evidenced by the same stream
// logging "giving up" at both attempt 4 AND attempt 5, meaning two
// independent chains were both writing to the same counter).
const bitrateCapGeneration = new Map();
// Bumped every time a NEW ffmpeg process actually spawns for ANY of a
// stream_key's renditions (a crash+retry within the SAME broadcast
// counts — this is deliberately NOT the same thing as bitrateCapGeneration
// above, which only changes on a fresh on_publish). A restart here means
// the underlying encoded video has a genuine cut — new keyframe
// timing/GOP structure — that SRS's HLS output has no way to mark as
// EXT-X-DISCONTINUITY, so hls.js has no warning before it tries (and
// fails) to append across it. Exposed to the frontend via
// /api/public/watch and /api/srs/streams so a viewer's player can
// proactively remount (fresh MediaSource) instead of hitting a
// bufferAppendError reactively.
const bitrateCapEncoderGeneration = new Map();

// ── Helper: auto-sync recordings after stream ends ────────────────
// ══════════════════════════════════════════
// BUNNY STORAGE ARCHIVAL
// Uploads finished recordings to Bunny Storage, organized by
// organization slug and date, then removes the local copy to
// save server disk space.
// ══════════════════════════════════════════
// Resolves which Bunny storage zone credentials to use for a given
// organization — its own dedicated zone if one was provisioned, otherwise
// the shared platform zone (grandfathered orgs, or a new org where
// provisioning didn't succeed). Accepts either a full organization row or
// just the relevant bunny_* fields.
const getOrgBunnyZoneCreds = (org = {}) => {
  const hasOwnZone = Boolean(
    org.bunny_storage_zone_name && org.bunny_storage_zone_password,
  );

  return {
    hasOwnZone,
    zoneCreds: hasOwnZone
      ? {
          zoneName: org.bunny_storage_zone_name,
          hostname: org.bunny_storage_zone_hostname,
          apiKey: org.bunny_storage_zone_password,
        }
      : {},
    cdnBaseUrl: hasOwnZone
      ? org.bunny_recordings_cdn_url
      : BUNNY_RECORDINGS_CDN_URL,
  };
};

const uploadFileToBunnyStorage = async (
  localFilePath,
  remotePath,
  zoneCreds = {},
) => {
  const hostname = zoneCreds.hostname || BUNNY_STORAGE_HOSTNAME;
  const zoneName = zoneCreds.zoneName || BUNNY_STORAGE_ZONE;
  const apiKey = zoneCreds.apiKey || BUNNY_STORAGE_API_KEY;

  const stats = fs.statSync(localFilePath);
  const url = `https://${hostname}/${zoneName}/${remotePath}`;

  const response = await fetch(url, {
    method: "PUT",
    headers: {
      AccessKey: apiKey,
      "Content-Type": "application/octet-stream",
      "Content-Length": String(stats.size),
    },
    body: fs.createReadStream(localFilePath),
    duplex: "half",
  });

  if (!response.ok) {
    const text = await response.text().catch(() => "");
    throw new Error(`Bunny upload failed: ${response.status} ${text}`);
  }

  return true;
};

const deleteFileFromBunnyStorage = async (remotePath, zoneCreds = {}) => {
  const hostname = zoneCreds.hostname || BUNNY_STORAGE_HOSTNAME;
  const zoneName = zoneCreds.zoneName || BUNNY_STORAGE_ZONE;
  const apiKey = zoneCreds.apiKey || BUNNY_STORAGE_API_KEY;

  if (!remotePath || !apiKey) return;

  const url = `https://${hostname}/${zoneName}/${remotePath}`;

  try {
    const response = await fetch(url, {
      method: "DELETE",
      headers: { AccessKey: apiKey },
    });

    if (!response.ok && response.status !== 404) {
      const text = await response.text().catch(() => "");
      console.error(`[BUNNY] Delete failed: ${response.status} ${text}`);
    }
  } catch (err) {
    console.error("[BUNNY] Delete request error:", err.message);
  }
};

const archiveRecordingRow = async (recording) => {
  try {
    await pool.query(
      `UPDATE recordings SET archive_status = 'archiving' WHERE id = $1`,
      [recording.id],
    );

    const orgResult = await pool.query(
      `SELECT slug, bunny_storage_zone_name, bunny_storage_zone_hostname,
              bunny_storage_zone_password, bunny_recordings_cdn_url
       FROM organizations WHERE id = $1`,
      [recording.organization_id],
    );
    const org = orgResult.rows[0] || {};
    const orgSlug = org.slug || `org-${recording.organization_id}`;

    const { hasOwnZone, zoneCreds, cdnBaseUrl } = getOrgBunnyZoneCreds(org);

    const dateSource =
      recording.started_at || recording.created_at || new Date();
    const date = new Date(dateSource);
    const yyyy = date.getFullYear();
    const mm = String(date.getMonth() + 1).padStart(2, "0");
    const dd = String(date.getDate()).padStart(2, "0");

    const fileToArchive = recording.mp4_filepath || recording.filepath;
    const fileNameToArchive = recording.mp4_filename || recording.filename;

    if (!fileToArchive || !fs.existsSync(fileToArchive)) {
      throw new Error("Local file not found for archival");
    }

    const channelSlug = recording.stream_key || "unknown-channel";
    const isManualClip = recording.source === "manual_clip";

    // Manual clips get their own top-level folder so they're easy to
    // find/manage separately from regular auto-archived recordings —
    // requested explicitly, not the existing structure. Own-zone
    // recordings still don't need the org slug (the zone itself is
    // already org-specific); shared-zone ones still need it to keep
    // different orgs' files separated within one zone, same reasoning
    // as the existing path below.
    const remotePath = isManualClip
      ? hasOwnZone
        ? `manual recording/${channelSlug}/${yyyy}/${mm}/${dd}/${fileNameToArchive}`
        : `${orgSlug}/manual recording/${channelSlug}/${yyyy}/${mm}/${dd}/${fileNameToArchive}`
      : hasOwnZone
        ? `${channelSlug}/${yyyy}/${mm}/${dd}/${fileNameToArchive}`
        : `${orgSlug}/${channelSlug}/${yyyy}/${mm}/${dd}/${fileNameToArchive}`;

    await uploadFileToBunnyStorage(fileToArchive, remotePath, zoneCreds);

    // Delete local media now that upload succeeded. The thumbnail (a few
    // KB) stays: the Recordings list and replay pages load it from local
    // disk, and only the media itself lives in Bunny. Deleting a recording
    // still removes its thumbnail (see the recording delete routes).
    const filesToRemove = [recording.filepath, recording.mp4_filepath].filter(
      Boolean,
    );

    for (const filePath of filesToRemove) {
      if (fs.existsSync(filePath)) fs.unlinkSync(filePath);
    }

    const cdnUrl = `${cdnBaseUrl.replace(/\/$/, "")}/${remotePath}`;

    await pool.query(
      `UPDATE recordings
       SET archive_status = 'archived',
           bunny_storage_path = $1,
           bunny_cdn_url = $2,
           bunny_archived_at = NOW()
       WHERE id = $3`,
      [remotePath, cdnUrl, recording.id],
    );

    console.log(
      `[BUNNY] Archived recording #${recording.id} -> ${remotePath} (${hasOwnZone ? "own zone" : "shared zone"})`,
    );
  } catch (err) {
    console.error(
      `[BUNNY] Failed to archive recording #${recording.id}:`,
      err.message,
    );
    await pool
      .query(`UPDATE recordings SET archive_status = 'failed' WHERE id = $1`, [
        recording.id,
      ])
      .catch(() => {});
  }
};

const archiveReadyRecordingsForOrganization = async (organizationId) => {
  if (!BUNNY_STORAGE_API_KEY) return; // Bunny not configured, skip silently

  const result = await pool.query(
    `SELECT * FROM recordings
     WHERE organization_id = $1
       AND archive_status = 'local'
       AND (file_type = 'mp4' OR mp4_filename IS NOT NULL)
       AND processing_status = 'ready'
    `,
    [organizationId],
  );

  for (const recording of result.rows) {
    await archiveRecordingRow(recording);
  }
};

// Deletes raw local recording files for an organization's channels without
// ever creating `recordings` DB rows or archiving to Bunny — used when the
// org's plan doesn't include recording_enabled, so they don't accumulate
// local disk usage for a feature they haven't paid for. Mirrors the same
// "delete after we're done with it" pattern archiveRecordingRow already
// uses for the paid path.
// Same cleanup as cleanupUnrecordedFilesForOrganization above, but scoped
// to ONE channel's raw files only — used when a channel's own
// auto_record_enabled toggle is off, so it doesn't touch other channels
// in the same org that still have recording on.
const cleanupUnrecordedFilesForChannel = async (streamKey) => {
  try {
    for (const root of [RECORDINGS_LIVE_ROOT, RECORDINGS_LIVE_CAPPED_ROOT]) {
      const streamFolder = path.join(root, streamKey);
      if (
        !fs.existsSync(streamFolder) ||
        !fs.statSync(streamFolder).isDirectory()
      ) {
        continue;
      }

      for (const file of fs.readdirSync(streamFolder)) {
        if (file.endsWith(".tmp") || file.endsWith(".part")) continue;
        const filePath = path.join(streamFolder, file);
        try {
          if (fs.statSync(filePath).isFile()) fs.unlinkSync(filePath);
        } catch (fileErr) {
          console.error(
            `[RECORDING-GATE] Failed to remove ${filePath}:`,
            fileErr.message,
          );
        }
      }
    }
  } catch (err) {
    console.error(
      `[RECORDING-GATE] Per-channel cleanup failed for ${streamLogId(streamKey)}:`,
      err.message,
    );
  }
};

const cleanupUnrecordedFilesForOrganization = async (organizationId) => {
  try {
    const allowedChannels = await getAllowedChannelMap(organizationId);

    for (const root of [RECORDINGS_LIVE_ROOT, RECORDINGS_LIVE_CAPPED_ROOT]) {
      if (!fs.existsSync(root)) continue;

      for (const streamName of allowedChannels.keys()) {
        const streamFolder = path.join(root, streamName);
        if (
          !fs.existsSync(streamFolder) ||
          !fs.statSync(streamFolder).isDirectory()
        ) {
          continue;
        }

        for (const file of fs.readdirSync(streamFolder)) {
          if (file.endsWith(".tmp") || file.endsWith(".part")) continue; // still being written
          const filePath = path.join(streamFolder, file);
          try {
            if (fs.statSync(filePath).isFile()) fs.unlinkSync(filePath);
          } catch (fileErr) {
            console.error(
              `[RECORDING-GATE] Failed to remove ${filePath}:`,
              fileErr.message,
            );
          }
        }
      }
    }
  } catch (err) {
    console.error(
      `[RECORDING-GATE] Cleanup failed for org ${organizationId}:`,
      err.message,
    );
  }
};

const STORAGE_QUOTA_ALERT_COOLDOWN_HOURS = 24;
const STORAGE_QUOTA_WARNING_THRESHOLD = 0.8; // 80% — "approaching" tier

// Warns an org as they approach (80%) and then exceed (100%+) their plan's
// storage cap. Does NOT delete or block anything — recorded church/
// ministry services are real content, not a technical setting like
// bitrate, so this only notifies; overage is tracked for billing to
// invoice later, not enforced here. A cooldown per tier prevents
// re-alerting on every single new recording once already past a
// threshold. Each tier fires at most once per cooldown window, and both
// an in-app alert (plan_alerts, surfaced via /api/organization/alerts)
// and an email to the org's admins go out together — acknowledging the
// in-app alert does not mean the email was ever received, so email
// success is tracked separately via email_sent/email_sent_at.
const checkStorageQuota = async (organizationId, summary) => {
  if (!summary) return;

  const maxBytes = Number(summary.max_storage_gb || 0) * 1024 ** 3;
  const usedBytes = Number(summary.used_storage_bytes || 0);

  if (!maxBytes || usedBytes < maxBytes * STORAGE_QUOTA_WARNING_THRESHOLD) {
    return;
  }

  const isOverQuota = usedBytes >= maxBytes;
  const alertType = isOverQuota
    ? "storage_quota_warning"
    : "storage_quota_approaching";

  const recentAlert = await pool.query(
    `
    SELECT 1 FROM plan_alerts
    WHERE organization_id = $1
      AND alert_type = $2
      AND created_at > NOW() - INTERVAL '${STORAGE_QUOTA_ALERT_COOLDOWN_HOURS} hours'
    LIMIT 1
    `,
    [organizationId, alertType],
  );

  if (recentAlert.rows[0]) return; // already warned recently, don't spam

  const usedGb = (usedBytes / 1024 ** 3).toFixed(1);
  const maxGb = Number(summary.max_storage_gb || 0);
  const overageBytes = isOverQuota ? usedBytes - maxBytes : null;

  const message = isOverQuota
    ? `You've used ${usedGb}GB of your plan's ${maxGb}GB recording storage limit. New recordings will keep archiving normally — the overage will be billed separately. Delete old recordings or upgrade your plan to bring usage back within your limit.`
    : `You've used ${usedGb}GB of your plan's ${maxGb}GB recording storage limit (${Math.round((usedBytes / maxBytes) * 100)}%). No action needed yet — this is a heads-up before you reach your limit.`;

  const insertResult = await pool.query(
    `
    INSERT INTO plan_alerts (organization_id, alert_type, message, overage_bytes)
    VALUES ($1, $2, $3, $4)
    RETURNING id
    `,
    [organizationId, alertType, message, overageBytes],
  );

  console.log(
    `[STORAGE] ${isOverQuota ? "Overage" : "Approaching-quota"} alert recorded for org ${organizationId} (${usedGb}GB / ${maxGb}GB)`,
  );

  const adminEmails = await getOrganizationAdminEmails(organizationId);
  if (adminEmails) {
    const subject = isOverQuota
      ? "Storage limit reached — recording storage overage"
      : "Approaching your recording storage limit";

    const sent = await sendMailgunEmail({
      to: adminEmails,
      subject,
      text: message,
    });

    if (sent) {
      await pool.query(
        `UPDATE plan_alerts SET email_sent = TRUE, email_sent_at = NOW() WHERE id = $1`,
        [insertResult.rows[0].id],
      );
    }
  }
};

// ══════════════════════════════════════════
// BANDWIDTH QUOTA MONITOR (CDN + egress)
// Only meaningful for orgs with their own dedicated Bunny zones (see
// per-org zone provisioning) — Bunny's statistics are per-zone, so a
// grandfathered org sharing the platform zone can't be measured
// individually at all. Runs on a slow interval (bandwidth is a monthly
// quota, not a real-time concern like bitrate), checking usage since the
// start of the current calendar month.
//
// Same non-destructive philosophy as storage: WARNS only. Unlike
// storage, bandwidth already delivered can't be undone, and the only
// real "hard" enforcement option (disabling the pull zone) would take a
// church's public watch page and replay library offline entirely until
// next month or an upgrade — a much harsher action than anything else
// built so far. Not doing that without an explicit decision to.
// ══════════════════════════════════════════
const BANDWIDTH_POLL_INTERVAL_MS = 6 * 60 * 60 * 1000; // every 6 hours
const BANDWIDTH_ALERT_COOLDOWN_HOURS = 24;

const checkBandwidthQuotaForZone = async ({
  organizationId,
  pullZoneId,
  usedBytes,
  maxGb,
  alertType,
  label,
}) => {
  const maxBytes = Number(maxGb || 0) * 1024 ** 3;
  if (!pullZoneId || !maxBytes || usedBytes <= maxBytes) return;

  const recentAlert = await pool.query(
    `
    SELECT 1 FROM plan_alerts
    WHERE organization_id = $1
      AND alert_type = $2
      AND created_at > NOW() - INTERVAL '${BANDWIDTH_ALERT_COOLDOWN_HOURS} hours'
    LIMIT 1
    `,
    [organizationId, alertType],
  );

  if (recentAlert.rows[0]) return;

  const usedGb = (usedBytes / 1024 ** 3).toFixed(1);

  await pool.query(
    `INSERT INTO plan_alerts (organization_id, alert_type, message) VALUES ($1, $2, $3)`,
    [
      organizationId,
      alertType,
      `You've used ${usedGb}GB of your plan's ${maxGb}GB monthly ${label} limit. This resets at the start of next month, or upgrade your plan for a higher limit.`,
    ],
  );

  console.log(
    `[BANDWIDTH] ${label} quota warning recorded for org ${organizationId} (${usedGb}GB / ${maxGb}GB)`,
  );
};

const getBunnyBandwidthWithRetry = async (
  pullZoneId,
  dateFrom,
  dateTo,
  retries = 1,
) => {
  let lastError;

  for (let attempt = 0; attempt <= retries; attempt += 1) {
    try {
      return await bunny.getTotalBandwidthUsedBytes(
        pullZoneId,
        dateFrom,
        dateTo,
      );
    } catch (error) {
      lastError = error;
      if (attempt >= retries) throw error;

      console.warn(
        `[BANDWIDTH] Bunny statistics request for zone ${pullZoneId} failed; retrying in 2s: ${error?.cause?.message || error?.cause?.code || error.message}`,
      );
      await sleep(2000);
    }
  }

  throw lastError;
};

const pollBandwidthCompliance = async () => {
  if (!bunny.isBunnyAccountConfigured()) return;

  try {
    const result = await pool.query(
      `
      SELECT o.id AS organization_id, o.bunny_pull_zone_id,
             o.bunny_recordings_pull_zone_id,
             p.max_cdn_bandwidth_gb, p.max_egress_bandwidth_gb
      FROM organizations o
      LEFT JOIN subscriptions s ON s.organization_id = o.id
      JOIN plans p ON p.plan_key = COALESCE(s.plan_key, o.subscription_plan, 'starter')
      WHERE o.bunny_pull_zone_id IS NOT NULL
      `,
    );

    const now = new Date();
    const monthStart = new Date(now.getFullYear(), now.getMonth(), 1);

    for (const org of result.rows) {
      try {
        if (org.bunny_pull_zone_id) {
          const cdnBytes = await getBunnyBandwidthWithRetry(
            org.bunny_pull_zone_id,
            monthStart,
            now,
          );
          await checkBandwidthQuotaForZone({
            organizationId: org.organization_id,
            pullZoneId: org.bunny_pull_zone_id,
            usedBytes: cdnBytes,
            maxGb: org.max_cdn_bandwidth_gb,
            alertType: "cdn_bandwidth_warning",
            label: "CDN bandwidth",
          });
        }

        if (org.bunny_recordings_pull_zone_id) {
          const egressBytes = await getBunnyBandwidthWithRetry(
            org.bunny_recordings_pull_zone_id,
            monthStart,
            now,
          );
          await checkBandwidthQuotaForZone({
            organizationId: org.organization_id,
            pullZoneId: org.bunny_recordings_pull_zone_id,
            usedBytes: egressBytes,
            maxGb: org.max_egress_bandwidth_gb,
            alertType: "egress_bandwidth_warning",
            label: "recording egress bandwidth",
          });
        }
      } catch (orgErr) {
        console.warn(
          `[BANDWIDTH] Temporary check failure for org ${org.organization_id}:`,
          orgErr?.cause?.message || orgErr?.cause?.code || orgErr.message,
        );
      }
    }
  } catch (err) {
    console.warn(
      "[BANDWIDTH] Compliance poll temporarily unavailable:",
      err?.cause?.message || err?.cause?.code || err.message,
    );
  }
};

async function autoSyncRecordingsDelayed(
  organizationId,
  delayMs = 8000,
  channelId = null,
  streamKey = null,
) {
  setTimeout(async () => {
    try {
      const summary = await getOrganizationSubscriptionSummary(organizationId);

      if (!summary?.recording_enabled) {
        console.log(
          `[RECORDING-GATE] Org ${organizationId}'s plan (${summary?.plan_key || "unknown"}) does not include recording — cleaning up raw files instead of archiving.`,
        );
        await cleanupUnrecordedFilesForOrganization(organizationId);
        return;
      }

      // Plan allows recording org-wide, but this specific channel may
      // have its own "record all incoming streams" toggle off (Wowza-
      // parity, 2026-08-10) — clean up just this channel's raw files so
      // the scan below finds nothing to archive for it, while leaving
      // every other channel in the org completely unaffected.
      if (channelId && streamKey) {
        const channelResult = await pool.query(
          `SELECT auto_record_enabled FROM channels WHERE id = $1`,
          [channelId],
        );
        if (channelResult.rows[0]?.auto_record_enabled === false) {
          console.log(
            `[RECORDING-GATE] Channel ${channelId} has recording toggled off — cleaning up its raw files instead of archiving.`,
          );
          await cleanupUnrecordedFilesForChannel(streamKey);
        }
      }

      console.log(`[DVR] Auto-syncing recordings for org: ${organizationId}`);
      await scanRecordingFilesForOrganization(organizationId, {
        processReady: true,
      });

      // Archive newly-ready recordings to Bunny Storage (if configured)
      await archiveReadyRecordingsForOrganization(organizationId);

      // Storage quota check — re-fetch the summary so used_storage_bytes
      // reflects the recording we just archived. Deliberately a WARNING
      // only, same philosophy as the bitrate monitor: don't delete or
      // block a church's actual recorded content over a storage cap,
      // just flag it so they can clean up old recordings or upgrade.
      // (This is my judgment call, not something explicitly decided in
      // chat — flag if a harder cap is wanted, e.g. blocking new
      // recordings once significantly over quota.)
      const updatedSummary =
        await getOrganizationSubscriptionSummary(organizationId);
      await checkStorageQuota(organizationId, updatedSummary);

      // Notify dashboard via socket
      if (io)
        io.emit("recordings:updated", { organization_id: organizationId });
    } catch (err) {
      console.error("[DVR] Auto-sync error:", err.message);
    }
  }, delayMs);
}

// ══════════════════════════════════════════

// HLS PROXY - forwards viewer HLS requests to local SRS via public URL
const SRS_HLS_ORIGIN = process.env.SRS_HLS_ORIGIN || "http://localhost:8080";

// Segments are immutable once SRS finishes writing them. Without this,
// N concurrent viewers means N separate round trips to the home-network
// SRS origin (through ngrok) for the exact same .ts file, which is the
// main cause of stalling/buffer errors as viewer count grows. Cache each
// segment briefly so only the first request per segment hits the origin.
const segmentCache = new Map(); // segment filename -> { buffer, contentType, cachedAt }
const SEGMENT_CACHE_TTL_MS = 15000;

// CDN-facing (Bunny edge) cache duration for segment responses — separate
// from SEGMENT_CACHE_TTL_MS above, which only controls how long THIS
// Node process holds a segment in memory to absorb a concurrent-viewer
// burst. This constant controls how long Bunny's edge nodes themselves
// cache the response before re-checking with us. Since segments are
// immutable once written AND the cache key already includes the `_s`
// session tag (a filename reused by a NEW broadcast can never resolve to
// a PRIOR session's bytes — see the cacheKey comment below), there's no
// staleness risk from caching much longer than the in-memory TTL above.
// Longer edge caching directly reduces repeat origin round-trips for
// actively-watched streams. Bumped from 30s (2026-08-10, Storage & CDN
// review) — 30s was a safe-but-conservative default from before the
// session-tag staleness fix existed to justify going longer.
const SEGMENT_EDGE_CACHE_SECONDS = Math.max(300, HLS_DVR_WINDOW_SECONDS + 300);

// Same idea for the manifest itself: if N viewers are each polling the
// playlist every ~1-2s, that's N separate ngrok round trips per interval.
// We cache the RAW upstream text (not the per-viewer rewritten output,
// since SRS tags each viewer's lines with their own hls_ctx — caching
// the rewritten version would leak one viewer's session id into
// another's player). Each request still re-applies its own query string
// on top of the cached raw text.
const manifestCache = new Map(); // streamKey -> { text, cachedAt }
const MANIFEST_CACHE_TTL_MS = 1000;

// ══════════════════════════════════════════
// BUNNY SIGNED PLAYBACK URLS — Advanced (HMAC-SHA256) token auth on the
// dedicated HLS_CDN_HOSTNAME pull zone only (never the general API zone).
// Algorithm per Bunny's current docs (docs.bunny.net/cdn/security/
// token-authentication/advanced):
//   token = "HS256-" + base64url(HMAC-SHA256(security_key,
//              url_path + expires + "token_ignore_params=true"))
// We always sign with token_ignore_params=true so the signed message never
// depends on which OTHER query params happen to be on a given URL (e.g.
// our own `_s` session tag on segment URLs) — one consistent formula for
// every path, regardless of what else gets appended to it now or later.
// No-op (returns input unchanged) whenever BUNNY_HLS_TOKEN_KEY isn't set,
// so this is safe to deploy before the Bunny zone/key exist.
// ══════════════════════════════════════════
function signBunnyUrlPath(urlPath, expiresUnix) {
  const message = `${urlPath}${expiresUnix}token_ignore_params=true`;
  const hmac = crypto
    .createHmac("sha256", BUNNY_HLS_TOKEN_KEY)
    .update(message)
    .digest("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=/g, "");
  return `HS256-${hmac}`;
}

// urlPath must be the exact request path Bunny will see (leading slash,
// no domain, no query string) — e.g. "/api/hls/mystream.m3u8" or
// "/live/mystream_720p-0042.ts". Returns a query-string fragment
// ("?token=...&expires=...&token_ignore_params=true" or "&token=..." if
// existingQs already has a "?") to append to that path.
function appendBunnyToken(urlPath, existingQs = "") {
  if (!BUNNY_HLS_TOKEN_KEY) return existingQs;
  const expires = Math.floor(Date.now() / 1000) + HLS_TOKEN_TTL_SECONDS;
  // Phase 2: while a playback alias is active, the response rewrite turns
  // every stream key in this path into the playback ID before it reaches the
  // viewer, so sign exactly that public form or Bunny rejects the token.
  const signedPath = swapStreamKeyForPlaybackId(
    urlPath,
    getCurrentPlaybackAlias(),
  );
  const token = signBunnyUrlPath(signedPath, expires);
  const sep = existingQs ? "&" : "?";
  return `${existingQs}${sep}token=${encodeURIComponent(token)}&expires=${expires}&token_ignore_params=true`;
}

// AES-128 HLS content encryption (2026-08-10, Wowza-parity item 3) — SRS
// writes an #EXT-X-KEY line into every media playlist once hls_keys is on
// (see srs.conf), with a URI SRS builds from hls_key_url + the raw key
// filename (e.g. "http://host.docker.internal:5000/api/hls/key/live/
// mystream-0.key"). That internal-only host is never reachable by a real
// viewer's player — same reason every .ts segment line gets rewritten
// before a manifest reaches a client. This does the equivalent rewrite
// for the key line specifically: swap in the public, Bunny-Token-Auth-
// signed /api/hls/key/... route, leaving METHOD=/IV= untouched. Every
// manifest-serving route that rewrites segment URIs must also call this
// on each line, or playback breaks the moment SRS emits an encrypted
// stream — segments would load but never decrypt.
function rewriteHlsKeyLine(line, sessionToken = null) {
  const trimmed = line.trim();
  if (!trimmed.startsWith("#EXT-X-KEY")) return line;

  const uriMatch = trimmed.match(/URI="([^"]+)"/);
  if (!uriMatch) return line; // no URI to rewrite (e.g. METHOD=NONE), leave as-is

  const rawUri = uriMatch[1];
  const questionIndex = rawUri.indexOf("?");
  const uriPath = questionIndex >= 0 ? rawUri.slice(0, questionIndex) : rawUri;
  const keyFilename = uriPath.split("/").pop();
  // hls_key_file is "[app]/[stream]-[seq].key" — the app segment is
  // whatever directory SRS placed it under (matches hls_ts_file's own
  // [app] token), so take the path segment right before the filename
  // rather than assuming a fixed value.
  const pathParts = uriPath.split("/").filter(Boolean);
  const app = pathParts.length >= 2 ? pathParts[pathParts.length - 2] : "live";

  const keyPath = `/api/hls/key/${encodeURIComponent(app)}/${encodeURIComponent(keyFilename)}`;
  // QA fix (2026-12): key files are edge-cached for SEGMENT_EDGE_CACHE_SECONDS
  // (DVR window + 5 min) and SRS reuses "<stream>-<seq>.key" names when the
  // HLS sequence restarts on a new publish. Without a per-broadcast tag the
  // CDN can hand a NEW broadcast the OLD broadcast's AES key, so every
  // segment fails to decrypt. Tag keys exactly like segments (_s=...).
  const sessionQs =
    sessionToken !== null && sessionToken !== undefined
      ? `?${SESSION_QS_PARAM}=${encodeURIComponent(String(sessionToken))}`
      : "";
  const signedKeyUrl = `${keyPath}${appendBunnyToken(keyPath, sessionQs)}`;

  return line.replace(rawUri, signedKeyUrl);
}

// Once a broadcast has successfully resolved to either live_capped or
// live, stick with that SAME app for the rest of that broadcast rather
// than re-deciding on every poll. Silently flipping between the two apps
// mid-session — even from a single transient blip, not just a real
// crash — causes a genuine HLS playback discontinuity (different segment
// timeline/numbering), which real testing confirmed as a bufferStalledError
// in the player. Keyed by stream_key; invalidated whenever the channel
// starts a genuinely NEW broadcast (different live_started_at), so a
// fresh stream always gets to try live_capped again from scratch.
const stickyHlsApp = new Map(); // streamKey -> { app, liveStartedAtMs }

// How long a brand-new broadcast gets to bring its bitrate-cap transcode
// online before its startup lag is treated as a genuine failure and we
// commit to the uncapped fallback for the rest of that session. Comfortably
// covers the ~3s spawn delay plus time for ffmpeg to connect and produce
// its first HLS segment.
const HLS_CAPPED_STARTUP_GRACE_MS = 20 * 1000;

setInterval(() => {
  const now = Date.now();
  for (const [key, val] of segmentCache) {
    if (now - val.cachedAt > SEGMENT_CACHE_TTL_MS) segmentCache.delete(key);
  }
  for (const [key, val] of manifestCache) {
    if (now - val.cachedAt > MANIFEST_CACHE_TTL_MS) manifestCache.delete(key);
  }
}, 30000).unref();

// Lightweight, SRS-free session-info endpoint — purely for
// LivePlayer.jsx's fast discontinuity-detection poll (see
// SESSION_MARKER_POLL_MS there). Deliberately does NOT touch SRS or the
// manifest proxy at all: an earlier version of this fix had LivePlayer
// re-fetch the actual .m3u8 manifest every 1.5s to check this, but that
// created a genuinely new problem — each of those fetches was an
// anonymous, session-less request indistinguishable from a real new HLS
// viewer connecting and immediately disconnecting, confirmed via a flood
// of on_stop events in the SRS logs every ~1.5-10s for the entire
// broadcast. This endpoint answers directly from in-memory state instead,
// so polling it has zero effect on SRS, zero effect on viewer/session
// tracking, and is far cheaper besides.
// Viewer-side HLS error reporting — see LivePlayer.jsx's reportPlayerError.
// Turns any real playback error (bufferAppendError and friends) into a
// server-side log entry automatically, for any viewer, on any org, at any
// time — previously the ONLY way to see one of these was someone happening
// to have DevTools open at the exact moment it happened. Deliberately just
// logs (no new DB table) to match the existing BITRATE-CAP/Transcode]
// logging pattern, and is de-duped per stream+error type so a persistent
// issue doesn't flood the logs — but always logs immediately on a fatal
// error, since those are rare enough to want zero delay on.
const lastPlayerErrorLoggedAt = new Map(); // key: `${streamKey}:${errorType}`
const PLAYER_ERROR_DEDUPE_MS = 10000;

// These are normal hls.js recovery actions, not terminal playback failures.
// Keep them available as debug telemetry without placing them in the
// Super Admin Recent Errors ring buffer.
const INFORMATIONAL_PLAYER_EVENTS = new Set([
  "bufferStalledError",
  "bufferNudgeOnStall",
  "bufferSeekOverHole",
]);

app.post("/api/player/error-report", (req, res) => {
  try {
    const { streamKey, errorType, details, fatal, sessionInfo, playerKind } =
      req.body || {};

    if (!streamKey || !errorType) {
      return res
        .status(400)
        .json({ ok: false, message: "streamKey and errorType are required" });
    }

    if (!fatal && INFORMATIONAL_PLAYER_EVENTS.has(errorType)) {
      console.debug(
        `[PLAYER-RECOVERY] ${errorType} for ${streamKey}`,
        JSON.stringify({ details, sessionInfo, playerKind }),
      );

      return res.json({
        ok: true,
        ignored: true,
        classification: "recoverable_player_event",
      });
    }

    const dedupeKey = `${streamKey}:${errorType}`;
    const now = Date.now();
    const lastLoggedAt = lastPlayerErrorLoggedAt.get(dedupeKey) || 0;
    const shouldLog = fatal || now - lastLoggedAt > PLAYER_ERROR_DEDUPE_MS;

    if (shouldLog) {
      lastPlayerErrorLoggedAt.set(dedupeKey, now);
      console.error(
        `[PLAYER-ERROR] ${errorType} for ${streamKey} (fatal: ${Boolean(fatal)}, page: ${playerKind || "unknown"})`,
        JSON.stringify({ details, sessionInfo }),
      );
    }

    res.json({ ok: true });
  } catch (err) {
    console.error(
      "[PLAYER-ERROR] Failed to process error report:",
      err.message,
    );
    res.status(500).json({ ok: false });
  }
});

// Phase 5B.7b — protected CMAF/fMP4 delivery surface.
//
// This is deliberately parallel to the existing /api/hls compatibility/DVR
// path. It exposes only the three file shapes produced by the CMAF packager,
// fails closed when the organization is not entitled to reduced latency, and
// rewrites the local playlist into Bunny-signed public URLs. A per-broadcast
// session tag prevents a reused segment/init filename from resolving to bytes
// cached for an earlier broadcast.
async function getCmafDeliveryContext(streamKey) {
  const cleanStreamKey = String(streamKey || "")
    .trim()
    .slice(0, 255);
  if (!cleanStreamKey) return null;

  const channelResult = await queryWithRetry(
    `SELECT id, organization_id, is_live, live_started_at
     FROM channels
     WHERE stream_key = $1
     LIMIT 1`,
    [cleanStreamKey],
  );
  const channel = channelResult.rows[0];
  if (!channel?.organization_id) return null;

  const plan = await getOrgStreamingPlan(channel.organization_id);
  return {
    channel,
    entitled: Boolean(plan?.reduced_latency_enabled),
    outputDir: getCmafOutputDir(cleanStreamKey),
  };
}

function setCmafManifestHeaders(res) {
  res.setHeader("Content-Type", "application/vnd.apple.mpegurl");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
  res.setHeader("CDN-Cache-Control", "no-store");
  res.setHeader("Surrogate-Control", "no-store");
}

function setCmafMediaHeaders(res) {
  res.setHeader("Content-Type", "video/mp4");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader(
    "Cache-Control",
    `public, max-age=${SEGMENT_EDGE_CACHE_SECONDS}`,
  );
}

function buildSignedCmafMediaUrl(streamKey, filename, sessionToken) {
  const mediaPath = `/api/cmaf/${encodeURIComponent(streamKey)}/${encodeURIComponent(filename)}`;
  const sessionQs = `?${SESSION_QS_PARAM}=${encodeURIComponent(String(sessionToken || 0))}`;
  return `${mediaPath}${appendBunnyToken(mediaPath, sessionQs)}`;
}

function rewriteCmafManifestForDelivery(text, streamKey, sessionToken) {
  return String(text || "")
    .split(/\r?\n/)
    .map((line) => {
      const trimmed = line.trim();

      if (trimmed.startsWith("#EXT-X-MAP:")) {
        const uriMatch = line.match(/URI="([^"]+)"/);
        if (!uriMatch) return line;
        const filename = uriMatch[1].split("?")[0].split("/").pop();
        if (filename !== "init.mp4") return line;
        return line.replace(
          uriMatch[1],
          buildSignedCmafMediaUrl(streamKey, "init.mp4", sessionToken),
        );
      }

      if (!trimmed || trimmed.startsWith("#")) return line;

      const filename = trimmed.split("?")[0].split("/").pop();
      if (!/^seg-\d+\.m4s$/i.test(filename)) return line;
      return buildSignedCmafMediaUrl(streamKey, filename, sessionToken);
    })
    .join("\n");
}

app.get("/api/cmaf/:streamKey/index.m3u8", async (req, res) => {
  const { streamKey } = req.params;

  try {
    const context = await getCmafDeliveryContext(streamKey);
    if (!context) return res.status(404).send("CMAF stream not found");
    if (!context.entitled) {
      return res.status(403).send("Reduced-latency playback is not enabled");
    }
    if (!context.channel.is_live) {
      return res.status(404).send("CMAF stream is not live");
    }

    const snapshot = getCmafReadinessSnapshot(context.outputDir);
    if (!snapshot.ready) {
      res.setHeader("Retry-After", "2");
      return res.status(503).send("CMAF playlist is not ready yet");
    }

    const playlistPath = path.join(context.outputDir, "index.m3u8");
    const text = await fs.promises.readFile(playlistPath, "utf8");
    const sessionToken = context.channel.live_started_at
      ? new Date(context.channel.live_started_at).getTime()
      : 0;

    setCmafManifestHeaders(res);
    return res.send(
      rewriteCmafManifestForDelivery(text, streamKey, sessionToken),
    );
  } catch (err) {
    console.error(
      `[CMAF-DELIVERY] Manifest failed for ${streamLogId(streamKey)}:`,
      err.message,
    );
    return res.status(503).send("CMAF playlist temporarily unavailable");
  }
});

app.get("/api/cmaf/:streamKey/:filename", async (req, res) => {
  const { streamKey, filename } = req.params;

  // This endpoint is intentionally not a generic static-file server. Only the
  // exact immutable objects emitted by buildCmafFfmpegArgs() are reachable.
  if (filename !== "init.mp4" && !/^seg-\d+\.m4s$/i.test(filename)) {
    return res.status(400).send("Invalid CMAF media filename");
  }

  try {
    const context = await getCmafDeliveryContext(streamKey);
    if (!context) return res.status(404).send("CMAF stream not found");
    if (!context.entitled) {
      return res.status(403).send("Reduced-latency playback is not enabled");
    }

    const filePath = path.join(context.outputDir, filename);
    const resolvedRoot = path.resolve(context.outputDir) + path.sep;
    const resolvedFile = path.resolve(filePath);
    if (!resolvedFile.startsWith(resolvedRoot)) {
      return res.status(400).send("Invalid CMAF media path");
    }

    let stat;
    try {
      stat = await fs.promises.stat(resolvedFile);
    } catch (err) {
      if (err?.code === "ENOENT")
        return res.status(404).send("CMAF media unavailable");
      throw err;
    }
    if (!stat.isFile() || stat.size <= 0) {
      return res.status(404).send("CMAF media unavailable");
    }

    setCmafMediaHeaders(res);
    return res.sendFile(resolvedFile);
  } catch (err) {
    console.error(
      `[CMAF-DELIVERY] Media failed for ${streamLogId(streamKey)}:`,
      err.message,
    );
    return res.status(503).send("CMAF media temporarily unavailable");
  }
});

app.get("/api/hls/session/:streamKey", async (req, res) => {
  try {
    const { streamKey } = req.params;

    const result = await pool.query(
      `SELECT live_started_at FROM channels WHERE stream_key = $1`,
      [streamKey],
    );

    const liveStartedAtMs = result.rows[0]?.live_started_at
      ? new Date(result.rows[0].live_started_at).getTime()
      : 0;
    const encoderGeneration = bitrateCapEncoderGeneration.get(streamKey) || 0;

    res.setHeader("Cache-Control", "no-store");
    res.json({ ok: true, liveStartedAtMs, encoderGeneration });
  } catch (err) {
    res.status(500).json({ ok: false, message: err.message });
  }
});

app.get("/api/hls/:streamKey.m3u8", async (req, res) => {
  const { streamKey } = req.params;

  const qs = req.originalUrl.includes("?")
    ? "?" + req.originalUrl.split("?")[1]
    : "";

  try {
    let text;

    const cacheKey = `${streamKey}${qs}`;
    const cached = manifestCache.get(cacheKey);
    let resolvedApp;
    let resolvedLiveStartedAtMs;

    if (cached && Date.now() - cached.cachedAt < MANIFEST_CACHE_TTL_MS) {
      text = cached.text;
      resolvedApp = cached.resolvedApp;
      resolvedLiveStartedAtMs = cached.liveStartedAtMs;
    } else {
      const channelResult = await pool.query(
        `SELECT live_started_at FROM channels WHERE stream_key = $1`,
        [streamKey],
      );
      const liveStartedAt = channelResult.rows[0]?.live_started_at;
      const liveStartedAtMs = liveStartedAt
        ? new Date(liveStartedAt).getTime()
        : null;

      const sticky = stickyHlsApp.get(streamKey);
      const stickyValid =
        sticky && liveStartedAtMs && sticky.liveStartedAtMs === liveStartedAtMs;

      // live_capped is fully retired (2026-08-03 ABR-fold) — nothing
      // publishes to it anymore, so there's no second app to race
      // against here. Real bug found live (2026-08-03): this block used
      // to also check bitrateCapRetryCount/MAX_BITRATE_CAP_RETRIES to
      // decide whether live_capped had "given up" yet — both were deleted
      // when autoCapBitrateStream was retired, so that check threw a
      // ReferenceError on nearly every request through this route
      // (crashing the whole HLS proxy for any org still on this fallback
      // path). Simplified to just resolving directly to "live".
      const candidateApps = ["live"];

      let upstream = null;
      let upstreamUrl = null;

      for (const app of candidateApps) {
        const candidateUrl = `${SRS_HLS_ORIGIN}/${app}/${streamKey}.m3u8${qs}`;

        try {
          const candidateResponse = await fetch(candidateUrl, {
            signal: AbortSignal.timeout(20000),
            redirect: "follow",
            headers: {
              "ngrok-skip-browser-warning": "1",
              "User-Agent": "NLM-Streaming-Backend/1.0",
              Accept:
                "application/vnd.apple.mpegurl, application/x-mpegURL, */*",
            },
          });

          if (candidateResponse.ok) {
            upstream = candidateResponse;
            upstreamUrl = candidateUrl;
            resolvedApp = app;
            break;
          }
        } catch {
          // try the next candidate app (none left now, but keeps the loop
          // shape intact in case a second candidate is ever reintroduced)
        }
      }

      console.log("[HLS REQUEST]", {
        streamKey,
        resolvedApp,
        upstreamUrl,
        sticky: stickyValid ? sticky.app : null,
      });

      if (!upstream) {
        // A fresh broadcast whose bitrate-cap transcode hasn't come
        // online yet is NOT a genuine failure — it just needs a moment.
        // During this grace window, never commit to the raw fallback;
        // instead tell the player to wait and retry shortly (it already
        // handles this gracefully, showing "Waiting for stream
        // segments..."), so no viewer starts on the raw stream only to
        // get yanked over to live_capped moments later.
        const withinStartupGrace =
          !stickyValid &&
          liveStartedAtMs &&
          Date.now() - liveStartedAtMs < HLS_CAPPED_STARTUP_GRACE_MS;

        if (withinStartupGrace) {
          console.log(
            "[HLS] Within startup grace window, asking player to retry shortly",
            { streamKey },
          );
          return res.status(503).send("Stream starting, please retry shortly");
        }

        console.error("[HLS UPSTREAM ERROR]", {
          streamKey,
          triedApps: candidateApps,
        });

        return res.status(502).send("HLS unavailable");
      }

      // Commit to this app for the rest of the broadcast.
      if (liveStartedAtMs) {
        stickyHlsApp.set(streamKey, { app: resolvedApp, liveStartedAtMs });
      }

      resolvedLiveStartedAtMs = liveStartedAtMs;

      console.log("[HLS RESPONSE]", {
        status: upstream.status,
        contentType: upstream.headers.get("content-type"),
        finalUrl: upstream.url,
      });

      text = await upstream.text();

      const normalizedManifest = text.trimStart();
      const isMasterPlaylist =
        normalizedManifest.startsWith("#EXTM3U") &&
        normalizedManifest.includes("#EXT-X-STREAM-INF");
      const isMediaPlaylist =
        normalizedManifest.startsWith("#EXTM3U") &&
        normalizedManifest.includes("#EXT-X-TARGETDURATION") &&
        (normalizedManifest.includes("#EXTINF:") ||
          normalizedManifest.includes("#EXT-X-MAP:"));

      // SRS may briefly answer 200 with an incomplete playlist while a
      // publish/session is being established or torn down. Returning that
      // body as a successful manifest makes hls.js fail fatally with
      // "no levels found in manifest". Treat it as transient instead so the
      // player's normal manifest retry path can recover cleanly.
      if (!isMasterPlaylist && !isMediaPlaylist) {
        console.warn("[INCOMPLETE HLS PLAYLIST]", {
          streamKey,
          resolvedApp,
          finalUrl: upstream.url,
          preview: text.substring(0, 500),
        });
        res.setHeader("Retry-After", "2");
        return res
          .status(503)
          .send("HLS playlist is not ready yet, please retry shortly");
      }

      manifestCache.set(cacheKey, {
        text,
        resolvedApp,
        liveStartedAtMs: resolvedLiveStartedAtMs,
        cachedAt: Date.now(),
      });
    }

    // Revalidate cached manifests too. This prevents a transient incomplete
    // 200 response captured just before this deploy (or during a race inside
    // the cache TTL) from being served repeatedly as a valid playlist.
    const normalizedManifest = text.trimStart();
    const isMasterPlaylist =
      normalizedManifest.startsWith("#EXTM3U") &&
      normalizedManifest.includes("#EXT-X-STREAM-INF");
    const isMediaPlaylist =
      normalizedManifest.startsWith("#EXTM3U") &&
      normalizedManifest.includes("#EXT-X-TARGETDURATION") &&
      (normalizedManifest.includes("#EXTINF:") ||
        normalizedManifest.includes("#EXT-X-MAP:"));

    if (!isMasterPlaylist && !isMediaPlaylist) {
      manifestCache.delete(cacheKey);
      res.setHeader("Retry-After", "2");
      return res
        .status(503)
        .send("HLS playlist is not ready yet, please retry shortly");
    }

    res.setHeader("Content-Type", "application/vnd.apple.mpegurl");
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");

    const rewritten = text
      .split("\n")
      .map((line) => {
        const t = line.trim();

        if (t.startsWith("#EXT-X-KEY")) {
          return rewriteHlsKeyLine(line, resolvedLiveStartedAtMs || 0);
        }

        if (!t || t.startsWith("#")) {
          return line;
        }

        const questionIndex = t.indexOf("?");

        const pathPart = questionIndex >= 0 ? t.slice(0, questionIndex) : t;

        const suffix = questionIndex >= 0 ? t.slice(questionIndex) : "";

        if (pathPart.endsWith(".ts")) {
          const segmentName = pathPart.split("/").pop();
          // Tags each segment URL with this broadcast's liveStartedAt so the
          // segment proxy's cache (below) can never serve bytes from a PRIOR
          // session for a filename SRS happens to reuse (its HLS sequence
          // numbering resets per publish) — confirmed as a real risk since a
          // 10s OBS stop/restart is well inside the segment cache's 15s TTL.
          const sessionToken = resolvedLiveStartedAtMs || 0;
          const sessionSuffix = suffix
            ? `${suffix}&${SESSION_QS_PARAM}=${sessionToken}`
            : `?${SESSION_QS_PARAM}=${sessionToken}`;

          const segPath = `/api/hls/seg/${encodeURIComponent(resolvedApp)}/${encodeURIComponent(
            streamKey,
          )}/${encodeURIComponent(segmentName)}`;

          return `${segPath}${appendBunnyToken(segPath, sessionSuffix)}`;
        }

        if (pathPart.endsWith(".m3u8")) {
          const fileName = pathPart.split("/").pop();

          const variantKey = fileName.replace(/\.m3u8$/i, "");

          const subManifestPath = `/api/hls/${encodeURIComponent(variantKey)}.m3u8`;

          return `${subManifestPath}${appendBunnyToken(subManifestPath, suffix)}`;
        }

        return line;
      })
      .join("\n");

    return res.send(rewritten);
  } catch (err) {
    console.error("[HLS PROXY FAILED]", {
      name: err.name,
      message: err.message,
      cause: err.cause,
      origin: SRS_HLS_ORIGIN,
      streamKey,
    });

    return res.status(503).json({
      ok: false,
      message: "HLS unavailable: " + err.message,
    });
  }
});

app.get("/api/hls/key/:app/:filename", async (req, res) => {
  const { app, filename } = req.params;

  // Reject anything that isn't the .key filename shape SRS itself
  // generates (hls_key_file: [app]/[stream]-[seq].key in srs.conf) —
  // this route exists to proxy exactly one thing, not act as a general
  // file fetcher into SRS's internal http_server.
  if (!/^[\w-]+\.key$/.test(filename)) {
    return res.status(400).send("Invalid key filename");
  }

  try {
    const upstream = await fetch(`${SRS_HLS_ORIGIN}/${app}/${filename}`, {
      signal: AbortSignal.timeout(10000),
    });

    if (!upstream.ok) {
      console.error("[HLS KEY UPSTREAM ERROR]", {
        app,
        filename,
        status: upstream.status,
      });
      return res.status(upstream.status).send("Key unavailable");
    }

    const buffer = Buffer.from(await upstream.arrayBuffer());

    res.setHeader("Content-Type", "application/octet-stream");
    res.setHeader("Access-Control-Allow-Origin", "*");
    // Same edge-cache reasoning as segments: a given key file is static
    // for its whole hls_fragments_per_key window once SRS writes it, and
    // Bunny Token Auth already gates the initial signed request — no
    // staleness risk from caching this at the edge.
    res.setHeader(
      "Cache-Control",
      `public, max-age=${SEGMENT_EDGE_CACHE_SECONDS}`,
    );
    res.send(buffer);
  } catch (err) {
    res.status(503).send("Key temporarily unavailable, please retry shortly");
  }
});

app.get("/api/hls/seg/:app/:streamKey/:segment", async (req, res) => {
  const { app, streamKey, segment } = req.params;

  // _s is our own session tag (see the manifest rewrite above), not
  // something SRS understands — strip it before forwarding upstream, and
  // use it (not the raw filename alone) as the cache key so a filename
  // reused by a NEW broadcast session can never resolve to a PRIOR
  // session's cached bytes.
  const sessionToken = req.query[SESSION_QS_PARAM] || req.query._s || "0";
  const upstreamParams = new URLSearchParams(req.query);
  upstreamParams.delete(SESSION_QS_PARAM);
  upstreamParams.delete("_s");
  const upstreamQs = upstreamParams.toString()
    ? `?${upstreamParams.toString()}`
    : "";

  const cacheKey = `${app}/${streamKey}/${sessionToken}/${segment}`;
  const cached = segmentCache.get(cacheKey);
  if (cached) {
    res.setHeader("Content-Type", cached.contentType);
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader(
      "Cache-Control",
      `public, max-age=${SEGMENT_EDGE_CACHE_SECONDS}`,
    );
    res.setHeader("X-Segment-Cache", "HIT");
    return res.send(cached.buffer);
  }

  try {
    const upstream = await fetch(
      `${SRS_HLS_ORIGIN}/${app}/${segment}${upstreamQs}`,
      {
        signal: AbortSignal.timeout(10000),
      },
    );
    if (!upstream.ok) {
      console.error("[HLS SEGMENT UPSTREAM ERROR]", {
        app,
        streamKey,
        segment,
        status: upstream.status,
        upstreamUrl: `${SRS_HLS_ORIGIN}/${app}/${segment}${upstreamQs}`,
      });
      return res.status(upstream.status).send("Segment unavailable");
    }
    const contentType = "video/mp2t";
    res.setHeader("Content-Type", contentType);
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader(
      "Cache-Control",
      `public, max-age=${SEGMENT_EDGE_CACHE_SECONDS}`,
    );
    res.setHeader("X-Segment-Cache", "MISS");
    const buffer = Buffer.from(await upstream.arrayBuffer());
    segmentCache.set(cacheKey, {
      buffer,
      contentType,
      cachedAt: Date.now(),
    });
    res.send(buffer);
  } catch (err) {
    res
      .status(503)
      .json({ ok: false, message: "Segment unavailable: " + err.message });
  }
});
// STREAM TARGET SOURCE-HANDOFF CONTINUITY
//
// A Pull Source failover/failback briefly removes /live/<stream_key> from SRS.
// That transient on_unpublish must NOT be treated as a real broadcast end,
// otherwise YouTube/Facebook workers are intentionally stopped and OAuth
// platform broadcasts are ended. Preserve targets while the Pull Source HA
// controller is actively recovering, then let each target's existing
// source-side reconnect loop attach to the restored canonical stream.
//
// Manual Pull Source Stop remains a real end because stopSource() has already
// moved the source out of an active/recovering state before SRS on_unpublish.
const STREAM_TARGET_HANDOFF_GRACE_MS = Math.max(
  10000,
  Number(process.env.STREAM_TARGET_HANDOFF_GRACE_MS || 30000),
);
const STREAM_TARGET_HANDOFF_RECHECK_MS = Math.max(
  3000,
  Number(process.env.STREAM_TARGET_HANDOFF_RECHECK_MS || 10000),
);
const STREAM_TARGET_HANDOFF_MAX_MS = Math.max(
  STREAM_TARGET_HANDOFF_GRACE_MS,
  Number(process.env.STREAM_TARGET_HANDOFF_MAX_MS || 90000),
);

// A failover can involve more than one canonical unpublish/re-publish cycle:
// Primary disappears -> Backup republishes -> Primary probe/failback swaps the
// source again. The first successful republish therefore must not immediately
// make the next unpublish look like a brand-new broadcast end.
const STREAM_TARGET_HANDOFF_STABILITY_MS = Math.max(
  5000,
  Number(process.env.STREAM_TARGET_HANDOFF_STABILITY_MS || 20000),
);

// QA fix (2026-12): direct-encoder reconnect grace. Previously only Pull
// Source HA channels were preserved across a brief on_unpublish. A plain
// OBS/vMix/hardware encoder that dropped for even one second was finalized
// immediately: ABR killed, every restream target (YouTube/Facebook) stopped,
// viewers sent stream:offline, recordings finalized — and the reconnect a
// few seconds later started a brand-new broadcast (and could auto-fire a new
// Facebook/YouTube live video). Wowza keeps the stream and its targets alive
// across short encoder reconnects; this does the same by reusing the
// existing deferred-finalize path. Set ENCODER_RECONNECT_GRACE_MS=0 to
// restore the old immediate-finalize behaviour.
const ENCODER_RECONNECT_GRACE_MS = (() => {
  const raw = Number(process.env.ENCODER_RECONNECT_GRACE_MS ?? 30000);
  if (!Number.isFinite(raw) || raw <= 0) return 0;
  return Math.min(Math.max(raw, 5000), 300000);
})();

const streamTargetHandoffStops = new Map();
const streamHandoffStability = new Map();

// Explicit operator/API stop intent. Pull Source service already has an internal
// `manualStop` flag, but that flag is not exposed to server.js and the SRS
// on_unpublish webhook can race the DB updates performed by stopSource().
// Track intent here BEFORE the worker is terminated so the logical-broadcast
// classifier can reliably distinguish:
//   transport/source failure -> preserve HA session
//   operator Disable/Delete/Stop -> finalize broadcast
const PULL_SOURCE_INTENTIONAL_STOP_TTL_MS = Math.max(
  10000,
  Number(process.env.PULL_SOURCE_INTENTIONAL_STOP_TTL_MS || 30000),
);
const pullSourceIntentionalStops = new Map();

function markPullSourceIntentionalStop(channelId, reason = "manual_stop") {
  const id = Number(channelId);
  if (!Number.isInteger(id) || id <= 0) return;

  pullSourceIntentionalStops.set(id, {
    reason: String(reason || "manual_stop"),
    expiresAt: Date.now() + PULL_SOURCE_INTENTIONAL_STOP_TTL_MS,
  });
}

function clearPullSourceIntentionalStop(channelId) {
  const id = Number(channelId);
  if (Number.isInteger(id) && id > 0) {
    pullSourceIntentionalStops.delete(id);
  }
}

function getPullSourceIntentionalStop(channelId) {
  const id = Number(channelId);
  const entry = pullSourceIntentionalStops.get(id);
  if (!entry) return null;

  if (Date.now() >= Number(entry.expiresAt || 0)) {
    pullSourceIntentionalStops.delete(id);
    return null;
  }

  return entry;
}

// Reasons written by pull_source_service when a canonical channel is actively
// owned/recovered by the Pull Source state machine. `source_stopped` is
// deliberately absent: after an intentional stop a later direct OBS/RTMP
// broadcast must not inherit Pull Source HA preservation.
const PULL_SOURCE_MANAGED_SWITCH_REASONS = new Set([
  "source_start",
  "source_switch",
  "automatic_failover",
  "automatic_failback",
  "automatic_source_recovery",
  "retry_current_source",
]);

function markStreamHandoffStabilizing(streamKey) {
  streamHandoffStability.set(
    streamKey,
    Date.now() + STREAM_TARGET_HANDOFF_STABILITY_MS,
  );
}

function isStreamHandoffStabilizing(streamKey) {
  const until = Number(streamHandoffStability.get(streamKey) || 0);
  if (!until) return false;

  if (Date.now() >= until) {
    streamHandoffStability.delete(streamKey);
    return false;
  }

  return true;
}

function clearStreamHandoffStability(streamKey) {
  streamHandoffStability.delete(streamKey);
}

async function getPullSourceHandoffState(channelId) {
  const result = await pool.query(
    `
    SELECT
      f.enabled,
      f.active_source_id,
      f.last_switch_reason,
      f.last_switch_at,
      COUNT(ps.id) FILTER (
        WHERE ps.enabled = TRUE
          AND COALESCE(ps.auto_reconnect, FALSE) = TRUE
      )::int AS enabled_reconnect_sources,
      COALESCE(
        BOOL_OR(
          ps.enabled = TRUE
          AND COALESCE(ps.auto_reconnect, FALSE) = TRUE
          AND (
            COALESCE(ps.is_active_source, FALSE) = TRUE
            OR COALESCE(ps.is_running, FALSE) = TRUE
            OR COALESCE(ps.status, '') IN (
              'starting',
              'streaming',
              'reconnecting',
              'waiting'
            )
          )
        ),
        FALSE
      ) AS recovery_expected
    FROM channel_source_failover f
    LEFT JOIN channel_pull_sources ps
      ON ps.channel_id = f.channel_id
    WHERE f.channel_id = $1
    GROUP BY
      f.channel_id,
      f.enabled,
      f.active_source_id,
      f.last_switch_reason,
      f.last_switch_at
    LIMIT 1
    `,
    [channelId],
  );

  const row = result.rows[0];
  const activeSourceId = row?.active_source_id ?? null;
  const lastSwitchReason = String(row?.last_switch_reason || "");
  const enabledReconnectSources = Number(row?.enabled_reconnect_sources || 0);

  // `recoveryExpected` is an instantaneous worker-health observation and may
  // legitimately flicker false between FFmpeg exit, DB state update, and SRS
  // on_unpublish. `managedSession` answers the different question we actually
  // need for logical broadcast continuity: is this live channel owned by the
  // Pull Source HA state machine?
  const managedSession = Boolean(
    activeSourceId != null ||
    PULL_SOURCE_MANAGED_SWITCH_REASONS.has(lastSwitchReason),
  );

  return {
    enabled: Boolean(row?.enabled),
    activeSourceId,
    recoveryExpected: Boolean(row?.recovery_expected),
    managedSession,
    enabledReconnectSources,
    lastSwitchReason: lastSwitchReason || null,
    lastSwitchAt: row?.last_switch_at || null,
  };
}

// Final destructive cleanup for a TRUE canonical-source end.
//
// Pull Source HA transitions must NOT call this immediately: they preserve the
// logical broadcast while Primary/Backup is being recovered. The same helper is
// used after the HA grace window expires so a failed recovery still eventually
// becomes a normal offline event instead of leaving stale live state forever.
async function finalizeCanonicalStreamEnd(
  streamKey,
  { reason = "source unpublished", stopTargets = true } = {},
) {
  clearStreamHandoffStability(streamKey);

  // Changing this generation tells delayed ABR startup/retry work that the
  // previous broadcast really ended. It is deliberately NOT changed during an
  // HA handoff, which keeps viewer/DVR session identity stable.
  const endedGeneration = (bitrateCapGeneration.get(streamKey) || 0) + 1;
  bitrateCapGeneration.set(streamKey, endedGeneration);

  // Phase 5B.6f — stop the parallel CMAF/fMP4 packager only when the
  // canonical broadcast truly ends. HA handoff paths intentionally do not
  // call finalizeCanonicalStreamEnd(), so a brief source handoff does not
  // tear down the reduced-latency packaging lifecycle.
  stopCmafPackager(streamKey, reason);

  for (const key of transcodeRetryCount.keys()) {
    if (key.startsWith(`${streamKey}:`)) {
      transcodeRetryCount.delete(key);
    }
  }

  for (const key of abrRecoveryLastAttempt.keys()) {
    if (key.startsWith(`${streamKey}:`)) {
      abrRecoveryLastAttempt.delete(key);
    }
  }

  for (const key of transcodeStartupLocks.keys()) {
    if (key.startsWith(`${streamKey}:`)) {
      transcodeStartupLocks.delete(key);
    }
  }

  clearAbrRenditionLifecycle(streamKey);

  // Stop renditions only for a real end. During HA they are allowed to ride out
  // the brief source gap or exit naturally and be recovered when the canonical
  // publisher returns.
  for (const [key, proc] of activeTranscodeProcesses.entries()) {
    if (!key.startsWith(`${streamKey}:`)) continue;

    if (proc && proc.exitCode === null) {
      console.log(
        `[Transcode] Stopping ${streamLogId(streamKey)}/${key.slice(String(streamKey).length + 1)} because raw source ${streamLogId(streamKey)} ended (${reason}).`,
      );

      proc.kill("SIGTERM");

      const forceKillTimer = setTimeout(() => {
        if (proc.exitCode === null) {
          console.warn(
            `[Transcode] Force-killing ${streamLogId(streamKey)}/${key.slice(String(streamKey).length + 1)} after graceful shutdown timeout.`,
          );
          proc.kill("SIGKILL");
        }
      }, 5000);
      forceKillTimer.unref();
    }

    activeTranscodeProcesses.delete(key);
  }

  stickyHlsApp.delete(streamKey);

  for (const key of manifestCache.keys()) {
    if (
      key === streamKey ||
      key.startsWith(`${streamKey}?`) ||
      key.startsWith(`${streamKey}_`)
    ) {
      manifestCache.delete(key);
    }
  }

  for (const key of segmentCache.keys()) {
    if (key.includes(`/${streamKey}/`) || key.includes(`/${streamKey}_`)) {
      segmentCache.delete(key);
    }
  }

  const channelResult = await pool.query(
    `UPDATE channels
     SET is_live = FALSE,
         live_started_at = NULL
     WHERE stream_key = $1
     RETURNING id, organization_id`,
    [streamKey],
  );

  const orgId = channelResult.rows[0]?.organization_id;
  const endedChannelId = channelResult.rows[0]?.id;

  if (endedChannelId) {
    clearPullSourceIntentionalStop(endedChannelId);
  }

  if (stopTargets && endedChannelId) {
    await streamTargetManager
      .stopChannelTargets(endedChannelId)
      .catch((err) =>
        console.error(
          `[STREAM-TARGET] Auto-stop failed for channel ${endedChannelId}:`,
          err.message,
        ),
      );
  }

  if (io) {
    io.emit("stream:offline", {
      stream_key: streamKey,
      organization_id: orgId,
    });
  }

  if (orgId) {
    autoSyncRecordingsDelayed(orgId, 8000, endedChannelId, streamKey);
  }

  console.log(`[SRS] Stream offline: ${streamLogId(streamKey)} (${reason})`);

  return {
    channelId: endedChannelId || null,
    organizationId: orgId || null,
    endedGeneration,
  };
}

function clearDeferredStreamTargetStop(streamKey, reason = "source recovered") {
  const pending = streamTargetHandoffStops.get(streamKey);
  if (!pending) return false;

  if (pending.timer) clearTimeout(pending.timer);
  streamTargetHandoffStops.delete(streamKey);
  markStreamHandoffStabilizing(streamKey);

  console.log(
    `[STREAM-TARGET-HANDOFF] Preserving targets for ${streamLogId(streamKey)}: ${reason}. ` +
      `Keeping HA stabilization guard for ${Math.round(
        STREAM_TARGET_HANDOFF_STABILITY_MS / 1000,
      )}s.`,
  );
  return true;
}

function scheduleDeferredStreamTargetStop(
  streamKey,
  channelId,
  { graceMs = STREAM_TARGET_HANDOFF_GRACE_MS, reason = "pull_source_ha" } = {},
) {
  const existing = streamTargetHandoffStops.get(streamKey);
  if (existing?.timer) clearTimeout(existing.timer);

  const startedAt = existing?.startedAt || Date.now();

  const scheduleCheck = (delayMs) => {
    const timer = setTimeout(async () => {
      const pending = streamTargetHandoffStops.get(streamKey);
      if (!pending || pending.timer !== timer) return;

      try {
        const rawStream = await getSrsRawStream(streamKey).catch(() => null);

        if (rawStream) {
          clearDeferredStreamTargetStop(
            streamKey,
            "canonical SRS stream returned during Pull Source handoff",
          );
          return;
        }

        const handoff = await getPullSourceHandoffState(channelId);
        const elapsedMs = Date.now() - startedAt;

        if (
          handoff.enabled &&
          handoff.recoveryExpected &&
          elapsedMs < STREAM_TARGET_HANDOFF_MAX_MS
        ) {
          console.log(
            `[STREAM-TARGET-HANDOFF] ${streamLogId(streamKey)} still recovering ` +
              `(${Math.round(elapsedMs / 1000)}s); keeping downstream targets alive.`,
          );
          scheduleCheck(STREAM_TARGET_HANDOFF_RECHECK_MS);
          return;
        }

        streamTargetHandoffStops.delete(streamKey);

        console.log(
          `[STREAM-TARGET-HANDOFF] Recovery window ended for ${streamLogId(streamKey)}; ` +
            `finalizing the channel as a real source end.`,
        );

        await finalizeCanonicalStreamEnd(streamKey, {
          reason: "Pull Source HA recovery window expired",
          stopTargets: true,
        });
      } catch (err) {
        const elapsedMs = Date.now() - startedAt;

        if (elapsedMs < STREAM_TARGET_HANDOFF_MAX_MS) {
          console.error(
            `[STREAM-TARGET-HANDOFF] Recovery check failed for ${streamLogId(streamKey)}; ` +
              `retrying without ending targets:`,
            err.message,
          );
          scheduleCheck(STREAM_TARGET_HANDOFF_RECHECK_MS);
          return;
        }

        streamTargetHandoffStops.delete(streamKey);
        console.error(
          `[STREAM-TARGET-HANDOFF] Recovery check timed out for ${streamLogId(streamKey)}; ` +
            `falling back to normal target stop:`,
          err.message,
        );

        finalizeCanonicalStreamEnd(streamKey, {
          reason: "Pull Source HA recovery check timed out",
          stopTargets: true,
        }).catch((finalizeErr) =>
          console.error(
            `[STREAM-TARGET-HANDOFF] Deferred real-end finalization failed for ${streamLogId(streamKey)}:`,
            finalizeErr.message,
          ),
        );
      }
    }, delayMs);

    timer.unref?.();
    streamTargetHandoffStops.set(streamKey, {
      timer,
      channelId,
      startedAt,
      reason,
    });
  };

  scheduleCheck(graceMs);
}

// POST /api/srs/on_publish
// SRS fires this when a broadcaster connects
// Return code 0 = allow, code 403 = reject
// ══════════════════════════════════════════
app.post("/api/srs/on_publish", async (req, res) => {
  const webhookAuth = authenticateSrsWebhook(req);
  if (!webhookAuth.ok) {
    return rejectInvalidSrsWebhook(res, webhookAuth, "on_publish");
  }

  const streamKey = req.body?.stream || req.body?.name || "";
  const publishApp = req.body?.app || "";
  console.log(
    `[SRS] on_publish — app: ${publishApp}, stream=${streamLogId(streamKey)}`,
  );

  // Skip transcoded variant streams (they re-publish to SRS too) — this
  // is any of our own ABR rendition outputs (top/720p/480p), an internal
  // re-publish of an already-validated stream, not a new broadcaster
  // connecting — running the full validation/plan-resolution logic again
  // here would at best be redundant and at worst spawn a duplicate (or
  // recursive) transcode.
  if (isAbrRenditionStreamKey(streamKey)) {
    return res.json({ code: 0 });
  }

  // Internal Stream Target receiver publishes use a dedicated RTMP app
  // (`internal-target`) so they never enter the normal customer-ingest path.
  // The stream key must belong to an enabled target and that target's
  // destination must match our narrow internal receiver allow-list. This
  // permits the trusted RTMPS gateway without turning /internal-target into a
  // general external ingest endpoint.
  if (publishApp === "internal-target") {
    try {
      const internalTargetResult = await pool.query(
        `
        SELECT
          sd.id,
          sd.channel_id,
          sd.stream_key,
          sd.destination_url,
          sd.protocol,
          c.organization_id,
          o.name AS org_name
        FROM social_destinations sd
        JOIN channels c ON c.id = sd.channel_id
        JOIN organizations o ON o.id = c.organization_id
        WHERE (
            sd.stream_key_lookup_hash = $1
            OR sd.stream_key = $2
          )
          AND sd.enabled = TRUE
          AND c.is_active = TRUE
          AND o.is_active = TRUE
          AND COALESCE(sd.protocol, 'rtmp') IN ('rtmp', 'rtmps')
        ORDER BY sd.id DESC
        LIMIT 10
        `,
        [targetCredentialLookupHash(streamKey), streamKey],
      );

      const internalTarget = internalTargetResult.rows
        .map((target) => {
          try {
            return decryptTargetCredentials(target);
          } catch {
            return null;
          }
        })
        .find(
          (target) =>
            target &&
            target.stream_key === streamKey &&
            isAllowedInternalTargetDestination(
              target.destination_url,
              target.protocol,
            ),
        );

      if (!internalTarget) {
        console.warn(
          `[SRS] REJECTED internal target — unknown, disabled, or untrusted receiver: ${streamLogId(streamKey)}`,
        );
        return res.json({ code: 403 });
      }

      console.log(
        `[SRS] INTERNAL TARGET ALLOWED — ${streamLogId(streamKey)} ` +
          `(target: ${internalTarget.id}, org: ${internalTarget.org_name})`,
      );

      return res.json({ code: 0 });
    } catch (err) {
      console.error(
        `[SRS] Internal target validation failed for ${streamLogId(streamKey)}:`,
        err.message,
      );
      return res.json({ code: 403 });
    }
  }

  // If this raw publish returned while a deferred Pull Source handoff stop was
  // pending, keep downstream targets in their reconnect lifecycle. Do not
  // auto-start them as a brand-new OAuth/platform broadcast below.
  const recoveredFromSourceHandoff = clearDeferredStreamTargetStop(
    streamKey,
    "canonical source republished",
  );

  try {
    // 0. Clear stale is_live flags left behind by a missed on_unpublish.
    // Phase 3 fix (2026-10-20): this used to clear EVERY channel live for
    // more than 2 hours whenever ANY channel published, including services
    // that were still broadcasting; the watch page then re-marked them live
    // with a new start time, which viewers' players treated as a new
    // broadcast. Only channels SRS confirms are not publishing are cleared now.
    await resetStaleLiveFlags(streamKey);

    // 1. Validate stream key exists and is active in our DB
    const channelResult = await pool.query(
      `
      SELECT c.*, o.id AS org_id, o.name AS org_name, o.is_active AS org_active
      FROM channels c
      JOIN organizations o ON o.id = c.organization_id
      WHERE c.stream_key = $1
        AND c.is_active = TRUE
        AND o.is_active = TRUE
      LIMIT 1
      `,
      [streamKey],
    );

    if (!channelResult.rows[0]) {
      console.warn(
        `[SRS] REJECTED — Unknown or inactive stream key: ${streamLogId(streamKey)}`,
      );
      return res.json({ code: 403 }); // SRS will kick the connection
    }

    const channel = channelResult.rows[0];

    if (!srsWebhookOwnsChannel(webhookAuth, channel)) {
      console.warn(
        `[SRS-WEBHOOK] REJECTED on_publish — authenticated node ${webhookAuth.nodeId} ` +
          `does not own channel ${channel.id}.`,
      );
      return res.status(403).json({ code: 403 });
    }

    // 2. Check concurrent stream limit for this org's plan
    const plan = await getOrgStreamingPlan(channel.org_id);
    const liveCount = await getActiveLiveCount(channel.org_id, streamKey);

    if (liveCount >= plan.max_concurrent_streams) {
      console.warn(
        `[SRS] REJECTED — Org ${channel.org_name} exceeded max concurrent streams (${plan.max_concurrent_streams})`,
      );
      return res.json({ code: 403 });
    }

    // 3. Mark channel as live in DB
    await pool.query(
      `UPDATE channels SET is_live = TRUE, live_started_at = NOW() WHERE stream_key = $1`,
      [streamKey],
    );

    // Phase 5B.6h — preserve the shared broadcast generation when the
    // canonical raw publisher returns during a confirmed Pull Source HA
    // handoff. The handoff path intentionally preserves the logical broadcast,
    // DVR/session state, ABR workers, and CMAF worker; advancing the generation
    // here would supersede those surviving workers and can race the delayed
    // replacement startup. A genuinely new broadcast still advances the
    // generation exactly as before.
    let generation;
    if (recoveredFromSourceHandoff) {
      generation = bitrateCapGeneration.get(streamKey);

      // Defensive fallback for a recovered session whose in-memory generation
      // was lost (for example after backend process recovery). Keep the value
      // valid without pretending this HA return is a brand-new broadcast.
      if (!generation) {
        generation = 1;
        bitrateCapGeneration.set(streamKey, generation);
      }

      console.log(
        `[SRS-HA] Reusing broadcast generation ${generation} for recovered ${streamLogId(streamKey)}.`,
      );
    } else {
      generation = (bitrateCapGeneration.get(streamKey) || 0) + 1;
      bitrateCapGeneration.set(streamKey, generation);
    }
    // Fresh broadcast session — clear retry budgets for every rendition
    // label that might be in flight for this stream_key (labels are now
    // plan-driven, not a fixed "720p"/"480p" pair, so this clears by
    // prefix rather than a hardcoded list).
    for (const key of transcodeRetryCount.keys()) {
      if (key.startsWith(`${streamKey}:`)) transcodeRetryCount.delete(key);
    }

    // 4. Spawn whatever rendition ladder this org's plan calls for. A short
    // delay allows SRS to expose codec metadata/keyframes; the deeper SRS
    // readiness gate still verifies the source before FFmpeg starts.
    getRenditionPlanForOrg(channel.org_id)
      .then((renditions) => {
        if (!renditions.length) return;
        const startupTimer = setTimeout(async () => {
          const source = await captureStreamSourceVideo(streamKey, generation);
          const fitted = fitRenditionsForStream(renditions, streamKey);
          if (source) {
            console.log(
              `[ABR] Source ${source.width}x${source.height} for ${streamLogId(streamKey)} — ladder: ${fitted
                .map((r) => `${r.label} ${r.resolution}@${r.bitrateKbps}k`)
                .join(", ")}`,
            );
          }
          spawnRenditionsForStream(streamKey, fitted, generation);
        }, 3000);
        startupTimer.unref?.();
      })
      .catch((err) =>
        console.error(
          `[ABR] Failed to resolve rendition plan for org ${channel.org_id}:`,
          err.message,
        ),
      );

    // Phase 5B.6g — reduced-latency CMAF/fMP4 is plan-entitled.
    // The normal TS-HLS/DVR/ABR broadcast remains available regardless of
    // this optional reduced-latency entitlement.
    if (Boolean(plan.reduced_latency_enabled)) {
      const cmafStartupTimer = setTimeout(() => {
        startCmafPackager(streamKey, generation).catch((err) =>
          console.error(
            `[CMAF] Auto-start failed for ${streamLogId(streamKey)}:`,
            err.message,
          ),
        );
      }, CMAF_AUTO_START_DELAY_MS);
      cmafStartupTimer.unref?.();
    }

    // 4b. STREAM TARGET AUTO-START — Phase 2 generic target orchestration.
    // Targets explicitly configured with enabled + auto_start are started
    // after HLS has had time to produce real segments. The manager handles
    // OAuth targets, generic RTMP/RTMPS/SRT targets, reconnects, and metrics.
    if (recoveredFromSourceHandoff) {
      console.log(
        `[STREAM-TARGET-HANDOFF] Skipping fresh target auto-start for ${streamLogId(streamKey)}; ` +
          `existing targets will reconnect to their preserved destination sessions.`,
      );
    } else {
      const streamTargetAutoStartTimer = setTimeout(() => {
        streamTargetManager
          .startAutoTargets(channel, channel.org_id)
          .catch((err) =>
            console.error(
              `[STREAM-TARGET] Auto-start failed for channel ${channel.id}:`,
              err.message,
            ),
          );
      }, 5000);
      streamTargetAutoStartTimer.unref?.();
    }

    // 5. Notify all connected dashboard clients via socket
    if (io) {
      io.emit("stream:live", {
        stream_key: streamKey,
        channel_id: channel.id,
        organization_id: channel.org_id,
        organization_name: channel.org_name,
      });
    }

    console.log(
      `[SRS] ALLOWED — ${streamLogId(streamKey)} (org: ${channel.org_name})`,
    );
    res.json({ code: 0 });
  } catch (err) {
    console.error("[SRS] on_publish error:", err.message);
    // Allow even on DB error so a server glitch doesn't cut a live broadcast
    res.json({ code: 0 });
  }
});

// ══════════════════════════════════════════
// POST /api/srs/on_unpublish
// SRS fires this when a broadcaster disconnects
// ══════════════════════════════════════════
app.post("/api/srs/on_unpublish", async (req, res) => {
  const webhookAuth = authenticateSrsWebhook(req);
  if (!webhookAuth.ok) {
    return rejectInvalidSrsWebhook(res, webhookAuth, "on_unpublish");
  }

  const streamKey = req.body?.stream || req.body?.name || "";
  const publishApp = req.body?.app || "";
  console.log(
    `[SRS] on_unpublish — app: ${publishApp}, stream=${streamLogId(streamKey)}`,
  );

  if (isAbrRenditionStreamKey(streamKey)) {
    return res.json({ code: 0 });
  }

  // Internal receiver targets are outputs, not source channels. Their FFmpeg
  // lifecycle/status is owned by streamTargetManager.
  if (publishApp === "internal-target") {
    console.log(`[SRS] INTERNAL TARGET OFFLINE — ${streamLogId(streamKey)}`);
    return res.json({ code: 0 });
  }

  try {
    // CLASSIFY THE END BEFORE MUTATING BROADCAST STATE.
    //
    // Previously this handler immediately incremented broadcast generation,
    // killed ABR workers, cleared HLS caches, and set
    // is_live=FALSE/live_started_at=NULL, then checked Pull Source HA afterward.
    // That made a normal Primary -> Backup handoff look like a brand-new
    // broadcast to the Watch Page and destroyed DVR/session continuity.
    const channelLookup = await pool.query(
      `SELECT id, organization_id, media_node_id, is_live, live_started_at
       FROM channels
       WHERE stream_key = $1
       LIMIT 1`,
      [streamKey],
    );

    const channel = channelLookup.rows[0] || null;

    if (channel && !srsWebhookOwnsChannel(webhookAuth, channel)) {
      console.warn(
        `[SRS-WEBHOOK] Ignoring on_unpublish from authenticated node ${webhookAuth.nodeId}; ` +
          `channel ${channel.id} is assigned to media node ${channel.media_node_id ?? "none"}.`,
      );
      return res.json({ code: 0 });
    }

    let handoff = {
      enabled: false,
      activeSourceId: null,
      recoveryExpected: false,
      managedSession: false,
      enabledReconnectSources: 0,
      lastSwitchReason: null,
      lastSwitchAt: null,
    };

    if (channel?.id) {
      try {
        handoff = await getPullSourceHandoffState(channel.id);
      } catch (handoffError) {
        console.error(
          `[STREAM-TARGET-HANDOFF] Could not inspect Pull Source state for ` +
            `channel ${channel.id}:`,
          handoffError.message,
        );
      }
    }

    const intentionalStop = channel?.id
      ? getPullSourceIntentionalStop(channel.id)
      : null;
    const stabilizing = isStreamHandoffStabilizing(streamKey);

    // IMPORTANT: do not use recoveryExpected as the gate. It is deliberately
    // retained as telemetry/logging, but it can flicker false during the exact
    // race between FFmpeg exit and the SRS webhook. Logical HA ownership is
    // based on the already-live channel + enabled HA configuration + evidence
    // that the channel is managed by Pull Sources.
    const haCandidate = Boolean(
      channel?.id &&
      channel?.is_live &&
      handoff.enabled &&
      handoff.managedSession &&
      handoff.enabledReconnectSources > 0,
    );

    const preserveForHandoff = Boolean(
      !intentionalStop && (haCandidate || stabilizing),
    );

    console.log(
      `[SRS-HA-CLASSIFY] stream=${streamLogId(streamKey)} ` +
        `channel=${channel?.id ?? "null"} ` +
        `channelIsLive=${Boolean(channel?.is_live)} ` +
        `haEnabled=${Boolean(handoff.enabled)} ` +
        `managedSession=${Boolean(handoff.managedSession)} ` +
        `activeSourceId=${handoff.activeSourceId ?? "null"} ` +
        `enabledReconnectSources=${handoff.enabledReconnectSources} ` +
        `recoveryExpected=${Boolean(handoff.recoveryExpected)} ` +
        `stabilizing=${stabilizing} ` +
        `intentionalStop=${Boolean(intentionalStop)} ` +
        `lastSwitchReason=${handoff.lastSwitchReason || "null"} ` +
        `decision=${preserveForHandoff ? "PRESERVE" : "FINALIZE"}`,
    );

    if (preserveForHandoff && channel?.id) {
      console.log(
        `[SRS-HA] Preserving logical live/DVR session for ${streamLogId(streamKey)}; ` +
          `${
            stabilizing
              ? "HA stabilization guard is active."
              : handoff.recoveryExpected
                ? "Pull Source HA recovery is active."
                : "logical Pull Source HA ownership is active while transport state converges."
          }`,
      );

      // Keep:
      //   channels.is_live = TRUE
      //   channels.live_started_at = original timestamp
      //   bitrateCapGeneration unchanged
      //   HLS/segment caches intact
      //   stream:offline suppressed
      //   recording finalization deferred
      //   downstream platform sessions preserved
      //
      // If the canonical stream never returns, the deferred HA watcher will
      // call finalizeCanonicalStreamEnd() after the configured maximum window.
      scheduleDeferredStreamTargetStop(streamKey, channel.id);
      return res.json({ code: 0 });
    }

    // Direct-encoder reconnect grace (see ENCODER_RECONNECT_GRACE_MS). Only
    // for a channel that was genuinely live and not intentionally stopped.
    // If the encoder republishes inside the window, on_publish clears the
    // pending stop and the broadcast, targets and ABR workers carry on. If
    // it does not, the deferred check finalizes exactly as before.
    if (
      ENCODER_RECONNECT_GRACE_MS > 0 &&
      channel?.id &&
      channel?.is_live &&
      !intentionalStop
    ) {
      console.log(
        `[SRS-RECONNECT] Encoder for ${streamLogId(streamKey)} disconnected; ` +
          `holding broadcast for ${Math.round(ENCODER_RECONNECT_GRACE_MS / 1000)}s ` +
          `in case it reconnects.`,
      );
      scheduleDeferredStreamTargetStop(streamKey, channel.id, {
        graceMs: ENCODER_RECONNECT_GRACE_MS,
        reason: "encoder_reconnect_grace",
      });
      return res.json({ code: 0 });
    }

    await finalizeCanonicalStreamEnd(streamKey, {
      reason: "canonical source unpublished",
      stopTargets: true,
    });

    return res.json({ code: 0 });
  } catch (err) {
    console.error("[SRS] on_unpublish error:", err.message);
    return res.json({ code: 0 });
  }
});

// ══════════════════════════════════════════
// POST /api/srs/on_play
// SRS fires this when a viewer starts watching
// ══════════════════════════════════════════
app.post("/api/srs/on_play", async (req, res) => {
  const webhookAuth = authenticateSrsWebhook(req);
  if (!webhookAuth.ok) {
    return rejectInvalidSrsWebhook(res, webhookAuth, "on_play");
  }

  const streamKey = req.body?.stream || req.body?.name || "";
  const clientId = req.body?.client_id || "";
  const ip = req.body?.ip || req.ip || "";

  // Optional: log viewer for analytics
  console.log(
    `[SRS] on_play — stream=${streamLogId(streamKey)}, client=${clientId}`,
  );

  res.json({ code: 0 }); // Always allow (HLS token auth can add restriction here later)
});

// ══════════════════════════════════════════
// POST /api/srs/on_stop
// SRS fires this when a viewer stops watching
// ══════════════════════════════════════════
app.post("/api/srs/on_stop", async (req, res) => {
  const webhookAuth = authenticateSrsWebhook(req);
  if (!webhookAuth.ok) {
    return rejectInvalidSrsWebhook(res, webhookAuth, "on_stop");
  }

  const streamKey = req.body?.stream || req.body?.name || "";
  console.log(`[SRS] on_stop — stream=${streamLogId(streamKey)}`);
  res.json({ code: 0 });
});

// ══════════════════════════════════════════
// GET /api/srs/live-status
// Quick endpoint for dashboard to poll without
// hitting the SRS API directly
// ══════════════════════════════════════════
app.get(
  "/api/srs/live-status",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const result = await pool.query(
        `SELECT stream_key, name, is_live, live_started_at,
              EXTRACT(EPOCH FROM (NOW() - live_started_at))::int AS uptime_seconds
       FROM channels
       WHERE organization_id = $1 AND is_live = TRUE`,
        [req.organization.id],
      );

      res.json({
        ok: true,
        live_channels: result.rows,
        count: result.rows.length,
      });
    } catch (err) {
      res
        .status(500)
        .json({ ok: false, message: "Failed to get live status." });
    }
  },
);

/*
|--------------------------------------------------------------------------
| CHANNELS
|--------------------------------------------------------------------------
*/

app.get(
  "/api/channels",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
      SELECT
        c.*,
        mn.name AS media_node_name,
        mn.hostname AS media_node_hostname,
        host(mn.public_ip) AS media_node_public_ip,
        mn.region AS media_node_region,
        mn.status AS media_node_status,
        mn.is_enabled AS media_node_enabled,
        mn.is_draining AS media_node_draining
      FROM channels c
      LEFT JOIN media_nodes mn ON mn.id = c.media_node_id
      WHERE c.organization_id = $1
      ORDER BY c.created_at DESC
      `,
        [req.organization.id],
      );

      const channels = result.rows.map((channel) => {
        const node = {
          id: channel.media_node_id,
          name: channel.media_node_name,
          hostname: channel.media_node_hostname,
          public_ip: channel.media_node_public_ip,
        };
        return {
          ...channel,
          routing: buildChannelIngestRouting(channel, node),
        };
      });

      res.json({
        ok: true,
        channels,
      });
    } catch (error) {
      console.error("Get Channels Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to fetch channels",
      });
    }
  },
);

app.post(
  "/api/channels",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  enforceChannelLimit,
  async (req, res) => {
    try {
      const { name, description } = req.body;

      if (!name) {
        return res.status(400).json({
          ok: false,
          message: "Channel name is required",
        });
      }

      const streamKey = await generateUniqueStreamKey(name);

      // Phase 3: safe automatic placement (shared helper, see
      // selectMediaNodeIdForNewChannel).
      const mediaNodeId = await selectMediaNodeIdForNewChannel(pool);

      const result = await pool.query(
        `
        INSERT INTO channels (
          organization_id, name, stream_key, description, media_node_id
        )
        VALUES ($1, $2, $3, $4, $5)
        RETURNING *
        `,
        [
          req.organization.id,
          name,
          streamKey,
          description || null,
          mediaNodeId,
        ],
      );

      res.json({
        ok: true,
        channel: result.rows[0],
      });
    } catch (error) {
      console.error("Create Channel Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to create channel",
        error: error.message,
      });
    }
  },
);

// MEDIA NODE ASSIGNMENT — control-plane ownership only.
// This phase does not move live media or rewrite ingest/playback endpoints.
app.patch(
  "/api/admin/channels/:id/media-node",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const rawNodeId = req.body?.media_node_id;
      const mediaNodeId =
        rawNodeId === null || rawNodeId === "" ? null : Number(rawNodeId);

      if (
        mediaNodeId !== null &&
        (!Number.isInteger(mediaNodeId) || mediaNodeId <= 0)
      ) {
        return res.status(400).json({
          ok: false,
          message: "media_node_id must be a positive integer or null",
        });
      }

      const channelResult = await pool.query(
        `SELECT id, name, is_live FROM channels WHERE id = $1`,
        [req.params.id],
      );
      const channel = channelResult.rows[0];
      if (!channel)
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });

      if (channel.is_live) {
        return res.status(409).json({
          ok: false,
          message:
            "Stop the channel before changing its media-node assignment.",
        });
      }

      let node = null;
      if (mediaNodeId !== null) {
        const nodeResult = await pool.query(
          `SELECT id, name, hostname, host(public_ip) AS public_ip,
                  region, status, is_enabled, is_draining,
                  max_streams, active_streams, srs_healthy, api_healthy,
                  last_heartbeat_at
           FROM media_nodes WHERE id = $1`,
          [mediaNodeId],
        );
        node = nodeResult.rows[0];
        if (!node)
          return res
            .status(404)
            .json({ ok: false, message: "Media node not found" });
        if (!node.is_enabled)
          return res.status(409).json({
            ok: false,
            message: "Cannot assign a channel to a disabled media node.",
          });
        if (node.is_draining)
          return res.status(409).json({
            ok: false,
            message: "Cannot assign a channel to a draining media node.",
          });

        const staleAfterSeconds = Math.max(
          60,
          Math.ceil((MEDIA_NODE_HEARTBEAT_INTERVAL_MS / 1000) * 3),
        );
        const heartbeatAgeSeconds = node.last_heartbeat_at
          ? Math.max(
              0,
              Math.floor(
                (Date.now() - new Date(node.last_heartbeat_at).getTime()) /
                  1000,
              ),
            )
          : null;

        if (
          node.status !== "online" ||
          node.srs_healthy !== true ||
          node.api_healthy !== true ||
          heartbeatAgeSeconds === null ||
          heartbeatAgeSeconds > staleAfterSeconds
        ) {
          return res.status(409).json({
            ok: false,
            message:
              "Cannot assign a channel to a media node that is offline, stale, or unhealthy.",
          });
        }

        const maxStreams = Number(node.max_streams || 0);
        const activeStreams = Number(node.active_streams || 0);
        if (maxStreams > 0 && activeStreams >= maxStreams) {
          return res.status(409).json({
            ok: false,
            message:
              "Cannot assign a channel to a media node that is at capacity.",
          });
        }
      }

      const updated = await pool.query(
        `UPDATE channels SET media_node_id = $1 WHERE id = $2 RETURNING *`,
        [mediaNodeId, channel.id],
      );

      res.json({
        ok: true,
        channel: {
          ...updated.rows[0],
          media_node_name: node?.name || null,
          media_node_hostname: node?.hostname || null,
          media_node_public_ip: node?.public_ip || null,
          media_node_region: node?.region || null,
          media_node_status: node?.status || null,
          routing: buildChannelIngestRouting(updated.rows[0], node),
        },
      });
    } catch (error) {
      console.error("Update channel media node error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to update channel media-node assignment",
      });
    }
  },
);

app.delete(
  "/api/channels/:id",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const { id } = req.params;

      await pool.query(
        `
        DELETE FROM channels
        WHERE id = $1
          AND organization_id = $2
        `,
        [id, req.organization.id],
      );

      res.json({
        ok: true,
        message: "Channel deleted successfully",
      });
    } catch (error) {
      console.error("Delete Channel Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to delete channel",
      });
    }
  },
);

// ══════════════════════════════════════════
// PHASE 2 — secure stream key rotation.
// Regenerates a channel's RTMP/SRT ingest key using the same
// generateUniqueStreamKey() used at creation time. Recordings are keyed by
// channel_id (not stream_key), so past recordings stay intact and browsable
// after a rotation — only the live ingest credential changes. Blocked while
// the channel is currently live so we never rotate out from under an
// actively-publishing encoder; the client must stop streaming first, update
// OBS/their encoder with the new key, then go live again.
// super_admin only (matches the /force-offline pattern above) — this is a
// support/recovery-grade action (e.g. a leaked key), not something an
// org's own owner/admin/operator can trigger on themselves.
// ══════════════════════════════════════════
app.post(
  "/api/channels/:id/regenerate-key",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const channelResult = await pool.query(
        `SELECT * FROM channels WHERE id = $1`,
        [req.params.id],
      );
      const channel = channelResult.rows[0];

      if (!channel) {
        return res.status(404).json({
          ok: false,
          message: "Channel not found",
        });
      }

      if (channel.is_live) {
        return res.status(400).json({
          ok: false,
          message:
            "Cannot rotate the stream key while this channel is live. Stop the broadcast first.",
        });
      }

      const newStreamKey = await generateUniqueStreamKey();

      invalidatePlaybackAliasCache(); // Phase 2: old key must stop resolving
      await pool.query(`UPDATE channels SET stream_key = $1 WHERE id = $2`, [
        newStreamKey,
        channel.id,
      ]);

      res.json({
        ok: true,
        message:
          "Stream key regenerated. Update OBS/your encoder with the new key before going live again.",
        stream_key: newStreamKey,
      });
    } catch (error) {
      console.error("Regenerate Stream Key Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to regenerate stream key",
      });
    }
  },
);

// ══════════════════════════════════════════
// SUPPORT TOOL — clear a stuck "live" flag
// If SRS crashes or the on_unpublish webhook never fires (e.g. the
// server restarted mid-stream), a channel's is_live/live_started_at
// can stay stuck "on" in the database even though nothing is actually
// streaming. super_admin only — this is a recovery action, not a
// routine client one.
// ══════════════════════════════════════════
app.post(
  "/api/channels/:id/force-offline",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { id } = req.params;

      const result = await pool.query(
        `
        UPDATE channels
        SET is_live = FALSE,
            live_started_at = NULL
        WHERE id = $1
        RETURNING id, name, stream_key
        `,
        [id],
      );

      if (!result.rows[0]) {
        return res.status(404).json({
          ok: false,
          message: "Channel not found",
        });
      }

      res.json({
        ok: true,
        message: `Cleared stuck live status for ${result.rows[0].name}`,
        channel: result.rows[0],
      });
    } catch (error) {
      console.error("Force channel offline error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to clear live status",
        error: error.message,
      });
    }
  },
);

// "Record all incoming streams" toggle (Wowza-parity, 2026-08-10) —
// layered on top of the org's plan-level recording_enabled gate, not a
// replacement for it. See ensureChannelRecordingColumn and
// autoSyncRecordingsDelayed for how this is actually enforced at
// broadcast-end time.
app.put(
  "/api/channels/:id/recording-toggle",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(req.params.id, req.organization.id);
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      const enabled = req.body.auto_record_enabled !== false;

      const result = await pool.query(
        `
        UPDATE channels
        SET auto_record_enabled = $1
        WHERE id = $2
        RETURNING id, name, auto_record_enabled
        `,
        [enabled, channel.id],
      );

      res.json({
        ok: true,
        message: enabled
          ? "This channel will now record every broadcast automatically."
          : "Automatic recording turned off for this channel.",
        channel: result.rows[0],
      });
    } catch (error) {
      console.error("Recording toggle error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to update recording setting",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// TEMPORARY — Slack alert webhook test route. Hit once to confirm
// SLACK_ALERT_WEBHOOK_URL is wired correctly, then remove this route
// in a follow-up deploy. Does not touch any stream, org, or ffmpeg
// process — purely a notifySlack() smoke test.
// ══════════════════════════════════════════
app.get(
  "/api/admin/test-slack-alert",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    await notifySlack("Test alert — Slack webhook wiring check", {
      triggeredBy: req.admin?.email || "unknown",
      timestamp: new Date().toISOString(),
    });
    res.json({ ok: true, message: "Test alert sent (check Slack channel)" });
  },
);

// ══════════════════════════════════════════
// SUPER ADMIN DASHBOARD — per-organization force refresh
// Reconciles this org's channels/social destinations against the actual
// state of SRS and our own ffmpeg process table. Does NOT restart anything
// or drop any active stream -- it only corrects stale DB flags (e.g. a
// channel stuck "live" after a webhook was missed, or a simulcast stuck
// "running" after ffmpeg died without us noticing). Safe to run anytime.
// ══════════════════════════════════════════
app.post(
  "/api/admin/organizations/:organizationId/refresh",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { organizationId } = req.params;

      const orgResult = await pool.query(
        `SELECT id, name FROM organizations WHERE id = $1`,
        [organizationId],
      );
      const organization = orgResult.rows[0];
      if (!organization) {
        return res
          .status(404)
          .json({ ok: false, message: "Organization not found" });
      }

      const channelsResult = await pool.query(
        `SELECT id, name, stream_key, is_live, live_started_at
         FROM channels WHERE organization_id = $1`,
        [organizationId],
      );

      let srsAvailable = true;
      let srsStreamsByKey = new Map();
      try {
        const srsResponse = await fetch(
          `${SRS_API_URL}/api/v1/streams/?count=1000`,
        );
        if (!srsResponse.ok)
          throw new Error(`SRS responded ${srsResponse.status}`);
        const srsData = await srsResponse.json();
        srsStreamsByKey = new Map(
          (srsData.streams || []).map((s) => [s.name, s]),
        );
      } catch (srsError) {
        console.error("Force refresh: SRS unavailable:", srsError.message);
        srsAvailable = false;
      }

      const channelCorrections = [];
      if (srsAvailable) {
        for (const channel of channelsResult.rows) {
          const srsStream = srsStreamsByKey.get(channel.stream_key);
          const actuallyLive = Boolean(srsStream?.publish?.active);
          if (Boolean(channel.is_live) !== actuallyLive) {
            await pool.query(
              `UPDATE channels SET is_live = $1, live_started_at = $2 WHERE id = $3`,
              [actuallyLive, actuallyLive ? new Date() : null, channel.id],
            );
            channelCorrections.push({
              channel_id: channel.id,
              channel_name: channel.name,
              was_live: Boolean(channel.is_live),
              now_live: actuallyLive,
            });
          }
        }
      }

      const socialResult = await pool.query(
        `SELECT sd.id, sd.platform, sd.is_running, c.name AS channel_name
         FROM social_destinations sd
         JOIN channels c ON c.id = sd.channel_id
         WHERE c.organization_id = $1`,
        [organizationId],
      );

      const socialCorrections = [];
      for (const dest of socialResult.rows) {
        const runtime = streamTargetManager.getRuntimeState(dest.id);
        const actuallyRunning = Boolean(runtime?.pid);
        if (Boolean(dest.is_running) !== actuallyRunning) {
          await pool.query(
            `UPDATE social_destinations SET is_running = $1, ffmpeg_pid = $2 WHERE id = $3`,
            [actuallyRunning, actuallyRunning ? runtime.pid : null, dest.id],
          );
          socialCorrections.push({
            destination_id: dest.id,
            channel_name: dest.channel_name,
            platform: dest.platform,
            was_running: Boolean(dest.is_running),
            now_running: actuallyRunning,
          });
        }
      }

      const totalCorrections =
        channelCorrections.length + socialCorrections.length;

      res.json({
        ok: true,
        organization: { id: organization.id, name: organization.name },
        srs_available: srsAvailable,
        corrections_made: totalCorrections,
        channel_corrections: channelCorrections,
        social_corrections: socialCorrections,
        message: srsAvailable
          ? totalCorrections > 0
            ? `Fixed ${totalCorrections} stale status flag${totalCorrections === 1 ? "" : "s"} for ${organization.name}`
            : `Everything for ${organization.name} already matches actual server state`
          : `Reconciled ffmpeg/simulcast state for ${organization.name}, but SRS was unreachable so live-stream status couldn't be checked`,
      });
    } catch (error) {
      console.error("Organization force refresh error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to refresh organization",
        error: error.message,
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| SUPER ADMIN DASHBOARD — gated server / SRS restart
|--------------------------------------------------------------------------
| Two distinct actions with very different blast radii, so they are kept
| separate rather than one "restart server" button:
|   - restart-backend: restarts the PM2-managed Node process. Drops active
|     Socket.io connections (chat/reactions/viewer counts) for a few
|     seconds; does NOT touch RTMP publishing, since SRS runs independently
|     in its own Docker container.
|   - restart-srs: restarts the SRS Docker container itself. This DOES drop
|     every active live stream platform-wide immediately -- every publisher
|     has to reconnect and every viewer's playback breaks momentarily.
| Both require typed confirmation when there are active streams (matching
| the server hostname, so it can't be fat-fingered or scripted blindly),
| and both are logged to restart_audit_log before the restart is attempted
| -- logged even if the restart command itself later fails, since the
| *decision* to restart is the thing worth auditing.
*/

/*
|--------------------------------------------------------------------------
| SYSTEM STATUS — Wowza-parity item 4, 2026-08-10
|--------------------------------------------------------------------------
| One shared health-check engine, two views (Claude's recommendation) —
| a public coarse view (Operational/Degraded/Outage per category, no
| internal detail) for client trust/self-serve "is it us or is it them,"
| and an admin detailed view (real latency numbers, raw errors) off the
| exact same underlying checks. Runs on a background interval and caches
| the result rather than live-checking on every request — this matters
| most for the public endpoint, which could be hit frequently and should
| never itself become a load source or a way to hammer third-party APIs
| (WHMCS especially) on every page view.
*/

const systemHealthSnapshot = {
  updatedAt: null,
  checks: {
    database: { ok: null, latencyMs: null, error: null },
    srs: { ok: null, latencyMs: null, error: null },
    bunny: { ok: null, latencyMs: null, error: null, configured: false },
    whmcs: { ok: null, configured: false },
  },
};

const SYSTEM_HEALTH_CHECK_INTERVAL_MS = 30 * 1000;

async function runSystemHealthChecks() {
  // Database
  const dbStart = Date.now();
  try {
    await pool.query("SELECT 1");
    systemHealthSnapshot.checks.database = {
      ok: true,
      latencyMs: Date.now() - dbStart,
      error: null,
    };
  } catch (err) {
    systemHealthSnapshot.checks.database = {
      ok: false,
      latencyMs: null,
      error: err.message,
    };
  }

  // SRS — same /api/v1/streams endpoint already used elsewhere in this
  // file as the standard "is SRS up" check, reused here for consistency
  // rather than inventing a second pattern.
  const srsStart = Date.now();
  try {
    const res = await fetch(`${SRS_API_URL}/api/v1/streams/?count=1000`, {
      signal: AbortSignal.timeout(5000),
    });
    systemHealthSnapshot.checks.srs = {
      ok: res.ok,
      latencyMs: Date.now() - srsStart,
      error: res.ok ? null : `HTTP ${res.status}`,
    };
  } catch (err) {
    systemHealthSnapshot.checks.srs = {
      ok: false,
      latencyMs: null,
      error: err.message,
    };
  }

  // Bunny — a real (but lightweight, short-timeout) reachability check.
  // Bunny's API is high-availability infrastructure, not a fragile
  // third-party billing system, so pinging it every 30s is low-risk —
  // unlike WHMCS below, which deliberately is NOT live-pinged.
  if (bunny.isBunnyAccountConfigured()) {
    const bunnyStart = Date.now();
    try {
      await fetch("https://api.bunny.net/", {
        signal: AbortSignal.timeout(5000),
      });
      systemHealthSnapshot.checks.bunny = {
        ok: true,
        latencyMs: Date.now() - bunnyStart,
        error: null,
        configured: true,
      };
    } catch (err) {
      systemHealthSnapshot.checks.bunny = {
        ok: false,
        latencyMs: null,
        error: err.message,
        configured: true,
      };
    }
  } else {
    systemHealthSnapshot.checks.bunny = {
      ok: null,
      latencyMs: null,
      error: null,
      configured: false,
    };
  }

  // WHMCS — deliberately config-presence only, NOT a live API call.
  // WHMCS is a third-party billing system with its own rate limits;
  // pinging it every 30 seconds purely for a status page is the kind of
  // thing that looks harmless until it isn't. If WHMCS-specific
  // incidents ever need surfacing here, add a real check deliberately,
  // with its own longer interval — not by loosening this one.
  systemHealthSnapshot.checks.whmcs = {
    ok: whmcs.isWhmcsConfigured() ? true : null,
    configured: whmcs.isWhmcsConfigured(),
  };

  systemHealthSnapshot.updatedAt = new Date().toISOString();
}

// Maps the raw checks above into the 4 coarse, public-facing categories.
// "operational" is the default for anything not configured/not
// applicable — an unconfigured optional integration isn't a platform
// outage. "outage" only for the two checks core to the product actually
// working (database, srs); "degraded" for auxiliary ones (bunny, whmcs).
function getPublicStatusCategories() {
  const {
    database,
    srs,
    bunny: bunnyCheck,
    whmcs: whmcsCheck,
  } = systemHealthSnapshot.checks;

  const statusFor = (ok, criticalIfDown) => {
    if (ok === false) return criticalIfDown ? "outage" : "degraded";
    return "operational";
  };

  const categories = [
    {
      name: "Live Streaming",
      status: statusFor(srs.ok, true),
    },
    {
      name: "Dashboard & API",
      status: statusFor(database.ok, true),
    },
    {
      name: "Recordings",
      status: statusFor(bunnyCheck.ok, false),
    },
    {
      name: "Billing",
      status: statusFor(whmcsCheck.ok, false),
    },
  ];

  const overall = categories.some((c) => c.status === "outage")
    ? "outage"
    : categories.some((c) => c.status === "degraded")
      ? "degraded"
      : "operational";

  return { overall, categories };
}

app.get("/api/public/status", async (req, res) => {
  const { overall, categories } = getPublicStatusCategories();

  res.set("Cache-Control", "no-store");
  res.json({
    ok: true,
    status: overall,
    categories,
    updated_at: systemHealthSnapshot.updatedAt,
  });
});

app.get(
  "/api/admin/status",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    res.json({
      ok: true,
      updated_at: systemHealthSnapshot.updatedAt,
      checks: systemHealthSnapshot.checks,
      public_view: getPublicStatusCategories(),
    });
  },
);

/*
|--------------------------------------------------------------------------
| PUBLIC API (v1) — Wowza-parity item 5, 2026-08-10
|--------------------------------------------------------------------------
| Read-only for v1, deliberately: the actual demand here is orgs pulling
| their own stream/recording/analytics data into their own ChMS or
| dashboards, not remote-controlling broadcasts — and read-only means a
| leaked or misused key can never disrupt a live broadcast, delete a
| recording, or touch billing. Write operations (create/manage streams)
| can be added later once this read surface has proven itself; starting
| narrow and expanding is a lot safer than the reverse.
|
| Keys are per-organization, generated by that org's own owner/admin —
| same self-serve model as everything else on this platform, not
| something the platform team issues by hand. The actual key is only ever
| shown once, at creation — only its SHA-256 hash is stored, same
| principle as a password, appropriate here because the key itself
| already has ~190 bits of entropy (not a low-entropy human password
| needing bcrypt's deliberate slowness).
*/

// Reuses the same alphanumeric alphabet/generator already established
// for stream keys (randomAlphanumeric, defined near STREAM_KEY_ALPHABET
// above) — no need for a second one.
const generateApiKey = () => `nlmapi_${randomAlphanumeric(40)}`;

const hashApiKey = (key) =>
  crypto.createHash("sha256").update(key).digest("hex");

async function ensureApiKeysTable() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS api_keys (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
      key_hash VARCHAR(64) NOT NULL UNIQUE,
      key_prefix VARCHAR(20) NOT NULL,
      label VARCHAR(255),
      created_by_admin_id INTEGER REFERENCES admins(id) ON DELETE SET NULL,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      last_used_at TIMESTAMPTZ,
      revoked_at TIMESTAMPTZ
    )
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_api_keys_organization_id
    ON api_keys (organization_id)
  `);
}

// Auth for the /api/v1/* public routes — completely separate from
// authenticateAdmin's JWT session auth below. Reads a bearer API key,
// resolves it to an organization, and scopes everything downstream to
// that organization only. Deliberately does NOT touch req.admin/
// req.organization (the JWT-auth shapes) so the two auth systems can
// never be accidentally cross-used.
async function authenticateApiKey(req, res, next) {
  const authHeader = req.headers.authorization || "";
  const key = authHeader.startsWith("Bearer ")
    ? authHeader.slice(7).trim()
    : "";

  if (!key) {
    return res.status(401).json({
      ok: false,
      message: "Missing API key. Send it as: Authorization: Bearer <key>",
    });
  }

  try {
    const keyHash = hashApiKey(key);

    const result = await pool.query(
      `
      SELECT ak.id, ak.organization_id, o.is_active AS org_active
      FROM api_keys ak
      JOIN organizations o ON o.id = ak.organization_id
      WHERE ak.key_hash = $1 AND ak.revoked_at IS NULL
      LIMIT 1
      `,
      [keyHash],
    );

    const apiKeyRow = result.rows[0];

    if (!apiKeyRow || !apiKeyRow.org_active) {
      return res
        .status(401)
        .json({ ok: false, message: "Invalid or revoked API key" });
    }

    req.apiKeyOrganizationId = apiKeyRow.organization_id;

    // Fire-and-forget — never let a slow/failed write to last_used_at
    // hold up or break the actual request.
    pool
      .query(`UPDATE api_keys SET last_used_at = NOW() WHERE id = $1`, [
        apiKeyRow.id,
      ])
      .catch(() => {});

    next();
  } catch (error) {
    console.error("API key auth error:", error);
    res.status(500).json({ ok: false, message: "Authentication failed" });
  }
}

const apiV1Limiter = rateLimit({
  windowMs: 60 * 1000,
  max: 300,
  message: {
    ok: false,
    message: "Too many requests. Please slow down.",
  },
  standardHeaders: true,
  legacyHeaders: false,
});

app.get(
  "/api/v1/streams",
  apiV1Limiter,
  authenticateApiKey,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT id, name, is_live, live_started_at, created_at
        FROM channels
        WHERE organization_id = $1
        ORDER BY created_at DESC
        `,
        [req.apiKeyOrganizationId],
      );

      res.json({ ok: true, streams: result.rows });
    } catch (error) {
      console.error("API v1 streams list error:", error);
      res.status(500).json({ ok: false, message: "Failed to load streams" });
    }
  },
);

app.get(
  "/api/v1/streams/:id",
  apiV1Limiter,
  authenticateApiKey,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT id, name, is_live, live_started_at, created_at
        FROM channels
        WHERE id = $1 AND organization_id = $2
        `,
        [req.params.id, req.apiKeyOrganizationId],
      );

      if (!result.rows[0]) {
        return res.status(404).json({ ok: false, message: "Stream not found" });
      }

      res.json({ ok: true, stream: result.rows[0] });
    } catch (error) {
      console.error("API v1 stream detail error:", error);
      res.status(500).json({ ok: false, message: "Failed to load stream" });
    }
  },
);

app.get(
  "/api/v1/recordings",
  apiV1Limiter,
  authenticateApiKey,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT r.*, c.name AS channel_name
        FROM recordings r
        LEFT JOIN channels c ON c.id = r.channel_id
        WHERE r.organization_id = $1
        ORDER BY r.created_at DESC
        LIMIT 100
        `,
        [req.apiKeyOrganizationId],
      );

      res.json({
        ok: true,
        recordings: result.rows.map((row) => mapRecordingRowToDto(row)),
      });
    } catch (error) {
      console.error("API v1 recordings list error:", error);
      res.status(500).json({ ok: false, message: "Failed to load recordings" });
    }
  },
);

app.get(
  "/api/v1/recordings/:id",
  apiV1Limiter,
  authenticateApiKey,
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT r.*, c.name AS channel_name
        FROM recordings r
        LEFT JOIN channels c ON c.id = r.channel_id
        WHERE r.id = $1 AND r.organization_id = $2
        `,
        [req.params.id, req.apiKeyOrganizationId],
      );

      if (!result.rows[0]) {
        return res
          .status(404)
          .json({ ok: false, message: "Recording not found" });
      }

      res.json({
        ok: true,
        recording: mapRecordingRowToDto(result.rows[0]),
      });
    } catch (error) {
      console.error("API v1 recording detail error:", error);
      res.status(500).json({ ok: false, message: "Failed to load recording" });
    }
  },
);

app.get(
  "/api/v1/analytics/:streamId",
  apiV1Limiter,
  authenticateApiKey,
  async (req, res) => {
    try {
      const channelResult = await pool.query(
        `SELECT id, name FROM channels WHERE id = $1 AND organization_id = $2`,
        [req.params.streamId, req.apiKeyOrganizationId],
      );
      const channel = channelResult.rows[0];
      if (!channel) {
        return res.status(404).json({ ok: false, message: "Stream not found" });
      }

      const days = Math.max(1, Math.min(90, Number(req.query.days) || 30));

      const statsResult = await pool.query(
        `
        SELECT
          COUNT(*)::int AS total_sessions,
          COUNT(DISTINCT vs.viewer_id)::int AS unique_viewers,
          COALESCE(SUM(vs.duration_seconds), 0)::bigint AS total_watch_seconds
        FROM viewer_sessions vs
        JOIN channels c ON c.stream_key = vs.stream_key
        WHERE c.id = $1
          AND vs.started_at >= NOW() - ($2::text || ' days')::interval
        `,
        [channel.id, days],
      );

      const stats = statsResult.rows[0] || {};

      res.json({
        ok: true,
        stream_id: channel.id,
        stream_name: channel.name,
        period_days: days,
        total_sessions: Number(stats.total_sessions || 0),
        unique_viewers: Number(stats.unique_viewers || 0),
        total_watch_seconds: Number(stats.total_watch_seconds || 0),
      });
    } catch (error) {
      console.error("API v1 analytics error:", error);
      res.status(500).json({ ok: false, message: "Failed to load analytics" });
    }
  },
);

// ── Admin-facing key management — uses the EXISTING JWT session auth,
// not authenticateApiKey above. This is how an org's own owner/admin
// generates and revokes their own keys through the dashboard. ──

app.post(
  "/api/organizations/current/api-keys",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const label = String(req.body.label || "").slice(0, 255) || null;
      const rawKey = generateApiKey();
      const keyHash = hashApiKey(rawKey);
      const keyPrefix = rawKey.slice(0, 14);

      const result = await pool.query(
        `
        INSERT INTO api_keys
          (organization_id, key_hash, key_prefix, label, created_by_admin_id)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING id, key_prefix, label, created_at
        `,
        [req.organization.id, keyHash, keyPrefix, label, req.admin.id],
      );

      // The only time the real key is ever visible — not retrievable
      // again after this response, by design.
      res.json({
        ok: true,
        message:
          "Copy this key now — it will not be shown again after you leave this page.",
        api_key: rawKey,
        key: result.rows[0],
      });
    } catch (error) {
      console.error("Create API key error:", error);
      res.status(500).json({ ok: false, message: "Failed to create API key" });
    }
  },
);

app.get(
  "/api/organizations/current/api-keys",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        SELECT id, key_prefix, label, created_at, last_used_at, revoked_at
        FROM api_keys
        WHERE organization_id = $1
        ORDER BY created_at DESC
        `,
        [req.organization.id],
      );

      res.json({ ok: true, keys: result.rows });
    } catch (error) {
      console.error("List API keys error:", error);
      res.status(500).json({ ok: false, message: "Failed to load API keys" });
    }
  },
);

app.delete(
  "/api/organizations/current/api-keys/:id",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const result = await pool.query(
        `
        UPDATE api_keys
        SET revoked_at = NOW()
        WHERE id = $1 AND organization_id = $2 AND revoked_at IS NULL
        RETURNING id
        `,
        [req.params.id, req.organization.id],
      );

      if (!result.rows[0]) {
        return res
          .status(404)
          .json({ ok: false, message: "API key not found or already revoked" });
      }

      res.json({ ok: true, message: "API key revoked" });
    } catch (error) {
      console.error("Revoke API key error:", error);
      res.status(500).json({ ok: false, message: "Failed to revoke API key" });
    }
  },
);

const SERVER_HOSTNAME_CONFIRM =
  process.env.SERVER_HOSTNAME_CONFIRM || "bscapi54";
const SRS_DOCKER_CONTAINER = process.env.SRS_DOCKER_CONTAINER || "";

async function ensureRestartAuditTable() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS restart_audit_log (
      id SERIAL PRIMARY KEY,
      admin_id INTEGER REFERENCES admins(id) ON DELETE SET NULL,
      admin_email VARCHAR(255),
      action VARCHAR(20) NOT NULL, -- 'backend' | 'srs' | 'srs-auto' (watchdog-triggered)
      reason TEXT,
      active_streams_at_time INTEGER NOT NULL DEFAULT 0,
      affected_organizations TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
}

// Shared by both restart endpoints and usable by anything else that needs
// to know "how much would this action actually break right now."
async function getActiveStreamsSnapshot() {
  const channelsResult = await pool.query(
    `SELECT c.stream_key, c.name AS channel_name, o.name AS organization_name
     FROM channels c
     JOIN organizations o ON o.id = c.organization_id`,
  );
  const channelByStreamKey = new Map(
    channelsResult.rows.map((row) => [String(row.stream_key), row]),
  );

  try {
    const srsResponse = await fetch(
      `${SRS_API_URL}/api/v1/streams/?count=1000`,
    );
    if (!srsResponse.ok) throw new Error(`SRS responded ${srsResponse.status}`);
    const srsData = await srsResponse.json();

    const active = (srsData.streams || [])
      .filter((s) => s.publish?.active && channelByStreamKey.has(s.name))
      .map((s) => channelByStreamKey.get(s.name));

    return { srsAvailable: true, count: active.length, activeStreams: active };
  } catch (srsError) {
    console.error("Restart snapshot: SRS unavailable:", srsError.message);
    return { srsAvailable: false, count: 0, activeStreams: [] };
  }
}

async function logRestartAudit({ req, action, reason, snapshot }) {
  await pool.query(
    `INSERT INTO restart_audit_log
       (admin_id, admin_email, action, reason, active_streams_at_time, affected_organizations)
     VALUES ($1, $2, $3, $4, $5, $6)`,
    [
      req.admin.id,
      req.admin.email || null,
      action,
      reason || null,
      snapshot.count,
      snapshot.activeStreams.map((s) => s.organization_name).join(", ") || null,
    ],
  );
}

app.get(
  "/api/admin/restart-audit-log",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const result = await pool.query(
        `SELECT id, admin_email, action, reason, active_streams_at_time,
                affected_organizations, created_at
         FROM restart_audit_log ORDER BY created_at DESC LIMIT 20`,
      );
      res.json({ ok: true, entries: result.rows });
    } catch (error) {
      console.error("Restart audit log error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to load restart audit log" });
    }
  },
);

// Snapshot endpoint the frontend calls right before showing the confirm
// dialog, so the person sees an accurate "this will drop N streams across:
// Org A, Org B" warning instead of a generic confirm prompt.
app.get(
  "/api/admin/active-streams-snapshot",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const snapshot = await getActiveStreamsSnapshot();
      res.json({ ok: true, ...snapshot });
    } catch (error) {
      console.error("Active streams snapshot error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to check active streams" });
    }
  },
);

app.post(
  "/api/admin/restart-backend",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { confirm_text, reason } = req.body;
      const snapshot = await getActiveStreamsSnapshot();
      const requiredPhrase =
        snapshot.count > 0 ? SERVER_HOSTNAME_CONFIRM : "RESTART BACKEND";

      if (confirm_text !== requiredPhrase) {
        return res.status(400).json({
          ok: false,
          message: `Confirmation text didn't match. Type "${requiredPhrase}" to proceed.`,
          required_confirm_text: requiredPhrase,
          active_streams: snapshot.count,
          affected_organizations: snapshot.activeStreams.map(
            (s) => s.organization_name,
          ),
        });
      }

      await logRestartAudit({ req, action: "backend", reason, snapshot });

      res.json({
        ok: true,
        message:
          snapshot.count > 0
            ? `Restarting backend now. ${snapshot.count} active stream(s) will keep publishing to SRS uninterrupted, but chat/reactions/viewer counts will briefly disconnect and reconnect.`
            : "Restarting backend now — back online in a few seconds.",
      });

      // Respond before restarting -- this process is about to be killed and
      // relaunched by PM2, so the HTTP response must go out first.
      setTimeout(() => {
        exec("pm2 restart nlm-stream-backend", (err) => {
          if (err) console.error("PM2 restart command failed:", err.message);
        });
      }, 400);
    } catch (error) {
      console.error("Restart backend error:", error);
      res.status(500).json({ ok: false, message: "Failed to restart backend" });
    }
  },
);

app.post(
  "/api/admin/restart-srs",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      if (!SRS_DOCKER_CONTAINER) {
        return res.status(503).json({
          ok: false,
          message:
            "SRS_DOCKER_CONTAINER is not set in .env. Run `docker ps` to find the real container name and set it before this action can be used.",
        });
      }

      const { confirm_text, reason } = req.body;
      const snapshot = await getActiveStreamsSnapshot();
      const requiredPhrase =
        snapshot.count > 0 ? SERVER_HOSTNAME_CONFIRM : "RESTART SRS";

      if (confirm_text !== requiredPhrase) {
        return res.status(400).json({
          ok: false,
          message: `Confirmation text didn't match. Type "${requiredPhrase}" to proceed.`,
          required_confirm_text: requiredPhrase,
          active_streams: snapshot.count,
          affected_organizations: snapshot.activeStreams.map(
            (s) => s.organization_name,
          ),
        });
      }

      await logRestartAudit({ req, action: "srs", reason, snapshot });

      // SRS restarting doesn't kill this Node process, so we can await the
      // command and report real success/failure back, unlike restart-backend.
      exec(`docker restart ${SRS_DOCKER_CONTAINER}`, (err, stdout, stderr) => {
        if (err) {
          console.error("SRS restart command failed:", err.message, stderr);
          return res.status(500).json({
            ok: false,
            message: "docker restart command failed — check server logs",
            error: err.message,
          });
        }
        res.json({
          ok: true,
          message:
            snapshot.count > 0
              ? `SRS restarted. ${snapshot.count} active stream(s) were dropped and will need to republish: ${snapshot.activeStreams.map((s) => s.organization_name).join(", ")}.`
              : "SRS restarted — no active streams were affected.",
        });
      });
    } catch (error) {
      console.error("Restart SRS error:", error);
      res.status(500).json({ ok: false, message: "Failed to restart SRS" });
    }
  },
);

/*
|--------------------------------------------------------------------------
| SUPER ADMIN DASHBOARD — AI Support Assistant
|--------------------------------------------------------------------------
| Bundles real diagnostic data (recent errors, integration health, server
| status, active streams, restart history, and -- if an org is selected in
| Support Mode -- that org's specific channels/simulcasts/errors) and sends
| it to the Claude API alongside the admin's plain-English question. This
| does NOT give Claude any ability to take action -- it's read-only context
| in, plain-English diagnosis out. Nothing here can restart anything,
| modify data, or act on the admin's behalf.
*/

const ANTHROPIC_API_KEY = process.env.ANTHROPIC_API_KEY || "";
const SUPPORT_ASSISTANT_MODEL = "claude-sonnet-5";

app.post(
  "/api/admin/support-assistant",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { question, organizationId } = req.body;
      if (!question || typeof question !== "string" || !question.trim()) {
        return res
          .status(400)
          .json({ ok: false, message: "A question is required" });
      }

      if (!ANTHROPIC_API_KEY) {
        return res.status(503).json({
          ok: false,
          message:
            "The AI Support Assistant isn't configured yet — set ANTHROPIC_API_KEY in .env (get one at console.anthropic.com).",
        });
      }

      // ── Gather context, all read-only ──
      const [serverStatus, integrationHealth, streamsSnapshot, restartHistory] =
        await Promise.all([
          Promise.resolve(getServerStatusSnapshot()),
          getIntegrationHealthSnapshot(),
          getActiveStreamsSnapshot(),
          pool.query(
            `SELECT admin_email, action, reason, active_streams_at_time, affected_organizations, created_at
             FROM restart_audit_log ORDER BY created_at DESC LIMIT 5`,
          ),
        ]);

      let orgContext = null;
      let errorEntries;

      if (organizationId) {
        const orgResult = await pool.query(
          `SELECT id, name FROM organizations WHERE id = $1`,
          [organizationId],
        );
        const organization = orgResult.rows[0];

        if (organization) {
          const channelsResult = await pool.query(
            `SELECT name, stream_key, is_live, live_started_at FROM channels WHERE organization_id = $1`,
            [organizationId],
          );
          const socialResult = await pool.query(
            `SELECT sd.platform, sd.is_running, c.name AS channel_name
             FROM social_destinations sd
             JOIN channels c ON c.id = sd.channel_id
             WHERE c.organization_id = $1`,
            [organizationId],
          );
          orgContext = {
            name: organization.name,
            channels: channelsResult.rows,
            social_destinations: socialResult.rows,
          };
        }

        errorEntries = recentErrorLog
          .filter((e) => String(e.organization_id) === String(organizationId))
          .slice(-15)
          .reverse();
      } else {
        errorEntries = [...recentErrorLog].slice(-15).reverse();
      }

      const contextBlock = `
PLATFORM SERVER STATUS:
${JSON.stringify(serverStatus, null, 2)}

INTEGRATION HEALTH:
${JSON.stringify(integrationHealth, null, 2)}

ACTIVE STREAMS RIGHT NOW:
SRS reachable: ${streamsSnapshot.srsAvailable}
Count: ${streamsSnapshot.count}
${streamsSnapshot.activeStreams.map((s) => `- ${s.organization_name} / ${s.channel_name}`).join("\n") || "(none)"}

RECENT RESTART HISTORY (last 5):
${restartHistory.rows.map((r) => `- ${r.created_at}: ${r.admin_email} restarted ${r.action}${r.reason ? ` (${r.reason})` : ""}`).join("\n") || "(none)"}

${
  organizationId
    ? `SELECTED ORGANIZATION: ${orgContext ? orgContext.name : `(id ${organizationId} — not found)`}
${
  orgContext
    ? `Channels:
${orgContext.channels.map((c) => `- ${c.name}: is_live=${c.is_live}, started_at=${c.live_started_at || "n/a"}`).join("\n") || "(none)"}
Social destinations:
${orgContext.social_destinations.map((s) => `- ${s.channel_name} → ${s.platform}: running=${s.is_running}`).join("\n") || "(none)"}`
    : ""
}
RECENT ERRORS FOR THIS ORGANIZATION (last 15):`
    : `RECENT PLATFORM-WIDE ERRORS (last 15):`
}
${errorEntries.map((e) => `- ${e.timestamp || e.created_at || "?"}: ${e.message || JSON.stringify(e)}`).join("\n") || "(none logged)"}
`.trim();

      const anthropicRes = await fetch(
        "https://api.anthropic.com/v1/messages",
        {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-api-key": ANTHROPIC_API_KEY,
            "anthropic-version": "2023-06-01",
          },
          body: JSON.stringify({
            model: SUPPORT_ASSISTANT_MODEL,
            max_tokens: 1024,
            system:
              "You are a technical support assistant embedded in the NLM Streaming Manager's super-admin dashboard. " +
              "You are given real, read-only diagnostic data about the platform (server status, integration health, active streams, restart history, and error logs). " +
              "Answer the admin's question using ONLY the data provided -- never invent facts, stream keys, error details, or org info that isn't in the context. " +
              "If the data doesn't contain enough to answer confidently, say what's missing and suggest what to check next. " +
              "Be concise and plain-English -- this is read by a busy operator, not a report. Do not suggest destructive actions (restarts, deletions) unless the data clearly shows they're warranted, and even then, flag it as a suggestion for the admin to do manually, not something you can do.",
            messages: [
              {
                role: "user",
                content: `${contextBlock}\n\nQUESTION: ${question.trim()}`,
              },
            ],
          }),
          signal: AbortSignal.timeout(30000),
        },
      );

      if (!anthropicRes.ok) {
        const errBody = await anthropicRes.text().catch(() => "");
        console.error(
          "Support assistant: Anthropic API error:",
          anthropicRes.status,
          errBody,
        );
        return res.status(502).json({
          ok: false,
          message:
            anthropicRes.status === 401
              ? "AI Support Assistant is misconfigured — check ANTHROPIC_API_KEY"
              : "The AI Support Assistant couldn't get a response — try again in a moment",
        });
      }

      const data = await anthropicRes.json();
      const answer =
        data.content?.find((block) => block.type === "text")?.text || "";

      res.json({ ok: true, answer, organization: orgContext?.name || null });
    } catch (error) {
      console.error("Support assistant error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to get a response from the assistant",
      });
    }
  },
);

// Phase 1 — embedded player (Copy Embed Code). Registered here (rather than
// right after getPublicWatchStatus's definition) purely so it sits next to
// the other feature-module mounts, but it does depend on getPublicWatchStatus
// already being defined above this line.
embedRoutes.register(app, pool, {
  getPublicWatchStatus,
  lookupPlaybackAliasByStreamKey,
  runWithPlaybackAlias,
  swapStreamKeyForPlaybackId,
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole,
  requireOrganizationRole,
});

/*
|--------------------------------------------------------------------------
| STREAM TARGETS — Phase 5A.2 Media-Node-aware execution
|--------------------------------------------------------------------------
| OAuth/platform orchestration, destination preflight, retry policy and durable
| target state stay in the control plane. The Media Node Agent receives only a
| fully resolved destination URL plus strict target/channel/protocol fields and
| constructs the approved FFmpeg command locally. It never receives arbitrary
| commands or FFmpeg arguments.
|
| The feature flag deliberately defaults OFF so this code can be deployed before
| the Agent restart. With the flag off, stream_target_service.js keeps using its
| existing local FFmpeg worker path.
*/
const mediaNodeStreamTargetExecutor = {
  async start({
    targetId,
    channelId,
    protocol,
    streamKey: _requestedStreamKey,
    destinationUrl,
    sourceMode,
  }) {
    const cleanTargetId = Number(targetId);
    const cleanChannelId = Number(channelId);
    if (!Number.isInteger(cleanTargetId) || cleanTargetId <= 0) {
      throw new Error("Invalid Stream Target id");
    }
    if (!Number.isInteger(cleanChannelId) || cleanChannelId <= 0) {
      throw new Error("Invalid Stream Target channel id");
    }

    const result = await queryWithRetry(
      `SELECT sd.id, sd.channel_id, sd.enabled,
              c.media_node_id, c.stream_key
       FROM social_destinations sd
       JOIN channels c ON c.id=sd.channel_id
       WHERE sd.id=$1 AND sd.channel_id=$2
       LIMIT 1`,
      [cleanTargetId, cleanChannelId],
    );
    const row = result.rows[0];
    if (!row) throw new Error("Stream Target not found");
    if (!row.enabled) throw new Error("Stream Target is disabled");

    const nodeId = Number(row.media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0) {
      throw new Error("Channel has no assigned Media Node");
    }

    // The canonical channel stream key is always loaded from the database.
    // Never trust a caller-supplied routing credential for Agent execution.
    const canonicalStreamKey = String(row.stream_key || "").trim();
    if (!/^[A-Za-z0-9_-]{1,255}$/.test(canonicalStreamKey)) {
      throw new Error("Invalid channel stream key");
    }

    const normalizedProtocol = String(protocol || "")
      .trim()
      .toLowerCase();
    if (!["rtmp", "rtmps", "srt"].includes(normalizedProtocol)) {
      throw new Error("Unsupported Stream Target protocol");
    }

    const normalizedSourceMode =
      String(sourceMode || "rtmp")
        .trim()
        .toLowerCase() === "hls"
        ? "hls"
        : "rtmp";

    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);

    const response = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: "/v1/jobs",
      method: "POST",
      body: {
        type: "stream_target_start",
        request_id: `target-${cleanChannelId}-${cleanTargetId}-${crypto.randomUUID()}`,
        target_id: cleanTargetId,
        channel_id: cleanChannelId,
        protocol: normalizedProtocol,
        stream_key: canonicalStreamKey,
        destination_url: String(destinationUrl || "").trim(),
        source_mode: normalizedSourceMode,
        reconnect_policy: {
          // The control plane remains the only reconnect authority. This avoids
          // a node-local retry loop competing with OAuth refresh, preflight,
          // bounded retry/backoff and recovery logic in stream_target_service.
          enabled: false,
          base_delay_ms: Math.max(
            1000,
            Math.min(
              60000,
              Number(process.env.STREAM_TARGET_RECONNECT_DELAY_MS || 5000),
            ),
          ),
          max_delay_ms: Math.max(
            1000,
            Math.min(
              300000,
              Number(process.env.STREAM_TARGET_MAX_RECONNECT_DELAY_MS || 30000),
            ),
          ),
          jitter_percent: Math.max(
            0,
            Math.min(
              0.5,
              Number(
                process.env.STREAM_TARGET_RECONNECT_JITTER_PERCENT || 0.15,
              ),
            ),
          ),
        },
      },
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });

    return response.data;
  },

  async status({ targetId, channelId }) {
    const cleanTargetId = Number(targetId);
    const cleanChannelId = Number(channelId);
    if (!Number.isInteger(cleanTargetId) || cleanTargetId <= 0) {
      throw new Error("Invalid Stream Target id");
    }
    if (!Number.isInteger(cleanChannelId) || cleanChannelId <= 0) {
      throw new Error("Invalid Stream Target channel id");
    }

    const result = await queryWithRetry(
      `SELECT c.media_node_id
       FROM social_destinations sd
       JOIN channels c ON c.id=sd.channel_id
       WHERE sd.id=$1 AND sd.channel_id=$2
       LIMIT 1`,
      [cleanTargetId, cleanChannelId],
    );
    if (!result.rows[0]) throw new Error("Stream Target not found");

    const nodeId = Number(result.rows[0].media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0) {
      throw new Error("Channel has no assigned Media Node");
    }

    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);
    const response = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: `/v1/stream-targets/${cleanTargetId}/status`,
      method: "GET",
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });

    return response.data?.runtime || {};
  },

  async sourceStatus({ channelId, streamKey: _requestedStreamKey }) {
    const cleanChannelId = Number(channelId);
    if (!Number.isInteger(cleanChannelId) || cleanChannelId <= 0) {
      throw new Error("Invalid Stream Target channel id");
    }

    const result = await queryWithRetry(
      `SELECT media_node_id, stream_key FROM channels WHERE id=$1 LIMIT 1`,
      [cleanChannelId],
    );
    const row = result.rows[0];
    if (!row) throw new Error("Channel not found");
    const nodeId = Number(row.media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0) {
      throw new Error("Channel has no assigned Media Node");
    }

    const canonicalStreamKey = String(row.stream_key || "").trim();
    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);
    const response = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: "/v1/streams",
      method: "GET",
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });
    const streams = Array.isArray(response.data?.streams)
      ? response.data.streams
      : [];
    const stream = streams.find(
      (item) =>
        String(item?.app || "live") === "live" &&
        String(item?.name || "") === canonicalStreamKey &&
        item?.publish_active === true,
    );
    return { live: Boolean(stream), stream: stream || null, node_id: node.id };
  },

  async stop({ targetId, channelId }) {
    const cleanTargetId = Number(targetId);
    const cleanChannelId = Number(channelId);
    if (!Number.isInteger(cleanTargetId) || cleanTargetId <= 0) {
      throw new Error("Invalid Stream Target id");
    }
    if (!Number.isInteger(cleanChannelId) || cleanChannelId <= 0) {
      throw new Error("Invalid Stream Target channel id");
    }

    const result = await queryWithRetry(
      `SELECT c.media_node_id
       FROM social_destinations sd
       JOIN channels c ON c.id=sd.channel_id
       WHERE sd.id=$1 AND sd.channel_id=$2
       LIMIT 1`,
      [cleanTargetId, cleanChannelId],
    );
    if (!result.rows[0]) throw new Error("Stream Target not found");

    const nodeId = Number(result.rows[0].media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0) {
      throw new Error("Channel has no assigned Media Node");
    }

    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);

    const stopResponse = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: `/v1/stream-targets/${cleanTargetId}/stop`,
      method: "POST",
      body: { channel_id: cleanChannelId },
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });

    // Agent stop is asynchronous. Do not clear durable target runtime state
    // until the assigned Media Node proves the worker has actually exited.
    const stopWaitDeadline = Date.now() + 7000;
    let runtime = null;

    while (Date.now() < stopWaitDeadline) {
      const runtimeResponse = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/stream-targets/${cleanTargetId}/status`,
        method: "GET",
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });

      runtime = runtimeResponse.data?.runtime || {};
      const stopped = runtime.active !== true && runtime.process_alive !== true;

      if (stopped) {
        return {
          ...stopResponse.data,
          verified_stopped: true,
          runtime,
        };
      }

      await new Promise((resolve) => setTimeout(resolve, 250));
    }

    const error = new Error(
      `Media Node Agent did not confirm Stream Target #${cleanTargetId} stopped within 7 seconds`,
    );
    error.code = "REMOTE_STREAM_TARGET_STOP_TIMEOUT";
    error.runtime = runtime;
    throw error;
  },
};

const streamTargetExecutor = STREAM_TARGET_MEDIA_NODE_EXECUTION_ENABLED
  ? mediaNodeStreamTargetExecutor
  : null;

const streamTargetManager = registerStreamTargetRoutes(app, pool, {
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole,
  requireOrganizationRole,
  getInternalHlsSourceUrl,
  inputResilienceFlags,
  streamTargetExecutor,
});

/*
|--------------------------------------------------------------------------
| PULL SOURCES — external ingest into the channel's normal /live stream key
|--------------------------------------------------------------------------
| Pull Sources are intentionally separate from Stream Targets: Targets are
| outputs, while Pull Sources become first-class NLM inputs. Their FFmpeg
| worker republishes to /live/<channel.stream_key>, so the existing SRS
| on_publish lifecycle automatically owns ABR, DVR, recording, analytics and
| downstream auto-start targets exactly as if OBS had published the stream.
*/
const pullSourceManager = registerPullSourceRoutes(app, pool, {
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole,
  requireOrganizationRole,
});

// Explicitly bridge Pull Source operator/API intent into server.js's logical
// broadcast classifier. The routes call manager.stopSource dynamically, so this
// wrapper runs BEFORE the underlying service sends SIGTERM. Internal automatic
// failover/failback source switches call the service's private stopSource()
// closure and intentionally bypass this marker.
// Phase 4D.4F.1 — HA remote-execution adapter. The central Pull Source manager
// remains the sole HA authority. This adapter only executes the selected worker
// on the channel's assigned Media Node. Agent-side reconnect is deliberately
// disabled while HA is enabled so the node can never independently compete with
// the central Primary/Backup decision loop.
pullSourceManager.setRemoteExecutor({
  async shouldUse(source, channel) {
    const result = await queryWithRetry(
      `SELECT c.media_node_id,
              COALESCE(f.enabled, FALSE) AS ha_enabled
       FROM channels c
       LEFT JOIN channel_source_failover f
         ON f.channel_id=c.id AND f.organization_id=c.organization_id
       WHERE c.id=$1 AND c.organization_id=$2
       LIMIT 1`,
      [
        Number(source?.channel_id || channel?.id),
        Number(source?.organization_id),
      ],
    );
    const row = result.rows[0];
    return Boolean(row?.ha_enabled && Number(row?.media_node_id) > 0);
  },

  async probe(source) {
    const sourceId = Number(source?.id);
    const channelId = Number(source?.channel_id);
    const result = await queryWithRetry(
      `SELECT ps.id, ps.channel_id, ps.organization_id, ps.protocol, ps.source_url, ps.enabled, c.media_node_id
       FROM channel_pull_sources ps
       JOIN channels c ON c.id=ps.channel_id AND c.organization_id=ps.organization_id
       WHERE ps.id=$1 AND ps.channel_id=$2 LIMIT 1`,
      [sourceId, channelId],
    );
    const row = result.rows[0];
    if (!row || !row.enabled)
      throw new Error("Pull Source is unavailable or disabled");
    const nodeId = Number(row.media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0)
      throw new Error("Channel has no assigned Media Node");
    const protocol = pullSourceManager.normalizeProtocol(row.protocol);
    const sourceUrl = decryptSourceUrl(row.source_url);
    await pullSourceManager.validateSourceUrl(sourceUrl, protocol);
    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);
    const response = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: "/v1/jobs",
      method: "POST",
      body: {
        type: "pull_source_probe",
        request_id: `probe-${channelId}-${sourceId}-${crypto.randomUUID()}`,
        source_id: sourceId,
        channel_id: channelId,
        protocol,
        source_url: sourceUrl,
      },
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });
    const jobId = response.data?.job?.id;
    if (!jobId)
      throw new Error("Media Node Agent did not return a probe job id");
    const deadline = Date.now() + 12000;
    let job = response.data.job;
    while (Date.now() < deadline) {
      if (
        ["succeeded", "failed", "stopped"].includes(
          String(job?.status || "").toLowerCase(),
        )
      )
        break;
      await new Promise((resolve) => setTimeout(resolve, 250));
      const status = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/jobs/${jobId}`,
        method: "GET",
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });
      job = status.data?.job || job;
    }
    if (String(job?.status || "").toLowerCase() !== "succeeded") {
      return {
        ok: false,
        code: "remote_probe_failed",
        message: job?.error || "Media Node source probe did not succeed",
      };
    }
    return {
      ok: true,
      code: "source_ready",
      protocol,
      source: maskSourceUrl(sourceUrl),
      video: null,
      audio: null,
      execution: "media_node_agent",
    };
  },

  async start(source, channel) {
    const sourceId = Number(source?.id);
    const channelId = Number(source?.channel_id || channel?.id);
    const result = await queryWithRetry(
      `SELECT ps.id, ps.channel_id, ps.organization_id, ps.protocol, ps.source_url,
              ps.enabled, c.media_node_id, c.stream_key,
              COALESCE(f.enabled, FALSE) AS ha_enabled
       FROM channel_pull_sources ps
       JOIN channels c ON c.id=ps.channel_id AND c.organization_id=ps.organization_id
       LEFT JOIN channel_source_failover f
         ON f.channel_id=ps.channel_id AND f.organization_id=ps.organization_id
       WHERE ps.id=$1 AND ps.channel_id=$2 LIMIT 1`,
      [sourceId, channelId],
    );
    const row = result.rows[0];
    if (!row || !row.enabled)
      throw new Error("HA Pull Source is unavailable or disabled");
    if (!row.ha_enabled)
      throw new Error("HA remote execution requires failover to be enabled");
    const nodeId = Number(row.media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0)
      throw new Error("Channel has no assigned Media Node");

    const protocol = pullSourceManager.normalizeProtocol(row.protocol);
    const sourceUrl = decryptSourceUrl(row.source_url);
    await pullSourceManager.validateSourceUrl(sourceUrl, protocol);
    const streamKey = String(row.stream_key || "").trim();
    if (!/^[A-Za-z0-9_-]{1,255}$/.test(streamKey))
      throw new Error("Invalid channel stream key");

    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);
    const response = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: "/v1/jobs",
      method: "POST",
      body: {
        type: "pull_source_start",
        request_id: `ha-${channelId}-${sourceId}-${crypto.randomUUID()}`,
        source_id: sourceId,
        channel_id: channelId,
        protocol,
        source_url: sourceUrl,
        stream_key: streamKey,
        reconnect_policy: {
          enabled: false,
          base_delay_ms: Math.max(
            1000,
            Math.min(
              60000,
              Number(process.env.PULL_SOURCE_RECONNECT_DELAY_MS || 3000),
            ),
          ),
          max_delay_ms: Math.max(
            1000,
            Math.min(
              300000,
              Number(process.env.PULL_SOURCE_MAX_RECONNECT_DELAY_MS || 30000),
            ),
          ),
          jitter_percent: Math.max(
            0,
            Math.min(
              0.5,
              Number(process.env.PULL_SOURCE_RECONNECT_JITTER_PERCENT || 0.15),
            ),
          ),
        },
      },
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });
    return response.data;
  },

  async status(source) {
    const sourceId = Number(source?.id);
    const channelId = Number(source?.channel_id);
    const result = await queryWithRetry(
      `SELECT c.media_node_id
       FROM channel_pull_sources ps
       JOIN channels c ON c.id=ps.channel_id AND c.organization_id=ps.organization_id
       WHERE ps.id=$1 AND ps.channel_id=$2 LIMIT 1`,
      [sourceId, channelId],
    );
    const nodeId = Number(result.rows[0]?.media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0)
      throw new Error("Channel has no assigned Media Node");
    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);
    const response = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: `/v1/pull-sources/${sourceId}/status`,
      method: "GET",
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });
    return response.data?.runtime || {};
  },

  async stop(source) {
    const sourceId = Number(source?.id);
    const channelId = Number(source?.channel_id);
    const result = await queryWithRetry(
      `SELECT c.media_node_id
       FROM channel_pull_sources ps
       JOIN channels c ON c.id=ps.channel_id AND c.organization_id=ps.organization_id
       WHERE ps.id=$1 AND ps.channel_id=$2 LIMIT 1`,
      [sourceId, channelId],
    );
    const nodeId = Number(result.rows[0]?.media_node_id);
    if (!Number.isInteger(nodeId) || nodeId <= 0)
      throw new Error("Channel has no assigned Media Node");

    const { node, connection } =
      await getMediaNodeAgentConnectionForControl(nodeId);

    const stopResponse = await requestMediaNodeAgent({
      baseUrl: connection.baseUrl,
      token: connection.token,
      path: `/v1/pull-sources/${sourceId}/stop`,
      method: "POST",
      body: { channel_id: channelId },
      timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
      expectedNodeId: node.id,
    });

    // Phase 4D.4F.5a — Agent stop is asynchronous. Do not let the HA manager
    // clear durable source ownership until the assigned Media Node proves the
    // persistent Pull Source worker is actually gone.
    const stopWaitDeadline = Date.now() + 7000;
    let runtime = null;

    while (Date.now() < stopWaitDeadline) {
      const runtimeResponse = await requestMediaNodeAgent({
        baseUrl: connection.baseUrl,
        token: connection.token,
        path: `/v1/pull-sources/${sourceId}/status`,
        method: "GET",
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: node.id,
      });

      runtime = runtimeResponse.data?.runtime || {};

      const stopped = runtime.active !== true && runtime.process_alive !== true;

      if (stopped) {
        return {
          ...stopResponse.data,
          verified_stopped: true,
          runtime,
        };
      }

      await new Promise((resolve) => setTimeout(resolve, 250));
    }

    const error = new Error(
      `Media Node Agent did not confirm Pull Source #${sourceId} stopped within 7 seconds`,
    );
    error.code = "REMOTE_PULL_SOURCE_STOP_TIMEOUT";
    error.runtime = runtime;
    throw error;
  },
});

const originalPullSourceStop =
  pullSourceManager.stopSource.bind(pullSourceManager);
pullSourceManager.stopSource = async (source, options = {}) => {
  const channelId = Number(source?.channel_id);
  markPullSourceIntentionalStop(
    channelId,
    options.reason || "operator_pull_source_stop",
  );

  try {
    return await originalPullSourceStop(source, options);
  } catch (error) {
    // If the stop itself failed before it could take effect, do not leave a
    // stale intent marker that would turn a later genuine transport failure
    // into an unintended FINALIZE decision.
    clearPullSourceIntentionalStop(channelId);
    throw error;
  }
};

// A subsequent explicit Start/Make Active begins a new managed source lifecycle
// and must clear any short-lived stop marker left by a previous operator action.
const originalPullSourceStart =
  pullSourceManager.startSource.bind(pullSourceManager);
pullSourceManager.startSource = async (source, channel, options = {}) => {
  clearPullSourceIntentionalStop(source?.channel_id || channel?.id);
  return originalPullSourceStart(source, channel, options);
};

const originalPullSourceActivate =
  pullSourceManager.activateSource.bind(pullSourceManager);
pullSourceManager.activateSource = async (source, channel, options = {}) => {
  clearPullSourceIntentionalStop(source?.channel_id || channel?.id);
  return originalPullSourceActivate(source, channel, options);
};

// Phase 5F.2 — controlled Media Node migration orchestration.
const mediaNodeMigrationManager = createMediaNodeMigrationManager({
  pool,
  pullSourceManager,
  streamTargetManager,
  heartbeatIntervalMs: MEDIA_NODE_HEARTBEAT_INTERVAL_MS,
});

// Phase 5F.5 — read-only ingest-routing readiness for operations.
// Phase 5G.3B — authoritative stream-key -> assigned Media Node resolver.
// The gateway is a routing consumer only: it never chooses a different node,
// mutates channel ownership, or performs placement. Unknown/unassigned/stale/
// unhealthy/draining/full destinations fail closed. Stream keys are never
// written to logs by this route.
app.post(
  "/api/internal/ingest/resolve",
  authenticateIngestGateway,
  async (req, res) => {
    try {
      const streamKey = String(req.body?.stream_key || "").trim();
      const protocol = String(req.body?.protocol || "")
        .trim()
        .toLowerCase();

      if (!streamKey || streamKey.length > 255) {
        return ingestGatewayDeny(res, 400, "invalid_stream_key");
      }

      if (!["rtmp", "rtmps", "srt"].includes(protocol)) {
        return ingestGatewayDeny(res, 400, "unsupported_protocol");
      }

      const result = await queryWithRetry(
        `
        SELECT
          c.id AS channel_id,
          c.media_node_id,
          mn.name AS media_node_name,
          mn.hostname AS media_node_hostname,
          host(mn.public_ip) AS media_node_public_ip,
          host(mn.private_ip) AS media_node_private_ip,
          mn.status AS media_node_status,
          mn.is_enabled AS media_node_enabled,
          mn.is_draining AS media_node_draining,
          mn.max_streams,
          mn.active_streams,
          mn.srs_healthy,
          mn.api_healthy,
          mn.last_heartbeat_at
        FROM channels c
        LEFT JOIN media_nodes mn ON mn.id = c.media_node_id
        WHERE c.stream_key = $1
        LIMIT 1
        `,
        [streamKey],
      );

      const route = result.rows[0];
      if (!route) return ingestGatewayDeny(res, 404, "stream_not_found");
      if (!route.media_node_id)
        return ingestGatewayDeny(res, 409, "channel_unassigned");
      if (!route.media_node_name)
        return ingestGatewayDeny(res, 409, "node_not_found");
      if (route.media_node_enabled !== true)
        return ingestGatewayDeny(res, 409, "node_disabled");
      if (route.media_node_draining === true)
        return ingestGatewayDeny(res, 409, "node_draining");
      if (route.media_node_status !== "online")
        return ingestGatewayDeny(res, 409, "node_offline");
      if (route.srs_healthy !== true || route.api_healthy !== true)
        return ingestGatewayDeny(res, 409, "node_unhealthy");

      const staleAfterSeconds = Math.max(
        60,
        Math.ceil((MEDIA_NODE_HEARTBEAT_INTERVAL_MS / 1000) * 3),
      );
      const heartbeatAgeSeconds = route.last_heartbeat_at
        ? Math.max(
            0,
            Math.floor(
              (Date.now() - new Date(route.last_heartbeat_at).getTime()) / 1000,
            ),
          )
        : null;

      if (
        heartbeatAgeSeconds === null ||
        !Number.isFinite(heartbeatAgeSeconds) ||
        heartbeatAgeSeconds > staleAfterSeconds
      ) {
        return ingestGatewayDeny(res, 409, "node_heartbeat_stale");
      }

      const maxStreams = Number(route.max_streams || 0);
      const activeStreams = Number(route.active_streams || 0);
      if (maxStreams > 0 && activeStreams >= maxStreams) {
        return ingestGatewayDeny(res, 409, "node_at_capacity");
      }

      const targetHost = normalizeIngestHost(
        route.media_node_private_ip ||
          route.media_node_public_ip ||
          route.media_node_hostname,
      );
      if (!targetHost)
        return ingestGatewayDeny(res, 409, "node_target_unavailable");

      return res.json({
        ok: true,
        allowed: true,
        channel_id: Number(route.channel_id),
        media_node_id: Number(route.media_node_id),
        media_node_name: route.media_node_name || null,
        protocol,
        target: {
          host: targetHost,
          port:
            protocol === "srt"
              ? INGEST_GATEWAY_TARGET_SRT_PORT
              : INGEST_GATEWAY_TARGET_RTMP_PORT,
          rtmp_port: INGEST_GATEWAY_TARGET_RTMP_PORT,
          srt_port: INGEST_GATEWAY_TARGET_SRT_PORT,
          application: "live",
        },
        routing: {
          authoritative_assignment: true,
          heartbeat_age_seconds: heartbeatAgeSeconds,
          heartbeat_stale_after_seconds: staleAfterSeconds,
        },
      });
    } catch (error) {
      console.error("[INGEST-GATEWAY] Resolver error:", error.message);
      return res.status(503).json({
        ok: false,
        allowed: false,
        reason: "routing_backend_unavailable",
      });
    }
  },
);

app.get(
  "/api/admin/ingest-routing",
  authenticateAdmin,
  requireRole("super_admin"),
  async (_req, res) => {
    const stableGatewayConfigured = Boolean(
      normalizeIngestHost(PUBLIC_INGEST_HOST),
    );
    res.json({
      ok: true,
      routing_mode: stableGatewayConfigured ? "stable_gateway" : "direct_node",
      stable_gateway_configured: stableGatewayConfigured,
      direct_ingest_migration_enabled: false,
      public_ingest_host: stableGatewayConfigured ? PUBLIC_INGEST_HOST : null,
      rtmp: stableGatewayConfigured
        ? {
            scheme: PUBLIC_INGEST_RTMP_SCHEME,
            port: PUBLIC_INGEST_RTMP_PORT,
            application: "live",
          }
        : null,
      srt: stableGatewayConfigured
        ? { port: PUBLIC_INGEST_SRT_PORT, application: "live" }
        : null,
      migration_safety: stableGatewayConfigured
        ? "gateway_configured_but_live_direct_ingest_migration_locked"
        : "live_direct_ingest_migration_locked",
    });
  },
);

app.post(
  "/api/admin/channels/:id/media-node/migrate",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const destinationMediaNodeId = Number(
        req.body?.destination_media_node_id,
      );
      const result = await mediaNodeMigrationManager.migrateChannel({
        channelId: Number(req.params.id),
        destinationMediaNodeId,
        requestedByAdminId: req.admin?.id || req.user?.id || null,
        reason: req.body?.reason || null,
        dryRun: req.body?.dry_run === true,
      });
      res.json(result);
    } catch (error) {
      const conflictCodes = new Set([
        "migration_already_active",
        "same_media_node",
        "destination_disabled",
        "destination_draining",
        "destination_unhealthy",
        "destination_at_capacity",
        "ha_transition_busy",
        "direct_ingest_migration_unsupported",
        "direct_ingest_routing_unavailable",
        "source_ownership_changed",
      ]);
      const notFoundCodes = new Set([
        "channel_not_found",
        "destination_not_found",
      ]);
      const status = notFoundCodes.has(error?.code)
        ? 404
        : conflictCodes.has(error?.code)
          ? 409
          : /^invalid_/.test(String(error?.code || ""))
            ? 400
            : 500;
      console.error(
        "Media Node migration error:",
        error?.code || error?.message,
      );
      res.status(status).json({
        ok: false,
        code: error?.code || "media_node_migration_failed",
        message: error?.message || "Media Node migration failed",
        migration: error?.migration || null,
        rollback: error?.rollback || null,
      });
    }
  },
);

app.get(
  "/api/admin/channels/:id/media-node/migrations",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const migrations = await mediaNodeMigrationManager.listMigrations(
        Number(req.params.id),
        Number(req.query?.limit || 25),
      );
      res.json({ ok: true, migrations });
    } catch (error) {
      console.error("List Media Node migrations error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to list Media Node migrations" });
    }
  },
);

// Phase 5F.3 — cluster migration operations and drain/evacuation visibility.
app.get(
  "/api/admin/media-node-migrations",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const migrations = await mediaNodeMigrationManager.listClusterMigrations({
        activeOnly:
          String(req.query?.active_only || "").toLowerCase() === "true",
        nodeId: Number(req.query?.node_id || 0),
        limit: Number(req.query?.limit || 50),
      });
      res.json({ ok: true, migrations });
    } catch (error) {
      console.error("List cluster Media Node migrations error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to list cluster Media Node migrations",
      });
    }
  },
);

app.get(
  "/api/admin/media-nodes/:id/operations",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const operations = await mediaNodeMigrationManager.getNodeOperations(
        Number(req.params.id),
      );
      res.json({ ok: true, ...operations });
    } catch (error) {
      const status =
        error?.code === "media_node_not_found"
          ? 404
          : error?.code === "invalid_media_node_id"
            ? 400
            : 500;
      console.error(
        "Get Media Node operations error:",
        error?.code || error?.message,
      );
      res.status(status).json({
        ok: false,
        code: error?.code || "media_node_operations_failed",
        message: error?.message || "Failed to load Media Node operations",
      });
    }
  },
);

// OAuth routes are mounted AFTER Stream Targets so disconnecting an OAuth
// account can safely stop any active target/platform broadcast before the
// credential relationship is removed.
require("./oauth_routes")(app, pool, jwt, {
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole,
  requireOrganizationRole,
  streamTargetManager,
});

// ══════════════════════════════════════════
// PHASE 3.1 — REAL SCHEDULED AUTOMATION
// Durable DB-driven scheduler. Phase 3.1 intentionally starts with Stream
// Targets because that subsystem already exposes safe programmatic start/stop
// methods. File-as-live and manual recording automation will layer on top in
// later Phase 3 steps after their route-only logic is extracted into services.
// ══════════════════════════════════════════
const SCHEDULE_AUTOMATION_POLL_MS = Math.max(
  2000,
  Number(process.env.SCHEDULE_AUTOMATION_POLL_MS || 5000),
);
const SCHEDULE_AUTOMATION_START_GRACE_MINUTES = Math.max(
  1,
  Number(process.env.SCHEDULE_AUTOMATION_START_GRACE_MINUTES || 30),
);

let scheduleAutomationTickRunning = false;

async function getScheduleChannel(schedule) {
  if (schedule.channel_id) {
    return getOwnedChannel(schedule.channel_id, schedule.organization_id);
  }

  const result = await pool.query(
    `SELECT *
     FROM channels
     WHERE organization_id = $1
       AND stream_key = $2
       AND is_active = TRUE
     LIMIT 1`,
    [schedule.organization_id, schedule.stream_key],
  );
  return result.rows[0] || null;
}

async function startEnabledTargetsForScheduledChannel(channel, organizationId) {
  const targetsResult = await pool.query(
    `SELECT *
     FROM social_destinations
     WHERE channel_id = $1
       AND enabled = TRUE
     ORDER BY id ASC`,
    [channel.id],
  );

  const results = [];

  for (const target of targetsResult.rows) {
    try {
      const started = await streamTargetManager.startTarget(
        target,
        channel,
        organizationId,
        { requestedBy: "scheduler" },
      );

      const alreadyRunning = /already streaming/i.test(
        String(started?.message || ""),
      );

      results.push({
        id: target.id,
        ok: Boolean(started?.ok || alreadyRunning),
        message: started?.message || null,
      });
    } catch (error) {
      results.push({
        id: target.id,
        ok: false,
        message: error.message,
      });
    }
  }

  const failures = results.filter((item) => !item.ok);
  if (failures.length) {
    throw new Error(
      `Failed to start ${failures.length} stream target(s): ` +
        failures.map((item) => `#${item.id} ${item.message}`).join("; "),
    );
  }

  return results;
}

async function executeScheduledStart(schedule) {
  const channel = await getScheduleChannel(schedule);

  if (!channel) {
    throw new Error(
      `Scheduled channel not found for stream key ${schedule.stream_key}`,
    );
  }

  if (schedule.automation_start_targets) {
    const sourceLive = await streamTargetManager.isSrsStreamLive(
      channel.stream_key,
    );

    if (!sourceLive) {
      const ageMinutes =
        (Date.now() - new Date(schedule.scheduled_start).getTime()) / 60000;

      if (ageMinutes > SCHEDULE_AUTOMATION_START_GRACE_MINUTES) {
        throw new Error(
          `Source did not become live within ${SCHEDULE_AUTOMATION_START_GRACE_MINUTES} minutes of the scheduled start.`,
        );
      }

      // This is retryable and expected if OBS is a little late. Keep the
      // schedule in "scheduled" so the next poll tries again.
      const retryError = new Error(
        "Waiting for the channel source to become live before starting Stream Targets.",
      );
      retryError.retryable = true;
      throw retryError;
    }

    await startEnabledTargetsForScheduledChannel(
      channel,
      schedule.organization_id,
    );
  }

  await pool.query(
    `UPDATE scheduled_streams
     SET status = 'live',
         automation_started_at = COALESCE(automation_started_at, NOW()),
         automation_last_checked_at = NOW(),
         automation_last_error = NULL,
         updated_at = NOW()
     WHERE id = $1
       AND organization_id = $2
       AND automation_enabled = TRUE
       AND automation_started_at IS NULL`,
    [schedule.id, schedule.organization_id],
  );

  console.log(
    `[SCHEDULER] Started schedule #${schedule.id} "${schedule.title}" (${channel.stream_key})`,
  );
}

async function executeScheduledEnd(schedule) {
  const channel = await getScheduleChannel(schedule);

  if (channel && schedule.automation_stop_targets) {
    await streamTargetManager.stopChannelTargets(channel.id);
  }

  await pool.query(
    `UPDATE scheduled_streams
     SET status = 'ended',
         automation_ended_at = COALESCE(automation_ended_at, NOW()),
         automation_last_checked_at = NOW(),
         automation_last_error = NULL,
         updated_at = NOW()
     WHERE id = $1
       AND organization_id = $2
       AND automation_enabled = TRUE
       AND automation_ended_at IS NULL`,
    [schedule.id, schedule.organization_id],
  );

  console.log(`[SCHEDULER] Ended schedule #${schedule.id} "${schedule.title}"`);
}

async function recordScheduleAutomationError(schedule, error) {
  const retryable = Boolean(error?.retryable);
  await pool.query(
    `UPDATE scheduled_streams
     SET automation_attempts = COALESCE(automation_attempts, 0) + 1,
         automation_last_checked_at = NOW(),
         automation_last_error = $1,
         status = CASE
           WHEN $2 = TRUE THEN status
           ELSE status
         END,
         updated_at = NOW()
     WHERE id = $3
       AND organization_id = $4`,
    [
      String(error?.message || error || "Unknown scheduler error").slice(
        0,
        2000,
      ),
      retryable,
      schedule.id,
      schedule.organization_id,
    ],
  );

  if (retryable) {
    console.log(
      `[SCHEDULER] Schedule #${schedule.id} waiting/retrying: ${error.message}`,
    );
  } else {
    console.error(
      `[SCHEDULER] Schedule #${schedule.id} automation failed:`,
      error.message,
    );
  }
}

async function runScheduledAutomationTick() {
  if (scheduleAutomationTickRunning) return;
  scheduleAutomationTickRunning = true;

  try {
    const dueStarts = await pool.query(
      `SELECT *
       FROM scheduled_streams
       WHERE automation_enabled = TRUE
         AND status = 'scheduled'
         AND automation_started_at IS NULL
         AND scheduled_start <= NOW()
         AND (
           scheduled_end IS NULL
           OR scheduled_end > NOW()
         )
       ORDER BY scheduled_start ASC
       LIMIT 50`,
    );

    for (const schedule of dueStarts.rows) {
      try {
        await executeScheduledStart(schedule);
      } catch (error) {
        await recordScheduleAutomationError(schedule, error);
      }
    }

    const dueEnds = await pool.query(
      `SELECT *
       FROM scheduled_streams
       WHERE automation_enabled = TRUE
         AND automation_ended_at IS NULL
         AND scheduled_end IS NOT NULL
         AND scheduled_end <= NOW()
         AND status <> 'cancelled'
       ORDER BY scheduled_end ASC
       LIMIT 50`,
    );

    for (const schedule of dueEnds.rows) {
      try {
        await executeScheduledEnd(schedule);
      } catch (error) {
        await recordScheduleAutomationError(schedule, error);
      }
    }
  } catch (error) {
    console.error("[SCHEDULER] Poll failed:", error.message);
  } finally {
    scheduleAutomationTickRunning = false;
  }
}

async function recoverActiveScheduledAutomation() {
  const active = await pool.query(
    `SELECT *
     FROM scheduled_streams
     WHERE automation_enabled = TRUE
       AND status = 'live'
       AND automation_started_at IS NOT NULL
       AND automation_ended_at IS NULL
       AND (scheduled_end IS NULL OR scheduled_end > NOW())
     ORDER BY scheduled_start ASC`,
  );

  for (const schedule of active.rows) {
    if (!schedule.automation_start_targets) continue;

    try {
      const channel = await getScheduleChannel(schedule);
      if (!channel) continue;

      const sourceLive = await streamTargetManager.isSrsStreamLive(
        channel.stream_key,
      );
      if (!sourceLive) continue;

      await startEnabledTargetsForScheduledChannel(
        channel,
        schedule.organization_id,
      );

      console.log(
        `[SCHEDULER] Recovered active schedule #${schedule.id} after backend restart.`,
      );
    } catch (error) {
      await recordScheduleAutomationError(schedule, error);
    }
  }
}

/*
|--------------------------------------------------------------------------
| RECORDINGS DATABASE + ARCHIVE LIBRARY + PROCESSING PIPELINE
|--------------------------------------------------------------------------
*/

const safeRecordingSegment = (value) => {
  return String(value || "")
    .replace(/\\/g, "")
    .replace(/\//g, "")
    .replace(/\.\./g, "")
    .trim();
};

const quotePath = (value) => `"${String(value || "").replace(/"/g, '\\"')}"`;

const execCommand = (command) => {
  return new Promise((resolve, reject) => {
    exec(
      command,
      { windowsHide: true, maxBuffer: 1024 * 1024 * 8 },
      (error, stdout, stderr) => {
        if (error) {
          error.stdout = stdout;
          error.stderr = stderr;
          return reject(error);
        }

        resolve({ stdout, stderr });
      },
    );
  });
};

const formatRecordingUrl = (streamKey, fileName) => {
  return `${API_PUBLIC_URL}/api/recordings/files/download?stream=${encodeURIComponent(streamKey)}&file=${encodeURIComponent(fileName)}`;
};

// Phase 2 (2026-10-20): /api/public/recordings/{thumbnail,media} serve local
// recording files without a login because <img>/<video> elements cannot send
// the dashboard's bearer token. They used to accept ANY stream key + file name,
// so anyone holding a key could download every local recording regardless of
// visibility. These URLs are only ever produced for authenticated callers
// (dashboard recording DTOs, API-key /api/v1/recordings) and are built fresh on
// every response, so they now carry an expiring HMAC signature the routes
// verify. Rollback without a code change: LEGACY_UNSIGNED_RECORDING_URLS=true.
const PUBLIC_RECORDING_URL_TTL_SECONDS = 12 * 60 * 60;
const LEGACY_UNSIGNED_RECORDING_URLS_ENABLED =
  String(process.env.LEGACY_UNSIGNED_RECORDING_URLS || "")
    .trim()
    .toLowerCase() === "true";

function getRecordingUrlSigningKey() {
  if (process.env.RECORDING_URL_SIGNING_SECRET) {
    return process.env.RECORDING_URL_SIGNING_SECRET;
  }
  return crypto
    .createHmac("sha256", String(process.env.JWT_SECRET || ""))
    .update("nlm-public-recording-url-v1")
    .digest();
}

function signPublicRecordingParams(kind, stream, file, expires) {
  return crypto
    .createHmac("sha256", getRecordingUrlSigningKey())
    .update(`${kind}\n${stream}\n${file}\n${expires}`)
    .digest("base64url");
}

function buildSignedPublicRecordingUrl(kind, streamKey, fileName) {
  const stream = String(streamKey || "");
  const file = String(fileName || "");
  const expires =
    Math.floor(Date.now() / 1000) + PUBLIC_RECORDING_URL_TTL_SECONDS;
  const sig = signPublicRecordingParams(kind, stream, file, expires);
  return (
    `${API_PUBLIC_URL}/api/public/recordings/${kind}` +
    `?stream=${encodeURIComponent(stream)}&file=${encodeURIComponent(file)}` +
    `&expires=${expires}&sig=${encodeURIComponent(sig)}`
  );
}

function isValidPublicRecordingRequest(kind, req) {
  if (LEGACY_UNSIGNED_RECORDING_URLS_ENABLED) return true;
  const stream = typeof req.query.stream === "string" ? req.query.stream : "";
  const file = typeof req.query.file === "string" ? req.query.file : "";
  const expiresRaw =
    typeof req.query.expires === "string" ? req.query.expires : "";
  const sig = typeof req.query.sig === "string" ? req.query.sig : "";
  if (!stream || !file || !/^\d{1,12}$/.test(expiresRaw) || !sig) return false;
  const expires = Number(expiresRaw);
  if (expires < Math.floor(Date.now() / 1000)) return false;
  const expected = Buffer.from(
    signPublicRecordingParams(kind, stream, file, expires),
  );
  const provided = Buffer.from(sig);
  return (
    provided.length === expected.length &&
    crypto.timingSafeEqual(provided, expected)
  );
}

const formatRecordingThumbnailUrl = (streamKey, fileName) => {
  return buildSignedPublicRecordingUrl("thumbnail", streamKey, fileName);
};

const formatRecordingPlaybackUrl = (streamKey, fileName) => {
  return buildSignedPublicRecordingUrl("media", streamKey, fileName);
};

const formatBunnyRecordingUrl = (storagePath) => {
  return `${BUNNY_RECORDINGS_CDN_URL.replace(/\/$/, "")}/${storagePath}`;
};

const getRecordingAbsolutePath = (streamKey, fileName) => {
  const cleanStream = safeRecordingSegment(streamKey);
  const cleanFile = safeRecordingSegment(fileName);

  if (!cleanStream || !cleanFile) return null;

  const basePath = path.resolve(RECORDINGS_LIVE_ROOT);
  const filePath = path.resolve(basePath, cleanStream, cleanFile);

  if (!filePath.startsWith(basePath)) return null;

  return filePath;
};

const getFileType = (fileName) => {
  const ext = path
    .extname(fileName || "")
    .replace(".", "")
    .toLowerCase();

  return ext || "unknown";
};

const isRecordingFile = (fileName) => {
  return [".mp4", ".flv", ".mkv", ".mov"].includes(
    path.extname(fileName || "").toLowerCase(),
  );
};

const getRecordingBaseName = (fileName) => {
  return path.basename(fileName || "", path.extname(fileName || ""));
};

const getDerivedRecordingFileNames = (fileName) => {
  const baseName = getRecordingBaseName(fileName);

  return {
    mp4File: `${baseName}.mp4`,
    thumbnailFile: `${baseName}.jpg`,
  };
};

const isFileStable = (filePath, minimumAgeSeconds = 20) => {
  if (!filePath || !fs.existsSync(filePath)) return false;

  const stats = fs.statSync(filePath);
  const ageSeconds = (Date.now() - stats.mtimeMs) / 1000;

  return ageSeconds >= minimumAgeSeconds && stats.size > 0;
};

const parseFfprobeJson = (stdout) => {
  try {
    return JSON.parse(String(stdout || "{}"));
  } catch {
    return {};
  }
};

const getRecordingMediaMetadata = async (filePath) => {
  try {
    const command = [
      "ffprobe",
      "-v error",
      "-print_format json",
      "-show_format",
      "-show_streams",
      quotePath(filePath),
    ].join(" ");

    const { stdout } = await execCommand(command);
    const data = parseFfprobeJson(stdout);
    const videoStream = (data.streams || []).find(
      (stream) => stream.codec_type === "video",
    );

    const duration = Number.parseFloat(
      data.format?.duration || videoStream?.duration || 0,
    );
    const bitrate = Number.parseInt(
      data.format?.bit_rate || videoStream?.bit_rate || 0,
      10,
    );

    return {
      duration_seconds:
        Number.isFinite(duration) && duration > 0 ? Math.round(duration) : null,
      width: videoStream?.width || null,
      height: videoStream?.height || null,
      bitrate_kbps:
        Number.isFinite(bitrate) && bitrate > 0
          ? Math.round(bitrate / 1000)
          : null,
      codec: videoStream?.codec_name || null,
    };
  } catch (error) {
    console.warn("ffprobe metadata unavailable:", error.message);
    return {
      duration_seconds: null,
      width: null,
      height: null,
      bitrate_kbps: null,
      codec: null,
    };
  }
};

const isPlayableMediaFile = async (filePath) => {
  if (!filePath || !fs.existsSync(filePath)) return false;

  try {
    const stats = fs.statSync(filePath);
    if (!stats.isFile() || stats.size <= 0) return false;

    const metadata = await getRecordingMediaMetadata(filePath);
    return Boolean(metadata.duration_seconds && metadata.duration_seconds > 0);
  } catch {
    return false;
  }
};

const removeFileIfExists = (filePath) => {
  try {
    if (filePath && fs.existsSync(filePath)) {
      fs.unlinkSync(filePath);
    }
  } catch (error) {
    console.warn("Failed to remove file:", filePath, error.message);
  }
};

const convertFlvToMp4 = async (inputPath, outputPath) => {
  if (!inputPath || !outputPath) {
    throw new Error("Input and output paths are required");
  }

  if (!fs.existsSync(inputPath)) {
    throw new Error("Source FLV file was not found");
  }

  if (fs.existsSync(outputPath)) {
    const existingIsValid = await isPlayableMediaFile(outputPath);

    if (existingIsValid) {
      return { skipped: true, outputPath };
    }

    console.warn(
      "Removing corrupted/incomplete MP4 before rebuilding:",
      outputPath,
    );
    removeFileIfExists(outputPath);
  }

  const tempOutputPath = `${outputPath}.processing-${Date.now()}.tmp.mp4`;

  removeFileIfExists(tempOutputPath);

  const command = [
    "ffmpeg",
    "-y",
    "-i",
    quotePath(inputPath),
    "-c:v copy",
    "-c:a aac",
    "-movflags +faststart",
    quotePath(tempOutputPath),
  ].join(" ");

  try {
    await execCommand(command);

    const convertedIsValid = await isPlayableMediaFile(tempOutputPath);

    if (!convertedIsValid) {
      removeFileIfExists(tempOutputPath);
      throw new Error("MP4 conversion failed validation");
    }

    fs.renameSync(tempOutputPath, outputPath);

    return { skipped: false, outputPath };
  } catch (error) {
    removeFileIfExists(tempOutputPath);
    throw error;
  }
};

const generateRecordingThumbnail = async (inputPath, thumbnailPath) => {
  if (!inputPath || !thumbnailPath) {
    throw new Error("Input and thumbnail paths are required");
  }

  if (!fs.existsSync(inputPath)) {
    throw new Error("Source video file was not found");
  }

  if (fs.existsSync(thumbnailPath)) {
    return { skipped: true, thumbnailPath };
  }

  const command = [
    "ffmpeg",
    "-y",
    "-ss 00:00:05",
    "-i",
    quotePath(inputPath),
    "-frames:v 1",
    "-q:v 2",
    quotePath(thumbnailPath),
  ].join(" ");

  await execCommand(command);

  return { skipped: false, thumbnailPath };
};

// Thumbnails of archived recordings (Dec 2026 fix). Before this fix the
// archiver deleted the local .jpg with the media, leaving the row pointing
// at a missing file (a broken image in Recordings). Missing thumbnails of
// archived recordings are now rebuilt on first request from the copy in
// Bunny, written back to the usual local path and saved on the row.
const THUMBNAIL_RESTORE_RETRY_MS = 15 * 60 * 1000;
const THUMBNAIL_RESTORE_TIMEOUT_MS = 30000;
const THUMBNAIL_RESTORE_MAX_CONCURRENT = 2;
const thumbnailRestoreInFlight = new Map(); // "stream/file" -> Promise
const thumbnailRestoreFailedAt = new Map(); // "stream/file" -> ms
let thumbnailRestoreActive = 0;
const thumbnailRestoreQueue = [];

const thumbnailRestoreKey = (stream, file) => `${stream}/${file}`;

const thumbnailRestoreRecentlyFailed = (stream, file) => {
  const at = thumbnailRestoreFailedAt.get(thumbnailRestoreKey(stream, file));
  return Boolean(at && Date.now() - at < THUMBNAIL_RESTORE_RETRY_MS);
};

const withThumbnailRestoreSlot = async (fn) => {
  if (thumbnailRestoreActive >= THUMBNAIL_RESTORE_MAX_CONCURRENT) {
    await new Promise((resolve) => thumbnailRestoreQueue.push(resolve));
  }
  thumbnailRestoreActive += 1;
  try {
    return await fn();
  } finally {
    thumbnailRestoreActive -= 1;
    const next = thumbnailRestoreQueue.shift();
    if (next) next();
  }
};

const grabThumbnailFrame = (inputUrl, outputPath, seekSeconds, headers) =>
  new Promise((resolve) => {
    const args = ["-y", "-loglevel", "error"];
    if (headers) args.push("-headers", headers);
    args.push(
      "-ss",
      String(seekSeconds),
      "-i",
      inputUrl,
      "-frames:v",
      "1",
      "-q:v",
      "2",
      // Explicit format: the temp name ends in .part, which ffmpeg cannot
      // map to an image muxer on its own.
      "-f",
      "mjpeg",
      outputPath,
    );
    let proc;
    try {
      proc = spawn("ffmpeg", args);
    } catch (_) {
      return resolve(false);
    }
    const timer = setTimeout(
      () => proc.kill("SIGKILL"),
      THUMBNAIL_RESTORE_TIMEOUT_MS,
    );
    proc.on("error", () => {
      clearTimeout(timer);
      resolve(false);
    });
    proc.on("exit", (code) => {
      clearTimeout(timer);
      let ok = false;
      try {
        ok = code === 0 && fs.statSync(outputPath).size > 0;
      } catch (_) {}
      resolve(ok);
    });
  });

const restoreArchivedThumbnail = async (stream, file) => {
  const targetPath = getRecordingAbsolutePath(stream, file);
  if (!targetPath || path.extname(file).toLowerCase() !== ".jpg") return null;

  const baseName = getRecordingBaseName(file);
  const result = await pool.query(
    `SELECT id, organization_id, filename, mp4_filename, archive_status,
            bunny_storage_path, bunny_cdn_url
     FROM recordings
     WHERE stream_key = $1
       AND archive_status = 'archived'
       AND bunny_storage_path IS NOT NULL
       AND (
         thumbnail_filename = $2
         OR regexp_replace(COALESCE(mp4_filename, ''), '\\.[^.]+$', '') = $3
         OR regexp_replace(COALESCE(filename, ''), '\\.[^.]+$', '') = $3
       )
     ORDER BY id DESC
     LIMIT 1`,
    [stream, file, baseName],
  );
  const recording = result.rows[0];
  if (!recording) return null;

  const orgResult = await pool.query(
    `SELECT bunny_storage_zone_name, bunny_storage_zone_hostname,
            bunny_storage_zone_password, bunny_recordings_cdn_url
     FROM organizations WHERE id = $1`,
    [recording.organization_id],
  );
  const { zoneCreds } = getOrgBunnyZoneCreds(orgResult.rows[0] || {});
  const hostname = zoneCreds.hostname || BUNNY_STORAGE_HOSTNAME;
  const zoneName = zoneCreds.zoneName || BUNNY_STORAGE_ZONE;
  const apiKey = zoneCreds.apiKey || BUNNY_STORAGE_API_KEY;
  const encodedPath = String(recording.bunny_storage_path)
    .split("/")
    .map((part) => encodeURIComponent(part))
    .join("/");

  // Sources in order: the recording's CDN URL (supports range requests,
  // so ffmpeg can seek without reading the whole file), then the storage
  // API with the zone key. Each is tried at 5s in, then at 0s for clips
  // shorter than that.
  const sources = [];
  if (recording.bunny_cdn_url) {
    let cdnUrl = recording.bunny_cdn_url;
    try {
      cdnUrl = encodeURI(decodeURI(cdnUrl)); // spaces in "manual recording/"
    } catch (_) {}
    sources.push({ url: cdnUrl });
  }
  if (hostname && zoneName && apiKey) {
    sources.push({
      url: `https://${hostname}/${zoneName}/${encodedPath}`,
      headers: `AccessKey: ${apiKey}\r\n`,
    });
  }
  if (!sources.length) return null;

  fs.mkdirSync(path.dirname(targetPath), { recursive: true });
  const tempPath = `${targetPath}.part`;

  return withThumbnailRestoreSlot(async () => {
    for (const source of sources) {
      for (const seek of [5, 0]) {
        if (await grabThumbnailFrame(source.url, tempPath, seek, source.headers)) {
          fs.renameSync(tempPath, targetPath);
          await pool
            .query(
              `UPDATE recordings
               SET thumbnail_filename = $2,
                   thumbnail_filepath = $3,
                   thumbnail_generated_at = COALESCE(thumbnail_generated_at, NOW())
               WHERE id = $1`,
              [recording.id, file, targetPath],
            )
            .catch(() => {});
          console.log(
            `[THUMBNAIL] Restored thumbnail for archived recording #${recording.id}`,
          );
          return targetPath;
        }
      }
    }
    fs.promises.unlink(tempPath).catch(() => {});
    return null;
  });
};

// Returns a local path to the thumbnail, rebuilding it from Bunny when the
// recording is archived and the local copy is missing. Null when there is
// nothing to show.
const ensureRecordingThumbnail = async (stream, file) => {
  const filePath = getRecordingAbsolutePath(stream, file);
  if (!filePath) return null;
  if (fs.existsSync(filePath)) return filePath;
  if (thumbnailRestoreRecentlyFailed(stream, file)) return null;

  const key = thumbnailRestoreKey(stream, file);
  if (!thumbnailRestoreInFlight.has(key)) {
    const job = restoreArchivedThumbnail(stream, file)
      .catch((err) => {
        console.error("[THUMBNAIL] Restore failed:", err.message);
        return null;
      })
      .then((restored) => {
        if (restored) thumbnailRestoreFailedAt.delete(key);
        else thumbnailRestoreFailedAt.set(key, Date.now());
        return restored;
      })
      .finally(() => thumbnailRestoreInFlight.delete(key));
    thumbnailRestoreInFlight.set(key, job);
  }
  return thumbnailRestoreInFlight.get(key);
};

// "Record all incoming streams" toggle (Wowza-parity, 2026-08-10) —
// layered ON TOP OF the existing plan-level recording_enabled gate, not a
// replacement for it. The plan sets the ceiling (does this org's
// subscription include recording at all); this column lets an admin turn
// recording off for one specific channel even when the plan allows it.
// Defaults to TRUE so existing channels keep today's automatic-whenever-
// the-plan-allows-it behavior with no migration-time behavior change.
const ensureChannelRecordingColumn = async () => {
  await pool.query(`
    ALTER TABLE channels
    ADD COLUMN IF NOT EXISTS auto_record_enabled BOOLEAN DEFAULT TRUE
  `);
};

const ensureRecordingLibraryTable = async () => {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS recordings (
      id SERIAL PRIMARY KEY,
      organization_id INTEGER REFERENCES organizations(id) ON DELETE CASCADE,
      channel_id INTEGER REFERENCES channels(id) ON DELETE SET NULL,
      filename VARCHAR(255) NOT NULL,
      filepath TEXT NOT NULL,
      started_at TIMESTAMPTZ,
      ended_at TIMESTAMPTZ,
      duration INTEGER,
      size_mb NUMERIC,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      updated_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);

  await pool.query(`
    ALTER TABLE recordings
    ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id) ON DELETE CASCADE,
    ADD COLUMN IF NOT EXISTS channel_id INTEGER REFERENCES channels(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS stream_key VARCHAR(255),
    ADD COLUMN IF NOT EXISTS file_type VARCHAR(40),
    ADD COLUMN IF NOT EXISTS file_size_bytes BIGINT,
    ADD COLUMN IF NOT EXISTS duration_seconds INTEGER,
    ADD COLUMN IF NOT EXISTS status VARCHAR(40) DEFAULT 'archived',
    ADD COLUMN IF NOT EXISTS source VARCHAR(80) DEFAULT 'local_srs',
    ADD COLUMN IF NOT EXISTS mp4_filename VARCHAR(255),
    ADD COLUMN IF NOT EXISTS mp4_filepath TEXT,
    ADD COLUMN IF NOT EXISTS thumbnail_filename VARCHAR(255),
    ADD COLUMN IF NOT EXISTS thumbnail_filepath TEXT,
    ADD COLUMN IF NOT EXISTS processing_status VARCHAR(40) DEFAULT 'pending',
    ADD COLUMN IF NOT EXISTS processing_error TEXT,
    ADD COLUMN IF NOT EXISTS converted_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS thumbnail_generated_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS width INTEGER,
    ADD COLUMN IF NOT EXISTS height INTEGER,
    ADD COLUMN IF NOT EXISTS bitrate_kbps INTEGER,
    ADD COLUMN IF NOT EXISTS codec VARCHAR(80),
    ADD COLUMN IF NOT EXISTS is_public BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS bunny_cdn_url TEXT,
    ADD COLUMN IF NOT EXISTS public_slug VARCHAR(255),
    ADD COLUMN IF NOT EXISTS public_title VARCHAR(255),
    ADD COLUMN IF NOT EXISTS public_description TEXT,
    ADD COLUMN IF NOT EXISTS replay_category VARCHAR(120),
    ADD COLUMN IF NOT EXISTS replay_tags TEXT,
    ADD COLUMN IF NOT EXISTS replay_visibility VARCHAR(40) DEFAULT 'public',
    ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS replay_views INTEGER DEFAULT 0,
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW(),
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW()
  `);

  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS recordings_public_slug_unique
    ON recordings(public_slug)
    WHERE public_slug IS NOT NULL
  `);
};

const getAllowedChannelMap = async (organizationId) => {
  const result = await pool.query(
    `
    SELECT id, name, stream_key
    FROM channels
    WHERE organization_id = $1
    `,
    [organizationId],
  );

  const map = new Map();

  result.rows.forEach((channel) => {
    map.set(String(channel.stream_key), channel);
  });

  return map;
};

const mapRecordingRowToDto = (row, channelName = null) => {
  const streamKey = row.stream_key;
  const file = row.filename;
  const mp4File =
    row.mp4_filename || (row.file_type === "mp4" ? row.filename : null);
  const isArchived =
    row.archive_status === "archived" && Boolean(row.bunny_storage_path);
  // Archived recordings without a thumbnail get the derived name; the
  // thumbnail routes rebuild it from Bunny on first request.
  const thumbnailCandidate =
    row.thumbnail_filename ||
    (isArchived ? getDerivedRecordingFileNames(mp4File || file).thumbnailFile : null);
  const thumbnailLocalPath = thumbnailCandidate
    ? getRecordingAbsolutePath(streamKey, thumbnailCandidate)
    : null;
  const thumbnailFile =
    thumbnailCandidate &&
    ((thumbnailLocalPath && fs.existsSync(thumbnailLocalPath)) ||
      (isArchived &&
        !thumbnailRestoreRecentlyFailed(streamKey, thumbnailCandidate)))
      ? thumbnailCandidate
      : null;
  const playable = Boolean(mp4File);

  return {
    id: row.id,
    organization_id: row.organization_id,
    channel_id: row.channel_id,
    stream: streamKey,
    stream_key: streamKey,
    channel_name: channelName || row.channel_name || streamKey,
    file,
    filename: file,
    filepath: row.filepath,
    size: Number(row.file_size_bytes || 0),
    size_mb: Number(row.size_mb || 0),
    created: row.created_at || row.started_at,
    updated: row.updated_at || row.ended_at,
    started_at: row.started_at,
    ended_at: row.ended_at,
    duration_seconds: row.duration_seconds || row.duration || null,
    type: row.file_type || getFileType(file),
    file_type: row.file_type || getFileType(file),
    playable,
    converted: playable,
    status: row.status || "archived",
    processing_status: row.processing_status || "pending",
    processing_error: row.processing_error || null,
    mp4_file: mp4File,
    mp4_filename: mp4File,
    thumbnail_file: thumbnailFile,
    thumbnail_url: thumbnailFile
      ? formatRecordingThumbnailUrl(streamKey, thumbnailFile)
      : null,
    width: row.width || null,
    height: row.height || null,
    bitrate_kbps: row.bitrate_kbps || null,
    codec: row.codec || null,
    is_public: Boolean(row.is_public),
    public_slug: row.public_slug || null,
    public_title:
      row.public_title || row.channel_name || row.stream_key || "Recording",
    public_description: row.public_description || "",
    replay_category: row.replay_category || "",
    replay_tags: row.replay_tags || "",
    replay_visibility: row.replay_visibility || "public",
    published_at: row.published_at || null,
    replay_views: Number(row.replay_views || 0),
    public_url:
      row.is_public &&
      row.public_slug &&
      ["public", "unlisted", "members_only"].includes(
        row.replay_visibility || "public",
      )
        ? `${CLIENT_URL.replace(/\/$/, "")}/replay/${row.public_slug}`
        : null,
    archive_status: row.archive_status || "local",
    bunny_storage_path: row.bunny_storage_path || null,
    archived_at: row.bunny_archived_at || null,
    url:
      row.archive_status === "archived" && row.bunny_storage_path
        ? row.bunny_cdn_url || formatBunnyRecordingUrl(row.bunny_storage_path)
        : playable
          ? formatRecordingPlaybackUrl(streamKey, mp4File)
          : formatRecordingUrl(streamKey, file),
    download_url:
      row.archive_status === "archived" && row.bunny_storage_path
        ? row.bunny_cdn_url || formatBunnyRecordingUrl(row.bunny_storage_path)
        : formatRecordingUrl(streamKey, playable ? mp4File : file),
    source_download_url:
      row.archive_status === "archived" && row.bunny_storage_path
        ? row.bunny_cdn_url || formatBunnyRecordingUrl(row.bunny_storage_path)
        : formatRecordingUrl(streamKey, file),
  };
};

const upsertRecordingRowFromFile = async ({
  organizationId,
  channel,
  streamName,
  file,
  filePath,
  stats,
  metadata = {},
  processingStatus = "pending",
}) => {
  const fileType = getFileType(file);
  const isMp4 = fileType === "mp4";
  const fileSizeMb = Number((stats.size / (1024 * 1024)).toFixed(2));
  const { mp4File, thumbnailFile } = getDerivedRecordingFileNames(file);

  const mp4Path = isMp4
    ? filePath
    : getRecordingAbsolutePath(streamName, mp4File);

  const thumbnailPath = getRecordingAbsolutePath(streamName, thumbnailFile);
  const mp4Exists = mp4Path && (await isPlayableMediaFile(mp4Path));
  const thumbnailExists = thumbnailPath && fs.existsSync(thumbnailPath);

  const existing = await pool.query(
    `
    SELECT *
    FROM recordings
    WHERE organization_id = $1
      AND stream_key = $2
      AND filename = $3
    LIMIT 1
    `,
    [organizationId, streamName, file],
  );

  const values = [
    organizationId,
    channel?.id || null,
    streamName,
    file,
    filePath,
    fileType,
    stats.size,
    metadata.duration_seconds || null,
    fileSizeMb,
    stats.birthtime,
    stats.mtime,
    isMp4 || mp4Exists ? mp4File : null,
    isMp4 || mp4Exists ? mp4Path : null,
    thumbnailExists ? thumbnailFile : null,
    thumbnailExists ? thumbnailPath : null,
    processingStatus,
    metadata.width || null,
    metadata.height || null,
    metadata.bitrate_kbps || null,
    metadata.codec || null,
  ];

  if (existing.rows[0]) {
    const existingRow = existing.rows[0];

    const updateValues = [
      organizationId || existingRow.organization_id,
      channel?.id || existingRow.channel_id || null,
      filePath,
      fileType,
      Number(stats.size || existingRow.file_size_bytes || 0),
      metadata.duration_seconds ||
        existingRow.duration_seconds ||
        existingRow.duration ||
        null,
      fileSizeMb,
      stats.mtime,
      isMp4 || mp4Exists ? mp4File : existingRow.mp4_filename || null,
      isMp4 || mp4Exists ? mp4Path : existingRow.mp4_filepath || null,
      thumbnailExists ? thumbnailFile : existingRow.thumbnail_filename || null,
      thumbnailExists ? thumbnailPath : existingRow.thumbnail_filepath || null,
      processingStatus || existingRow.processing_status || "pending",
      metadata.width || existingRow.width || null,
      metadata.height || existingRow.height || null,
      metadata.bitrate_kbps || existingRow.bitrate_kbps || null,
      metadata.codec || existingRow.codec || null,
      existingRow.id,
    ];

    const updateResult = await pool.query(
      `
      UPDATE recordings
      SET organization_id = $1,
          channel_id = $2,
          filepath = $3,
          file_type = $4,
          file_size_bytes = $5,
          duration_seconds = $6,
          duration = $6,
          size_mb = $7,
          ended_at = $8,
          mp4_filename = $9,
          mp4_filepath = $10,
          thumbnail_filename = $11,
          thumbnail_filepath = $12,
          processing_status = $13,
          width = $14,
          height = $15,
          bitrate_kbps = $16,
          codec = $17,
          status = 'archived',
          updated_at = NOW()
      WHERE id = $18
      RETURNING *
      `,
      updateValues,
    );

    return updateResult.rows[0];
  }

  const insertResult = await pool.query(
    `
    INSERT INTO recordings (
      organization_id,
      channel_id,
      stream_key,
      filename,
      filepath,
      file_type,
      file_size_bytes,
      duration_seconds,
      duration,
      size_mb,
      status,
      source,
      started_at,
      ended_at,
      created_at,
      updated_at,
      mp4_filename,
      mp4_filepath,
      thumbnail_filename,
      thumbnail_filepath,
      processing_status,
      width,
      height,
      bitrate_kbps,
      codec
    )
    VALUES (
      $1, $2, $3, $4, $5, $6, $7, $8, $8, $9,
      'archived', 'local_srs', $10, $11, $10, NOW(),
      $12, $13, $14, $15, $16, $17, $18, $19, $20
    )
    RETURNING *
    `,
    values,
  );

  return insertResult.rows[0];
};

const scanRecordingFilesForOrganization = async (
  organizationId,
  { processReady = false } = {},
) => {
  const recordingsPath = RECORDINGS_LIVE_ROOT;
  const allowedChannels = await getAllowedChannelMap(organizationId);
  const recordings = [];

  if (!fs.existsSync(recordingsPath)) return recordings;

  const streamFolders = fs.readdirSync(recordingsPath).filter((streamName) => {
    if (allowedChannels.size === 0) return false;
    return allowedChannels.has(streamName);
  });

  for (const streamName of streamFolders) {
    const streamFolder = path.join(recordingsPath, streamName);
    if (
      !fs.existsSync(streamFolder) ||
      !fs.statSync(streamFolder).isDirectory()
    )
      continue;

    const channel = allowedChannels.get(streamName) || null;
    const files = fs.readdirSync(streamFolder);
    const fileSet = new Set(files);

    for (const file of files) {
      if (file.endsWith(".tmp") || file.endsWith(".part")) continue;
      if (!isRecordingFile(file)) continue;

      const fileTypeForScan = getFileType(file);
      const baseNameForScan = getRecordingBaseName(file);

      /*
       * SRS saves the original recording as FLV. Our processor creates a derived
       * MP4 with the same base filename. The FLV row already points to the MP4,
       * so skip the derived MP4 as its own library item to avoid duplicates.
       */
      if (fileTypeForScan === "mp4" && fileSet.has(`${baseNameForScan}.flv`)) {
        await pool.query(
          `
          DELETE FROM recordings
          WHERE organization_id = $1
            AND stream_key = $2
            AND filename = $3
            AND file_type = 'mp4'
          `,
          [organizationId, streamName, file],
        );
        continue;
      }

      const filePath = path.join(streamFolder, file);
      const stats = fs.statSync(filePath);

      if (!stats.isFile() || stats.size <= 0) continue;

      let metadata = {};
      const fileType = getFileType(file);

      if (fileType === "mp4") {
        metadata = await getRecordingMediaMetadata(filePath);
      }

      const processingStatus =
        fileType === "mp4"
          ? "ready"
          : fs.existsSync(
                getRecordingAbsolutePath(
                  streamName,
                  getDerivedRecordingFileNames(file).mp4File,
                ),
              )
            ? "ready"
            : "pending";

      const row = await upsertRecordingRowFromFile({
        organizationId,
        channel,
        streamName,
        file,
        filePath,
        stats,
        metadata,
        processingStatus,
      });

      if (processReady && fileType === "flv" && isFileStable(filePath)) {
        await processRecordingFile({
          organizationId,
          stream: streamName,
          file,
        });
      }

      const refreshed = await pool.query(
        `
        SELECT r.*, c.name AS channel_name
        FROM recordings r
        LEFT JOIN channels c ON c.id = r.channel_id
        WHERE r.id = $1
        LIMIT 1
        `,
        [row.id],
      );

      recordings.push(
        mapRecordingRowToDto(refreshed.rows[0] || row, channel?.name),
      );
    }
  }

  // Include already-archived recordings too. Their local files were
  // deleted after a successful Bunny upload, so they no longer show up
  // in the filesystem scan above — pull them straight from the database
  // instead so they don't disappear from the library.
  const archivedResult = await pool.query(
    `
    SELECT r.*, c.name AS channel_name
    FROM recordings r
    LEFT JOIN channels c ON c.id = r.channel_id
    WHERE r.organization_id = $1
      AND r.archive_status = 'archived'
    `,
    [organizationId],
  );

  for (const archivedRow of archivedResult.rows) {
    recordings.push(
      mapRecordingRowToDto(archivedRow, archivedRow.channel_name),
    );
  }

  recordings.sort((a, b) => new Date(b.created) - new Date(a.created));
  return recordings;
};

const processRecordingFile = async ({
  organizationId,
  stream,
  file,
  skipStabilityCheck = false,
}) => {
  const cleanStream = safeRecordingSegment(stream);
  const cleanFile = safeRecordingSegment(file);

  if (!cleanStream || !cleanFile) {
    throw new Error("Stream and file are required");
  }

  const allowedChannels = await getAllowedChannelMap(organizationId);
  const channel = allowedChannels.get(cleanStream);

  if (!channel) {
    const error = new Error("You do not have access to this recording");
    error.statusCode = 403;
    throw error;
  }

  const lockResult = await pool.query(
    `
    SELECT *
    FROM recordings
    WHERE organization_id = $1
      AND stream_key = $2
      AND filename = $3
      AND processing_status = 'processing'
      AND updated_at > NOW() - INTERVAL '15 minutes'
    LIMIT 1
    `,
    [organizationId, cleanStream, cleanFile],
  );

  if (lockResult.rows[0]) {
    return mapRecordingRowToDto({
      ...lockResult.rows[0],
      channel_name: channel.name,
    });
  }

  const inputPath = getRecordingAbsolutePath(cleanStream, cleanFile);

  if (!inputPath || !fs.existsSync(inputPath)) {
    const error = new Error("Recording file not found");
    error.statusCode = 404;
    throw error;
  }

  const inputStats = fs.statSync(inputPath);

  if (!skipStabilityCheck && !isFileStable(inputPath)) {
    const row = await upsertRecordingRowFromFile({
      organizationId,
      channel,
      streamName: cleanStream,
      file: cleanFile,
      filePath: inputPath,
      stats: inputStats,
      metadata: {},
      processingStatus: "waiting",
    });

    return mapRecordingRowToDto({ ...row, channel_name: channel.name });
  }

  const fileType = getFileType(cleanFile);
  const { mp4File, thumbnailFile } = getDerivedRecordingFileNames(cleanFile);
  const mp4Path =
    fileType === "mp4"
      ? inputPath
      : getRecordingAbsolutePath(cleanStream, mp4File);
  const thumbnailPath = getRecordingAbsolutePath(cleanStream, thumbnailFile);

  let processingStatus = "processing";
  let processingError = null;

  const initialRow = await upsertRecordingRowFromFile({
    organizationId,
    channel,
    streamName: cleanStream,
    file: cleanFile,
    filePath: inputPath,
    stats: inputStats,
    metadata: {},
    processingStatus,
  });

  try {
    if (fileType === "flv") {
      await convertFlvToMp4(inputPath, mp4Path);
    }

    const mediaPath = fs.existsSync(mp4Path) ? mp4Path : inputPath;
    const mediaIsValid = await isPlayableMediaFile(mediaPath);

    if (!mediaIsValid) {
      throw new Error(
        "Processed recording is not playable yet. Please retry after the source file is fully written.",
      );
    }

    const metadata = await getRecordingMediaMetadata(mediaPath);

    if (mediaPath && fs.existsSync(mediaPath)) {
      await generateRecordingThumbnail(mediaPath, thumbnailPath).catch(
        (error) => {
          console.warn("Thumbnail generation failed:", error.message);
        },
      );
    }

    processingStatus = "ready";

    const mp4Stats = fs.existsSync(mp4Path) ? fs.statSync(mp4Path) : inputStats;
    const updateResult = await pool.query(
      `
      UPDATE recordings
      SET duration_seconds = COALESCE($1, duration_seconds),
          duration = COALESCE($1, duration),
          mp4_filename = $2,
          mp4_filepath = $3,
          thumbnail_filename = CASE WHEN $4::boolean THEN $5 ELSE thumbnail_filename END,
          thumbnail_filepath = CASE WHEN $4::boolean THEN $6 ELSE thumbnail_filepath END,
          processing_status = 'ready',
          processing_error = NULL,
          converted_at = COALESCE(converted_at, NOW()),
          thumbnail_generated_at = CASE WHEN $4::boolean THEN COALESCE(thumbnail_generated_at, NOW()) ELSE thumbnail_generated_at END,
          width = COALESCE($7, width),
          height = COALESCE($8, height),
          bitrate_kbps = COALESCE($9, bitrate_kbps),
          codec = COALESCE($10, codec),
          updated_at = NOW()
      WHERE id = $11
      RETURNING *
      `,
      [
        metadata.duration_seconds,
        mp4File,
        mp4Path,
        fs.existsSync(thumbnailPath),
        thumbnailFile,
        thumbnailPath,
        metadata.width,
        metadata.height,
        metadata.bitrate_kbps,
        metadata.codec,
        initialRow.id,
      ],
    );

    return mapRecordingRowToDto({
      ...updateResult.rows[0],
      channel_name: channel.name,
      file_size_bytes: inputStats.size,
      size_mb: Number((inputStats.size / (1024 * 1024)).toFixed(2)),
    });
  } catch (error) {
    processingStatus = "failed";
    processingError = error.message;

    const updateResult = await pool.query(
      `
      UPDATE recordings
      SET processing_status = 'failed',
          processing_error = $1,
          updated_at = NOW()
      WHERE id = $2
      RETURNING *
      `,
      [processingError, initialRow.id],
    );

    return mapRecordingRowToDto({
      ...updateResult.rows[0],
      channel_name: channel.name,
    });
  }
};

app.get(
  "/api/recordings",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      await scanRecordingFilesForOrganization(req.organization.id);

      const result = await pool.query(
        `
        SELECT
          r.*,
          c.name AS channel_name
        FROM recordings r
        LEFT JOIN channels c ON c.id = r.channel_id
        WHERE r.organization_id = $1
        ORDER BY COALESCE(r.created_at, r.started_at) DESC
        `,
        [req.organization.id],
      );

      res.json({
        ok: true,
        recordings: result.rows.map((row) => mapRecordingRowToDto(row)),
      });
    } catch (error) {
      console.error("Get Recordings Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to fetch recordings",
      });
    }
  },
);

app.post(
  "/api/recordings",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const {
        channel_id,
        filename,
        filepath,
        started_at,
        ended_at,
        duration,
        size_mb,
      } = req.body;

      if (!filename || !filepath) {
        return res.status(400).json({
          ok: false,
          message: "Filename and filepath are required",
        });
      }

      const result = await pool.query(
        `
        INSERT INTO recordings (
          organization_id,
          channel_id,
          filename,
          filepath,
          started_at,
          ended_at,
          duration,
          duration_seconds,
          size_mb,
          status,
          source
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $7, $8, 'archived', 'manual')
        RETURNING *
        `,
        [
          req.organization.id,
          channel_id || null,
          filename,
          filepath,
          started_at || null,
          ended_at || null,
          duration || null,
          size_mb || null,
        ],
      );

      res.json({
        ok: true,
        recording: result.rows[0],
      });
    } catch (error) {
      console.error("Create Recording Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to create recording",
        error: error.message,
      });
    }
  },
);

// ══════════════════════════════════════════
// SUPPORT TOOL — retry a failed Bunny archive
// If the Bunny upload failed (network blip, disk issue, etc.), the
// recording is stuck with archive_status = 'failed' and its local
// file was never cleaned up. This lets a super_admin re-attempt the
// archive without needing shell access to the server.
// ══════════════════════════════════════════
app.post(
  "/api/recordings/:id/retry-archive",
  authenticateAdmin,
  requireRole("super_admin"),
  async (req, res) => {
    try {
      const { id } = req.params;

      const result = await pool.query(
        `SELECT * FROM recordings WHERE id = $1`,
        [id],
      );
      const recording = result.rows[0];

      if (!recording) {
        return res.status(404).json({
          ok: false,
          message: "Recording not found",
        });
      }

      if (!BUNNY_STORAGE_API_KEY) {
        return res.status(501).json({
          ok: false,
          message: "Bunny Storage is not configured on this server",
        });
      }

      await archiveRecordingRow(recording);

      const refreshed = await pool.query(
        `SELECT archive_status, bunny_storage_path FROM recordings WHERE id = $1`,
        [id],
      );

      res.json({
        ok: true,
        message: "Archive retry attempted",
        archive_status: refreshed.rows[0]?.archive_status,
        bunny_storage_path: refreshed.rows[0]?.bunny_storage_path,
      });
    } catch (error) {
      console.error("Retry archive error:", error);
      res.status(500).json({
        ok: false,
        message: "Failed to retry archive",
        error: error.message,
      });
    }
  },
);

app.delete(
  "/api/recordings/:id",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const { id } = req.params;

      const recordingResult = await pool.query(
        `
        SELECT *
        FROM recordings
        WHERE id = $1
          AND organization_id = $2
        LIMIT 1
        `,
        [id, req.organization.id],
      );

      const recording = recordingResult.rows[0];

      if (!recording) {
        return res.status(404).json({
          ok: false,
          message: "Recording not found",
        });
      }

      const filesToDelete = [
        recording.filepath,
        recording.mp4_filepath,
        recording.thumbnail_filepath,
      ].filter(Boolean);

      for (const filePath of filesToDelete) {
        if (fs.existsSync(filePath)) fs.unlinkSync(filePath);
      }

      if (
        recording.archive_status === "archived" &&
        recording.bunny_storage_path
      ) {
        const { zoneCreds } = getOrgBunnyZoneCreds(req.organization);
        await deleteFileFromBunnyStorage(
          recording.bunny_storage_path,
          zoneCreds,
        );
      }

      await pool.query(
        `
        DELETE FROM recordings
        WHERE id = $1
          AND organization_id = $2
        `,
        [id, req.organization.id],
      );

      res.json({
        ok: true,
        message: "Recording deleted successfully",
      });
    } catch (error) {
      console.error("Delete Recording Error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to delete recording",
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| RECORDING FILES
|--------------------------------------------------------------------------
*/

app.get(
  "/api/recordings/files",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const autoProcess =
        req.query.process === "1" || req.query.process === "true";
      const recordings = await scanRecordingFilesForOrganization(
        req.organization.id,
        { processReady: autoProcess },
      );

      res.json({
        ok: true,
        recordings,
      });
    } catch (err) {
      console.error("Get recording files error:", err);

      res.status(500).json({
        ok: false,
        message: "Failed to load recording files",
        error: err.message,
      });
    }
  },
);

app.get(
  "/api/recordings/files/download",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const stream = safeRecordingSegment(req.query.stream);
      const file = safeRecordingSegment(req.query.file);

      if (!stream || !file) {
        return res.status(400).json({
          ok: false,
          message: "Stream and file are required",
        });
      }

      const allowedChannels = await getAllowedChannelMap(req.organization.id);

      if (!allowedChannels.has(stream)) {
        return res.status(403).json({
          ok: false,
          message: "You do not have access to this recording",
        });
      }

      const filePath = getRecordingAbsolutePath(stream, file);

      // Local recordings keep the existing download behavior.
      if (filePath && fs.existsSync(filePath)) {
        return res.download(filePath, file);
      }

      // Archived recordings no longer have a canonical local MP4.
      // Resolve the tenant-owned recording row and stream the object
      // from Bunny Storage as an attachment.
      const archivedResult = await pool.query(
        `
        SELECT
          id,
          filename,
          mp4_filename,
          archive_status,
          bunny_storage_path
        FROM recordings
        WHERE organization_id = $1
          AND stream_key = $2
          AND (
            filename = $3
            OR mp4_filename = $3
          )
        ORDER BY id DESC
        LIMIT 1
        `,
        [req.organization.id, stream, file],
      );

      const recording = archivedResult.rows[0];

      if (
        !recording ||
        recording.archive_status !== "archived" ||
        !recording.bunny_storage_path
      ) {
        return res.status(404).json({
          ok: false,
          message: "Recording file not found",
        });
      }

      const { zoneCreds } = getOrgBunnyZoneCreds(req.organization);

      const hostname = zoneCreds.hostname || BUNNY_STORAGE_HOSTNAME;
      const zoneName = zoneCreds.zoneName || BUNNY_STORAGE_ZONE;
      const apiKey = zoneCreds.apiKey || BUNNY_STORAGE_API_KEY;

      if (!hostname || !zoneName || !apiKey) {
        console.error(
          "[BUNNY] Archived recording download credentials unavailable",
        );

        return res.status(503).json({
          ok: false,
          message: "Archived recording storage is unavailable",
        });
      }

      const storageUrl = `https://${hostname}/${zoneName}/${recording.bunny_storage_path}`;

      const bunnyResponse = await fetch(storageUrl, {
        method: "GET",
        headers: {
          AccessKey: apiKey,
        },
      });

      if (!bunnyResponse.ok) {
        console.error(
          `[BUNNY] Archived recording download failed: ${bunnyResponse.status}`,
        );

        return res.status(bunnyResponse.status === 404 ? 404 : 502).json({
          ok: false,
          message:
            bunnyResponse.status === 404
              ? "Archived recording file not found"
              : "Failed to retrieve archived recording",
        });
      }

      const downloadName = path.basename(recording.mp4_filename || file);

      res.setHeader("Content-Type", "application/octet-stream");
      res.setHeader(
        "Content-Disposition",
        `attachment; filename="${downloadName.replace(/["\\]/g, "_")}"`,
      );

      const contentLength = bunnyResponse.headers.get("content-length");

      if (contentLength) {
        res.setHeader("Content-Length", contentLength);
      }

      if (!bunnyResponse.body) {
        return res.status(502).json({
          ok: false,
          message: "Archived recording returned no media body",
        });
      }

      const { Readable } = require("stream");

      Readable.fromWeb(bunnyResponse.body)
        .on("error", (error) => {
          console.error(
            "[BUNNY] Archived recording stream error:",
            error.message,
          );

          if (!res.headersSent) {
            res.status(502).end();
          } else {
            res.destroy(error);
          }
        })
        .pipe(res);
    } catch (error) {
      console.error("Download recording error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to download recording",
      });
    }
  },
);

// Public organizations list — used by member login gate
// Returns active organizations that have at least one public replay
app.get("/api/public/organizations", async (req, res) => {
  try {
    const result = await pool.query(
      `
      SELECT DISTINCT
        o.id,
        o.name,
        o.slug,
        o.logo_url,
        o.primary_color,
        os.watch_page_title,
        os.secondary_color
      FROM organizations o
      INNER JOIN recordings r ON r.organization_id = o.id
        AND r.is_public = TRUE
        AND r.mp4_filename IS NOT NULL
      LEFT JOIN organization_settings os ON os.organization_id = o.id
      WHERE o.is_active = TRUE
      ORDER BY o.name ASC
      `,
    );

    res.json({
      ok: true,
      organizations: result.rows.map((org) => ({
        id: org.id,
        name: org.watch_page_title || org.name,
        slug: org.slug,
        logo_url: org.logo_url || null,
        primary_color: org.primary_color || "#0d6efd",
        secondary_color: org.secondary_color || "#fd9d00",
      })),
    });
  } catch (error) {
    console.error("Public organizations error:", error);
    res.status(500).json({
      ok: false,
      message: "Failed to load organizations.",
      error: error.message,
    });
  }
});

app.get("/api/public/recordings/thumbnail", async (req, res) => {
  try {
    const stream = safeRecordingSegment(req.query.stream);
    const file = safeRecordingSegment(req.query.file);

    if (!stream || !file) {
      return res.status(400).send("Stream and file are required");
    }

    if (!isValidPublicRecordingRequest("thumbnail", req)) {
      return res.status(403).send("This link has expired or is invalid");
    }

    const filePath = await ensureRecordingThumbnail(stream, file);

    if (!filePath) {
      return res.status(404).send("Thumbnail not found");
    }

    res.setHeader("Cache-Control", "public, max-age=300");
    res.sendFile(filePath);
  } catch (error) {
    console.error("Public thumbnail error:", error);
    res.status(500).send("Failed to load thumbnail");
  }
});

app.get("/api/public/recordings/media", async (req, res) => {
  try {
    const stream = safeRecordingSegment(req.query.stream);
    const file = safeRecordingSegment(req.query.file);

    if (!stream || !file) {
      return res.status(400).send("Stream and file are required");
    }

    if (!isValidPublicRecordingRequest("media", req)) {
      return res.status(403).send("This link has expired or is invalid");
    }

    const filePath = getRecordingAbsolutePath(stream, file);

    if (!filePath || !fs.existsSync(filePath)) {
      return res.status(404).send("Recording not found");
    }

    if (!(await isPlayableMediaFile(filePath))) {
      return res.status(409).send("Recording is not playable yet");
    }

    res.setHeader("Cache-Control", "public, max-age=60");
    res.sendFile(filePath);
  } catch (error) {
    console.error("Public recording media error:", error);
    res.status(500).send("Failed to load recording");
  }
});

app.get(
  "/api/recordings/files/thumbnail",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const stream = safeRecordingSegment(req.query.stream);
      const file = safeRecordingSegment(req.query.file);

      if (!stream || !file) {
        return res.status(400).json({
          ok: false,
          message: "Stream and file are required",
        });
      }

      const allowedChannels = await getAllowedChannelMap(req.organization.id);

      if (!allowedChannels.has(stream)) {
        return res.status(403).json({
          ok: false,
          message: "You do not have access to this thumbnail",
        });
      }

      const filePath = await ensureRecordingThumbnail(stream, file);

      if (!filePath) {
        return res.status(404).json({
          ok: false,
          message: "Thumbnail not found",
        });
      }

      res.sendFile(filePath);
    } catch (error) {
      console.error("Thumbnail error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to load thumbnail",
      });
    }
  },
);

// Phase 1 security fix (2026-10-20): RECORDINGS_ROOT is also SRS's HLS
// output directory (docker-compose mounts it as objs/nginx/html), so this
// unauthenticated static mount exposed live .m3u8/.ts files and the AES-128
// .key files, bypassing Bunny token auth, signed key URLs and recording
// visibility. Nothing in this backend or the dashboard builds /recordings/*
// URLs, so the mount is now disabled by default. Rollback without a code
// change: set LEGACY_RECORDINGS_STATIC_ENABLED=true and restart. Even then,
// HLS key/manifest/segment files and dotfiles are never served.
const LEGACY_RECORDINGS_STATIC_ENABLED =
  String(process.env.LEGACY_RECORDINGS_STATIC_ENABLED || "")
    .trim()
    .toLowerCase() === "true";

if (LEGACY_RECORDINGS_STATIC_ENABLED) {
  console.warn(
    "[SECURITY] LEGACY_RECORDINGS_STATIC_ENABLED=true — /recordings static mount is active (HLS keys, manifests and segments remain blocked).",
  );
  app.use(
    "/recordings",
    (req, res, next) => {
      const requestPath = String(req.path || "").toLowerCase();
      if (
        /\.(key|m3u8|ts|m4s)$/.test(requestPath) ||
        requestPath.split("/").some((part) => part.startsWith("."))
      ) {
        return res.status(404).end();
      }
      return next();
    },
    express.static(RECORDINGS_ROOT, { dotfiles: "deny", index: false }),
  );
} else {
  app.use("/recordings", (req, res) => {
    res.status(404).json({
      ok: false,
      message: "Not found",
    });
  });
}

app.post(
  "/api/recordings/sync",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const autoProcess =
        req.body?.process === true || req.query.process === "1";
      const recordings = await scanRecordingFilesForOrganization(
        req.organization.id,
        { processReady: autoProcess },
      );

      res.json({
        ok: true,
        message: autoProcess
          ? "Recording library synced and processed."
          : "Recording library synced.",
        recordings,
      });
    } catch (error) {
      console.error("Sync recordings error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to sync recordings",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/recordings/process",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const stream = safeRecordingSegment(req.body.stream);
      const file = safeRecordingSegment(req.body.file);

      const recording = await processRecordingFile({
        organizationId: req.organization.id,
        stream,
        file,
      });

      const recordings = await scanRecordingFilesForOrganization(
        req.organization.id,
      );

      res.json({
        ok: true,
        message: "Recording processed successfully",
        recording,
        recordings,
      });
    } catch (error) {
      console.error("Process recording error:", error);

      res.status(error.statusCode || 500).json({
        ok: false,
        message: "Failed to process recording",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/recordings/process-all",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const before = await scanRecordingFilesForOrganization(
        req.organization.id,
      );

      const processable = before.filter((recording) => {
        return (
          recording.file_type === "flv" &&
          ["pending", "waiting", "failed"].includes(
            recording.processing_status || "pending",
          )
        );
      });

      const results = [];

      for (const recording of processable) {
        try {
          const processed = await processRecordingFile({
            organizationId: req.organization.id,
            stream: recording.stream,
            file: recording.file,
          });

          results.push({
            ok: true,
            file: recording.file,
            recording: processed,
          });
        } catch (error) {
          results.push({
            ok: false,
            file: recording.file,
            error: error.message,
          });
        }
      }

      const recordings = await scanRecordingFilesForOrganization(
        req.organization.id,
      );

      res.json({
        ok: true,
        message: "Recording processing completed.",
        processed: results,
        recordings,
      });
    } catch (error) {
      console.error("Process all recordings error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to process recordings",
        error: error.message,
      });
    }
  },
);

app.post(
  "/api/recordings/convert",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const stream = safeRecordingSegment(req.body.stream);
      const file = safeRecordingSegment(req.body.file);

      const recording = await processRecordingFile({
        organizationId: req.organization.id,
        stream,
        file,
      });

      const recordings = await scanRecordingFilesForOrganization(
        req.organization.id,
      );

      res.json({
        ok: true,
        message: "Recording converted and processed successfully",
        file: recording.mp4_file,
        recording,
        recordings,
      });
    } catch (error) {
      console.error("Convert recording error:", error);

      res.status(error.statusCode || 500).json({
        ok: false,
        message: "Failed to convert recording",
        error: error.message,
      });
    }
  },
);

app.delete(
  "/api/recordings/files",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const stream = safeRecordingSegment(req.body.stream);
      const file = safeRecordingSegment(req.body.file);

      if (!stream || !file) {
        return res.status(400).json({
          ok: false,
          message: "Stream and file are required",
        });
      }

      const allowedChannels = await getAllowedChannelMap(req.organization.id);

      if (!allowedChannels.has(stream)) {
        return res.status(403).json({
          ok: false,
          message: "You do not have access to this recording",
        });
      }

      const recordingResult = await pool.query(
        `
        SELECT *
        FROM recordings
        WHERE organization_id = $1
          AND stream_key = $2
          AND filename = $3
        LIMIT 1
        `,
        [req.organization.id, stream, file],
      );

      const recording = recordingResult.rows[0];
      const filePath = getRecordingAbsolutePath(stream, file);

      if (!recording && (!filePath || !fs.existsSync(filePath))) {
        return res.status(404).json({
          ok: false,
          message: "Recording file not found",
        });
      }

      const filesToDelete = [
        recording?.filepath || filePath,
        recording?.mp4_filepath,
        recording?.thumbnail_filepath,
      ].filter(Boolean);

      for (const deletePath of filesToDelete) {
        if (fs.existsSync(deletePath)) fs.unlinkSync(deletePath);
      }

      if (
        recording?.archive_status === "archived" &&
        recording?.bunny_storage_path
      ) {
        const { zoneCreds } = getOrgBunnyZoneCreds(req.organization);
        await deleteFileFromBunnyStorage(
          recording.bunny_storage_path,
          zoneCreds,
        );
      }

      await pool.query(
        `
        DELETE FROM recordings
        WHERE organization_id = $1
          AND stream_key = $2
          AND filename = $3
        `,
        [req.organization.id, stream, file],
      );

      res.json({
        ok: true,
        message: "Recording deleted successfully",
      });
    } catch (error) {
      console.error("Delete recording file error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to delete recording file",
        error: error.message,
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| FILE-AS-LIVE BROADCAST
|--------------------------------------------------------------------------
| Streams a pre-uploaded recording out through the normal live pipeline as
| if it were a real broadcast — repeat airings, time-zone rebroadcasts, or
| filling a scheduled slot with pre-recorded content (Wowza-parity item 2,
| 2026-08-10). Publishes to the SAME RTMP ingest URL a real encoder would
| use, so everything downstream (ABR transcoding, AES-128 encryption,
| viewer analytics, recording archival of the rebroadcast itself) works
| identically to a genuine live broadcast — no separate code path needed
| for playback. Deliberately refuses to start if the channel already has
| a real live source publishing, to avoid two publishers fighting over the
| same stream_key.
*/

const fileBroadcastProcesses = new Map(); // channelId -> { proc, recordingId, startedAt, preparing, tempFile }

// Archived recordings are uploaded to Bunny Storage and their local copy is
// deleted (see archiveRecordingRow), so a file broadcast of an archived
// recording first fetches it back into this scratch folder. Each copy is
// removed when its broadcast ends; anything left over from a previous
// process (crash or restart) is cleared at boot, since no file broadcast
// survives a restart.
const FILE_BROADCAST_TMP_DIR = path.join(os.tmpdir(), "nlm-file-broadcast");
try {
  fs.rmSync(FILE_BROADCAST_TMP_DIR, { recursive: true, force: true });
} catch (_) {}

const removeFileBroadcastTemp = (tempFile) => {
  if (!tempFile) return;
  fs.promises.unlink(tempFile).catch(() => {});
};

// Returns { path, tempFile } for a playable copy of the recording, or null
// when neither a local file nor an archived copy exists.
const resolveFileBroadcastSource = async (recording, organization) => {
  const localFile = recording.mp4_filepath || recording.filepath;
  if (localFile && fs.existsSync(localFile)) {
    return { path: localFile, tempFile: null };
  }

  if (recording.archive_status !== "archived" || !recording.bunny_storage_path) {
    return null;
  }

  // Same zone the archiver uploaded to: the recording's own organization.
  let orgRow = organization || {};
  try {
    const orgResult = await pool.query(
      `SELECT bunny_storage_zone_name, bunny_storage_zone_hostname,
              bunny_storage_zone_password, bunny_recordings_cdn_url
       FROM organizations WHERE id = $1`,
      [recording.organization_id],
    );
    if (orgResult.rows[0]) orgRow = orgResult.rows[0];
  } catch (_) {}
  const { zoneCreds } = getOrgBunnyZoneCreds(orgRow);
  const hostname = zoneCreds.hostname || BUNNY_STORAGE_HOSTNAME;
  const zoneName = zoneCreds.zoneName || BUNNY_STORAGE_ZONE;
  const apiKey = zoneCreds.apiKey || BUNNY_STORAGE_API_KEY;
  if (!hostname || !zoneName || !apiKey) {
    const err = new Error("Archived recording storage is unavailable");
    err.statusCode = 503;
    throw err;
  }

  const remotePath = String(recording.bunny_storage_path)
    .split("/")
    .map((part) => encodeURIComponent(part))
    .join("/");
  const response = await fetch(`https://${hostname}/${zoneName}/${remotePath}`, {
    method: "GET",
    headers: { AccessKey: apiKey },
  });
  if (!response.ok || !response.body) {
    const err = new Error(
      response.status === 404
        ? "Archived recording file not found in storage"
        : `Failed to fetch archived recording (${response.status})`,
    );
    err.statusCode = response.status === 404 ? 404 : 502;
    throw err;
  }

  fs.mkdirSync(FILE_BROADCAST_TMP_DIR, { recursive: true });
  const ext =
    path.extname(recording.bunny_storage_path || "") ||
    path.extname(localFile || "") ||
    ".mp4";
  const tempFile = path.join(
    FILE_BROADCAST_TMP_DIR,
    `rec-${recording.id}-${Date.now()}${ext}`,
  );

  const { Readable } = require("stream");
  const { pipeline } = require("stream/promises");
  try {
    await pipeline(Readable.fromWeb(response.body), fs.createWriteStream(tempFile));
  } catch (err) {
    removeFileBroadcastTemp(tempFile);
    throw err;
  }

  return { path: tempFile, tempFile };
};

app.get(
  "/api/channels/:channelId/file-broadcast/status",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      const running = fileBroadcastProcesses.get(channel.id);

      res.json({
        ok: true,
        running: Boolean(running),
        preparing: Boolean(running?.preparing),
        recordingId: running?.recordingId || null,
        startedAt: running?.startedAt || null,
      });
    } catch (error) {
      console.error("File broadcast status error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to load file broadcast status" });
    }
  },
);

app.post(
  "/api/channels/:channelId/file-broadcast/start",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      if (fileBroadcastProcesses.has(channel.id)) {
        return res.status(400).json({
          ok: false,
          message: "A file broadcast is already running on this channel.",
        });
      }

      const alreadyLive = await isSrsStreamLive(channel.stream_key);
      if (alreadyLive) {
        return res.status(400).json({
          ok: false,
          message:
            "This channel already has a real broadcast live. Stop it before starting a file broadcast.",
        });
      }

      const recordingId = Number(req.body.recording_id || 0);
      if (!recordingId) {
        return res
          .status(400)
          .json({ ok: false, message: "recording_id is required" });
      }

      const recordingResult = await pool.query(
        `SELECT * FROM recordings WHERE id = $1 AND organization_id = $2`,
        [recordingId, req.organization.id],
      );
      const recording = recordingResult.rows[0];
      if (!recording) {
        return res
          .status(404)
          .json({ ok: false, message: "Recording not found" });
      }

      // Hold the channel while an archived copy is fetched, so a second
      // click cannot start a duplicate and Stop can cancel the fetch.
      const entry = {
        proc: null,
        recordingId,
        startedAt: new Date().toISOString(),
        preparing: true,
        cancelled: false,
        tempFile: null,
      };
      fileBroadcastProcesses.set(channel.id, entry);

      let source;
      try {
        source = await resolveFileBroadcastSource(recording, req.organization);
      } catch (fetchError) {
        if (fileBroadcastProcesses.get(channel.id) === entry) {
          fileBroadcastProcesses.delete(channel.id);
        }
        console.error(
          `[FILE-BROADCAST ${channel.stream_key}] archived fetch failed:`,
          fetchError.message,
        );
        return res.status(fetchError.statusCode || 502).json({
          ok: false,
          message: fetchError.message || "Failed to fetch archived recording",
        });
      }

      if (!source) {
        if (fileBroadcastProcesses.get(channel.id) === entry) {
          fileBroadcastProcesses.delete(channel.id);
        }
        return res.status(404).json({
          ok: false,
          message: "Recording file is missing from disk.",
        });
      }

      if (entry.cancelled || fileBroadcastProcesses.get(channel.id) !== entry) {
        removeFileBroadcastTemp(source.tempFile);
        return res.json({ ok: true, message: "File broadcast cancelled" });
      }

      const sourceFile = source.path;
      entry.tempFile = source.tempFile;

      const loop = req.body.loop === true;
      const destinationUrl = `rtmp://127.0.0.1/live/${channel.stream_key}`;

      // -re: read the input at its native frame rate, so this genuinely
      // "streams" the file over the broadcast's real duration instead of
      // publishing it as fast as disk I/O allows. -stream_loop -1 repeats
      // indefinitely until manually stopped; without it, the process
      // exits (and the "live" broadcast ends) when the file finishes.
      const args = [
        "-re",
        ...(loop ? ["-stream_loop", "-1"] : []),
        "-i",
        sourceFile,
        "-c",
        "copy",
        "-f",
        "flv",
        destinationUrl,
      ];

      const proc = spawn("ffmpeg", args);
      entry.proc = proc;
      entry.preparing = false;

      let finished = false;
      const finish = () => {
        if (finished) return;
        finished = true;
        removeFileBroadcastTemp(entry.tempFile);
        // Only clear our own entry: a newer broadcast may already own it.
        if (fileBroadcastProcesses.get(channel.id) === entry) {
          fileBroadcastProcesses.delete(channel.id);
        }
      };

      proc.stderr.on("data", (data) => {
        console.log(
          `[FILE-BROADCAST ${channel.stream_key}]`,
          data.toString().slice(0, 300),
        );
      });

      proc.on("error", (spawnError) => {
        console.error(
          `[FILE-BROADCAST ${channel.stream_key}] ffmpeg failed to start:`,
          spawnError.message,
        );
        finish();
      });

      proc.on("exit", (code) => {
        console.log(
          `[FILE-BROADCAST ${channel.stream_key}] exited with code ${code}`,
        );
        finish();
      });

      res.json({ ok: true, message: "File broadcast started" });
    } catch (error) {
      console.error("Start file broadcast error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to start file broadcast" });
    }
  },
);

app.post(
  "/api/channels/:channelId/file-broadcast/stop",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      const running = fileBroadcastProcesses.get(channel.id);
      if (running) {
        if (running.proc) {
          running.proc.kill("SIGTERM");
        } else {
          running.cancelled = true; // still fetching from Bunny
        }
        removeFileBroadcastTemp(running.tempFile);
        fileBroadcastProcesses.delete(channel.id);
      }

      res.json({ ok: true, message: "File broadcast stopped" });
    } catch (error) {
      console.error("Stop file broadcast error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to stop file broadcast" });
    }
  },
);

/*
|--------------------------------------------------------------------------
| MANUAL RECORDING CLIPS (mid-broadcast start/stop)
|--------------------------------------------------------------------------
| Wowza Engine parity, deferred from the earlier feature batch, built last
| per user's own priority ranking. Deliberately NOT built by retroactively
| slicing the passively-collected HLS segments by timestamp — that's
| fragile (depends on segment boundaries lining up with whatever moment
| someone clicked start/stop) and duplicates what the existing "record
| all incoming streams" pipeline already does. Instead, clicking "Start
| Recording" spawns a DEDICATED ffmpeg process that actively captures the
| live output to its own MP4 file for exactly the [start, stop] window —
| a genuinely independent clip, not a filtered view of the continuous
| archive. This runs completely independently of the auto_record_enabled
| toggle — an org can have automatic recording off entirely and still
| pull manual clips, or have both running at once; they don't interact.
*/

const manualRecordingProcesses = new Map(); // channelId -> { proc, startedAt, outputPath }

app.get(
  "/api/channels/:channelId/manual-recording/status",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      const running = manualRecordingProcesses.get(channel.id);

      res.json({
        ok: true,
        recording: Boolean(running),
        startedAt: running?.startedAt || null,
      });
    } catch (error) {
      console.error("Manual recording status error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to load recording status" });
    }
  },
);

app.post(
  "/api/channels/:channelId/manual-recording/start",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      if (manualRecordingProcesses.has(channel.id)) {
        return res.status(400).json({
          ok: false,
          message: "A manual recording is already running on this channel.",
        });
      }

      // The frontend button already hides for plans without recording
      // (planIncludesRecording in ChannelsPanel.jsx), but that's a UI
      // convenience, not security — this route needs its own real check,
      // or a direct API call could bypass it entirely and let an
      // Essential-plan org rack up real Bunny storage costs for a
      // feature they haven't paid for. Same summary/field this same
      // gate already uses in checkStorageQuota() and
      // autoSyncRecordingsDelayed() above.
      const summary = await getOrganizationSubscriptionSummary(
        req.organization.id,
      );
      if (!summary?.recording_enabled) {
        return res.status(403).json({
          ok: false,
          message:
            "Recording isn't included on your current plan. Upgrade to Deluxe or Premium to use manual recording.",
        });
      }

      const isLive = await isSrsStreamLive(channel.stream_key);
      if (!isLive) {
        return res.status(400).json({
          ok: false,
          message:
            "This channel isn't currently live — nothing to record. Start manual recording once the broadcast is live.",
        });
      }

      const startedAt = new Date();
      const outputFilename = `manual-${startedAt.getTime()}.flv`;
      const outputPath = getRecordingAbsolutePath(
        channel.stream_key,
        outputFilename,
      );

      if (!outputPath) {
        return res
          .status(500)
          .json({ ok: false, message: "Could not resolve recording path" });
      }

      const outputDir = path.dirname(outputPath);
      if (!fs.existsSync(outputDir)) {
        fs.mkdirSync(outputDir, { recursive: true });
      }

      // -re not needed here — this reads a LIVE HLS source (SRS keeps
      // producing new segments in real time regardless of how fast
      // ffmpeg reads them), unlike the file-broadcast feature above
      // which reads a static file and needs -re to pace itself.
      //
      // FLV output, NOT MP4 — this was the actual root cause of an
      // earlier bug: raw `-f mp4` from an open-ended/live source (no
      // known final duration) is a known-fragile combination for
      // ffmpeg's MP4 muxer without fragmented-mp4 flags, and was
      // observed live cutting recordings short after a few seconds
      // despite the UI still showing the timer counting up. FLV is the
      // ONLY format every other live-capture ffmpeg process in this
      // entire file uses (social simulcast, ABR renditions) — this now
      // matches that established, proven-working convention instead of
      // being a second, untested pattern. The existing convertFlvToMp4()
      // + processRecordingFile() pipeline (used for every other
      // recording in this system) handles turning this into a playable
      // MP4 afterward — see the stop handler below.
      const sourceUrl = `${SRS_HLS_ORIGIN}/live/${channel.stream_key}.m3u8`;

      // CONFIRMED LIVE BUG (2026-08-10), fixed via actual ffmpeg stderr
      // logs, not guessed: a blanket "-c copy" here killed the whole
      // process outright on a single malformed AAC frame —
      // "[aac_adtstoasc] Error parsing ADTS frame header! / Conversion
      // failed!" — because copying AAC from an MPEG-TS/HLS source into
      // FLV requires ffmpeg's aac_adtstoasc bitstream filter to reframe
      // it, and that filter has no tolerance for one bad frame. Video is
      // still safe to copy (-c:v copy, no re-encode needed), but audio
      // is now RE-ENCODED (-c:a aac) instead of copied — this sidesteps
      // the fragile bitstream filter entirely by producing clean AAC
      // frames of ffmpeg's own making rather than reformatting whatever
      // the source handed it. This also matches how audio is ALREADY
      // handled in buildRenditionFfmpegArgs() above for the ABR
      // transcoders (always -c:a aac, never -c:a copy) — should have
      // followed that same established pattern from the start.
      const args = [
        ...inputResilienceFlags,
        "-i",
        sourceUrl,
        "-c:v",
        "copy",
        "-c:a",
        "aac",
        "-b:a",
        "128k",
        "-err_detect",
        "ignore_err",
        "-f",
        "flv",
        outputPath,
      ];

      const proc = spawn("ffmpeg", args);

      proc.stderr.on("data", (data) => {
        console.log(
          `[MANUAL-RECORDING ${streamLogId(channel.stream_key)}]`,
          data.toString().slice(0, 300),
        );
      });

      proc.on("exit", (code) => {
        console.log(
          `[MANUAL-RECORDING ${streamLogId(channel.stream_key)}] exited with code ${code}`,
        );
        manualRecordingProcesses.delete(channel.id);
      });

      manualRecordingProcesses.set(channel.id, {
        proc,
        startedAt: startedAt.toISOString(),
        outputPath,
      });

      res.json({ ok: true, message: "Manual recording started" });
    } catch (error) {
      console.error("Start manual recording error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to start manual recording" });
    }
  },
);

app.post(
  "/api/channels/:channelId/manual-recording/stop",
  authenticateAdmin,
  resolveOrganizationForRequest,
  requireRole("super_admin", "admin", "operator"),
  requireOrganizationRole("owner", "admin"),
  async (req, res) => {
    try {
      const channel = await getOwnedChannel(
        req.params.channelId,
        req.organization.id,
      );
      if (!channel) {
        return res
          .status(404)
          .json({ ok: false, message: "Channel not found" });
      }

      const running = manualRecordingProcesses.get(channel.id);
      if (!running) {
        return res.status(400).json({
          ok: false,
          message: "No manual recording is running on this channel.",
        });
      }

      const { proc, startedAt, outputPath } = running;
      const endedAt = new Date();

      // SIGTERM (not SIGKILL) so ffmpeg gets to close the FLV file
      // cleanly before exiting — an abrupt kill here could leave a
      // truncated/corrupted file. Same graceful-then-force pattern
      // already used elsewhere in this file (social simulcast, ABR
      // transcoders) — force-kill only if it hasn't exited after 5s.
      proc.kill("SIGTERM");

      const registerRecording = async () => {
        try {
          if (!fs.existsSync(outputPath)) {
            console.error(
              `[MANUAL-RECORDING] Expected output file missing after stop: ${outputPath}`,
            );
            return;
          }

          const filename = path.basename(outputPath);

          // Reuses the SAME conversion pipeline every other recording in
          // this system goes through (FLV→MP4 via convertFlvToMp4,
          // thumbnail generation, DB row with correct width/height/
          // bitrate/codec) rather than a second hand-rolled INSERT —
          // this is also what makes the resulting clip show up and play
          // correctly in the normal Recordings list, not a special case.
          const recording = await processRecordingFile({
            organizationId: channel.organization_id,
            stream: channel.stream_key,
            file: filename,
            // We know this file is complete because we're calling this
            // from ffmpeg's own "exit" event handler, not guessing from
            // a passive filesystem scan — the mtime-age heuristic
            // isFileStable() normally uses doesn't apply here and would
            // otherwise leave this clip stuck in "waiting" until
            // something else re-triggers processing, which for a manual
            // clip taken mid-broadcast could be a very long time away
            // (not until the whole broadcast eventually ends).
            skipStabilityCheck: true,
          });

          // processRecordingFile doesn't have a param for this — tag it
          // as a manual clip afterward so it's distinguishable from
          // auto-archived recordings without touching that shared
          // function's signature (which the passive pipeline also uses).
          await pool.query(
            `UPDATE recordings SET source = 'manual_clip', started_at = $2, ended_at = $3 WHERE id = $1`,
            [recording.id, startedAt, endedAt.toISOString()],
          );

          // Archive to Bunny + delete the local file(s) IMMEDIATELY,
          // rather than waiting for archiveReadyRecordingsForOrganization
          // — that only ever runs 8s after the whole broadcast's
          // on_unpublish fires, which for a manual clip taken mid-
          // broadcast could be arbitrarily far in the future (the
          // broadcast may keep going for hours after this clip is
          // stopped). Recordings should never sit on local disk longer
          // than necessary to convert them — this makes manual clips
          // behave the same way auto-archived recordings already do,
          // instead of accumulating local disk usage until the source
          // broadcast happens to end.
          if (BUNNY_STORAGE_API_KEY) {
            const freshRow = await pool.query(
              `SELECT * FROM recordings WHERE id = $1`,
              [recording.id],
            );
            if (freshRow.rows[0]) {
              await archiveRecordingRow(freshRow.rows[0]);
            }
          }

          console.log(
            `[MANUAL-RECORDING] Registered clip for ${streamLogId(channel.stream_key)}: ${filename}`,
          );
        } catch (err) {
          console.error(
            `[MANUAL-RECORDING] Failed to register clip after stop:`,
            err.message,
          );
        }
      };

      // ffmpeg needs a moment to actually finish writing after SIGTERM —
      // wait for its exit event rather than registering the file
      // immediately, or the stat/size read below could race a
      // still-finalizing file.
      proc.once("exit", () => {
        registerRecording();
      });

      const forceKillTimer = setTimeout(() => {
        if (proc.exitCode === null) {
          console.warn(
            `[MANUAL-RECORDING ${streamLogId(channel.stream_key)}] Force-killing after graceful shutdown timeout.`,
          );
          proc.kill("SIGKILL");
        }
      }, 5000);
      forceKillTimer.unref();

      manualRecordingProcesses.delete(channel.id);

      res.json({ ok: true, message: "Manual recording stopped" });
    } catch (error) {
      console.error("Stop manual recording error:", error);
      res
        .status(500)
        .json({ ok: false, message: "Failed to stop manual recording" });
    }
  },
);

/*
|--------------------------------------------------------------------------
| TRANSCODING
|--------------------------------------------------------------------------
*/

// Phase 1 security fix (2026-10-20). The previous implementation interpolated
// req.body.stream into a shell string passed to exec() (remote command
// execution for any authenticated admin), had no tenant scoping, and started
// unmanaged FFmpeg processes that published the same <key>_720p/<key>_480p
// names as the managed ABR ladder, so repeated clicks produced duplicate
// publishers. It now validates the key, enforces organization ownership, and
// delegates to the managed ABR path: spawn() with an argument array, per-
// rendition startup locks, SRS readiness gate, load guard, watchdog/retry,
// and the organization's plan-driven rendition ladder. Response keeps the
// original ok/message/input/outputs fields for API compatibility.
const MANUAL_TRANSCODE_STREAM_KEY_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;

app.post(
  "/api/transcode/start",
  authenticateAdmin,
  resolveOrganizationForRequest,
  async (req, res) => {
    try {
      const stream = String(req.body?.stream || "").trim();

      if (!stream) {
        return res.status(400).json({
          ok: false,
          message: "Stream name is required",
        });
      }

      if (
        !MANUAL_TRANSCODE_STREAM_KEY_PATTERN.test(stream) ||
        isAbrRenditionStreamKey(stream)
      ) {
        return res.status(400).json({
          ok: false,
          message: "Invalid stream name",
        });
      }

      const isPlatformAdmin = req.admin?.role === "super_admin";
      const channelResult = await pool.query(
        `
        SELECT id, organization_id
        FROM channels
        WHERE stream_key = $1
          AND ($2::boolean OR organization_id = $3)
        LIMIT 1
        `,
        [stream, isPlatformAdmin, req.organization?.id ?? null],
      );
      const channel = channelResult.rows[0];

      if (!channel) {
        return res.status(404).json({
          ok: false,
          message: "Stream not found",
        });
      }

      const planRenditions = await getRenditionPlanForOrg(
        channel.organization_id,
      );
      if (!planRenditions.length) {
        return res.status(409).json({
          ok: false,
          message:
            "Adaptive bitrate transcoding is not included in this organization's current plan.",
        });
      }

      const isLive = await isSrsStreamLive(stream);
      if (!isLive) {
        return res.status(409).json({
          ok: false,
          message: "The stream is not live. Start broadcasting first.",
        });
      }

      let generation = bitrateCapGeneration.get(stream);
      if (!generation) {
        generation = 1;
        bitrateCapGeneration.set(stream, generation);
      }
      const knownSource = streamSourceVideo.get(String(stream));
      if (!knownSource || knownSource.generation !== generation) {
        await captureStreamSourceVideo(stream, generation);
      }
      const renditions = fitRenditionsForStream(planRenditions, stream);
      const input = getInternalHlsSourceUrl(stream);
      const outputs = [];
      const started = [];
      const alreadyRunning = [];

      for (const rendition of renditions) {
        const retryKey = `${stream}:${rendition.label}`;
        const output = `rtmp://127.0.0.1:1935/live/${stream}_${rendition.label}`;
        outputs.push(output);

        const proc = activeTranscodeProcesses.get(retryKey);
        const processRunning = proc && proc.exitCode === null && !proc.killed;
        const startupInProgress =
          transcodeStartupLocks.get(retryKey) === generation;

        if (processRunning || startupInProgress) {
          alreadyRunning.push(rendition.label);
          continue;
        }

        // A manual request begins a fresh retry budget, the same way the
        // periodic reconciler does for a missing rendition.
        transcodeRetryCount.delete(retryKey);
        const args = buildRenditionFfmpegArgs(stream, input, output, rendition);
        spawnFfmpegVariant(rendition.label, stream, args, generation).catch(
          (error) =>
            console.error(
              `[Transcode] Manual ${rendition.label} start failed for ${streamLogId(stream)}:`,
              error.message,
            ),
        );
        started.push(rendition.label);
      }

      res.json({
        ok: true,
        message: started.length
          ? "Transcoding started"
          : "Transcoding is already running",
        input,
        outputs,
        started,
        already_running: alreadyRunning,
      });
    } catch (error) {
      console.error("Start transcode error:", error);

      res.status(500).json({
        ok: false,
        message: "Failed to start transcoding",
      });
    }
  },
);

/*
|--------------------------------------------------------------------------
| ABR MASTER PLAYLIST - PUBLIC
|--------------------------------------------------------------------------
*/

// ══════════════════════════════════════════
// ABR rendition manifest proxy — gives 720p/480p the same viewer-facing
// protection the bitrate-cap path has always had (see /api/hls/:streamKey.m3u8
// above), for a completely different underlying failure mode.
//
// Real incident (2026-08-02): Maranatha's 480p transcode hit the
// already-characterized transient SRS-internal race (ffmpeg exits,
// auto-retries within its normal MAX_TRANSCODE_RETRIES budget, recovers)
// — the exact same harmless blip long since proven contained on the
// bitrate-cap path. But /api/abr/master.m3u8 was pointing renditions
// directly at SRS's raw HLS output with zero retry-tolerance, so viewers
// on that rendition hit the raw, transiently-invalid manifest immediately
// (hls.js levelParsingError: "Missing Target Duration") instead of the
// blip being absorbed the way it always has been elsewhere.
//
// First attempt at this fix (same day) held the HTTP connection open,
// polling upstream for up to 20s before responding — wrong shape, since
// hls.js's own client-side manifest-load timeout is well under 20s, so
// it gave up and retried before the server-side poll ever finished
// (repeated non-fatal levelLoadTimeOut). Corrected to match the already-
// proven pattern used by the bitrate-cap path: decide instantly (one
// quick upstream attempt, short timeout), serve if valid, otherwise 503
// — the CLIENT does the retrying on its own cadence, the server never
// blocks a response waiting things out.
//
// Attempted same-day to extend this to the "Original" (source) rendition
// too, based on live evidence it hit the same-looking error signature —
// reverted almost immediately when it turned out SRS serves Original's
// manifest via a session-context redirect (a stub response with
// ?hls_ctx=... that must be followed to reach the real manifest), which
// this proxy's single-fetch validity check doesn't handle. That mismatch
// made every request 503 permanently (not transient), leaving real
// viewers stuck on "loading" indefinitely. Original is back on the raw
// SRS URL directly (see master.m3u8 route below) pending a proper fix
// that actually follows the redirect. This route only covers 720p/480p.
// ══════════════════════════════════════════
const ABR_VALID_RENDITIONS = new Set(["top", "720p", "480p"]);

// SRS's raw/native HLS output (confirmed via live testing 2026-08-02) uses
// a one-level session-context redirect: the first request to a manifest
// returns a tiny single-variant stub (#EXTM3U + one #EXT-X-STREAM-INF
// pointing back to the same path with a fresh ?hls_ctx=... appended),
// and the REAL media playlist (with #EXT-X-TARGETDURATION and segments)
// only appears once that's followed. hls.js already follows this
// correctly on its own when a manifest URL is the TOP-LEVEL src it loads
// directly (which is why /api/hls/:streamKey.m3u8 has always worked
// standalone) — but it does NOT recursively resolve a nested "master-
// style" redirect found inside one variant slot of an already-parsed
// master playlist (our own /api/abr/master.m3u8), so embedding the raw
// redirect URL there produced an immediate, permanent "Missing Target
// Duration" failure for real viewers. This helper follows that one level
// server-side, so by the time hls.js sees this route's response, it's
// always the real flat manifest, regardless of rendition.
const isSessionRedirectStub = (text) =>
  text.includes("#EXT-X-STREAM-INF") && !text.includes("#EXT-X-TARGETDURATION");

const extractRedirectUri = (text) => {
  const lines = text.split("\n").map((l) => l.trim());
  const infIndex = lines.findIndex((l) => l.startsWith("#EXT-X-STREAM-INF"));
  if (infIndex === -1) return null;
  // The URI is the next non-empty, non-comment line after the STREAM-INF tag.
  for (let i = infIndex + 1; i < lines.length; i++) {
    if (lines[i] && !lines[i].startsWith("#")) return lines[i];
  }
  return null;
};

const fetchInitializedHlsPlaylist = async (
  initialUrl,
  { timeoutMs = 4000 } = {},
) => {
  const fetchOnce = async (playlistUrl) => {
    const response = await fetch(playlistUrl, {
      signal: AbortSignal.timeout(timeoutMs),
      headers: {
        "ngrok-skip-browser-warning": "1",
        "User-Agent": "NLM-Streaming-Backend/1.0",
        Accept: "application/vnd.apple.mpegurl, application/x-mpegURL, */*",
      },
    });

    if (!response.ok) {
      return {
        ok: false,
        status: response.status,
        text: "",
        finalUrl: playlistUrl,
      };
    }

    return {
      ok: true,
      status: response.status,
      text: await response.text(),
      finalUrl: response.url || playlistUrl,
    };
  };

  const first = await fetchOnce(initialUrl);
  if (!first.ok) return first;

  let playlistText = first.text;
  let playlistUrl = first.finalUrl;

  // SRS 6 can return a session bootstrap manifest whose only media URI
  // points back to the same playlist with ?hls_ctx=<session>. Follow that
  // URI exactly once to retrieve the actual media playlist.
  if (isSessionRedirectStub(playlistText)) {
    const redirectUri = extractRedirectUri(playlistText);

    if (!redirectUri) {
      return {
        ok: false,
        status: 502,
        text: "",
        finalUrl: playlistUrl,
      };
    }

    const redirectUrl = new URL(redirectUri, playlistUrl).toString();
    const second = await fetchOnce(redirectUrl);
    if (!second.ok) return second;

    playlistText = second.text;
    playlistUrl = second.finalUrl;
  }

  const initialized =
    playlistText.trimStart().startsWith("#EXTM3U") &&
    playlistText.includes("#EXT-X-TARGETDURATION") &&
    (playlistText.includes("#EXTINF:") || playlistText.includes("#EXT-X-MAP:"));

  return {
    ok: initialized,
    status: initialized ? 200 : 503,
    text: playlistText,
    finalUrl: playlistUrl,
  };
};

// SRS writes rendition manifests with bare relative segment filenames
// (e.g. "streamkey_720p-0042.ts"), correct only when the manifest itself
// is fetched from /live/ (matching nginx's existing ^/live/(.*\.ts)$
// block). Serving that same manifest text from /api/abr/ instead would
// silently break every segment fetch — hls.js would resolve them against
// /api/abr/:stream/ instead of /live/. Rewrite any line that isn't a
// #-comment and isn't already absolute (http/https/leading slash) to be
// rooted at /live/ instead, so segments keep resolving correctly
// regardless of which path served the manifest.
// Per-broadcast session token (channels.live_started_at in ms) for tagging
// ABR segment/key URLs. Cached briefly: rendition playlists are polled by
// every viewer every few seconds, so this must not hit Postgres per request.
const broadcastSessionTokenCache = new Map(); // streamKey -> { token, at }
const BROADCAST_SESSION_TOKEN_TTL_MS = 2000;

async function getBroadcastSessionToken(streamKey) {
  const key = String(streamKey || "");
  if (!key) return 0;
  const cached = broadcastSessionTokenCache.get(key);
  if (cached && Date.now() - cached.at < BROADCAST_SESSION_TOKEN_TTL_MS) {
    return cached.token;
  }
  let token = cached?.token || 0;
  try {
    const result = await pool.query(
      `SELECT live_started_at FROM channels WHERE stream_key = $1 LIMIT 1`,
      [key],
    );
    const startedAt = result.rows[0]?.live_started_at;
    token = startedAt ? new Date(startedAt).getTime() || 0 : 0;
  } catch (err) {
    console.warn(
      `[ABR] Session token lookup failed for ${streamLogId(key)}:`,
      err.message,
    );
  }
  broadcastSessionTokenCache.set(key, { token, at: Date.now() });
  if (broadcastSessionTokenCache.size > 5000) {
    const oldest = broadcastSessionTokenCache.keys().next().value;
    broadcastSessionTokenCache.delete(oldest);
  }
  return token;
}

const rewriteRelativeSegmentUris = (manifestText, streamKey, sessionToken = 0) =>
  manifestText
    .split("\n")
    .map((line) => {
      const trimmed = line.trim();

      if (trimmed.startsWith("#EXT-X-KEY")) {
        return rewriteHlsKeyLine(line, sessionToken);
      }

      if (!trimmed || trimmed.startsWith("#")) {
        return line;
      }

      const questionIndex = trimmed.indexOf("?");
      const uriPart =
        questionIndex >= 0 ? trimmed.slice(0, questionIndex) : trimmed;
      const existingQs = questionIndex >= 0 ? trimmed.slice(questionIndex) : "";
      const filename = uriPart.split("/").pop();

      // Route every ABR media fragment through the same backend segment
      // proxy used by the raw HLS path. The previous implementation emitted
      // direct /live/*.ts URLs on the Bunny hostname; dedicated pull zones
      // do not consistently expose that path and real viewers received 404
      // fragLoadError responses even though SRS had the segment locally.
      if (filename && filename.toLowerCase().endsWith(".ts")) {
        const segPath = `/api/hls/seg/live/${encodeURIComponent(
          streamKey,
        )}/${encodeURIComponent(filename)}`;
        // QA fix (2026-12): same per-broadcast tag as the raw path so a
        // rendition segment name reused by a later broadcast can never be
        // served from the CDN/origin cache of an earlier one.
        const sessionQs = existingQs
          ? `${existingQs}&${SESSION_QS_PARAM}=${encodeURIComponent(String(sessionToken || 0))}`
          : `?${SESSION_QS_PARAM}=${encodeURIComponent(String(sessionToken || 0))}`;
        return `${segPath}${appendBunnyToken(segPath, sessionQs)}`;
      }

      // Leave uncommon absolute/non-TS URIs untouched. Current SRS ABR
      // output is MPEG-TS, so these are not expected in the normal path.
      return line;
    })
    .join("\n");

// Lightweight ABR startup/readiness endpoint.
//
// Unlike the actual HLS master route, this endpoint ALWAYS returns HTTP 200.
// The public Watch page polls this JSON endpoint while FFmpeg/SRS initialize,
// then mounts hls.js only after at least one planned rendition has a real
// initialized media playlist. This prevents expected startup 503 responses
// from appearing as red browser-console errors.
app.get("/api/abr/:stream/status", async (req, res) => {
  const { stream } = req.params;
  const baseUrl = `${SRS_INTERNAL_HLS_BASE_URL.replace(/\/$/, "")}/live`;

  res.setHeader("Cache-Control", "no-store");

  try {
    let renditionPlan = [];

    const channelResult = await pool.query(
      `SELECT organization_id, is_live, live_started_at
       FROM channels
       WHERE stream_key = $1
       LIMIT 1`,
      [stream],
    );

    const channel = channelResult.rows[0] || null;

    if (!channel) {
      return res.json({
        ok: true,
        stream,
        isLive: false,
        abrReady: false,
        plannedRenditions: [],
        readyRenditions: [],
        reason: "channel_not_found",
      });
    }

    if (channel.organization_id) {
      renditionPlan = await getRenditionPlanForOrg(
        channel.organization_id,
        stream,
      );
    }

    const readyRenditions = [];

    for (const rendition of renditionPlan) {
      const upstreamUrl = `${baseUrl}/${stream}_${rendition.label}.m3u8`;

      try {
        const result = await fetchInitializedHlsPlaylist(upstreamUrl);

        if (result.ok) {
          readyRenditions.push({
            label: rendition.label,
            bitrateKbps: rendition.bitrateKbps,
            resolution: rendition.resolution,
          });
        }
      } catch (error) {
        console.debug(
          `[ABR-STATUS] ${stream}/${rendition.label} not ready:`,
          error.message,
        );
      }
    }

    // The raw SRS publisher is the only authority for whether the broadcast
    // is live. Renditions are derived outputs and may briefly outlive the raw
    // source; the database marker can also be stale after a missed webhook.
    let srsStreamActive = false;

    try {
      const srsResponse = await fetch(
        `${SRS_API_URL.replace(/\/$/, "")}/api/v1/streams/?count=1000`,
        { signal: AbortSignal.timeout(5000) },
      );

      if (srsResponse.ok) {
        const srsData = await srsResponse.json();
        srsStreamActive = (srsData.streams || []).some(
          (item) => item.name === stream && item.publish?.active,
        );
      }
    } catch (error) {
      // SRS lookup failure must not hide an otherwise healthy initialized
      // rendition. Keep this at debug level to avoid polluting Recent Errors.
      console.debug(
        `[ABR-STATUS] Unable to verify SRS publish state for ${stream}:`,
        error.message,
      );
    }

    const isLive = srsStreamActive;
    const abrReady = srsStreamActive && readyRenditions.length > 0;

    // Self-heal the database marker when SRS proves the raw publisher is live.
    // This keeps dashboard/API consumers consistent without making playback
    // depend on the database update succeeding.
    if (srsStreamActive && !channel.is_live) {
      pool
        .query(
          `UPDATE channels
           SET is_live = TRUE,
               live_started_at = COALESCE(live_started_at, NOW())
           WHERE stream_key = $1`,
          [stream],
        )
        .catch((error) =>
          console.debug(
            `[ABR-STATUS] Failed to repair DB live state for ${stream}:`,
            error.message,
          ),
        );
    }

    return res.json({
      ok: true,
      stream,
      isLive,
      abrReady,
      liveSource: srsStreamActive ? "srs" : "none",
      liveStartedAtMs: channel.live_started_at
        ? new Date(channel.live_started_at).getTime()
        : 0,
      encoderGeneration: bitrateCapEncoderGeneration.get(stream) || 0,
      broadcastGeneration: bitrateCapGeneration.get(stream) || 0,
      plannedRenditions: renditionPlan.map((rendition) => ({
        label: rendition.label,
        bitrateKbps: rendition.bitrateKbps,
        resolution: rendition.resolution,
      })),
      readyRenditions,
      reason: abrReady
        ? "ready"
        : isLive
          ? "renditions_initializing"
          : "offline",
    });
  } catch (error) {
    console.error(
      `[ABR-STATUS] Failed to resolve readiness for ${stream}:`,
      error.message,
    );

    return res.json({
      ok: false,
      stream,
      isLive: false,
      abrReady: false,
      plannedRenditions: [],
      readyRenditions: [],
      reason: "status_check_failed",
      message: error.message,
    });
  }
});

app.get("/api/abr/:stream/master.m3u8", async (req, res) => {
  const { stream } = req.params;
  const baseUrl = `${SRS_INTERNAL_HLS_BASE_URL.replace(/\/$/, "")}/live`;

  // Never serve stale rendition playlists after the raw broadcaster has
  // disconnected. Derived outputs are not authoritative proof of a live
  // broadcast and may remain visible briefly while SRS cleans them up.
  try {
    const rawSource = await getSrsRawStream(stream);
    if (!rawSource) {
      res.setHeader(
        "Cache-Control",
        "no-store, no-cache, must-revalidate, max-age=0",
      );
      res.setHeader("CDN-Cache-Control", "no-store");
      res.setHeader("Surrogate-Control", "no-store");
      res.setHeader("Retry-After", "2");
      return res.status(503).send("The source broadcast is offline");
    }
  } catch (error) {
    console.warn(
      `[ABR] Unable to verify raw source before serving master for ${stream}:`,
      error.message,
    );
    res.setHeader(
      "Cache-Control",
      "no-store, no-cache, must-revalidate, max-age=0",
    );
    res.setHeader("CDN-Cache-Control", "no-store");
    res.setHeader("Surrogate-Control", "no-store");
    res.setHeader("Retry-After", "2");
    return res.status(503).send("Unable to verify source broadcast status");
  }

  const checkPlaylist = async (url) => {
    try {
      const result = await fetchInitializedHlsPlaylist(url);
      return result.ok;
    } catch (error) {
      console.warn(
        `[ABR] Playlist readiness check failed for ${url}:`,
        error.message,
      );
      return false;
    }
  };

  // Rendition ladder is now entirely plan-driven (see
  // getRenditionPlanForOrg) — no more hardcoded 720p/480p bitrates or an
  // unconditional "Original" entry. Every rung, including the top one, is
  // checked for actual availability before being listed; deliberately no
  // raw/unbounded fallback rung (see the PLAN-DRIVEN ABR RENDITION LADDER
  // comment near getRenditionPlanForOrg for why).
  let renditionPlan = [];
  try {
    const channelResult = await pool.query(
      `SELECT organization_id FROM channels WHERE stream_key = $1`,
      [stream],
    );
    const organizationId = channelResult.rows[0]?.organization_id;
    if (organizationId) {
      renditionPlan = await getRenditionPlanForOrg(organizationId, stream);
    }
  } catch (err) {
    console.error(
      `[ABR] Failed to resolve rendition plan for ${stream}:`,
      err.message,
    );
  }

  let masterPlaylist = `#EXTM3U
#EXT-X-VERSION:3
#EXT-X-INDEPENDENT-SEGMENTS
`;

  let availableRenditions = 0;

  for (const rendition of renditionPlan) {
    const upstreamUrl = `${baseUrl}/${stream}_${rendition.label}.m3u8`;
    if (!(await checkPlaylist(upstreamUrl))) continue;

    const path = `/api/abr/${stream}/${rendition.label}.m3u8`;
    masterPlaylist += `#EXT-X-STREAM-INF:BANDWIDTH=${rendition.bitrateKbps * 1000},RESOLUTION=${rendition.resolution},NAME="${rendition.label}"
${path}${appendBunnyToken(path)}
`;
    availableRenditions += 1;
  }

  // Never return a syntactically header-only master playlist with HTTP 200.
  // hls.js interprets that as a fatal parse error: "no levels found in
  // manifest". A 503 correctly represents the temporary condition and lets
  // its configured manifest retry logic wait for ffmpeg/SRS to recover.
  if (availableRenditions === 0) {
    console.warn("[ABR] No initialized renditions available", {
      stream,
      planned: renditionPlan.map((rendition) => rendition.label),
    });
    res.setHeader(
      "Cache-Control",
      "no-store, no-cache, must-revalidate, max-age=0",
    );
    res.setHeader("CDN-Cache-Control", "no-store");
    res.setHeader("Surrogate-Control", "no-store");
    res.setHeader("Retry-After", "2");
    return res
      .status(503)
      .send("No ABR renditions are ready yet, please retry shortly");
  }

  res.setHeader("Content-Type", "application/vnd.apple.mpegurl");
  res.setHeader(
    "Cache-Control",
    "no-store, no-cache, must-revalidate, max-age=0",
  );
  res.setHeader("CDN-Cache-Control", "no-store");
  res.setHeader("Surrogate-Control", "no-store");
  return res.send(masterPlaylist);
});

// NOTE: this route MUST be registered after the /master.m3u8 route above.
// Express matches routes in registration order, and :rendition is a
// wildcard param — a request for .../master.m3u8 would otherwise match
// THIS route first (rendition="master"), get rejected by the
// ABR_VALID_RENDITIONS check, and never reach the real master route below.
// (Real regression hit and fixed same-day: 2026-08-02.)
//
// Also fixed same-day: this originally held the HTTP connection open,
// polling upstream for up to ABR_RENDITION_RETRY_TOLERANCE_MS (20s)
// before responding. That's the wrong shape — hls.js's own client-side
// manifest-load timeout is well under 20s, so it gave up and retried
// BEFORE our server-side poll loop ever finished, producing repeated
// non-fatal levelLoadTimeOut churn. The already-proven pattern elsewhere
// in this file (/api/hls/:streamKey.m3u8's live_capped handling) never
// blocks a response either — it decides instantly (serve, or 503) and
// lets the CLIENT retry on its own cadence. This route now matches that:
// one quick upstream attempt, instant decision, no internal poll loop.
app.get("/api/abr/:stream/:rendition.m3u8", async (req, res) => {
  const { stream, rendition } = req.params;

  if (!ABR_VALID_RENDITIONS.has(rendition)) {
    return res.status(404).send("Unknown rendition");
  }

  // Query SRS directly. SRS 6 may return a session bootstrap manifest
  // containing a same-playlist URI with ?hls_ctx=<session>; follow that
  // once server-side so hls.js always receives the real media playlist.
  const upstreamUrl =
    `${SRS_INTERNAL_HLS_BASE_URL.replace(/\/$/, "")}/live/` +
    `${encodeURIComponent(stream)}_${encodeURIComponent(rendition)}.m3u8`;

  try {
    const result = await fetchInitializedHlsPlaylist(upstreamUrl);

    if (result.ok) {
      const sessionToken = await getBroadcastSessionToken(stream);
      res.setHeader("Content-Type", "application/vnd.apple.mpegurl");
      res.setHeader("Cache-Control", "no-store");
      return res.send(
        rewriteRelativeSegmentUris(
          result.text,
          `${stream}_${rendition}`,
          sessionToken,
        ),
      );
    }
  } catch (error) {
    console.warn(
      `[ABR] Rendition playlist fetch failed for ${stream}_${rendition}:`,
      error.message,
    );
    // Upstream unreachable (ffmpeg mid-restart, SRS momentarily not
    // serving this stream) — fall through to the 503 below.
  }

  res
    .status(503)
    .send("Rendition temporarily unavailable, please retry shortly");
});

/*
|--------------------------------------------------------------------------
| SOCKET.IO
|--------------------------------------------------------------------------
*/

io.on("connection", (socket) => {
  console.log("Realtime client connected:", socket.id);

  socket.emit("connected", {
    message: "Realtime connection active",
  });

  socket.on("disconnect", () => {
    console.log("Realtime client disconnected:", socket.id);
  });
});

// Phase 5F.4 — Agent restart/generation reconciliation.
// First observation establishes a baseline. Only a confirmed boot_id change
// invokes the existing authoritative Pull Source and Stream Target reconcilers.
async function pollMediaNodeAgentGenerations() {
  if (mediaNodeAgentReconcileInProgress) return;

  let nodes;
  try {
    const result = await queryWithRetry(
      `SELECT id, name, hostname, host(public_ip) AS public_ip,
              private_ip::text AS private_ip, metadata
       FROM media_nodes
       WHERE is_enabled = TRUE
       ORDER BY id`,
    );
    nodes = result.rows;
  } catch (error) {
    console.warn(
      `[MEDIA-NODE-AGENT-RECONCILE] Unable to list enabled nodes: ${error.message}`,
    );
    return;
  }

  for (const node of nodes) {
    const nodeId = Number(node.id);
    try {
      const connection = resolveAgentConnection(node, {
        localNodeId: MEDIA_NODE_ID,
        localPort: MEDIA_NODE_AGENT_PORT,
        localToken: MEDIA_NODE_AGENT_TOKEN,
        allowInsecureRemote: MEDIA_NODE_AGENT_ALLOW_INSECURE_REMOTE,
      });
      if (!connection.configured || !connection.tokenConfigured) continue;

      const response = await getAgentHealth({
        baseUrl: connection.baseUrl,
        token: connection.token,
        timeoutMs: MEDIA_NODE_AGENT_REQUEST_TIMEOUT_MS,
        expectedNodeId: nodeId,
      });
      const bootId = String(response.data?.boot_id || "").trim();
      if (!bootId) {
        console.warn(
          `[MEDIA-NODE-AGENT-RECONCILE] node=${nodeId} Agent does not expose boot_id; restart detection is unavailable until the Agent is upgraded.`,
        );
        continue;
      }

      const previousBootId = mediaNodeAgentBootIds.get(nodeId);
      mediaNodeAgentBootIds.set(nodeId, bootId);
      if (!previousBootId) {
        console.log(
          `[MEDIA-NODE-AGENT-RECONCILE] node=${nodeId} generation baseline established.`,
        );
        continue;
      }
      if (previousBootId === bootId) continue;

      mediaNodeAgentReconcileInProgress = true;
      console.warn(
        `[MEDIA-NODE-AGENT-RECONCILE] node=${nodeId} Agent generation changed; running authoritative workload reconciliation.`,
      );
      try {
        const pullResult = await pullSourceManager.reconcileDatabaseState();
        const targetResult = await streamTargetManager.reconcileDatabaseState();
        console.log(
          `[MEDIA-NODE-AGENT-RECONCILE] node=${nodeId} reconciliation complete` +
            ` pull_adopted=${Number(pullResult?.adopted || 0)}` +
            ` pull_blocked=${Number(pullResult?.blockedChannels?.length || 0)}` +
            ` target_adopted=${Number(targetResult?.adopted || 0)}.`,
        );
      } catch (error) {
        console.error(
          `[MEDIA-NODE-AGENT-RECONCILE] node=${nodeId} reconciliation failed:`,
          error,
        );
      } finally {
        mediaNodeAgentReconcileInProgress = false;
      }
    } catch (error) {
      // Keep the previous generation while the Agent is unreachable. The next
      // healthy response can then prove whether a restart actually occurred.
      console.warn(
        `[MEDIA-NODE-AGENT-RECONCILE] node=${nodeId} health unavailable: ${error.message}`,
      );
    }
  }
}

function startMediaNodeAgentGenerationMonitor() {
  if (mediaNodeAgentGenerationTimer) return;
  void pollMediaNodeAgentGenerations();
  mediaNodeAgentGenerationTimer = setInterval(
    pollMediaNodeAgentGenerations,
    MEDIA_NODE_AGENT_GENERATION_POLL_MS,
  );
  mediaNodeAgentGenerationTimer.unref?.();
  console.log(
    `[MEDIA-NODE-AGENT-RECONCILE] generation monitor enabled interval=${MEDIA_NODE_AGENT_GENERATION_POLL_MS}ms`,
  );
}

/*
|--------------------------------------------------------------------------
| SERVER
|--------------------------------------------------------------------------
*/

(async () => {
  await ensureScheduledStreamsTable();
  await ensureOrganizationTables();
  await ensureRecordingLibraryTable();
  await ensureChannelRecordingColumn();
  await ensureViewerAnalyticsTables();
  await ensureReplayAnalyticsTables();
  await ensureSubscriptionTables();
  await ensurePendingSignupsTable();
  await ensureFeatureFlagsTable();
  await ensureNotificationPreferencesTable();
  await ensureSocialOAuthTables(pool);
  await ensureStreamTargetColumns(pool);
  await ensurePullSourceTables(pool);
  await ensureMediaNodeMigrationTables(pool);
  try {
    await ensurePlaybackIdColumns(pool); // Phase 2 — public playback IDs
  } catch (playbackIdError) {
    // Non-fatal: without the column, playback-ID lookups fail and the alias
    // middleware falls through to the unchanged legacy behaviour.
    console.error(
      "[PLAYBACK-ID] Could not ensure channels.playback_id:",
      playbackIdError.message,
    );
  }
  await streamTargetManager.reconcileDatabaseState();
  await pullSourceManager.reconcileDatabaseState();
  const migrationReconcile =
    await mediaNodeMigrationManager.reconcileIncompleteMigrations({
      trigger: "backend_startup",
    });
  console.log(
    `[MEDIA-NODE-MIGRATION-RECONCILE] Startup reconciliation complete; inspected=${migrationReconcile.inspected} reconciled=${migrationReconcile.reconciled}.`,
  );
  await recoverActiveScheduledAutomation();
  await ensureRestartAuditTable();
  await ensureApiKeysTable();
  await ensureServerMetricsHistoryTable(pool);
  await ensureStreamHealthHistoryTable(pool);
  await embedRoutes.ensureEmbedColumns(pool); // Phase 1 — embed_token/embed_settings columns
})()
  .then(() => {
    server.listen(PORT, () => {
      console.log(
        `NLM Streaming Manager API running on http://localhost:${PORT}`,
      );
    });

    // Media-node heartbeat — local infrastructure telemetry for the multi-node
    // control plane. Runs immediately once, then on the configured interval.
    if (Number.isInteger(MEDIA_NODE_ID) && MEDIA_NODE_ID > 0) {
      mediaNodeHeartbeat = startMediaNodeHeartbeat({
        pool,
        nodeId: MEDIA_NODE_ID,
        srsApiUrl: SRS_API_URL,
        intervalMs: MEDIA_NODE_HEARTBEAT_INTERVAL_MS,
      });

      console.log(
        `[MediaNode] heartbeat enabled node=${MEDIA_NODE_ID}` +
          ` interval=${MEDIA_NODE_HEARTBEAT_INTERVAL_MS}ms`,
      );
    } else {
      console.log(
        "[MediaNode] heartbeat disabled — MEDIA_NODE_ID is not configured.",
      );
    }

    // Phase 5F.4 — establish Agent generation baselines only after startup DB
    // reconciliation has completed and the API is listening.
    startMediaNodeAgentGenerationMonitor();

    // Phase 3.1 scheduled automation — execute due starts/ends and recover
    // missed jobs after normal PM2 restarts. Run once immediately, then poll.
    runScheduledAutomationTick();
    const scheduledAutomationTimer = setInterval(
      runScheduledAutomationTick,
      SCHEDULE_AUTOMATION_POLL_MS,
    );
    scheduledAutomationTimer.unref?.();

    // WHMCS billing poller — see pollWhmcsBilling() for why this is a poll
    // rather than a webhook. Runs once immediately, then on an interval.
    if (whmcs.isWhmcsConfigured()) {
      pollWhmcsBilling();
      setInterval(pollWhmcsBilling, WHMCS_POLL_INTERVAL_MS);
    } else {
      console.error(
        "[WHMCS-POLL] WHMCS is not configured (missing WHMCS_API_URL/IDENTIFIER/SECRET) — billing poller disabled.",
      );
    }

    // Bitrate compliance monitor — see pollBitrateCompliance() above.
    setInterval(pollBitrateCompliance, BITRATE_POLL_INTERVAL_MS);

    // System status page — see runSystemHealthChecks() above. Runs once
    // immediately so /api/public/status has real data from the moment
    // the server comes up, then on its own interval.
    runSystemHealthChecks();
    setInterval(runSystemHealthChecks, SYSTEM_HEALTH_CHECK_INTERVAL_MS);

    // Phase 5D.5 stream-health history — independent of Live Monitor polling.
    // Delay the first sweep slightly so startup reconciliation and SRS have
    // time to settle, then sample on a non-overlapping background interval.
    const initialStreamHealthHistoryTimer = setTimeout(
      sampleStreamHealthHistory,
      15000,
    );
    initialStreamHealthHistoryTimer.unref?.();
    const streamHealthHistoryInterval = setInterval(
      sampleStreamHealthHistory,
      STREAM_HEALTH_HISTORY_INTERVAL_MS,
    );
    streamHealthHistoryInterval.unref?.();

    // Server metrics trend history — see collectServerMetricsSnapshot()
    // above. Runs once shortly after startup so the dashboard has at least
    // one data point immediately, then on its own interval.
    setTimeout(collectServerMetricsSnapshot, 15000);
    setInterval(
      collectServerMetricsSnapshot,
      SERVER_METRICS_COLLECTION_INTERVAL_MS,
    );

    // ABR self-healing: recover any live raw source that is missing one or
    // more plan-required rendition processes. Run shortly after startup and
    // continuously so the first OBS session works after backend/SRS restarts.
    const initialAbrRecoveryTimer = setTimeout(reconcileAbrTranscoders, 5000);
    initialAbrRecoveryTimer.unref?.();
    const abrRecoveryInterval = setInterval(reconcileAbrTranscoders, 10000);
    abrRecoveryInterval.unref?.();

    // Bandwidth quota monitor — see pollBandwidthCompliance() above. Runs
    // once immediately, then on its slower interval.
    if (bunny.isBunnyAccountConfigured()) {
      pollBandwidthCompliance();
      setInterval(pollBandwidthCompliance, BANDWIDTH_POLL_INTERVAL_MS);
    }

    // OAuth connection health sweep. YouTube access tokens are refreshed
    // proactively; Facebook Page tokens are validated with /debug_token so
    // revoked permissions are surfaced before the next automated broadcast.
    const runSocialOAuthHealthSweep = async () => {
      // YouTube
      try {
        const expiringSoon = await pool.query(
          `SELECT * FROM social_oauth_accounts
           WHERE platform = 'youtube'
             AND refresh_token IS NOT NULL
             AND (token_expires_at IS NULL OR token_expires_at < NOW() + interval '15 minutes')`,
        );

        for (const rawAccount of expiringSoon.rows) {
          try {
            const account = decryptOAuthAccount(rawAccount);
            if (!account.refresh_token)
              throw new Error("Missing refresh token");
            const refreshed = await youtubeApi.refreshAccessToken(
              account.refresh_token,
            );
            await pool.query(
              `UPDATE social_oauth_accounts
               SET access_token = $1,
                   token_expires_at = $2,
                   token_encryption_version = 1,
                   connection_status = 'connected',
                   token_last_validated_at = NOW(),
                   token_last_error = NULL,
                   reconnect_required_at = NULL,
                   updated_at = NOW()
               WHERE id = $3`,
              [
                encryptOAuthToken(refreshed.access_token),
                refreshed.expiry_date ? new Date(refreshed.expiry_date) : null,
                account.id,
              ],
            );
          } catch (refreshErr) {
            console.error(
              `[SOCIAL-OAUTH] Failed to refresh YouTube token for account ${rawAccount.id}:`,
              refreshErr.message,
            );
            await pool
              .query(
                `UPDATE social_oauth_accounts
               SET connection_status='reconnect_required',
                   token_last_validated_at=NOW(),
                   token_last_error=$1,
                   reconnect_required_at=COALESCE(reconnect_required_at,NOW()),
                   updated_at=NOW()
               WHERE id=$2`,
                [
                  String(
                    refreshErr.message || "YouTube token refresh failed",
                  ).slice(0, 1000),
                  rawAccount.id,
                ],
              )
              .catch(() => {});
          }
        }
      } catch (sweepErr) {
        console.error(
          "[SOCIAL-OAUTH] YouTube token refresh sweep failed:",
          sweepErr.message,
        );
      }

      // Facebook
      try {
        const facebookAccounts = await pool.query(
          `SELECT * FROM social_oauth_accounts WHERE platform='facebook'`,
        );
        for (const rawAccount of facebookAccounts.rows) {
          try {
            const account = decryptOAuthAccount(rawAccount);
            const debug = await facebookGraph.debugToken(account.access_token);
            if (!debug?.is_valid)
              throw new Error("Facebook access token is no longer valid");
            await pool.query(
              `UPDATE social_oauth_accounts
               SET connection_status='connected',
                   token_last_validated_at=NOW(),
                   token_last_error=NULL,
                   reconnect_required_at=NULL,
                   updated_at=NOW()
               WHERE id=$1`,
              [account.id],
            );
          } catch (validationErr) {
            console.error(
              `[SOCIAL-OAUTH] Facebook token validation failed for account ${rawAccount.id}:`,
              validationErr.message,
            );
            await pool
              .query(
                `UPDATE social_oauth_accounts
               SET connection_status='reconnect_required',
                   token_last_validated_at=NOW(),
                   token_last_error=$1,
                   reconnect_required_at=COALESCE(reconnect_required_at,NOW()),
                   updated_at=NOW()
               WHERE id=$2`,
                [
                  String(
                    validationErr.message || "Facebook token validation failed",
                  ).slice(0, 1000),
                  rawAccount.id,
                ],
              )
              .catch(() => {});
          }
        }
      } catch (sweepErr) {
        console.error(
          "[SOCIAL-OAUTH] Facebook token validation sweep failed:",
          sweepErr.message,
        );
      }
    };

    runSocialOAuthHealthSweep();
    const socialOAuthHealthTimer = setInterval(
      runSocialOAuthHealthSweep,
      30 * 60 * 1000,
    );
    socialOAuthHealthTimer.unref?.();

    // ══════════════════════════════════════════
    // SRS health watchdog — auto-recovery layer
    // Docker's own restart policy (restart: unless-stopped) only reacts if
    // the SRS container process actually dies. It does NOT notice if SRS is
    // still running but unresponsive (hung, deadlocked, network-partitioned)
    // -- that gap is what this watchdog covers. Requires 2+ CONSECUTIVE
    // failed health checks before acting (a single blip shouldn't trigger a
    // restart), and rate-limits itself to one auto-restart attempt per
    // 10 minutes so a persistently broken SRS can't cause a restart-loop.
    // ══════════════════════════════════════════
    let srsConsecutiveFailures = 0;
    let lastSrsAutoRestartAt = 0;
    const SRS_AUTO_RESTART_COOLDOWN_MS = 10 * 60 * 1000;
    // QA fix (2026-12): restarting SRS disconnects EVERY live encoder and
    // viewer on this node, so a false positive is worse than a slow API.
    // The old check acted after 2 failures (~60s) of the heavy
    // /streams?count=1000 call with a 5s timeout, which can be slow on a
    // busy node. Use the lightweight /versions probe, a longer timeout and a
    // higher threshold (default 4 checks ≈ 2 min). SRS_WATCHDOG_AUTO_RESTART
    // =false keeps alerting/logging but never restarts SRS automatically.
    const SRS_WATCHDOG_FAILURE_THRESHOLD = Math.max(
      2,
      Number(process.env.SRS_WATCHDOG_FAILURE_THRESHOLD || 4),
    );
    const SRS_WATCHDOG_AUTO_RESTART =
      String(process.env.SRS_WATCHDOG_AUTO_RESTART || "true")
        .trim()
        .toLowerCase() !== "false";

    setInterval(async () => {
      let healthy = false;
      try {
        const res = await fetch(
          `${String(SRS_API_URL).replace(/\/$/, "")}/api/v1/versions`,
          { signal: AbortSignal.timeout(10000) },
        );
        healthy = res.ok;
      } catch {
        healthy = false;
      }

      if (healthy) {
        srsConsecutiveFailures = 0;
        return;
      }

      srsConsecutiveFailures += 1;
      console.error(
        `[SRS-WATCHDOG] Health check failed (${srsConsecutiveFailures} consecutive)`,
      );

      if (srsConsecutiveFailures < SRS_WATCHDOG_FAILURE_THRESHOLD) return; // short blips are not enough to act on

      if (!SRS_WATCHDOG_AUTO_RESTART) {
        console.error(
          "[SRS-WATCHDOG] SRS unhealthy; auto-restart disabled (SRS_WATCHDOG_AUTO_RESTART=false) -- manual action required.",
        );
        return;
      }

      const sinceLastRestart = Date.now() - lastSrsAutoRestartAt;
      if (sinceLastRestart < SRS_AUTO_RESTART_COOLDOWN_MS) {
        console.error(
          `[SRS-WATCHDOG] SRS unhealthy but skipping auto-restart -- last attempt was ${Math.round(sinceLastRestart / 1000)}s ago (cooldown: ${SRS_AUTO_RESTART_COOLDOWN_MS / 1000}s)`,
        );
        return;
      }

      if (!SRS_DOCKER_CONTAINER) {
        console.error(
          "[SRS-WATCHDOG] SRS unhealthy but SRS_DOCKER_CONTAINER is not set -- cannot auto-restart. Set it in .env.",
        );
        return;
      }

      lastSrsAutoRestartAt = Date.now();
      console.error(
        `[SRS-WATCHDOG] Attempting auto-restart of ${SRS_DOCKER_CONTAINER} after ${srsConsecutiveFailures} consecutive failed health checks`,
      );

      try {
        await pool.query(
          `INSERT INTO restart_audit_log
             (admin_id, admin_email, action, reason, active_streams_at_time, affected_organizations)
           VALUES (NULL, 'system (auto-recovery)', 'srs-auto', $1, 0, NULL)`,
          [
            `Auto-recovery: SRS failed ${srsConsecutiveFailures} consecutive health checks`,
          ],
        );
      } catch (auditErr) {
        console.error(
          "[SRS-WATCHDOG] Failed to write audit log:",
          auditErr.message,
        );
      }

      exec(`docker restart ${SRS_DOCKER_CONTAINER}`, (err) => {
        if (err) {
          console.error(
            "[SRS-WATCHDOG] Auto-restart command failed:",
            err.message,
          );
        } else {
          console.error(
            `[SRS-WATCHDOG] Auto-restart of ${SRS_DOCKER_CONTAINER} completed`,
          );
          srsConsecutiveFailures = 0;
        }
      });
    }, 30 * 1000); // check every 30 seconds
  })
  .catch((error) => {
    console.error("Failed to initialize database tables:", error);
    process.exit(1);
  });
