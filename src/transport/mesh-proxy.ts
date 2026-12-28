import { createServer as createTcpServer, connect as tcpConnect, isIPv4, isIPv6, type Socket } from "node:net";
import { createServer as createHttpServer } from "node:http";
import * as http2 from "node:http2";

export interface UpstreamTarget {
  readonly host: string;
  readonly port: number;
  readonly label: string;
}

export interface UpstreamHealthState {
  readonly label: string;
  readonly ok: boolean | null;
  readonly probeKind: "http2_healthz" | "tcp" | "dial_failure" | "unprobed";
  readonly latencyMs: number | null;
  readonly workerHost: string | null;
  readonly lastError: string | null;
  readonly lastCheckedAtMs: number;
  readonly failedAtMs: number | null;
  readonly consecutiveProbeFailures: number;
}

export interface MeshProxyOptions {
  readonly listenHost?: string;
  readonly listenPort?: number;
  readonly healthPort?: number;
  readonly healthPath?: string;
  readonly upstreams: readonly UpstreamTarget[];
  readonly connectTimeoutMs?: number;
  readonly probeMode?: "http2_healthz" | "tcp";
  readonly healthProbeIntervalMs?: number;
  readonly failureCooldownMs?: number;
  /** Number of consecutive background probe failures before tripping circuit breaker (default: 1). */
  readonly unhealthyThreshold?: number;
  /** Hard cap on concurrent client connections (backpressure protection against socket exhaustion). */
  readonly maxActiveConnections?: number;
  /** Idle timeout for proxied TCP sockets in ms (default: 60_000, prevents half-open slot leaks). */
  readonly socketIdleTimeoutMs?: number;
  /** TCP keep-alive probe interval in ms (default: 15_000). */
  readonly socketKeepAliveMs?: number;
}

export interface MeshProxyStats {
  readonly activeUpstream: string | null;
  readonly totalConnections: number;
  readonly failoverCount: number;
  readonly activeSocketsCount: number;
  readonly peakActiveSockets: number;
  readonly rejectedConnections: number;
  readonly maxActiveConnections: number;
  readonly upstreams: readonly UpstreamTarget[];
  readonly upstreamHealth: UpstreamHealthState[];
}

export interface MeshProxyHandle {
  readonly listenPort: number;
  readonly healthPort: number | null;
  close(): Promise<void>;
  probeNow(): Promise<UpstreamHealthState[]>;
  getStats(): MeshProxyStats;
}

const VALID_HOSTNAME_OR_IPV4 = /^[a-zA-Z0-9.-]+$/;
const MAX_HEALTH_BODY_BYTES = 16_384;
const MAX_PRECONNECT_BUFFER_BYTES = 256 * 1024;

function clampInt(raw: number | undefined, fallback: number, min: number, max: number): number {
  const val = raw ?? fallback;
  if (!Number.isFinite(val)) return fallback;
  return Math.max(min, Math.min(max, Math.floor(val)));
}

function formatAuthorityHost(host: string): string {
  return host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
}

function isValidHost(host: string): boolean {
  if (!host || host.length > 253) return false;
  if (host.includes(":")) return isIPv6(host);
  if (!VALID_HOSTNAME_OR_IPV4.test(host)) return false;
  if (host.startsWith(".") || host.endsWith(".")) return false;
  const labels = host.split(".");
  const lastLabel = labels[labels.length - 1] ?? "";
  // Per RFC 1123 / WHATWG host parsing, a host whose final label is all-numeric
  // (e.g. `999.999.999.999`, `1.2.3`, `123`) must be a valid IPv4 literal, never DNS.
  if (/^\d+$/.test(lastLabel)) {
    return isIPv4(host);
  }
  return labels.every(
    (label) =>
      label.length >= 1 &&
      label.length <= 63 &&
      !label.startsWith("-") &&
      !label.endsWith("-"),
  );
}

/**
 * Parses comma-separated `host:port` or IPv6 `[::1]:port` upstream descriptors strictly.
 * Rejects URL metacharacters (`/`, `@`, `?`, `#`, whitespace) and invalid port ranges.
 */
export function parseUpstreams(
  raw: string | undefined,
  fallback: readonly UpstreamTarget[],
): UpstreamTarget[] {
  const s = String(raw ?? "").trim();
  if (!s) return [...fallback];
  const out: UpstreamTarget[] = [];
  for (const part of s.split(",")) {
    const trimmed = part.trim();
    if (!trimmed) continue;

    let host = "";
    let portStr = "";
    if (trimmed.startsWith("[")) {
      const closeIdx = trimmed.indexOf("]:");
      if (closeIdx <= 1) continue;
      host = trimmed.slice(1, closeIdx).trim();
      portStr = trimmed.slice(closeIdx + 2).trim();
    } else {
      const idx = trimmed.lastIndexOf(":");
      if (idx <= 0) continue;
      host = trimmed.slice(0, idx).trim();
      portStr = trimmed.slice(idx + 1).trim();
      if (host.includes(":")) continue; // Unbracketed IPv6 is ambiguous
    }

    const port = Number(portStr);
    if (isValidHost(host) && Number.isInteger(port) && port > 0 && port <= 65535) {
      out.push({ host, port, label: `${formatAuthorityHost(host)}:${port}` });
    }
  }
  return out.length > 0 ? out : [...fallback];
}

/**
 * Pure deterministic circuit-breaker ordering for upstream dialing:
 * 1. Healthy (non-cooled-down, last probe ok === true) upstreams in configured priority order.
 * 2. Unprobed / expired-cooldown upstreams in configured priority order.
 * 3. Recently failed / unhealthy upstreams LAST (kept as last-resort fallback so a transient
 *    probe glitch can never blackhole traffic if an upstream just recovered).
 *
 * Invariants:
 * - Output is ALWAYS a permutation of `upstreams` (exact same length & elements).
 * - Relative priority order is preserved within each tier.
 */
export function rankUpstreamsForDial(
  upstreams: readonly UpstreamTarget[],
  healthByLabel: ReadonlyMap<string, UpstreamHealthState>,
  nowMs: number,
  failureCooldownMs: number,
): UpstreamTarget[] {
  const tier0Healthy: UpstreamTarget[] = [];
  const tier1Unknown: UpstreamTarget[] = [];
  const tier2Degraded: UpstreamTarget[] = [];

  for (const u of upstreams) {
    const st = healthByLabel.get(u.label);
    if (!st) {
      tier1Unknown.push(u);
      continue;
    }
    const hasFailedAt = st.failedAtMs !== null && Number.isFinite(st.failedAtMs);
    const inFailureCooldown =
      hasFailedAt &&
      nowMs >= st.failedAtMs! &&
      nowMs - st.failedAtMs! < failureCooldownMs;
    const cooldownExpired =
      hasFailedAt &&
      nowMs >= st.failedAtMs! &&
      nowMs - st.failedAtMs! >= failureCooldownMs;

    if (inFailureCooldown || (st.ok === false && !cooldownExpired)) {
      tier2Degraded.push(u);
    } else if (st.ok === true) {
      tier0Healthy.push(u);
    } else {
      tier1Unknown.push(u);
    }
  }

  return [...tier0Healthy, ...tier1Unknown, ...tier2Degraded];
}

function dialUpstream(target: UpstreamTarget, timeoutMs: number): Promise<Socket> {
  return new Promise((resolve, reject) => {
    const sock = tcpConnect({ host: target.host, port: target.port });
    sock.setNoDelay(true);
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      sock.destroy();
      reject(new Error(`connect_timeout_${timeoutMs}ms:${target.label}`));
    }, timeoutMs);

    sock.once("connect", () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(sock);
    });
    sock.once("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      reject(err);
    });
  });
}

export async function probeUpstreamTcp(
  target: UpstreamTarget,
  timeoutMs: number,
): Promise<UpstreamHealthState> {
  const started = Date.now();
  try {
    const sock = await dialUpstream(target, timeoutMs);
    sock.destroy();
    return {
      label: target.label,
      ok: true,
      probeKind: "tcp",
      latencyMs: Date.now() - started,
      workerHost: null,
      lastError: null,
      lastCheckedAtMs: Date.now(),
      failedAtMs: null,
      consecutiveProbeFailures: 0,
    };
  } catch (err) {
    const now = Date.now();
    return {
      label: target.label,
      ok: false,
      probeKind: "tcp",
      latencyMs: now - started,
      workerHost: null,
      lastError: (err instanceof Error ? err.message : String(err)).slice(0, 160),
      lastCheckedAtMs: now,
      failedAtMs: now,
      consecutiveProbeFailures: 1,
    };
  }
}

/**
 * Real HTTP/2 (h2c) application-level readiness probe against `GET /_healthz`.
 * Catches deadlocked/frozen workers whose kernel TCP listen socket is still open
 * even though the event loop stopped servicing HTTP/2 streams.
 */
export function probeUpstreamHttp2Health(
  target: UpstreamTarget,
  timeoutMs: number,
  healthPath = "/_healthz",
): Promise<UpstreamHealthState> {
  const started = Date.now();
  return new Promise((resolve) => {
    let settled = false;
    let client: http2.ClientHttp2Session | null = null;
    let req: http2.ClientHttp2Stream | null = null;

    const finish = (ok: boolean, workerHost: string | null, lastError: string | null): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        req?.close();
      } catch {}
      try {
        if (client && !client.destroyed) client.destroy();
      } catch {}
      try {
        const sock = client?.socket as Socket | undefined;
        if (sock && !sock.destroyed) sock.destroy();
      } catch {}
      const now = Date.now();
      resolve({
        label: target.label,
        ok,
        probeKind: "http2_healthz",
        latencyMs: now - started,
        workerHost,
        lastError,
        lastCheckedAtMs: now,
        failedAtMs: ok ? null : now,
        consecutiveProbeFailures: ok ? 0 : 1,
      });
    };

    if (!isValidHost(target.host)) {
      finish(false, null, "invalid_upstream_host");
      return;
    }

    const timer = setTimeout(() => {
      finish(false, null, `http2_healthz_timeout_${timeoutMs}ms:${target.label}`);
    }, timeoutMs);

    try {
      client = http2.connect(`http://${formatAuthorityHost(target.host)}:${target.port}`);
      let attachedSocket: Socket | null = null;
      const attachSocketClose = (sock: Socket | null | undefined): void => {
        if (!sock || sock === attachedSocket) return;
        attachedSocket = sock;
        const onPeerClosed = (reason: string): void => {
          // Defer by one tick so buffered HTTP/2 response + END_STREAM frames settle first.
          setImmediate(() => {
            finish(false, null, reason);
          });
        };
        sock.once("end", () => onPeerClosed("h2_socket_eof_before_response"));
        sock.once("close", () => onPeerClosed("h2_socket_closed_before_response"));
      };
      attachSocketClose(client.socket as Socket | null | undefined);
      client.once("connect", (_session, sock) => {
        attachSocketClose(sock as Socket | null | undefined);
      });
      client.once("error", (err) => {
        finish(false, null, `h2_connect:${err.message.slice(0, 140)}`);
      });
      client.once("close", () => {
        setImmediate(() => {
          finish(false, null, "h2_session_closed_before_response");
        });
      });

      req = client.request({
        ":method": "GET",
        ":path": healthPath,
      });

      let status = 0;
      const chunks: Buffer[] = [];
      let totalBytes = 0;
      req.once("response", (headers) => {
        status = Number(headers[":status"] ?? 0);
      });
      req.on("data", (chunk: Buffer | string) => {
        const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
        totalBytes += buf.byteLength;
        if (totalBytes > MAX_HEALTH_BODY_BYTES) {
          finish(false, null, `http2_healthz_body_exceeded_${MAX_HEALTH_BODY_BYTES}_bytes`);
          return;
        }
        chunks.push(buf);
      });
      req.once("error", (err) => {
        finish(false, null, `h2_stream:${err.message.slice(0, 140)}`);
      });
      req.once("end", () => {
        if (status !== 200) {
          finish(false, null, `http2_healthz_status_${status}`);
          return;
        }
        try {
          const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
            ok?: boolean;
            host?: string;
          };
          if (parsed && parsed.ok === true) {
            finish(true, typeof parsed.host === "string" ? parsed.host : null, null);
            return;
          }
          finish(false, null, "http2_healthz_ok_false");
        } catch {
          finish(false, null, "http2_healthz_invalid_json");
        }
      });
      req.once("close", () => {
        finish(false, null, "h2_stream_closed_before_end");
      });
      req.end();
    } catch (err) {
      finish(false, null, (err instanceof Error ? err.message : String(err)).slice(0, 160));
    }
  });
}

/**
 * Merges a completed background health probe into live per-upstream state:
 * - Symmetric stale-probe guard: never lets a probe started BEFORE a fresher state change
 *   (either a fresh TCP dial failure or a fresher successful probe) overwrite newer truth.
 * - Supports anti-flapping `unhealthyThreshold` so a single transient probe hiccup on an
 *   otherwise healthy upstream does not immediately evict it when `unhealthyThreshold > 1`.
 */
export function mergeProbeResult(
  existing: UpstreamHealthState | undefined,
  incoming: UpstreamHealthState,
  probeStartedAtMs: number,
  unhealthyThreshold = 1,
): UpstreamHealthState {
  const threshold = clampInt(unhealthyThreshold, 1, 1, 100);
  if (incoming.ok === true) {
    if (
      existing &&
      existing.ok === false &&
      existing.failedAtMs !== null &&
      existing.failedAtMs >= probeStartedAtMs
    ) {
      return existing;
    }
    if (existing && existing.ok === true && existing.lastCheckedAtMs >= probeStartedAtMs) {
      return existing;
    }
    return { ...incoming, consecutiveProbeFailures: 0 };
  }

  // Symmetric stale guard: ignore an older failing probe if a fresher healthy check already landed,
  // or if a fresher failure already recorded a newer `failedAtMs` (prevents shortening cooldown).
  if (existing && existing.ok === true && existing.lastCheckedAtMs >= probeStartedAtMs) {
    return existing;
  }
  if (
    existing &&
    existing.ok === false &&
    existing.failedAtMs !== null &&
    existing.failedAtMs >= probeStartedAtMs
  ) {
    return existing;
  }

  const prevConsecutive = existing?.consecutiveProbeFailures ?? 0;
  const nextConsecutive = prevConsecutive + 1;
  if (existing && existing.ok === true && nextConsecutive < threshold) {
    return {
      ...existing,
      lastError: incoming.lastError,
      lastCheckedAtMs: incoming.lastCheckedAtMs,
      consecutiveProbeFailures: nextConsecutive,
    };
  }

  return {
    ...incoming,
    ok: false,
    consecutiveProbeFailures: nextConsecutive,
  };
}

/**
 * Starts a transparent L4 TCP / HTTP/2 (h2c) failover proxy backed by active
 * HTTP/2 `/_healthz` readiness probing, a 3-tier circuit breaker, TCP keep-alive & idle
 * timeouts, and connection backpressure.
 */
export async function startMeshProxy(opts: MeshProxyOptions): Promise<MeshProxyHandle> {
  const listenHost = opts.listenHost ?? "127.0.0.1";
  const listenPort = opts.listenPort ?? 0;
  const healthPath = opts.healthPath ?? "/_healthz";
  const connectTimeoutMs = clampInt(opts.connectTimeoutMs, 750, 150, 10_000);
  const failureCooldownMs = clampInt(opts.failureCooldownMs, 5_000, 500, 60_000);
  const probeMode = opts.probeMode ?? "http2_healthz";
  const healthProbeIntervalMs = clampInt(opts.healthProbeIntervalMs, 5_000, 1_000, 60_000);
  const unhealthyThreshold = clampInt(opts.unhealthyThreshold, 1, 1, 100);
  const maxActiveConnections = clampInt(opts.maxActiveConnections, 1024, 1, 100_000);
  const socketIdleTimeoutMs = clampInt(opts.socketIdleTimeoutMs, 60_000, 1_000, 3_600_000);
  const socketKeepAliveMs = clampInt(opts.socketKeepAliveMs, 15_000, 1_000, 300_000);
  const upstreams = opts.upstreams;
  if (upstreams.length === 0) {
    throw new Error("startMeshProxy requires at least one upstream");
  }

  let activeUpstream: string | null = null;
  let totalConnections = 0;
  let failoverCount = 0;
  let activeClientConnections = 0;
  let peakActiveSockets = 0;
  let rejectedConnections = 0;
  let closing = false;
  const activeSockets = new Set<Socket>();
  const healthByLabel = new Map<string, UpstreamHealthState>();

  for (const u of upstreams) {
    healthByLabel.set(u.label, {
      label: u.label,
      ok: null,
      probeKind: "unprobed",
      latencyMs: null,
      workerHost: null,
      lastError: null,
      lastCheckedAtMs: 0,
      failedAtMs: null,
      consecutiveProbeFailures: 0,
    });
  }

  const recordDialFailure = (target: UpstreamTarget, errMsg: string): void => {
    const now = Date.now();
    const prev = healthByLabel.get(target.label);
    healthByLabel.set(target.label, {
      label: target.label,
      ok: false,
      probeKind: "dial_failure",
      latencyMs: prev?.latencyMs ?? null,
      workerHost: prev?.workerHost ?? null,
      lastError: errMsg.slice(0, 160),
      lastCheckedAtMs: now,
      failedAtMs: now,
      consecutiveProbeFailures: (prev?.consecutiveProbeFailures ?? 0) + 1,
    });
  };

  const trackSocket = (sock: Socket): void => {
    activeSockets.add(sock);
    if (activeSockets.size > peakActiveSockets) {
      peakActiveSockets = activeSockets.size;
    }
    sock.once("close", () => {
      activeSockets.delete(sock);
    });
  };

  const tcpServer = createTcpServer((clientSocket) => {
    if (closing) {
      clientSocket.destroy();
      return;
    }
    if (activeClientConnections >= maxActiveConnections) {
      rejectedConnections++;
      clientSocket.destroy();
      return;
    }
    activeClientConnections++;
    clientSocket.once("close", () => {
      activeClientConnections = Math.max(0, activeClientConnections - 1);
    });

    trackSocket(clientSocket);
    clientSocket.setNoDelay(true);
    clientSocket.setKeepAlive(true, socketKeepAliveMs);
    totalConnections++;

    let clientGone = false;
    let clientEndedEarly = false;
    let preconnectBytes = 0;
    const preconnectChunks: Buffer[] = [];
    const onPreconnectData = (chunk: Buffer | string) => {
      const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
      preconnectBytes += buf.byteLength;
      if (preconnectBytes > MAX_PRECONNECT_BUFFER_BYTES) {
        clientGone = true;
        preconnectChunks.length = 0;
        clientSocket.destroy();
        return;
      }
      preconnectChunks.push(buf);
    };
    const onPreconnectEnd = () => {
      clientEndedEarly = true;
    };
    const detachPreconnect = () => {
      clientSocket.off("data", onPreconnectData);
      clientSocket.off("end", onPreconnectEnd);
    };
    const markClientGone = () => {
      clientGone = true;
      preconnectChunks.length = 0;
      detachPreconnect();
    };
    clientSocket.on("data", onPreconnectData);
    clientSocket.once("end", onPreconnectEnd);
    clientSocket.once("close", markClientGone);
    clientSocket.once("error", markClientGone);

    (async () => {
      let upstreamSocket: Socket | null = null;
      let chosenLabel: string | null = null;
      let tried = 0;
      const orderedUpstreams = rankUpstreamsForDial(
        upstreams,
        healthByLabel,
        Date.now(),
        failureCooldownMs,
      );

      for (const target of orderedUpstreams) {
        if (closing || clientGone || clientSocket.destroyed) {
          detachPreconnect();
          preconnectChunks.length = 0;
          return;
        }
        tried++;
        try {
          const dialed = await dialUpstream(target, connectTimeoutMs);
          if (closing || clientGone || clientSocket.destroyed) {
            detachPreconnect();
            preconnectChunks.length = 0;
            dialed.destroy();
            return;
          }
          upstreamSocket = dialed;
          chosenLabel = target.label;
          break;
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          recordDialFailure(target, msg);
        }
      }

      detachPreconnect();

      if (closing || clientGone || clientSocket.destroyed) {
        preconnectChunks.length = 0;
        if (upstreamSocket && !upstreamSocket.destroyed) upstreamSocket.destroy();
        if (!clientSocket.destroyed) clientSocket.destroy();
        return;
      }

      if (!upstreamSocket || !chosenLabel) {
        preconnectChunks.length = 0;
        clientSocket.destroy();
        return;
      }

      trackSocket(upstreamSocket);
      upstreamSocket.setKeepAlive(true, socketKeepAliveMs);
      if (tried > 1 || (chosenLabel !== upstreams[0]?.label && chosenLabel !== activeUpstream)) {
        failoverCount++;
      }
      activeUpstream = chosenLabel;

      const cleanup = () => {
        if (!clientSocket.destroyed) clientSocket.destroy();
        if (!upstreamSocket!.destroyed) upstreamSocket!.destroy();
      };

      clientSocket.setTimeout(socketIdleTimeoutMs, cleanup);
      upstreamSocket.setTimeout(socketIdleTimeoutMs, cleanup);

      clientSocket.on("error", cleanup);
      upstreamSocket.on("error", cleanup);
      clientSocket.on("close", () => {
        if (!upstreamSocket!.destroyed) upstreamSocket!.destroy();
      });
      upstreamSocket.on("close", () => {
        if (!clientSocket.destroyed) clientSocket.destroy();
      });

      for (const chunk of preconnectChunks) {
        upstreamSocket.write(chunk);
      }
      preconnectChunks.length = 0;

      if (clientEndedEarly) {
        upstreamSocket.end();
      } else {
        clientSocket.pipe(upstreamSocket);
      }
      upstreamSocket.pipe(clientSocket);
    })().catch(() => {
      detachPreconnect();
      preconnectChunks.length = 0;
      if (!clientSocket.destroyed) clientSocket.destroy();
    });
  });

  await new Promise<void>((resolve, reject) => {
    tcpServer.once("error", reject);
    tcpServer.listen(listenPort, listenHost, () => {
      tcpServer.off("error", reject);
      resolve();
    });
  });
  const boundListenPort = (tcpServer.address() as { port: number }).port;

  let healthServer: ReturnType<typeof createHttpServer> | null = null;
  let boundHealthPort: number | null = null;
  let lastProbeAtMs = 0;
  let probeInFlight: Promise<UpstreamHealthState[]> | null = null;
  let bgTimer: ReturnType<typeof setInterval> | null = null;
  const healthProbeTimeoutMs = Math.min(1_000, Math.max(400, connectTimeoutMs));

  const runProbeNow = async (force = false): Promise<UpstreamHealthState[]> => {
    const now = Date.now();
    if (!force && now - lastProbeAtMs < 1_000 && lastProbeAtMs > 0) {
      return upstreams.map((u) => healthByLabel.get(u.label)!);
    }
    if (probeInFlight) return probeInFlight;
    const probeStartedAtMs = Date.now();
    probeInFlight = (async () => {
      const results = await Promise.all(
        upstreams.map((u) =>
          probeMode === "tcp"
            ? probeUpstreamTcp(u, healthProbeTimeoutMs)
            : probeUpstreamHttp2Health(u, healthProbeTimeoutMs, healthPath),
        ),
      );
      const merged: UpstreamHealthState[] = [];
      for (const r of results) {
        const next = mergeProbeResult(
          healthByLabel.get(r.label),
          r,
          probeStartedAtMs,
          unhealthyThreshold,
        );
        healthByLabel.set(r.label, next);
        merged.push(next);
      }
      lastProbeAtMs = Date.now();
      return merged;
    })().finally(() => {
      probeInFlight = null;
    });
    return probeInFlight;
  };

  const cleanupStartupResources = async (): Promise<void> => {
    closing = true;
    if (bgTimer) {
      clearInterval(bgTimer);
      bgTimer = null;
    }
    for (const sock of Array.from(activeSockets)) {
      try {
        sock.destroy();
      } catch {}
    }
    activeSockets.clear();
    await new Promise<void>((resolve) => tcpServer.close(() => resolve()));
  };

  try {
    if (opts.healthPort !== undefined && opts.healthPort >= 0) {
      healthServer = createHttpServer((req, res) => {
        const reqPath = (req.url ?? "/").split("?")[0];
        if (reqPath !== "/health" && reqPath !== "/_healthz") {
          res.writeHead(404, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: false, error: "not_found" }));
          return;
        }
        runProbeNow(false)
          .then((states) => {
            const reachable = states.filter((s) => s.ok === true).map((s) => s.label);
            const healthy = reachable.length > 0;
            res.writeHead(healthy ? 200 : 503, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                ok: healthy,
                probeMode,
                listen: `${listenHost}:${boundListenPort}`,
                activeUpstream,
                reachableUpstreams: reachable,
                totalConnections,
                failoverCount,
                activeSocketsCount: activeSockets.size,
                peakActiveSockets,
                rejectedConnections,
                maxActiveConnections,
                upstreams: upstreams.map((u) => u.label),
                upstreamHealth: states,
              }),
            );
          })
          .catch((err) => {
            res.writeHead(503, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                ok: false,
                error: err instanceof Error ? err.message : String(err),
              }),
            );
          });
      });
      await new Promise<void>((resolve, reject) => {
        healthServer!.once("error", reject);
        healthServer!.listen(opts.healthPort!, listenHost, () => {
          healthServer!.off("error", reject);
          resolve();
        });
      });
      boundHealthPort = (healthServer.address() as { port: number }).port;
    }

    void runProbeNow(true).catch(() => {});
    bgTimer = setInterval(() => {
      if (!closing) {
        void runProbeNow(true).catch(() => {});
      }
    }, healthProbeIntervalMs);
    if (typeof bgTimer.unref === "function") bgTimer.unref();
  } catch (err) {
    await cleanupStartupResources();
    throw err;
  }

  return {
    listenPort: boundListenPort,
    healthPort: boundHealthPort,
    probeNow: () => runProbeNow(true),
    getStats: () => ({
      activeUpstream,
      totalConnections,
      failoverCount,
      activeSocketsCount: activeSockets.size,
      peakActiveSockets,
      rejectedConnections,
      maxActiveConnections,
      upstreams,
      upstreamHealth: upstreams.map((u) => healthByLabel.get(u.label)!),
    }),
    close: async () => {
      await cleanupStartupResources();
      if (healthServer) {
        try {
          healthServer.closeAllConnections?.();
        } catch {}
        await new Promise<void>((resolve) => healthServer!.close(() => resolve()));
      }
    },
  };
}
