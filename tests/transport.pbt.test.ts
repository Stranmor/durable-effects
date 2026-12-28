import { describe, expect, test } from "bun:test";
import * as fc from "fast-check";
import * as http2 from "node:http2";
import { createServer as createTcpServer, connect as tcpConnect, type Socket } from "node:net";
import {
  ClusterFailoverClient,
  ClusterSubmitError,
  isDefinitePreAcceptFailure,
  mergeProbeResult,
  orderEndpointsForAttempt,
  parseUpstreams,
  probeUpstreamHttp2Health,
  rankUpstreamsForDial,
  startMeshProxy,
  type UpstreamHealthState,
  type UpstreamTarget,
} from "../src/transport/index.ts";

describe("Transport — L4 HTTP/2 Mesh Proxy & Multi-Node Failover Client", () => {
  test("PBT: rankUpstreamsForDial ALWAYS preserves exact upstream set and orders healthy before degraded", async () => {
    await fc.assert(
      fc.property(
        fc.uniqueArray(fc.stringMatching(/^[a-z0-9-]{2,12}$/), { minLength: 1, maxLength: 6 }),
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.integer({ min: 500, max: 20_000 }),
        fc.array(
          fc.constantFrom<"healthy" | "failed_recent" | "failed_expired" | "unprobed">(
            "healthy",
            "failed_recent",
            "failed_expired",
            "unprobed",
          ),
          { minLength: 6, maxLength: 6 },
        ),
        (labels, nowMs, cooldownMs, statuses) => {
          const upstreams: UpstreamTarget[] = labels.map((label, idx) => ({
            host: "127.0.0.1",
            port: 30000 + idx,
            label,
          }));
          const healthMap = new Map<string, UpstreamHealthState>();
          upstreams.forEach((u, idx) => {
            const st = statuses[idx % statuses.length]!;
            if (st === "healthy") {
              healthMap.set(u.label, {
                label: u.label,
                ok: true,
                probeKind: "http2_healthz",
                latencyMs: 3,
                workerHost: u.label,
                lastError: null,
                lastCheckedAtMs: nowMs - 100,
                failedAtMs: null,
                consecutiveProbeFailures: 0,
              });
            } else if (st === "failed_recent") {
              healthMap.set(u.label, {
                label: u.label,
                ok: false,
                probeKind: "dial_failure",
                latencyMs: null,
                workerHost: null,
                lastError: "ECONNREFUSED",
                lastCheckedAtMs: nowMs - 10,
                failedAtMs: nowMs - Math.floor(cooldownMs / 2),
                consecutiveProbeFailures: 1,
              });
            } else if (st === "failed_expired") {
              healthMap.set(u.label, {
                label: u.label,
                ok: false,
                probeKind: "dial_failure",
                latencyMs: null,
                workerHost: null,
                lastError: "ECONNREFUSED",
                lastCheckedAtMs: nowMs - cooldownMs - 100,
                failedAtMs: nowMs - cooldownMs - 50,
                consecutiveProbeFailures: 1,
              });
            }
          });

          const ranked = rankUpstreamsForDial(upstreams, healthMap, nowMs, cooldownMs);
          expect(ranked.length).toBe(upstreams.length);
          expect(new Set(ranked.map((r) => r.label))).toEqual(new Set(labels));

          const tierOf = (label: string): number => {
            const st = healthMap.get(label);
            if (!st) return 1;
            const hasFailedAt = st.failedAtMs !== null && Number.isFinite(st.failedAtMs);
            const inCool = hasFailedAt && nowMs >= st.failedAtMs! && nowMs - st.failedAtMs! < cooldownMs;
            const expired = hasFailedAt && nowMs >= st.failedAtMs! && nowMs - st.failedAtMs! >= cooldownMs;
            if (inCool || (st.ok === false && !expired)) return 2;
            if (st.ok === true) return 0;
            return 1;
          };
          for (let i = 1; i < ranked.length; i++) {
            expect(tierOf(ranked[i - 1]!.label)).toBeLessThanOrEqual(tierOf(ranked[i]!.label));
          }
        },
      ),
      { numRuns: 150 },
    );

    // Explicit check: expired-cooldown failed upstream (tier 1) ranks ahead of active-cooldown failed upstream (tier 2)
    const u1: UpstreamTarget = { host: "127.0.0.1", port: 31001, label: "active-fail" };
    const u2: UpstreamTarget = { host: "127.0.0.1", port: 31002, label: "expired-fail" };
    const m = new Map<string, UpstreamHealthState>([
      [
        u1.label,
        {
          label: u1.label,
          ok: false,
          probeKind: "dial_failure",
          latencyMs: null,
          workerHost: null,
          lastError: "ECONNREFUSED",
          lastCheckedAtMs: 9_500,
          failedAtMs: 9_500,
          consecutiveProbeFailures: 1,
        },
      ],
      [
        u2.label,
        {
          label: u2.label,
          ok: false,
          probeKind: "dial_failure",
          latencyMs: null,
          workerHost: null,
          lastError: "ECONNREFUSED",
          lastCheckedAtMs: 2_000,
          failedAtMs: 2_000,
          consecutiveProbeFailures: 1,
        },
      ],
    ]);
    const ordered = rankUpstreamsForDial([u1, u2], m, 10_000, 5_000);
    expect(ordered.map((u) => u.label)).toEqual(["expired-fail", "active-fail"]);
  });

  test("probeUpstreamHttp2Health settles immediately on clean premature TCP close instead of hanging until timeoutMs", async () => {
    const sockets = new Set<Socket>();
    const server = createTcpServer((sock) => {
      sockets.add(sock);
      sock.once("close", () => sockets.delete(sock));
      sock.end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const port = (server.address() as { port: number }).port;
    try {
      const started = Date.now();
      const res = await probeUpstreamHttp2Health(
        { host: "127.0.0.1", port, label: `127.0.0.1:${port}` },
        5_000,
      );
      const elapsed = Date.now() - started;
      expect(res.ok).toBe(false);
      expect(elapsed).toBeLessThan(1_500);
    } finally {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test("PBT: mergeProbeResult protects fresh dial failure and fresh healthy state symmetrically against stale probes", async () => {
    await fc.assert(
      fc.property(
        fc.integer({ min: 1_000_000, max: 2_000_000 }),
        fc.integer({ min: -5_000, max: 5_000 }),
        fc.boolean(),
        (failedAtMs, deltaMs, incomingOk) => {
          const probeStartedAtMs = failedAtMs + deltaMs;
          const existing: UpstreamHealthState = {
            label: "node-a",
            ok: false,
            probeKind: "dial_failure",
            latencyMs: 5,
            workerHost: "node-a",
            lastError: "ECONNREFUSED",
            lastCheckedAtMs: failedAtMs,
            failedAtMs,
            consecutiveProbeFailures: 1,
          };
          const incoming: UpstreamHealthState = {
            label: "node-a",
            ok: incomingOk,
            probeKind: "http2_healthz",
            latencyMs: 10,
            workerHost: incomingOk ? "node-a" : null,
            lastError: incomingOk ? null : "h2_timeout",
            lastCheckedAtMs: probeStartedAtMs + 20,
            failedAtMs: incomingOk ? null : probeStartedAtMs + 20,
            consecutiveProbeFailures: incomingOk ? 0 : 1,
          };
          const merged = mergeProbeResult(existing, incoming, probeStartedAtMs, 1);
          if (incomingOk && probeStartedAtMs <= failedAtMs) {
            expect(merged.ok).toBe(false);
            expect(merged.failedAtMs).toBe(failedAtMs);
          } else if (incomingOk) {
            expect(merged.ok).toBe(true);
            expect(merged.consecutiveProbeFailures).toBe(0);
          } else {
            expect(merged.ok).toBe(false);
          }
        },
      ),
      { numRuns: 150 },
    );

    // Anti-flapping threshold=2 keeps a healthy upstream alive on 1 transient probe failure, evicts on 2nd
    const healthy: UpstreamHealthState = {
      label: "node-a",
      ok: true,
      probeKind: "http2_healthz",
      latencyMs: 2,
      workerHost: "node-a",
      lastError: null,
      lastCheckedAtMs: 1000,
      failedAtMs: null,
      consecutiveProbeFailures: 0,
    };
    const failProbe: UpstreamHealthState = {
      label: "node-a",
      ok: false,
      probeKind: "http2_healthz",
      latencyMs: 250,
      workerHost: null,
      lastError: "timeout",
      lastCheckedAtMs: 2000,
      failedAtMs: 2000,
      consecutiveProbeFailures: 1,
    };
    // Stale failing probe started BEFORE lastCheckedAtMs=1000 is ignored symmetrically
    const staleFail = mergeProbeResult(healthy, failProbe, 900, 1);
    expect(staleFail.ok).toBe(true);

    // Stale failing probe started BEFORE an already-recorded newer failedAtMs never shortens cooldown
    const newerFailed: UpstreamHealthState = {
      ...failProbe,
      failedAtMs: 5000,
      lastCheckedAtMs: 5000,
    };
    const olderFailProbe: UpstreamHealthState = {
      ...failProbe,
      failedAtMs: 3000,
      lastCheckedAtMs: 3000,
    };
    const preservedCooldown = mergeProbeResult(newerFailed, olderFailProbe, 2900, 1);
    expect(preservedCooldown.failedAtMs).toBe(5000);

    const after1 = mergeProbeResult(healthy, failProbe, 1900, 2);
    expect(after1.ok).toBe(true);
    expect(after1.consecutiveProbeFailures).toBe(1);
    const after2 = mergeProbeResult(after1, failProbe, 2900, 2);
    expect(after2.ok).toBe(false);
    expect(after2.consecutiveProbeFailures).toBe(2);
  });

  test("parseUpstreams supports IPv4, hostnames, bracketed IPv6, and rejects URL injection metacharacters", () => {
    const fallback: UpstreamTarget[] = [{ host: "127.0.0.1", port: 9000, label: "127.0.0.1:9000" }];
    const parsed = parseUpstreams("127.0.0.1:8080, [::1]:9080, worker-1.internal:443, evil@host:80, bad/path:80", fallback);
    expect(parsed).toEqual([
      { host: "127.0.0.1", port: 8080, label: "127.0.0.1:8080" },
      { host: "::1", port: 9080, label: "[::1]:9080" },
      { host: "worker-1.internal", port: 443, label: "worker-1.internal:443" },
    ]);
  });

  test("End-to-end HTTP/2 data plane: proxy catches hung primary TCP worker and routes real HTTP/2 requests to healthy standby", async () => {
    const healthyH2 = http2.createServer((req, res) => {
      if (req.url === "/_healthz") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true, host: "standby-h2" }));
        return;
      }
      if (req.url === "/echo") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ servedBy: "standby-h2", ok: true }));
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise<void>((r) => healthyH2.listen(0, "127.0.0.1", () => r()));
    const healthyPort = (healthyH2.address() as { port: number }).port;

    const hungSockets: Socket[] = [];
    const hungTcp = createTcpServer((sock) => {
      hungSockets.push(sock);
    });
    await new Promise<void>((r) => hungTcp.listen(0, "127.0.0.1", () => r()));
    const hungPort = (hungTcp.address() as { port: number }).port;

    try {
      const okProbe = await probeUpstreamHttp2Health(
        { host: "127.0.0.1", port: healthyPort, label: "healthy-h2" },
        1_000,
      );
      expect(okProbe.ok).toBe(true);
      expect(okProbe.workerHost).toBe("standby-h2");

      const hungProbe = await probeUpstreamHttp2Health(
        { host: "127.0.0.1", port: hungPort, label: "hung-tcp" },
        250,
      );
      expect(hungProbe.ok).toBe(false);
      expect(hungProbe.lastError).toContain("timeout");

      const proxy = await startMeshProxy({
        listenHost: "127.0.0.1",
        listenPort: 0,
        healthPort: 0,
        probeMode: "http2_healthz",
        connectTimeoutMs: 300,
        upstreams: [
          { host: "127.0.0.1", port: hungPort, label: "hung-primary" },
          { host: "127.0.0.1", port: healthyPort, label: "healthy-standby" },
        ],
      });
      try {
        const states = await proxy.probeNow();
        expect(states.find((s) => s.label === "hung-primary")?.ok).toBe(false);
        expect(states.find((s) => s.label === "healthy-standby")?.ok).toBe(true);

        // Send a REAL HTTP/2 (h2c) request through proxy.listenPort -> must bypass hung primary and hit standby-h2!
        const h2Body = await new Promise<{ servedBy: string; ok: boolean }>((resolve, reject) => {
          const client = http2.connect(`http://127.0.0.1:${proxy.listenPort}`);
          client.once("error", reject);
          const stream = client.request({ ":method": "GET", ":path": "/echo" });
          const chunks: Buffer[] = [];
          stream.on("data", (c: Buffer) => chunks.push(c));
          stream.once("error", (e) => {
            client.close();
            reject(e);
          });
          stream.once("end", () => {
            client.close();
            resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
          });
          stream.end();
        });
        expect(h2Body).toEqual({ servedBy: "standby-h2", ok: true });
        expect(proxy.getStats().activeUpstream).toBe("healthy-standby");

        // Health server responds 200 on /health and 404 on unknown routes
        const healthResp = await fetch(`http://127.0.0.1:${proxy.healthPort}/health`);
        expect(healthResp.status).toBe(200);
        const body = (await healthResp.json()) as { ok: boolean; reachableUpstreams: string[] };
        expect(body.ok).toBe(true);
        expect(body.reachableUpstreams).toEqual(["healthy-standby"]);

        const unknownResp = await fetch(`http://127.0.0.1:${proxy.healthPort}/secret-path`);
        expect(unknownResp.status).toBe(404);
      } finally {
        await proxy.close();
      }
    } finally {
      for (const s of hungSockets) s.destroy();
      await new Promise<void>((r) => hungTcp.close(() => r()));
      await new Promise<void>((r) => healthyH2.close(() => r()));
    }
  });

  test("L4 Mesh Proxy enforces maxActiveConnections backpressure and closes cleanly with open keep-alive sockets", async () => {
    const serverSockets: Socket[] = [];
    const echoSrv = createTcpServer((sock) => {
      serverSockets.push(sock);
      sock.on("data", (d) => sock.write(d));
    });
    await new Promise<void>((r) => echoSrv.listen(0, "127.0.0.1", () => r()));
    const echoPort = (echoSrv.address() as { port: number }).port;

    const proxy = await startMeshProxy({
      listenHost: "127.0.0.1",
      listenPort: 0,
      probeMode: "tcp",
      connectTimeoutMs: 300,
      maxActiveConnections: 2,
      upstreams: [{ host: "127.0.0.1", port: echoPort, label: "echo" }],
    });

    const clients: Socket[] = [];
    try {
      for (let i = 0; i < 2; i++) {
        const c = tcpConnect({ host: "127.0.0.1", port: proxy.listenPort });
        clients.push(c);
        await new Promise<void>((resolve, reject) => {
          c.once("error", reject);
          c.once("data", () => resolve());
          c.write(`PING_${i}`);
        });
      }

      const rejected = await new Promise<boolean>((resolve) => {
        const c3 = tcpConnect({ host: "127.0.0.1", port: proxy.listenPort });
        clients.push(c3);
        c3.once("close", () => resolve(true));
        c3.once("error", () => resolve(true));
        setTimeout(() => resolve(false), 400);
      });
      expect(rejected).toBe(true);
      expect(proxy.getStats().rejectedConnections).toBeGreaterThanOrEqual(1);
      expect(proxy.getStats().peakActiveSockets).toBeGreaterThanOrEqual(4);

      const t0 = Date.now();
      await proxy.close();
      expect(Date.now() - t0).toBeLessThan(500);
    } finally {
      for (const c of clients) c.destroy();
      for (const s of serverSockets) s.destroy();
      await new Promise<void>((r) => echoSrv.close(() => r()));
    }
  });

  test("PBT: ClusterFailoverClient fails over read-only GETs across all faults, fails closed immediately on ambiguous mutating POSTs (502/503/504/timeout), and protects idempotency-key", async () => {
    const endpoints = ["http://node-a:8080", "http://node-b:8080", "http://node-c:8080"];
    type NodeFault = "ok" | "econnrefused" | "http_502" | "http_503" | "http_504" | "timeout";

    expect(isDefinitePreAcceptFailure(null, 502)).toBe(false);
    expect(isDefinitePreAcceptFailure(null, 503)).toBe(false);
    expect(isDefinitePreAcceptFailure(null, 503, { treat503AsPreAccept: true })).toBe(true);
    expect(isDefinitePreAcceptFailure(null, 504)).toBe(false);

    await fc.assert(
      fc.asyncProperty(
        fc.tuple(
          fc.constantFrom<NodeFault>("ok", "econnrefused", "http_502", "http_503", "http_504", "timeout"),
          fc.constantFrom<NodeFault>("ok", "econnrefused", "http_502", "http_503", "http_504", "timeout"),
          fc.constantFrom<NodeFault>("ok", "econnrefused", "http_502", "http_503", "http_504", "timeout"),
        ),
        fc.stringMatching(/^[a-z0-9:_-]{6,24}$/),
        async (faults, idemKey) => {
          const makeFetch = (hits: string[], seenHeaders: string[]) => async (url: string, init?: RequestInit) => {
            hits.push(url);
            const idx = endpoints.findIndex((ep) => url.startsWith(ep));
            const headers = init?.headers as Record<string, string> | undefined;
            if (headers?.["idempotency-key"]) seenHeaders.push(headers["idempotency-key"]);
            const f = faults[idx]!;
            if (f === "econnrefused") throw new Error("ECONNREFUSED");
            if (f === "timeout") throw new Error("timeout_500ms");
            if (f === "http_502") return new Response("Bad Gateway", { status: 502 });
            if (f === "http_503") return new Response("Unavailable", { status: 503 });
            if (f === "http_504") return new Response("Gateway Timeout", { status: 504 });
            return new Response(JSON.stringify({ id: `inv_${idx}` }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          };

          // 1. Mutating POST: fails over ONLY past definite pre-accept failures (ECONNREFUSED),
          // and stops immediately (never re-POSTing to later nodes) on the first ambiguous 502/503/504/timeout!
          const postHits: string[] = [];
          const seenHeaders: string[] = [];
          const postClient = new ClusterFailoverClient({
            endpoints,
            perEndpointTimeoutMs: 500,
            fetchImpl: makeFetch(postHits, seenHeaders),
          });
          const firstNonPreAccept = faults.findIndex((f) => f !== "econnrefused");
          if (firstNonPreAccept >= 0 && faults[firstNonPreAccept] === "ok") {
            const res = await postClient.postIdempotent<{ id: string }>({
              path: "/effects/submit",
              payload: { ok: true },
              idempotencyKey: idemKey,
              // Attempt to spoof idempotency-key in custom headers MUST be ignored
              headers: { "Idempotency-Key": "spoofed", "x-trace": "1" },
            });
            expect(res.endpointUsed).toBe(endpoints[firstNonPreAccept]!);
            expect(res.data.id).toBe(`inv_${firstNonPreAccept}`);
            expect(postHits.length).toBe(firstNonPreAccept + 1);
            expect(seenHeaders.every((h) => h === idemKey)).toBe(true);
          } else {
            let caught: unknown;
            try {
              await postClient.postIdempotent({
                path: "/effects/submit",
                payload: { ok: true },
                idempotencyKey: idemKey,
              });
            } catch (e) {
              caught = e;
            }
            expect(caught).toBeInstanceOf(ClusterSubmitError);
            if (firstNonPreAccept >= 0) {
              // Stopped at the exact first ambiguous node — NEVER re-POSTed to remaining endpoints!
              expect(postHits.length).toBe(firstNonPreAccept + 1);
              expect((caught as ClusterSubmitError).definitePreAcceptFailure).toBe(false);
            } else {
              // All 3 endpoints were ECONNREFUSED -> tried all 3 and confirmed definitePreAcceptFailure === true
              expect(postHits.length).toBe(3);
              expect((caught as ClusterSubmitError).definitePreAcceptFailure).toBe(true);
            }
          }

          // 2. Read-only GET: safely fails over past every fault until the first `ok` node
          const getHits: string[] = [];
          const getClient = new ClusterFailoverClient({
            endpoints,
            perEndpointTimeoutMs: 500,
            fetchImpl: makeFetch(getHits, []),
          });
          const firstOk = faults.indexOf("ok");
          if (firstOk >= 0) {
            const res = await getClient.getJson<{ id: string }>("/effects/status");
            expect(res.endpointUsed).toBe(endpoints[firstOk]!);
            expect(res.data.id).toBe(`inv_${firstOk}`);
          } else {
            let caughtGet: unknown;
            try {
              await getClient.getJson("/effects/status");
            } catch (e) {
              caughtGet = e;
            }
            expect(caughtGet).toBeInstanceOf(ClusterSubmitError);
            expect(getHits.length).toBe(3);
          }
        },
      ),
      { numRuns: 90 },
    );

    // Explicit opt-in treat503AsPreAccept: true allows failing over past 503 on node-a to node-b
    const optIn503Hits: string[] = [];
    const optIn503Client = new ClusterFailoverClient({
      endpoints: ["http://node-a:8080", "http://node-b:8080"],
      treat503AsPreAccept: true,
      fetchImpl: async (url) => {
        optIn503Hits.push(url);
        return new Response("Service Unavailable", { status: 503 });
      },
    });
    let caughtOptIn503: unknown;
    try {
      await optIn503Client.postIdempotent({ path: "/submit", payload: {}, idempotencyKey: "k-503-optin" });
    } catch (e) {
      caughtOptIn503 = e;
    }
    expect(caughtOptIn503).toBeInstanceOf(ClusterSubmitError);
    expect((caughtOptIn503 as ClusterSubmitError).definitePreAcceptFailure).toBe(true);
    expect(optIn503Hits).toEqual(["http://node-a:8080/submit", "http://node-b:8080/submit"]);

    // Default behavior (treat503AsPreAccept=false): 502, 503, 504, and timeout on node-a NEVER re-POST to node-b
    for (const status of [502, 503, 504] as const) {
      const hits: string[] = [];
      const failClosedClient = new ClusterFailoverClient({
        endpoints: ["http://node-a:8080", "http://node-b:8080"],
        fetchImpl: async (url) => {
          hits.push(url);
          if (url.includes("node-a")) return new Response(`HTTP ${status}`, { status });
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        },
      });
      let caught: unknown;
      try {
        await failClosedClient.postIdempotent({ path: "/submit", payload: {}, idempotencyKey: `k-${status}` });
      } catch (e) {
        caught = e;
      }
      expect(caught).toBeInstanceOf(ClusterSubmitError);
      expect((caught as ClusterSubmitError).definitePreAcceptFailure).toBe(false);
      expect(hits).toEqual(["http://node-a:8080/submit"]);
    }

    // Ambiguous 502 on node-a followed by deterministic 400 on node-b (for read-only GET) MUST preserve definitePreAcceptFailure === false
    const ambig502Then400 = new ClusterFailoverClient({
      endpoints: ["http://node-a:8080", "http://node-b:8080"],
      fetchImpl: async (url) => {
        if (url.includes("node-a")) return new Response("Bad Gateway", { status: 502 });
        return new Response("Bad Request", { status: 400 });
      },
    });
    let caught502: unknown;
    try {
      await ambig502Then400.getJson("/status");
    } catch (e) {
      caught502 = e;
    }
    expect(caught502).toBeInstanceOf(ClusterSubmitError);
    expect((caught502 as ClusterSubmitError).definitePreAcceptFailure).toBe(false);

    // Path authority smuggling rejected fail-closed
    await expect(
      ambig502Then400.getJson("@evil.example/steal"),
    ).rejects.toThrow("Invalid cluster request path");

    // Stalled response body aborts within timeout and fails over to node-b
    const slowBodyClient = new ClusterFailoverClient({
      endpoints: ["http://node-a:8080", "http://node-b:8080"],
      perEndpointTimeoutMs: 220,
      fetchImpl: async (url) => {
        if (url.includes("node-a")) {
          const stalledStream = new ReadableStream({
            start() {
              // Never enqueues or closes -> must abort via timeout!
            },
          });
          return new Response(stalledStream, { status: 200 });
        }
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      },
    });
    const recovered = await slowBodyClient.getJson<{ ok: boolean }>("/status");
    expect(recovered.endpointUsed).toBe("http://node-b:8080");
    expect(recovered.data.ok).toBe(true);

    // Mutating POST that received 200 OK on node-a with a corrupted/stalled body MUST fail closed
    // (definitePreAcceptFailure: false) instead of blindly re-POSTing to node-b!
    let nodeBCalled = false;
    const postAfter200BodyFail = new ClusterFailoverClient({
      endpoints: ["http://node-a:8080", "http://node-b:8080"],
      fetchImpl: async (url) => {
        if (url.includes("node-b")) nodeBCalled = true;
        return new Response("{invalid-json", { status: 200 });
      },
    });
    let postCaught: unknown;
    try {
      await postAfter200BodyFail.postIdempotent({ path: "/submit", payload: { x: 1 }, idempotencyKey: "k-post" });
    } catch (e) {
      postCaught = e;
    }
    expect(postCaught).toBeInstanceOf(ClusterSubmitError);
    expect((postCaught as ClusterSubmitError).definitePreAcceptFailure).toBe(false);
    expect(nodeBCalled).toBe(false);

    // Endpoint URL validation rejects malformed, non-HTTP, credential-bearing, or query/fragment URLs fail-closed
    for (const badEndpoint of [
      "not-a-url",
      "ftp://node-a:8080",
      "javascript:alert(1)",
      "http://user:pass@node-a:8080",
      "https://node-a:8080?x=1",
      "https://node-a:8080#frag",
    ]) {
      expect(() => new ClusterFailoverClient({ endpoints: [badEndpoint] })).toThrow("Invalid cluster endpoint URL");
    }

    // Redirects are forbidden fail-closed (`redirect: "error"`) and blank idempotencyKey is rejected
    let capturedRedirect: RequestRedirect | undefined;
    let capturedProbeRedirect: RequestRedirect | undefined;
    const redirectGuardClient = new ClusterFailoverClient({
      endpoints: ["http://node-a:8080"],
      fetchImpl: async (_url, init) => {
        if ((init?.method ?? "GET") === "POST") {
          capturedRedirect = init?.redirect;
        } else {
          capturedProbeRedirect = init?.redirect;
        }
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      },
    });
    await expect(
      redirectGuardClient.postIdempotent({ path: "/submit", payload: { x: 1 }, idempotencyKey: "   " }),
    ).rejects.toThrow("postIdempotent requires a non-empty idempotencyKey");
    for (const badPath of ["/\\evil", "/a/../b", "/.."]) {
      await expect(redirectGuardClient.getJson(badPath)).rejects.toThrow("Invalid cluster request path");
    }
    await redirectGuardClient.postIdempotent({ path: "/submit", payload: { x: 1 }, idempotencyKey: "k-valid" });
    await redirectGuardClient.probeNodes("/health");
    expect(capturedRedirect).toBe("error");
    expect(capturedProbeRedirect).toBe("error");

    // Invalid maxResponseBytes fails closed with RangeError
    for (const badMax of [0, -1, 512, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(
        () => new ClusterFailoverClient({ endpoints: ["http://node-a:8080"], maxResponseBytes: badMax }),
      ).toThrow(RangeError);
    }

    // Malformed DNS labels, invalid IPv4/numeric hosts, and invalid IPv6 literals are rejected fail-closed
    expect(
      parseUpstreams(
        ".evil:80,evil.:80,a..b:80,-bad.com:80,bad-.com:80,999.999.999.999:80,1.2.3:80,123:80,[:::]:80,[1:2:3:4:5:6:7:8:9]:80",
        [],
      ),
    ).toEqual([]);
    expect(parseUpstreams("127.0.0.1:8080,[::1]:8080", [])).toEqual([
      { host: "127.0.0.1", port: 8080, label: "127.0.0.1:8080" },
      { host: "::1", port: 8080, label: "[::1]:8080" },
    ]);

    // 408/409/412/423/429/499 are ambiguous (NOT definitePreAcceptFailure) both in helper AND end-to-end in ClusterFailoverClient
    for (const ambiguous4xx of [408, 409, 412, 423, 429, 499]) {
      expect(isDefinitePreAcceptFailure(null, ambiguous4xx)).toBe(false);
      let postCalls = 0;
      const postClient = new ClusterFailoverClient({
        endpoints: ["http://node-a:8080", "http://node-b:8080"],
        fetchImpl: async () => {
          postCalls++;
          return new Response(JSON.stringify({ detail: "conflict_or_limit" }), { status: ambiguous4xx });
        },
      });
      let postErr: unknown;
      try {
        await postClient.postIdempotent({
          path: "/submit",
          payload: { status: ambiguous4xx },
          idempotencyKey: `idem-${ambiguous4xx}`,
        });
      } catch (e) {
        postErr = e;
      }
      expect(postErr).toBeInstanceOf(ClusterSubmitError);
      expect((postErr as ClusterSubmitError).definitePreAcceptFailure).toBe(false);
      // Fail closed immediately on node-a without re-POSTing to node-b
      expect(postCalls).toBe(1);

      let getCalls = 0;
      const getClient = new ClusterFailoverClient({
        endpoints: ["http://node-a:8080", "http://node-b:8080"],
        fetchImpl: async () => {
          getCalls++;
          return new Response("ambiguous", { status: ambiguous4xx });
        },
      });
      let getErr: unknown;
      try {
        await getClient.getJson("/status");
      } catch (e) {
        getErr = e;
      }
      expect(getErr).toBeInstanceOf(ClusterSubmitError);
      expect((getErr as ClusterSubmitError).definitePreAcceptFailure).toBe(false);
      expect(getCalls).toBe(2);
    }
    expect(isDefinitePreAcceptFailure(null, 400)).toBe(true);
    expect(isDefinitePreAcceptFailure(null, 422)).toBe(true);

    expect(orderEndpointsForAttempt(endpoints, "round_robin", 1)).toEqual([
      "http://node-b:8080",
      "http://node-c:8080",
      "http://node-a:8080",
    ]);
  });
});
