/**
 * Multi-node failover HTTP client with strict `definitePreAcceptFailure` classification.
 *
 * Designed for replicated workflow/quorum clusters where a caller must know whether a failed
 * submission was *definitely* rejected before acceptance (safe to fall back locally) versus
 * *ambiguous* (timeout / TCP reset / HTTP 502 or 504 mid-flight — a cluster node may have
 * already accepted the request, so callers must NOT execute an uncoordinated fallback).
 */

export type EndpointRoutingStrategy = "primary_first" | "round_robin";

export class ClusterSubmitError extends Error {
  readonly definitePreAcceptFailure: boolean;
  readonly endpointErrors: readonly string[];

  constructor(
    message: string,
    opts: { definitePreAcceptFailure: boolean; endpointErrors: readonly string[] },
  ) {
    super(message);
    this.name = "ClusterSubmitError";
    this.definitePreAcceptFailure = opts.definitePreAcceptFailure;
    this.endpointErrors = opts.endpointErrors;
  }
}

function clampTimeoutMs(raw: number | undefined, fallback: number): number {
  const val = raw ?? fallback;
  if (!Number.isFinite(val)) return fallback;
  return Math.max(200, Math.min(30_000, Math.floor(val)));
}

function validateRelativePath(path: string): string {
  if (
    typeof path !== "string" ||
    !path.startsWith("/") ||
    path.startsWith("//") ||
    path.includes("\\") ||
    path.split(/[/?#]/).includes("..")
  ) {
    throw new Error(
      `Invalid cluster request path "${path}": must start with a single "/" and contain no "\\" or ".." segments`,
    );
  }
  return path;
}

export interface PreAcceptClassificationOptions {
  /**
   * When `true`, classifies HTTP `503 Service Unavailable` as a definite pre-accept rejection.
   * Defaults to `false` (fail-closed), because an L7 proxy or overloaded upstream can return `503`
   * after forwarding or accepting a mutating request.
   */
  readonly treat503AsPreAccept?: boolean;
}

/**
 * Classifies whether a transport error or HTTP status proves the request was rejected
 * strictly BEFORE the cluster could accept/commit it.
 *
 * Notably:
 * - HTTP `502 Bad Gateway`, `504 Gateway Timeout`, and by default `503 Service Unavailable`
 *   are strictly AMBIGUOUS (`false`), because an upstream node or proxy may have committed
 *   the mutation before dropping/failing the response. Pass `{ treat503AsPreAccept: true }`
 *   only when your ingress guarantees `503` is never emitted post-accept.
 * - HTTP `408 Request Timeout`, `409 Conflict`, `412 Precondition Failed`, `423 Locked`,
 *   `429 Too Many Requests`, and `499 Client Closed Request` (Nginx) are treated as AMBIGUOUS (`false`)
 *   because the upstream may already have accepted or committed the mutation.
 * - Other `4xx` responses (e.g. `400`, `401`, `403`, `404`, `422`) are pre-accept rejections (`true`).
 * - Pre-connect socket errors (`ECONNREFUSED`, `ENOTFOUND`, `EHOSTUNREACH`, etc.) are pre-accept (`true`).
 */
export function isDefinitePreAcceptFailure(
  err: unknown,
  statusCode?: number,
  opts?: PreAcceptClassificationOptions,
): boolean {
  if (typeof statusCode === "number") {
    if (statusCode === 503) return opts?.treat503AsPreAccept === true;
    if (
      statusCode >= 400 &&
      statusCode < 500 &&
      statusCode !== 408 &&
      statusCode !== 409 &&
      statusCode !== 412 &&
      statusCode !== 423 &&
      statusCode !== 429 &&
      statusCode !== 499
    ) {
      return true;
    }
    return false;
  }
  const errObj = err as { code?: string; name?: string; message?: string; cause?: { code?: string } } | null;
  const code = String(errObj?.code ?? errObj?.cause?.code ?? "").toUpperCase();
  if (
    code === "ECONNREFUSED" ||
    code === "ENOTFOUND" ||
    code === "EAI_AGAIN" ||
    code === "EHOSTUNREACH" ||
    code === "ENETUNREACH" ||
    code === "EHOSTDOWN" ||
    code === "CONNECTIONREFUSED"
  ) {
    return true;
  }
  const msg = String(errObj?.message ?? err ?? "");
  if (
    /\b(ECONNREFUSED|ENOTFOUND|EAI_AGAIN|EHOSTUNREACH|ENETUNREACH|ConnectionRefused|Unable to connect)\b/i.test(
      msg,
    )
  ) {
    return true;
  }
  return false;
}

export function orderEndpointsForAttempt(
  endpoints: readonly string[],
  strategy: EndpointRoutingStrategy,
  cursor: number,
): string[] {
  if (endpoints.length <= 1 || strategy === "primary_first") {
    return [...endpoints];
  }
  const start = ((Math.trunc(cursor) % endpoints.length) + endpoints.length) % endpoints.length;
  return [...endpoints.slice(start), ...endpoints.slice(0, start)];
}

export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export interface ClusterFailoverClientOptions {
  readonly endpoints: readonly string[];
  readonly perEndpointTimeoutMs?: number;
  readonly maxResponseBytes?: number;
  readonly routingStrategy?: EndpointRoutingStrategy;
  /** Opt in to classifying HTTP `503` as definite pre-accept (default: `false`, fail-closed). */
  readonly treat503AsPreAccept?: boolean;
  readonly fetchImpl?: FetchLike;
}

export interface NodeHealthProbe {
  readonly endpoint: string;
  readonly ok: boolean;
  readonly statusCode: number | null;
  readonly latencyMs: number;
  readonly error: string | null;
}

async function readBoundedText(resp: Response, maxBytes: number, signal: AbortSignal): Promise<string> {
  if (!resp.body) {
    const text = await resp.text();
    if (Buffer.byteLength(text, "utf8") > maxBytes) {
      throw new Error(`response_body_exceeded_${maxBytes}_bytes`);
    }
    return text;
  }
  const reader = resp.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  const onAbort = () => {
    void reader.cancel(signal.reason).catch(() => {});
  };
  if (signal.aborted) {
    await reader.cancel(signal.reason).catch(() => {});
    throw signal.reason instanceof Error ? signal.reason : new Error("request_aborted");
  }
  signal.addEventListener("abort", onAbort, { once: true });
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        totalBytes += value.byteLength;
        if (totalBytes > maxBytes) {
          await reader.cancel("response_too_large").catch(() => {});
          throw new Error(`response_body_exceeded_${maxBytes}_bytes`);
        }
        chunks.push(value);
      }
    }
    if (signal.aborted) {
      throw signal.reason instanceof Error ? signal.reason : new Error("request_aborted");
    }
    return Buffer.concat(chunks.map((c) => Buffer.from(c))).toString("utf8");
  } finally {
    signal.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }
}

function trimTrailingSlashes(input: string): string {
  let end = input.length;
  while (end > 0 && input.charCodeAt(end - 1) === 47 /* '/' */) {
    end -= 1;
  }
  return end === input.length ? input : input.slice(0, end);
}

function validateHttpEndpoint(raw: string): string {
  if (typeof raw !== "string") {
    throw new Error("Invalid cluster endpoint URL: expected string");
  }
  const trimmed = trimTrailingSlashes(raw.trim());
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new Error(`Invalid cluster endpoint URL: "${raw.slice(0, 80)}"`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error(
      `Invalid cluster endpoint URL scheme (expected http:// or https://): "${raw.slice(0, 80)}"`,
    );
  }
  if (!parsed.hostname) {
    throw new Error(`Invalid cluster endpoint URL (missing hostname): "${raw.slice(0, 80)}"`);
  }
  if (parsed.username || parsed.password) {
    throw new Error("Invalid cluster endpoint URL: embedded credentials are not permitted");
  }
  if (parsed.search || parsed.hash) {
    throw new Error(`Invalid cluster endpoint URL (query/fragment not allowed): "${raw.slice(0, 80)}"`);
  }
  return trimmed;
}

export class ClusterFailoverClient {
  readonly endpoints: readonly string[];
  readonly routingStrategy: EndpointRoutingStrategy;
  private readonly perEndpointTimeoutMs: number;
  private readonly maxResponseBytes: number;
  private readonly treat503AsPreAccept: boolean;
  private readonly fetchImpl: FetchLike;
  private rrCursor = 0;

  constructor(opts: ClusterFailoverClientOptions) {
    this.endpoints = opts.endpoints.map((u) => validateHttpEndpoint(u));
    this.routingStrategy = opts.routingStrategy ?? "primary_first";
    this.perEndpointTimeoutMs = clampTimeoutMs(opts.perEndpointTimeoutMs, 5_000);
    const rawMaxBytes = opts.maxResponseBytes ?? 1_048_576;
    if (!Number.isFinite(rawMaxBytes) || rawMaxBytes < 1024) {
      throw new RangeError(
        `ClusterFailoverClient maxResponseBytes must be a finite number >= 1024 (got ${opts.maxResponseBytes})`,
      );
    }
    this.maxResponseBytes = Math.floor(rawMaxBytes);
    this.treat503AsPreAccept = opts.treat503AsPreAccept === true;
    this.fetchImpl = opts.fetchImpl ?? ((url, init) => fetch(url, init));
  }

  /**
   * Sends a JSON POST with mandatory `idempotency-key` header across cluster nodes.
   * Caller-supplied headers cannot override `idempotency-key` or `content-type`.
   */
  async postIdempotent<TRes = unknown>(input: {
    path: string;
    payload: unknown;
    idempotencyKey: string;
    headers?: Record<string, string>;
    timeoutMs?: number;
  }): Promise<{ data: TRes; endpointUsed: string }> {
    const trimmedKey = typeof input.idempotencyKey === "string" ? input.idempotencyKey.trim() : "";
    if (!trimmedKey) {
      throw new RangeError("postIdempotent requires a non-empty idempotencyKey");
    }
    const safeHeaders: Record<string, string> = {};
    for (const [k, v] of Object.entries(input.headers ?? {})) {
      const lower = k.toLowerCase();
      if (lower === "idempotency-key" || lower === "content-type") continue;
      safeHeaders[k] = v;
    }
    safeHeaders["content-type"] = "application/json";
    safeHeaders["idempotency-key"] = trimmedKey;

    return this.requestWithFailover<TRes>(
      validateRelativePath(input.path),
      {
        method: "POST",
        headers: safeHeaders,
        body: JSON.stringify(input.payload),
      },
      input.timeoutMs,
    );
  }

  async getJson<TRes = unknown>(
    path: string,
    timeoutMs?: number,
  ): Promise<{ data: TRes; endpointUsed: string }> {
    return this.requestWithFailover<TRes>(validateRelativePath(path), { method: "GET" }, timeoutMs);
  }

  /**
   * Probes all configured nodes concurrently on `healthPath` (default `/health`).
   */
  async probeNodes(healthPath = "/health", timeoutMs = 3_000): Promise<NodeHealthProbe[]> {
    const safePath = validateRelativePath(healthPath);
    const safeTimeout = clampTimeoutMs(timeoutMs, 3_000);
    return Promise.all(
      this.endpoints.map(async (endpoint): Promise<NodeHealthProbe> => {
        const started = Date.now();
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(new Error(`timeout_${safeTimeout}ms`)), safeTimeout);
        try {
          const resp = await this.fetchImpl(`${endpoint}${safePath}`, {
            method: "GET",
            redirect: "error",
            signal: controller.signal,
          });
          await resp.body?.cancel().catch(() => {});
          return {
            endpoint,
            ok: resp.ok,
            statusCode: resp.status,
            latencyMs: Date.now() - started,
            error: resp.ok ? null : `HTTP ${resp.status}`,
          };
        } catch (err) {
          return {
            endpoint,
            ok: false,
            statusCode: null,
            latencyMs: Date.now() - started,
            error: err instanceof Error ? err.message.slice(0, 160) : String(err).slice(0, 160),
          };
        } finally {
          clearTimeout(timer);
        }
      }),
    );
  }

  private async requestWithFailover<TRes>(
    path: string,
    init: RequestInit,
    overrideTimeoutMs?: number,
  ): Promise<{ data: TRes; endpointUsed: string }> {
    if (this.endpoints.length === 0) {
      throw new ClusterSubmitError("ClusterFailoverClient has zero configured endpoints", {
        definitePreAcceptFailure: true,
        endpointErrors: ["zero_configured_endpoints"],
      });
    }

    const ordered = orderEndpointsForAttempt(this.endpoints, this.routingStrategy, this.rrCursor++);
    const errors: string[] = [];
    let allDefinitePreAccept = true;
    const timeoutMs = clampTimeoutMs(overrideTimeoutMs, this.perEndpointTimeoutMs);
    const isReadOnlyMethod = (init.method ?? "GET").toUpperCase() === "GET";

    for (const endpoint of ordered) {
      const url = `${endpoint}${path}`;
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(new Error(`timeout_${timeoutMs}ms`)), timeoutMs);
      try {
        // Never follow HTTP 3xx redirects automatically: 301/302/303 silently rewrite POST to GET
        // and cross-origin redirects could leak idempotency-key/auth headers to an unexpected host.
        const resp = await this.fetchImpl(url, {
          ...init,
          redirect: "error",
          signal: controller.signal,
        });
        if (resp.ok) {
          try {
            const text = await readBoundedText(resp, this.maxResponseBytes, controller.signal);
            const data = (text.trim() ? JSON.parse(text) : null) as TRes;
            return { data, endpointUsed: endpoint };
          } catch (bodyErr) {
            allDefinitePreAccept = false;
            const bMsg = bodyErr instanceof Error ? bodyErr.message : String(bodyErr);
            if (!isReadOnlyMethod) {
              // Node already returned HTTP 2xx — fail closed for mutating requests instead of
              // silently re-POSTing to another node after an accepted response body stalled/corrupted.
              throw new ClusterSubmitError(
                `Cluster HTTP ${resp.status} at ${endpoint}${path} succeeded but response body failed: ${bMsg.slice(0, 180)}`,
                {
                  definitePreAcceptFailure: false,
                  endpointErrors: [...errors, `${endpoint}: HTTP ${resp.status} body_error ${bMsg.slice(0, 160)}`],
                },
              );
            }
            errors.push(`${endpoint}: HTTP ${resp.status} body_error ${bMsg.slice(0, 160)}`);
            continue;
          }
        }
        const bodySnippet = (
          await readBoundedText(resp, Math.min(8_192, this.maxResponseBytes), controller.signal).catch(
            () => "",
          )
        ).slice(0, 220);
        const isPreAccept = isDefinitePreAcceptFailure(null, resp.status, {
          treat503AsPreAccept: this.treat503AsPreAccept,
        });
        // Deterministic client 4xx rejection on THIS node (excludes ambiguous 408/409/412/423/429).
        // If an earlier node failed ambiguously (`allDefinitePreAccept === false`),
        // preserve `definitePreAcceptFailure: false` so callers fail closed!
        if (resp.status >= 400 && resp.status < 500 && isPreAccept) {
          throw new ClusterSubmitError(`Cluster HTTP ${resp.status} at ${endpoint}${path}: ${bodySnippet}`, {
            definitePreAcceptFailure: allDefinitePreAccept,
            endpointErrors: [...errors, `${endpoint}: HTTP ${resp.status} ${bodySnippet}`],
          });
        }
        if (!isPreAccept) {
          allDefinitePreAccept = false;
        }
        errors.push(`${endpoint}: HTTP ${resp.status} ${bodySnippet}`);
        if (!isReadOnlyMethod && !isPreAccept) {
          // Ambiguous non-2xx outcome (502/504/500/408/409/412/423/429, or 503 without treat503AsPreAccept):
          // fail closed immediately for mutating requests instead of blindly re-POSTing to another node.
          throw new ClusterSubmitError(
            `Cluster HTTP ${resp.status} at ${endpoint}${path}: ${bodySnippet}`,
            {
              definitePreAcceptFailure: false,
              endpointErrors: [...errors],
            },
          );
        }
      } catch (err) {
        if (err instanceof ClusterSubmitError) {
          throw err;
        }
        const isPreAccept = isDefinitePreAcceptFailure(err);
        if (!isPreAccept) {
          allDefinitePreAccept = false;
        }
        const msg = err instanceof Error ? err.message : String(err);
        errors.push(`${endpoint}: ${msg.slice(0, 180)}`);
        if (!isReadOnlyMethod && !isPreAccept) {
          // Ambiguous transport/timeout failure on a mutating request: fail closed immediately
          // so callers reconcile via readback rather than silently re-POSTing to another node.
          throw new ClusterSubmitError(
            `Ambiguous cluster failure at ${endpoint}${path}: ${msg.slice(0, 180)}`,
            {
              definitePreAcceptFailure: false,
              endpointErrors: [...errors],
            },
          );
        }
      } finally {
        clearTimeout(timer);
      }
    }

    throw new ClusterSubmitError(
      `All ${this.endpoints.length} cluster endpoints failed for ${path}: ${errors.join(" | ")}`,
      {
        definitePreAcceptFailure: allDefinitePreAccept,
        endpointErrors: errors,
      },
    );
  }
}
