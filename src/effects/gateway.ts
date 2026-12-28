import { createHash } from "node:crypto";
import type {
  EffectAdapter,
  EffectAdapterError,
  EffectDeliveryClass,
  EffectExecutionOutcome,
  EffectIntent,
  EffectLedgerRecord,
  EffectLedgerStore,
  EffectWriteResult,
} from "./types.ts";

/**
 * Retryable gateway error — signals the calling orchestrator (durable workflow engine,
 * queue worker, or DST harness) to schedule a retry WITHOUT duplicating an already-landed effect.
 */
export class RetryableEffectError extends Error {
  readonly retryable = true;
  readonly ambiguous: boolean;

  constructor(message: string, opts: { ambiguous?: boolean } = {}) {
    super(message);
    this.name = "RetryableEffectError";
    this.ambiguous = Boolean(opts.ambiguous);
  }
}

const MAX_CANONICAL_DEPTH = 64;
const VALID_CONTENT_SHA256 = /^[0-9a-f]{64}$/i;

export function normalizeContentSha256(contentSha256: string): string {
  if (typeof contentSha256 !== "string" || !VALID_CONTENT_SHA256.test(contentSha256)) {
    throw new Error(
      `Fail-closed: contentSha256 must be a 64-character hex SHA-256 digest, got "${String(contentSha256).slice(0, 80)}"`,
    );
  }
  return contentSha256.toLowerCase();
}

function escapeCanonicalObjectKey(key: string): string {
  // Built-in tags always use single-leading-$ keys (`$date`, `$bigint`, `$map`, etc.).
  // Doubling the leading `$` on any plain-object key starting with `$` is injective
  // and makes plain JSON objects mathematically disjoint from tagged JS built-ins.
  return key.startsWith("$") ? `$${key}` : key;
}

function canonicalJsonInner(value: unknown, seen: WeakSet<object>, depth: number): string {
  if (depth > MAX_CANONICAL_DEPTH) {
    throw new RangeError(`canonicalJson: max nesting depth (${MAX_CANONICAL_DEPTH}) exceeded`);
  }
  if (value === null) return "null";
  if (value === undefined) return '{"$undefined":true}';

  const t = typeof value;
  if (t === "boolean" || t === "string") return JSON.stringify(value);
  if (t === "number") {
    if (Number.isNaN(value)) return '{"$number":"NaN"}';
    if (value === Infinity) return '{"$number":"Infinity"}';
    if (value === -Infinity) return '{"$number":"-Infinity"}';
    return JSON.stringify(value);
  }
  if (t === "bigint") {
    return `{"$bigint":${JSON.stringify((value as bigint).toString())}}`;
  }
  if (t === "function" || t === "symbol") {
    throw new TypeError(`canonicalJson: unsupported value type "${t}"`);
  }

  const obj = value as object;
  if (seen.has(obj)) {
    throw new TypeError("canonicalJson: circular reference detected");
  }
  seen.add(obj);
  try {
    if (obj instanceof Date) {
      const iso = Number.isNaN(obj.getTime()) ? "Invalid Date" : obj.toISOString();
      return `{"$date":${JSON.stringify(iso)}}`;
    }
    if (obj instanceof RegExp) {
      return `{"$flags":${JSON.stringify(obj.flags)},"$regexp":${JSON.stringify(obj.source)}}`;
    }
    if (obj instanceof Uint8Array) {
      return `{"$bytes":${JSON.stringify(Buffer.from(obj).toString("base64"))}}`;
    }
    if (obj instanceof Map) {
      const entries = Array.from(obj.entries())
        .map(([k, v]) => `[${canonicalJsonInner(k, seen, depth + 1)},${canonicalJsonInner(v, seen, depth + 1)}]`)
        .sort();
      return `{"$map":[${entries.join(",")}]}`;
    }
    if (obj instanceof Set) {
      const items = Array.from(obj.values())
        .map((v) => canonicalJsonInner(v, seen, depth + 1))
        .sort();
      return `{"$set":[${items.join(",")}]}`;
    }
    if (Array.isArray(obj)) {
      const items: string[] = [];
      for (let i = 0; i < obj.length; i += 1) {
        items.push(canonicalJsonInner(obj[i], seen, depth + 1));
      }
      return `[${items.join(",")}]`;
    }
    const rec = obj as Record<string, unknown>;
    const entries = Object.keys(rec)
      .filter((k) => rec[k] !== undefined) // Standard JSON semantics: `{ a: undefined }` !== `{ a: null }`
      .map((k) => [escapeCanonicalObjectKey(k), k] as const)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    const parts: string[] = [];
    for (const [escapedKey, origKey] of entries) {
      parts.push(`${JSON.stringify(escapedKey)}:${canonicalJsonInner(rec[origKey], seen, depth + 1)}`);
    }
    return `{${parts.join(",")}}`;
  } finally {
    seen.delete(obj);
  }
}

/**
 * Deterministic canonical JSON serialization with recursive lexicographical key sorting,
 * cycle/depth protection, and lossless tagging of non-plain built-ins (`Date`, `RegExp`,
 * `Map`, `Set`, `Uint8Array`, `bigint`, `NaN`/`±Infinity`).
 */
export function canonicalJson(value: unknown): string {
  return canonicalJsonInner(value, new WeakSet<object>(), 0);
}

export function computeCanonicalContentSha256(payload: unknown): string {
  return createHash("sha256").update(canonicalJson(payload)).digest("hex");
}

/**
 * Collision-free idempotency key derivation.
 * Encodes the exact raw `(scope, channel, entityId, contentSha256)` tuple as JSON before
 * hashing so colons or special delimiters inside any field can NEVER collide across tenants
 * or channels, while retaining a readable prefix for observability.
 */
export function computeEffectIdempotencyKey<TChannel extends string = string>(input: {
  scope: string;
  channel: TChannel;
  entityId: string;
  contentSha256: string;
}): string {
  const canonicalSha = normalizeContentSha256(input.contentSha256);
  const digest = createHash("sha256")
    .update(JSON.stringify([input.scope, input.channel, input.entityId, canonicalSha]))
    .digest("hex")
    .slice(0, 32);
  const safeScope = input.scope.replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 24) || "scope";
  const safeChannel = String(input.channel).replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 24) || "ch";
  return `eff:${safeScope}:${safeChannel}:${digest}`;
}

export interface ExternalEffectsGatewayOptions<TChannel extends string = string> {
  ledger: EffectLedgerStore<TChannel>;
  adapters: Partial<Record<TChannel, EffectAdapter<TChannel>>>;
  now?: () => Date;
  /**
   * Execution lease TTL for `in_flight_unknown` attempts (default: `30_000` ms).
   * Prevents concurrent workers from running readback takeover or tripping `at_most_once_strict`
   * into `ambiguous_hold` while another worker's `adapter.execute()` is still actively in flight.
   */
  leaseDurationMs?: number;
  onAmbiguousHold?: (event: {
    idempotencyKey: string;
    intent: EffectIntent<TChannel>;
    error: string;
  }) => Promise<void>;
}

function isActiveInFlightLease(record: EffectLedgerRecord<string>, nowMs: number): boolean {
  if (typeof record.leaseActive === "boolean") return record.leaseActive;
  if (!record.leaseExpiresAtIso) return false;
  const leaseMs = Date.parse(record.leaseExpiresAtIso);
  return Number.isFinite(leaseMs) && nowMs < leaseMs;
}

/**
 * Two-Phase External Effects Gateway (Lease-Guarded + Readback-First + Atomic CAS + At-Most-Once Hold).
 *
 * Guarantees:
 * 1. Every external write is durably persisted as `in_flight_unknown` with an active lease TTL
 *    BEFORE touching the network.
 * 2. While an active attempt holds a live lease (`now < leaseExpiresAtIso`), concurrent workers
 *    back off cleanly (`RetryableEffectError`) instead of racing into duplicate writes or false holds.
 * 3. On ANY retry after lease expiry or released ambiguous failure (SIGKILL / timeout / TCP reset):
 *    - `readback_verified`: MUST run live external readback FIRST.
 *      - Found -> promote to `confirmed` (`confirmed_via_readback`) with ZERO duplicate write.
 *      - Inconclusive (`definitive: false`) -> FAIL CLOSED and throw `RetryableEffectError`.
 *      - Definitively absent (`found: false && definitive: true`) -> authorize single atomic CAS
 *        takeover with exact `expectedAttemptCount`.
 *    - `at_most_once_strict`: NEVER blind-retries after ambiguity -> transitions to `ambiguous_hold`
 *      and guarantees `onAmbiguousHold` delivery (retrying failed notifications without re-writing).
 *    - `idempotent_native`: optionally verifies readback, then re-executes with the exact same
 *      idempotency key via atomic CAS takeover.
 * 4. All attempt completion writes are fenced by `expectedAttemptCount`, and `confirmed` rows are immutable.
 * 5. Mismatched `contentSha256` or `deliveryClass` on an existing key fails closed immediately.
 */
export class ExternalEffectsGateway<TChannel extends string = string> {
  private readonly ledger: EffectLedgerStore<TChannel>;
  private readonly adapters: Partial<Record<TChannel, EffectAdapter<TChannel>>>;
  private readonly nowFn: () => Date;
  private readonly leaseDurationMs: number;
  private readonly onAmbiguousHold?: ExternalEffectsGatewayOptions<TChannel>["onAmbiguousHold"];

  constructor(opts: ExternalEffectsGatewayOptions<TChannel>) {
    this.ledger = opts.ledger;
    this.adapters = opts.adapters;
    this.nowFn = opts.now ?? (() => new Date());
    const rawLease = opts.leaseDurationMs ?? 30_000;
    if (!Number.isFinite(rawLease) || rawLease < 1) {
      throw new RangeError(
        `ExternalEffectsGateway leaseDurationMs must be a finite number >= 1 (got ${opts.leaseDurationMs})`,
      );
    }
    this.leaseDurationMs = Math.floor(rawLease);
    this.onAmbiguousHold = opts.onAmbiguousHold;
  }

  /**
   * Read-only lookup of an existing ledger record for an intent without mutating state.
   * Used by workflows to distinguish an already-in-flight/held effect (which needs immediate
   * readback or escalation) from a brand-new unstarted write.
   */
  async inspectEffect(
    intent: Pick<EffectIntent<TChannel>, "scope" | "entityId" | "channel" | "contentSha256" | "idempotencyKey">,
  ): Promise<EffectLedgerRecord<TChannel> | null> {
    const contentSha256 = normalizeContentSha256(intent.contentSha256);
    const idempotencyKey =
      intent.idempotencyKey?.trim() ||
      computeEffectIdempotencyKey({
        scope: intent.scope,
        channel: intent.channel,
        entityId: intent.entityId,
        contentSha256,
      });
    return this.ledger.get(idempotencyKey);
  }

  /**
   * Reconciles an already-recorded effect (`confirmed`, `failed_terminal`, `ambiguous_hold`, or
   * `in_flight_unknown` via readback / escalation) WITHOUT ever issuing a new external write.
   * Returns `null` if no effect exists yet or if readback proves the effect must be written fresh
   * (e.g. so quiet-hours workflows can reconcile immediately at night while deferring fresh writes).
   */
  async reconcileExisting(
    intent: EffectIntent<TChannel>,
  ): Promise<EffectExecutionOutcome<TChannel> | null> {
    return this.executeInternal(intent, true);
  }

  async execute(intent: EffectIntent<TChannel>): Promise<EffectExecutionOutcome<TChannel>> {
    const outcome = await this.executeInternal(intent, false);
    if (!outcome) {
      throw new Error(`Internal error: executeInternal(reconcileOnly=false) returned null for ${intent.channel}`);
    }
    return outcome;
  }

  private async executeInternal(
    rawIntent: EffectIntent<TChannel>,
    reconcileOnly: boolean,
  ): Promise<EffectExecutionOutcome<TChannel> | null> {
    const adapter = this.adapters[rawIntent.channel];
    if (!adapter) {
      throw new Error(`No external effect adapter registered for channel "${rawIntent.channel}"`);
    }
    const intent: EffectIntent<TChannel> = {
      ...rawIntent,
      contentSha256: normalizeContentSha256(rawIntent.contentSha256),
    };
    if (intent.deliveryClass !== undefined && intent.deliveryClass !== adapter.deliveryClass) {
      throw new Error(
        `Fail-closed: intent deliveryClass "${intent.deliveryClass}" does not match adapter deliveryClass "${adapter.deliveryClass}" for channel "${intent.channel}"`,
      );
    }
    const deliveryClass: EffectDeliveryClass = adapter.deliveryClass;
    const idempotencyKey =
      intent.idempotencyKey?.trim() ||
      computeEffectIdempotencyKey({
        scope: intent.scope,
        channel: intent.channel,
        entityId: intent.entityId,
        contentSha256: intent.contentSha256,
      });
    const checkNowDate = this.nowFn();
    const checkNowMs = checkNowDate.getTime();
    const checkNowIso = checkNowDate.toISOString();
    let allowInFlightTakeover = false;
    let expectedAttemptCount: number | undefined;

    const existing = await this.ledger.get(idempotencyKey);
    if (existing) {
      if (
        existing.scope !== intent.scope ||
        existing.entityId !== intent.entityId ||
        existing.channel !== intent.channel
      ) {
        throw new Error(
          `Fail-closed: idempotency key "${idempotencyKey}" already bound to (${existing.scope}, ${existing.channel}, ${existing.entityId}), refusing mismatched (${intent.scope}, ${intent.channel}, ${intent.entityId})`,
        );
      }
      if (existing.contentSha256 !== intent.contentSha256) {
        throw new Error(
          `Fail-closed: idempotency key "${idempotencyKey}" already bound to contentSha256=${existing.contentSha256}, refusing mismatched=${intent.contentSha256}`,
        );
      }
      if (existing.deliveryClass !== deliveryClass) {
        throw new Error(
          `Fail-closed: idempotency key "${idempotencyKey}" already bound to deliveryClass=${existing.deliveryClass}, refusing mismatched=${deliveryClass}`,
        );
      }

      if (existing.status === "confirmed") {
        return {
          outcome: "confirmed_cached",
          idempotencyKey,
          channel: intent.channel,
          deliveryClass,
          alreadyExecuted: true,
          requiresRepair: false,
          externalId: existing.externalId,
          externalUrl: existing.externalUrl,
          error: null,
          attemptCount: existing.attemptCount,
          meta: existing.meta,
        };
      }

      if (existing.status === "failed_terminal") {
        return {
          outcome: "failed_terminal",
          idempotencyKey,
          channel: intent.channel,
          deliveryClass,
          alreadyExecuted: false,
          requiresRepair: true,
          externalId: existing.externalId,
          externalUrl: existing.externalUrl,
          error: existing.lastError ?? "terminal_failure",
          attemptCount: existing.attemptCount,
        };
      }

      if (existing.status === "ambiguous_hold") {
        // If adapter supports readback and definitively proves the effect landed, heal cleanly.
        if (adapter.readback) {
          const rb = await this.safeReadback(adapter, intent, existing, checkNowIso);
          if (rb.found && rb.definitive) {
            const postRbIso = this.nowFn().toISOString();
            const confirmed = await this.ledger.markConfirmed({
              idempotencyKey,
              externalId: rb.externalId ?? null,
              externalUrl: rb.externalUrl ?? null,
              nowIso: postRbIso,
              readbackVerified: true,
              meta: {
                ...(rb.meta ?? {}),
                healed_from_ambiguous_hold: true,
                readback_detail: rb.detail ?? null,
              },
            });
            if (confirmed.status !== "confirmed") {
              throw new RetryableEffectError(
                `Concurrent state transition while confirming readback on ${intent.channel} (${idempotencyKey}, status=${confirmed.status})`,
                { ambiguous: true },
              );
            }
            return {
              outcome: "confirmed_via_readback",
              idempotencyKey,
              channel: intent.channel,
              deliveryClass,
              alreadyExecuted: true,
              requiresRepair: false,
              externalId: confirmed.externalId,
              externalUrl: confirmed.externalUrl,
              error: null,
              attemptCount: confirmed.attemptCount,
              meta: confirmed.meta,
            };
          }
        }
        const holdErr = existing.lastError ?? "ambiguous_in_flight_hold";
        await this.ensureHoldNotified(existing, intent, holdErr, this.nowFn().toISOString());
        return {
          outcome: "ambiguous_hold",
          idempotencyKey,
          channel: intent.channel,
          deliveryClass,
          alreadyExecuted: false,
          requiresRepair: true,
          externalId: existing.externalId,
          externalUrl: existing.externalUrl,
          error: holdErr,
          attemptCount: existing.attemptCount,
        };
      }

      if (existing.status === "in_flight_unknown") {
        // Active lease guard: another worker is STILL actively executing this attempt.
        // Back off cleanly instead of racing into a duplicate write or false ambiguous_hold!
        if (isActiveInFlightLease(existing, checkNowMs)) {
          throw new RetryableEffectError(
            `Active in-flight lease held until ${existing.leaseExpiresAtIso} for ${intent.channel} (${idempotencyKey}, attempt=${existing.attemptCount})`,
            { ambiguous: true },
          );
        }

        // Lease expired or released: resolve remote state before any retry.
        if (deliveryClass === "at_most_once_strict") {
          if (adapter.readback) {
            const rb = await this.safeReadback(adapter, intent, existing, checkNowIso);
            if (rb.found && rb.definitive) {
              const postRbIso = this.nowFn().toISOString();
              const confirmed = await this.ledger.markConfirmed({
                idempotencyKey,
                externalId: rb.externalId ?? null,
                externalUrl: rb.externalUrl ?? null,
                nowIso: postRbIso,
                readbackVerified: true,
                meta: { readback_detail: rb.detail ?? null },
              });
              if (confirmed.status !== "confirmed") {
                throw new RetryableEffectError(
                  `Concurrent state transition while confirming readback on ${intent.channel} (${idempotencyKey}, status=${confirmed.status})`,
                  { ambiguous: true },
                );
              }
              return {
                outcome: "confirmed_via_readback",
                idempotencyKey,
                channel: intent.channel,
                deliveryClass,
                alreadyExecuted: true,
                requiresRepair: false,
                externalId: confirmed.externalId,
                externalUrl: confirmed.externalUrl,
                error: null,
                attemptCount: confirmed.attemptCount,
                meta: confirmed.meta,
              };
            }
          }
          const postCheckIso = this.nowFn().toISOString();
          const holdErr =
            existing.lastError ||
            `interrupted_at_most_once_strict:${intent.channel}:attempt_${existing.attemptCount}`;
          const held = await this.ledger.markAmbiguousHold({
            idempotencyKey,
            error: holdErr,
            nowIso: postCheckIso,
            expectedAttemptCount: existing.attemptCount,
            requireExpiredLease: true,
            meta: { held_on_retry_of_in_flight_unknown: true },
          });
          if (held.status === "confirmed") {
            return {
              outcome: "confirmed_cached",
              idempotencyKey,
              channel: intent.channel,
              deliveryClass,
              alreadyExecuted: true,
              requiresRepair: false,
              externalId: held.externalId,
              externalUrl: held.externalUrl,
              error: null,
              attemptCount: held.attemptCount,
              meta: held.meta,
            };
          }
          if (held.status === "ambiguous_hold") {
            await this.ensureHoldNotified(held, intent, held.lastError ?? holdErr, this.nowFn().toISOString());
            return {
              outcome: "ambiguous_hold",
              idempotencyKey,
              channel: intent.channel,
              deliveryClass,
              alreadyExecuted: false,
              requiresRepair: true,
              externalId: held.externalId,
              externalUrl: held.externalUrl,
              error: held.lastError ?? holdErr,
              attemptCount: held.attemptCount,
            };
          }
          throw new RetryableEffectError(
            `Concurrent state transition on ${intent.channel} (${idempotencyKey}, status=${held.status})`,
            { ambiguous: true },
          );
        }

        if (deliveryClass === "readback_verified") {
          if (!adapter.readback) {
            const holdNowIso = this.nowFn().toISOString();
            const holdErr = `readback_verified_missing_readback_handler:${intent.channel}`;
            const held = await this.ledger.markAmbiguousHold({
              idempotencyKey,
              error: holdErr,
              nowIso: holdNowIso,
              expectedAttemptCount: existing.attemptCount,
              requireExpiredLease: true,
            });
            if (held.status === "confirmed") {
              return {
                outcome: "confirmed_cached",
                idempotencyKey,
                channel: intent.channel,
                deliveryClass,
                alreadyExecuted: true,
                requiresRepair: false,
                externalId: held.externalId,
                externalUrl: held.externalUrl,
                error: null,
                attemptCount: held.attemptCount,
                meta: held.meta,
              };
            }
            if (held.status === "ambiguous_hold") {
              await this.ensureHoldNotified(held, intent, held.lastError ?? holdErr, this.nowFn().toISOString());
              return {
                outcome: "ambiguous_hold",
                idempotencyKey,
                channel: intent.channel,
                deliveryClass,
                alreadyExecuted: false,
                requiresRepair: true,
                externalId: held.externalId,
                externalUrl: held.externalUrl,
                error: held.lastError ?? holdErr,
                attemptCount: held.attemptCount,
              };
            }
            throw new RetryableEffectError(
              `Concurrent state transition on ${intent.channel} (${idempotencyKey}, status=${held.status})`,
              { ambiguous: true },
            );
          }

          const rb = await this.safeReadback(adapter, intent, existing, checkNowIso);
          if (rb.found && rb.definitive) {
            const postRbIso = this.nowFn().toISOString();
            const confirmed = await this.ledger.markConfirmed({
              idempotencyKey,
              externalId: rb.externalId ?? null,
              externalUrl: rb.externalUrl ?? null,
              nowIso: postRbIso,
              readbackVerified: true,
              meta: { ...(rb.meta ?? {}), readback_detail: rb.detail ?? null },
            });
            if (confirmed.status !== "confirmed") {
              throw new RetryableEffectError(
                `Concurrent state transition while confirming readback on ${intent.channel} (${idempotencyKey}, status=${confirmed.status})`,
                { ambiguous: true },
              );
            }
            return {
              outcome: "confirmed_via_readback",
              idempotencyKey,
              channel: intent.channel,
              deliveryClass,
              alreadyExecuted: true,
              requiresRepair: false,
              externalId: confirmed.externalId,
              externalUrl: confirmed.externalUrl,
              error: null,
              attemptCount: confirmed.attemptCount,
              meta: confirmed.meta,
            };
          }

          if (!rb.definitive) {
            throw new RetryableEffectError(
              `Readback inconclusive for ${intent.channel} (${idempotencyKey}): ${rb.detail ?? "inconclusive"}`,
              { ambiguous: true },
            );
          }
          allowInFlightTakeover = true;
          expectedAttemptCount = existing.attemptCount;
        } else if (deliveryClass === "idempotent_native") {
          if (adapter.readback) {
            const rb = await this.safeReadback(adapter, intent, existing, checkNowIso);
            if (rb.found && rb.definitive) {
              const postRbIso = this.nowFn().toISOString();
              const confirmed = await this.ledger.markConfirmed({
                idempotencyKey,
                externalId: rb.externalId ?? null,
                externalUrl: rb.externalUrl ?? null,
                nowIso: postRbIso,
                readbackVerified: true,
                meta: { ...(rb.meta ?? {}), readback_detail: rb.detail ?? null },
              });
              if (confirmed.status !== "confirmed") {
                throw new RetryableEffectError(
                  `Concurrent state transition while confirming readback on ${intent.channel} (${idempotencyKey}, status=${confirmed.status})`,
                  { ambiguous: true },
                );
              }
              return {
                outcome: "confirmed_via_readback",
                idempotencyKey,
                channel: intent.channel,
                deliveryClass,
                alreadyExecuted: true,
                requiresRepair: false,
                externalId: confirmed.externalId,
                externalUrl: confirmed.externalUrl,
                error: null,
                attemptCount: confirmed.attemptCount,
                meta: confirmed.meta,
              };
            }
          }
          allowInFlightTakeover = true;
          expectedAttemptCount = existing.attemptCount;
        }
      }
    }

    // Reconcile-only callers never acquire a new write lease or call `adapter.execute()`.
    if (reconcileOnly) {
      return null;
    }

    // Recompute attempt lease timestamps AFTER any readback I/O so slow readbacks never
    // shrink the fresh attempt's lease budget.
    const attemptNowDate = this.nowFn();
    const attemptNowMs = attemptNowDate.getTime();
    const attemptNowIso = attemptNowDate.toISOString();
    const attemptLeaseExpiresAtIso = new Date(attemptNowMs + this.leaseDurationMs).toISOString();

    // Phase 1: Durably acquire exclusive `in_flight_unknown` lease BEFORE issuing the external call.
    const begin = await this.ledger.beginAttempt({
      idempotencyKey,
      scope: intent.scope,
      entityId: intent.entityId,
      channel: intent.channel,
      deliveryClass,
      contentSha256: intent.contentSha256,
      nowIso: attemptNowIso,
      leaseDurationMs: this.leaseDurationMs,
      leaseExpiresAtIso: attemptLeaseExpiresAtIso,
      allowInFlightTakeover,
      expectedAttemptCount,
    });
    if (!begin.acquired) {
      const latest = begin.record;
      if (latest.status === "confirmed") {
        return {
          outcome: "confirmed_cached",
          idempotencyKey,
          channel: intent.channel,
          deliveryClass,
          alreadyExecuted: true,
          requiresRepair: false,
          externalId: latest.externalId,
          externalUrl: latest.externalUrl,
          error: null,
          attemptCount: latest.attemptCount,
          meta: latest.meta,
        };
      }
      if (latest.status === "failed_terminal") {
        return {
          outcome: "failed_terminal",
          idempotencyKey,
          channel: intent.channel,
          deliveryClass,
          alreadyExecuted: false,
          requiresRepair: true,
          externalId: latest.externalId,
          externalUrl: latest.externalUrl,
          error: latest.lastError ?? "terminal_failure",
          attemptCount: latest.attemptCount,
        };
      }
      if (latest.status === "ambiguous_hold") {
        const holdErr = latest.lastError ?? "ambiguous_in_flight_hold";
        await this.ensureHoldNotified(latest, intent, holdErr, this.nowFn().toISOString());
        return {
          outcome: "ambiguous_hold",
          idempotencyKey,
          channel: intent.channel,
          deliveryClass,
          alreadyExecuted: false,
          requiresRepair: true,
          externalId: latest.externalId,
          externalUrl: latest.externalUrl,
          error: holdErr,
          attemptCount: latest.attemptCount,
        };
      }
      throw new RetryableEffectError(
        `Concurrent attempt already in flight for ${intent.channel} (${idempotencyKey}, status=${latest.status}, attempts=${latest.attemptCount})`,
        { ambiguous: true },
      );
    }
    const attemptRec = begin.record;

    // Phase 2a: Execute external side-effect in its OWN try/catch so ledger persistence errors
    // in Phase 2b are NEVER misclassified as external API pre-send failures.
    const execCtx = {
      attemptCount: attemptRec.attemptCount,
      renewLease: async (extendByMs?: number): Promise<boolean> => {
        if (extendByMs !== undefined && (!Number.isFinite(extendByMs) || extendByMs < 1)) {
          throw new RangeError(
            `renewLease extendByMs must be a finite number >= 1 (got ${extendByMs})`,
          );
        }
        if (!this.ledger.renewAttemptLease) return false;
        const dur = extendByMs !== undefined ? Math.floor(extendByMs) : this.leaseDurationMs;
        const renewNow = this.nowFn();
        return this.ledger.renewAttemptLease({
          idempotencyKey,
          expectedAttemptCount: attemptRec.attemptCount,
          nowIso: renewNow.toISOString(),
          leaseDurationMs: dur,
          leaseExpiresAtIso: new Date(renewNow.getTime() + dur).toISOString(),
        });
      },
    };
    let writeResult: EffectWriteResult;
    try {
      writeResult = await adapter.execute(intent, idempotencyKey, execCtx);
    } catch (rawErr) {
      const err = rawErr as EffectAdapterError;
      const errMsg = (err?.message ?? String(rawErr)).slice(0, 480);
      const failNowIso = this.nowFn().toISOString();

      if (err?.definiteNotSent === true) {
        const isTerminal = Boolean(err.terminal);
        const failedRec = await this.ledger.markFailed({
          idempotencyKey,
          terminal: isTerminal,
          error: errMsg,
          nowIso: failNowIso,
          expectedAttemptCount: attemptRec.attemptCount,
          meta: { definite_not_sent: true },
        });
        if (failedRec.status === "confirmed") {
          return {
            outcome: "confirmed_cached",
            idempotencyKey,
            channel: intent.channel,
            deliveryClass,
            alreadyExecuted: true,
            requiresRepair: false,
            externalId: failedRec.externalId,
            externalUrl: failedRec.externalUrl,
            error: null,
            attemptCount: failedRec.attemptCount,
            meta: failedRec.meta,
          };
        }
        if (isTerminal && failedRec.status === "failed_terminal") {
          return {
            outcome: "failed_terminal",
            idempotencyKey,
            channel: intent.channel,
            deliveryClass,
            alreadyExecuted: false,
            requiresRepair: true,
            externalId: null,
            externalUrl: null,
            error: errMsg,
            attemptCount: attemptRec.attemptCount,
          };
        }
        if (failedRec.status === "ambiguous_hold") {
          await this.ensureHoldNotified(
            failedRec,
            intent,
            failedRec.lastError ?? errMsg,
            this.nowFn().toISOString(),
          );
          return {
            outcome: "ambiguous_hold",
            idempotencyKey,
            channel: intent.channel,
            deliveryClass,
            alreadyExecuted: false,
            requiresRepair: true,
            externalId: failedRec.externalId,
            externalUrl: failedRec.externalUrl,
            error: failedRec.lastError ?? errMsg,
            attemptCount: failedRec.attemptCount,
            meta: failedRec.meta,
          };
        }
        if (failedRec.status === "in_flight_unknown") {
          throw new RetryableEffectError(
            `Ambiguous pre-send outcome on ${intent.channel} (attempt lease was fenced out): ${errMsg}`,
            { ambiguous: true },
          );
        }
        throw new RetryableEffectError(`Retryable pre-send error on ${intent.channel}: ${errMsg}`, {
          ambiguous: false,
        });
      }

      // Ambiguous mid-flight failure (timeout, TCP drop, 502/504, killed connection).
      if (deliveryClass === "at_most_once_strict") {
        const held = await this.ledger.markAmbiguousHold({
          idempotencyKey,
          error: errMsg,
          nowIso: failNowIso,
          expectedAttemptCount: attemptRec.attemptCount,
          meta: { ambiguous_mid_flight: true },
        });
        if (held.status === "confirmed") {
          return {
            outcome: "confirmed_cached",
            idempotencyKey,
            channel: intent.channel,
            deliveryClass,
            alreadyExecuted: true,
            requiresRepair: false,
            externalId: held.externalId,
            externalUrl: held.externalUrl,
            error: null,
            attemptCount: held.attemptCount,
            meta: held.meta,
          };
        }
        if (held.status === "ambiguous_hold") {
          await this.ensureHoldNotified(held, intent, held.lastError ?? errMsg, failNowIso);
          return {
            outcome: "ambiguous_hold",
            idempotencyKey,
            channel: intent.channel,
            deliveryClass,
            alreadyExecuted: false,
            requiresRepair: true,
            externalId: held.externalId,
            externalUrl: held.externalUrl,
            error: held.lastError ?? errMsg,
            attemptCount: held.attemptCount,
          };
        }
        throw new RetryableEffectError(
          `Attempt ${attemptRec.attemptCount} fenced out during ambiguous failure on ${intent.channel}`,
          { ambiguous: true },
        );
      }

      // Release this attempt's lease so the next retry immediately runs readback-first recovery
      // instead of waiting for the crash lease TTL. Even if release itself hits a transient DB error,
      // stay fail-closed and surface RetryableEffectError (lease TTL remains the safety backstop).
      try {
        await this.ledger.releaseAttemptLease?.({
          idempotencyKey,
          expectedAttemptCount: attemptRec.attemptCount,
          nowIso: failNowIso,
          error: errMsg,
        });
      } catch {
        // Lease TTL guarantees recovery if the DB blip prevented early release.
      }
      throw new RetryableEffectError(`Ambiguous external error on ${intent.channel}: ${errMsg}`, {
        ambiguous: true,
      });
    }

    // Phase 2b: Persist `confirmed` with attempt fencing. If ledger persistence fails transiently,
    // NEVER downgrade to `failed_retryable` or `ambiguous_hold` — surface `RetryableEffectError`
    // so the next retry heals via readback with zero duplicate write.
    let confirmed: EffectLedgerRecord<TChannel>;
    try {
      confirmed = await this.ledger.markConfirmed({
        idempotencyKey,
        externalId: writeResult.externalId,
        externalUrl: writeResult.externalUrl,
        nowIso: this.nowFn().toISOString(),
        readbackVerified: false,
        expectedAttemptCount: attemptRec.attemptCount,
        meta: writeResult.meta,
      });
    } catch (ledgerErr) {
      const msg = (ledgerErr instanceof Error ? ledgerErr.message : String(ledgerErr)).slice(0, 320);
      throw new RetryableEffectError(
        `External write succeeded (externalId=${writeResult.externalId ?? "null"}) on ${intent.channel} but ledger.markConfirmed failed: ${msg}`,
        { ambiguous: true },
      );
    }

    if (confirmed.status !== "confirmed") {
      throw new RetryableEffectError(
        `Attempt ${attemptRec.attemptCount} fenced out before markConfirmed on ${intent.channel} (current status=${confirmed.status}, attempt=${confirmed.attemptCount})`,
        { ambiguous: true },
      );
    }

    return {
      outcome: "confirmed_fresh",
      idempotencyKey,
      channel: intent.channel,
      deliveryClass,
      alreadyExecuted: false,
      requiresRepair: false,
      externalId: confirmed.externalId,
      externalUrl: confirmed.externalUrl,
      error: null,
      attemptCount: confirmed.attemptCount,
      meta: confirmed.meta,
    };
  }

  private async ensureHoldNotified(
    record: EffectLedgerRecord<TChannel>,
    intent: EffectIntent<TChannel>,
    error: string,
    nowIso: string,
  ): Promise<void> {
    if (!this.onAmbiguousHold) return;
    if (record.meta?.hold_notified === true) return;
    try {
      await this.onAmbiguousHold({ idempotencyKey: record.idempotencyKey, intent, error });
    } catch (cbErr) {
      const msg = (cbErr instanceof Error ? cbErr.message : String(cbErr)).slice(0, 240);
      throw new RetryableEffectError(
        `Effect held in ambiguous_hold (${record.idempotencyKey}), but onAmbiguousHold callback failed: ${msg}`,
        { ambiguous: true },
      );
    }
    try {
      await this.ledger.markHoldNotified?.({ idempotencyKey: record.idempotencyKey, nowIso });
    } catch (ledgerErr) {
      const msg = (ledgerErr instanceof Error ? ledgerErr.message : String(ledgerErr)).slice(0, 240);
      throw new RetryableEffectError(
        `onAmbiguousHold succeeded for ${record.idempotencyKey}, but ledger.markHoldNotified failed: ${msg}`,
        { ambiguous: true },
      );
    }
  }

  private async safeReadback(
    adapter: EffectAdapter<TChannel>,
    intent: EffectIntent<TChannel>,
    record: EffectLedgerRecord<TChannel>,
    nowIso: string,
  ): Promise<{
    found: boolean;
    definitive: boolean;
    externalId?: string | null;
    externalUrl?: string | null;
    detail?: string;
    meta?: Record<string, unknown>;
  }> {
    try {
      const rb = await adapter.readback!(intent, record);
      try {
        await this.ledger.recordReadbackCheck({
          idempotencyKey: record.idempotencyKey,
          nowIso,
          detail: rb.detail ?? (rb.found ? "found" : rb.definitive ? "absent_definitive" : "inconclusive"),
        });
      } catch {
        // Best-effort diagnostic audit: never abort a completed readback check on a metadata write blip.
      }
      return rb;
    } catch (rbErr) {
      const detail = `readback_exception:${(rbErr instanceof Error ? rbErr.message : String(rbErr)).slice(0, 180)}`;
      try {
        await this.ledger.recordReadbackCheck({
          idempotencyKey: record.idempotencyKey,
          nowIso,
          detail,
        });
      } catch {
        // Best-effort diagnostic audit: still return inconclusive readback (fail closed).
      }
      return { found: false, definitive: false, detail };
    }
  }
}
