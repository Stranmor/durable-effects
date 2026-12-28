/**
 * Two-Phase External Effects Gateway — core types and delivery semantics.
 */

/**
 * Delivery guarantee class for an external target channel:
 * - `readback_verified`: live remote readback can prove whether an interrupted write
 *   already landed before any retry is attempted (messaging channels, webhooks with query API,
 *   CRMs, social feeds with recent-posts read).
 * - `at_most_once_strict`: target lacks both reliable native idempotency and safe readback;
 *   an interrupted in-flight write NEVER retries blindly — it transitions to `ambiguous_hold`
 *   and triggers operator/automated reconciliation.
 * - `idempotent_native`: destination deduplicates natively by idempotency key (e.g., Stripe,
 *   ledger tables with unique constraints, transactional databases) while optionally supporting
 *   readback verification.
 */
export type EffectDeliveryClass =
  | "readback_verified"
  | "at_most_once_strict"
  | "idempotent_native";

export type EffectStatus =
  | "planned"
  | "in_flight_unknown"
  | "confirmed"
  | "ambiguous_hold"
  | "failed_retryable"
  | "failed_terminal";

export interface EffectIntent<TChannel extends string = string> {
  readonly scope: string;
  readonly entityId: string;
  readonly channel: TChannel;
  readonly contentSha256: string;
  readonly idempotencyKey?: string;
  /**
   * Optional assertion of expected delivery class. If supplied, it MUST match
   * `adapter.deliveryClass` (fail-closed — callers cannot downgrade adapter safety).
   */
  readonly deliveryClass?: EffectDeliveryClass;
  readonly payload: Record<string, unknown>;
}

export interface EffectLedgerRecord<TChannel extends string = string> {
  readonly idempotencyKey: string;
  readonly scope: string;
  readonly entityId: string;
  readonly channel: TChannel;
  readonly deliveryClass: EffectDeliveryClass;
  readonly contentSha256: string;
  readonly status: EffectStatus;
  readonly attemptCount: number;
  /**
   * Active execution lease expiry timestamp (ISO-8601). While `now < leaseExpiresAtIso`
   * on an `in_flight_unknown` record, concurrent workers MUST back off instead of running
   * readback takeover or tripping `at_most_once_strict` into a false `ambiguous_hold`.
   */
  readonly leaseExpiresAtIso: string | null;
  /**
   * Authoritative lease-active indicator when evaluated by the storage server's own clock
   * (e.g. PostgreSQL `clock_timestamp()`), preventing multi-host worker clock skew from
   * triggering premature CAS takeovers.
   */
  readonly leaseActive?: boolean;
  readonly externalId: string | null;
  readonly externalUrl: string | null;
  readonly lastError: string | null;
  readonly readbackCheckedAtIso: string | null;
  readonly createdAtIso: string;
  readonly updatedAtIso: string;
  readonly meta: Record<string, unknown>;
}

export interface EffectReadbackResult {
  readonly found: boolean;
  /**
   * `true` ONLY when the remote system definitively proved the effect is absent
   * (e.g. clean HTTP 200 query confirming no matching record exists).
   * `false` means the readback probe itself failed, timed out, or was inconclusive —
   * the gateway MUST fail closed and NEVER blindly re-execute.
   */
  readonly definitive: boolean;
  readonly externalId?: string | null;
  readonly externalUrl?: string | null;
  readonly detail?: string;
  readonly meta?: Record<string, unknown>;
}

export interface EffectWriteResult {
  readonly externalId: string | null;
  readonly externalUrl: string | null;
  readonly meta?: Record<string, unknown>;
}

export interface EffectAdapterError extends Error {
  /** True ONLY if failure occurred strictly before the remote side-effect could commit (e.g. 400/validation/DNS). */
  definiteNotSent?: boolean;
  /** True if retrying will never succeed (e.g. policy rejection, revoked token, insufficient funds). */
  terminal?: boolean;
  /** True if the remote response was lost mid-flight / timed out / ambiguous. */
  ambiguous?: boolean;
}

export interface EffectExecutionContext {
  /** Monotonic fencing token (`attemptCount`) owned by this execution attempt in the ledger. */
  readonly attemptCount: number;
  /**
   * Heartbeats / extends the active execution lease for long-running external calls.
   * Returns `true` if this attempt still owns the lease and extended it; `false` if this
   * attempt was already fenced out (callers SHOULD abort before mutating remotely).
   */
  readonly renewLease: (extendByMs?: number) => Promise<boolean>;
}

export interface EffectAdapter<TChannel extends string = string> {
  readonly channel: TChannel;
  readonly deliveryClass: EffectDeliveryClass;
  execute(
    intent: EffectIntent<TChannel>,
    idempotencyKey: string,
    ctx?: EffectExecutionContext,
  ): Promise<EffectWriteResult>;
  readback?(
    intent: EffectIntent<TChannel>,
    record: EffectLedgerRecord<TChannel>,
  ): Promise<EffectReadbackResult>;
}

export type EffectOutcomeKind =
  | "confirmed_fresh"
  | "confirmed_cached"
  | "confirmed_via_readback"
  | "ambiguous_hold"
  | "failed_terminal";

export interface EffectExecutionOutcome<TChannel extends string = string> {
  readonly outcome: EffectOutcomeKind;
  readonly idempotencyKey: string;
  readonly channel: TChannel;
  readonly deliveryClass: EffectDeliveryClass;
  readonly alreadyExecuted: boolean;
  readonly requiresRepair: boolean;
  readonly externalId: string | null;
  readonly externalUrl: string | null;
  readonly error: string | null;
  readonly attemptCount: number;
  readonly meta?: Record<string, unknown>;
}

export interface BeginAttemptResult<TChannel extends string = string> {
  readonly acquired: boolean;
  readonly record: EffectLedgerRecord<TChannel>;
}

export interface EffectLedgerStore<TChannel extends string = string> {
  get(idempotencyKey: string): Promise<EffectLedgerRecord<TChannel> | null>;
  beginAttempt(input: {
    idempotencyKey: string;
    scope: string;
    entityId: string;
    channel: TChannel;
    deliveryClass: EffectDeliveryClass;
    contentSha256: string;
    nowIso: string;
    /** Lease duration in milliseconds (preferred for DB server-clock lease calculation). */
    leaseDurationMs?: number;
    /** Explicit lease expiry timestamp (used by in-memory / virtual-clock ledgers). */
    leaseExpiresAtIso?: string;
    allowInFlightTakeover?: boolean;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<BeginAttemptResult<TChannel>>;
  markConfirmed(input: {
    idempotencyKey: string;
    externalId: string | null;
    externalUrl: string | null;
    nowIso: string;
    readbackVerified?: boolean;
    /** Fencing token: when set, update succeeds ONLY if `status = 'in_flight_unknown' AND attempt_count = expectedAttemptCount`. */
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>>;
  markAmbiguousHold(input: {
    idempotencyKey: string;
    error: string;
    nowIso: string;
    /** Fencing token: when set, update succeeds ONLY if `status = 'in_flight_unknown' AND attempt_count = expectedAttemptCount`. */
    expectedAttemptCount?: number;
    /** When true, update succeeds ONLY if the active attempt lease has already expired (`lease_expires_at <= now`). */
    requireExpiredLease?: boolean;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>>;
  markFailed(input: {
    idempotencyKey: string;
    terminal: boolean;
    error: string;
    nowIso: string;
    /** Fencing token: when set, update succeeds ONLY if `status = 'in_flight_unknown' AND attempt_count = expectedAttemptCount`. */
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>>;
  /**
   * Extends an active (non-expired) `in_flight_unknown` lease for long-running external operations.
   * Fenced by `expectedAttemptCount` and active lease expiry: returns `true` only if this attempt
   * still owns the row and its lease has not yet expired.
   */
  renewAttemptLease?(input: {
    idempotencyKey: string;
    expectedAttemptCount: number;
    nowIso: string;
    leaseDurationMs: number;
    leaseExpiresAtIso?: string;
  }): Promise<boolean>;
  /**
   * Releases an active `in_flight_unknown` lease after an attempt terminates ambiguously
   * (e.g. caught TCP drop/timeout), allowing immediate readback-first recovery on the next retry
   * without waiting for the full crash lease TTL. Fenced by `expectedAttemptCount`.
   */
  releaseAttemptLease?(input: {
    idempotencyKey: string;
    expectedAttemptCount: number;
    nowIso: string;
    error?: string;
  }): Promise<void>;
  /**
   * Persists durable notification confirmation (`meta.hold_notified = true`) after
   * `onAmbiguousHold` succeeds. Guarantees at-least-once escalation delivery (retrying
   * failed notifications without re-executing the external write, and suppressing repeat
   * notifications once persisted; alert handlers should still be idempotent on `idempotencyKey`).
   */
  markHoldNotified?(input: {
    idempotencyKey: string;
    nowIso: string;
  }): Promise<void>;
  recordReadbackCheck(input: {
    idempotencyKey: string;
    nowIso: string;
    detail?: string;
  }): Promise<void>;
  listByScope?(scope: string): Promise<EffectLedgerRecord<TChannel>[]>;
}
