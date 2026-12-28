import { createHash } from "node:crypto";
import {
  ExternalEffectsGateway,
  computeCanonicalContentSha256,
} from "../effects/gateway.ts";
import type { EffectExecutionOutcome } from "../effects/types.ts";
import type { DurableExecutionContext } from "./obligation.ts";

export type RecurringJobLifecycle = "active" | "paused" | "completed";
export type RecurringJobOutcome = EffectExecutionOutcome["outcome"] | "task_ok" | "task_failed";

export interface RecurringJobScheduleInput<TChannel extends string = string> {
  readonly jobId: string;
  readonly scope: string;
  /** Either dispatch through an `ExternalEffectsGateway` channel or invoke a custom `executeTask` hook. */
  readonly mode: "effect_channel" | "custom_task";
  readonly channel?: TChannel;
  readonly taskName?: string;
  readonly intervalSec: number;
  readonly startImmediately?: boolean;
  /**
   * Atomic single-writer guard for reconciliation / auto-heal:
   * when true, never unpauses an operator-paused job or revives a completed job.
   */
  readonly preservePaused?: boolean;
  readonly maxRuns?: number | null;
  readonly alertAfterConsecutiveFailures?: number;
  readonly payload?: Record<string, unknown>;
}

export interface RecurringTaskRunResult {
  readonly ok: boolean;
  readonly durationMs: number;
  readonly executedHost?: string | null;
  readonly summary?: string | null;
  readonly error: string | null;
}

export interface RecurringJobState<TChannel extends string = string> {
  readonly jobId: string;
  readonly scope: string;
  readonly mode: "effect_channel" | "custom_task";
  readonly channel: TChannel | null;
  readonly taskName: string | null;
  readonly intervalSec: number;
  readonly lifecycle: RecurringJobLifecycle;
  /**
   * Monotonic epoch incremented on every schedule/pause/resume mutation.
   * Any delayed wakeup carrying `expectedGeneration !== state.generation` is a strict no-op,
   * making pause/reschedule race-free without ever cancelling external timers.
   */
  readonly generation: number;
  readonly maxRuns: number | null;
  readonly alertAfterConsecutiveFailures: number;
  readonly runsCompleted: number;
  readonly manualRunsCompleted: number;
  /** Bounded set of recently completed manual trigger window keys to keep nonce replay idempotent. */
  readonly recentManualWindowKeys?: readonly string[];
  readonly consecutiveFailures: number;
  readonly failuresTotal: number;
  readonly alertOpen: boolean;
  readonly lastWindowKey: string | null;
  /** High-water mark of the latest executed scheduled window bucket (prevents out-of-order tick rollback). */
  readonly lastWindowBucketMs: number | null;
  readonly lastRunAtIso: string | null;
  readonly lastSuccessAtIso: string | null;
  readonly nextRunAtIso: string | null;
  readonly lastOutcome: RecurringJobOutcome | null;
  readonly lastDurationMs: number | null;
  readonly lastExecutedHost: string | null;
  readonly lastSummary: string | null;
  readonly lastError: string | null;
  readonly lastAuditError: string | null;
  readonly lastAlertSyncError: string | null;
  readonly pauseReason: string | null;
  readonly updatedAtIso: string;
  readonly payload: Record<string, unknown>;
}

export interface RecurringJobTickInput {
  readonly expectedGeneration: number;
  readonly windowKey?: string;
}

export interface RecurringJobContext extends Omit<DurableExecutionContext, "scheduleWakeup"> {
  scheduleNextTick?(targetMs: number, expectedGeneration: number, windowKey: string): Promise<void>;
  executeTask?(input: {
    jobId: string;
    taskName: string;
    scope: string;
    windowKey: string;
    payload: Record<string, unknown>;
  }): Promise<RecurringTaskRunResult>;
  recordAudit?(input: {
    jobId: string;
    taskName: string;
    scope: string;
    result: RecurringTaskRunResult;
  }): Promise<void>;
  onAlertSync?(input: {
    jobId: string;
    ok: boolean;
    consecutiveFailures: number;
    error: string | null;
    executedHost: string | null;
  }): Promise<{ synced: boolean; action: "opened" | "resolved" | "noop" }>;
}

const STATE_KEY = "recurring_job";

/**
 * Deterministic time-window bucketing: guarantees two overlapping triggers within
 * the exact same `intervalSec` window derive the identical `windowKey` and execute
 * strictly ONCE.
 */
export function computeRecurringWindowKey(
  jobId: string,
  nowMs: number,
  intervalSec: number,
): string {
  const safeIntervalMs = Math.max(1_000, Math.floor(intervalSec) * 1_000);
  const bucketStartMs = Math.floor(nowMs / safeIntervalMs) * safeIntervalMs;
  return `${jobId}:w:${new Date(bucketStartMs).toISOString()}`;
}

/**
 * Extracts the UTC millisecond bucket timestamp from a canonical `${jobId}:w:<ISO>` window key.
 * Returns `null` for non-standard or manual keys.
 */
export function parseRecurringWindowBucketMs(jobId: string, windowKey: string): number | null {
  const prefix = `${jobId}:w:`;
  if (!windowKey.startsWith(prefix)) return null;
  const parsed = Date.parse(windowKey.slice(prefix.length));
  return Number.isFinite(parsed) ? parsed : null;
}

export function computeNextWindowTargetMs(nowMs: number, intervalSec: number): number {
  const safeIntervalMs = Math.max(1_000, Math.floor(intervalSec) * 1_000);
  return Math.floor(nowMs / safeIntervalMs) * safeIntervalMs + safeIntervalMs;
}

/**
 * Creates or updates a self-rescheduling durable recurring job (cronless, supervisor-free).
 * Increments `generation` so any prior in-flight delayed tick becomes a safe no-op.
 */
export async function scheduleRecurringJob<TChannel extends string = string>(
  ctx: RecurringJobContext,
  input: RecurringJobScheduleInput<TChannel>,
): Promise<RecurringJobState<TChannel>> {
  if (input.mode === "effect_channel" && !input.channel) {
    throw new Error("Fail-closed: mode='effect_channel' requires a channel");
  }
  if (input.mode === "custom_task" && !input.taskName) {
    throw new Error("Fail-closed: mode='custom_task' requires a taskName");
  }
  if (!Number.isFinite(input.intervalSec) || input.intervalSec < 1) {
    throw new Error(`Fail-closed: intervalSec must be >= 1, got ${input.intervalSec}`);
  }

  const existing = await ctx.getState<RecurringJobState<TChannel>>(STATE_KEY);
  if (
    input.preservePaused &&
    existing &&
    (existing.lifecycle === "paused" || existing.lifecycle === "completed")
  ) {
    return existing;
  }

  const nowMs = await ctx.nowMs();
  const nowIso = new Date(nowMs).toISOString();
  const nextGen = (existing?.generation ?? 0) + 1;
  const nextIntervalSec = Math.floor(input.intervalSec);
  const sameSpec =
    existing !== null &&
    existing.mode === input.mode &&
    existing.channel === (input.channel ?? null) &&
    existing.taskName === (input.taskName ?? null);
  const sameWindowGrid = sameSpec && existing.intervalSec === nextIntervalSec;

  const currentWindowKey = computeRecurringWindowKey(input.jobId, nowMs, nextIntervalSec);
  const currentWindowAlreadyExecuted =
    sameWindowGrid && existing.lastWindowKey === currentWindowKey;

  const firstTargetMs =
    input.startImmediately && !currentWindowAlreadyExecuted
      ? nowMs
      : computeNextWindowTargetMs(nowMs, nextIntervalSec);
  const nextRunAtIso = new Date(firstTargetMs).toISOString();

  const state: RecurringJobState<TChannel> = {
    jobId: input.jobId,
    scope: input.scope,
    mode: input.mode,
    channel: input.channel ?? null,
    taskName: input.taskName ?? null,
    intervalSec: nextIntervalSec,
    lifecycle: "active",
    generation: nextGen,
    maxRuns: input.maxRuns ?? null,
    alertAfterConsecutiveFailures: Math.max(1, input.alertAfterConsecutiveFailures ?? 2),
    runsCompleted: sameSpec ? existing.runsCompleted : 0,
    manualRunsCompleted: sameSpec ? (existing.manualRunsCompleted ?? 0) : 0,
    recentManualWindowKeys: sameSpec ? (existing.recentManualWindowKeys ?? []) : [],
    consecutiveFailures: sameSpec ? existing.consecutiveFailures : 0,
    failuresTotal: sameSpec ? existing.failuresTotal : 0,
    alertOpen: sameSpec ? existing.alertOpen : false,
    lastWindowKey: sameWindowGrid ? existing.lastWindowKey : null,
    lastWindowBucketMs: sameWindowGrid ? (existing.lastWindowBucketMs ?? null) : null,
    lastRunAtIso: sameSpec ? existing.lastRunAtIso : null,
    lastSuccessAtIso: sameSpec ? existing.lastSuccessAtIso : null,
    nextRunAtIso,
    lastOutcome: sameSpec ? existing.lastOutcome : null,
    lastDurationMs: sameSpec ? existing.lastDurationMs : null,
    lastExecutedHost: sameSpec ? existing.lastExecutedHost : null,
    lastSummary: sameSpec ? existing.lastSummary : null,
    lastError: sameSpec ? existing.lastError : null,
    lastAuditError: sameSpec ? (existing.lastAuditError ?? null) : null,
    lastAlertSyncError: sameSpec ? (existing.lastAlertSyncError ?? null) : null,
    pauseReason: null,
    updatedAtIso: nowIso,
    payload: { ...(input.payload ?? {}) },
  };
  await ctx.setState(STATE_KEY, state);

  if (ctx.scheduleNextTick) {
    const windowKey = computeRecurringWindowKey(input.jobId, firstTargetMs, state.intervalSec);
    await ctx.scheduleNextTick(firstTargetMs, nextGen, windowKey);
  }
  return state;
}

export async function pauseRecurringJob<TChannel extends string = string>(
  ctx: RecurringJobContext,
  opts: { reason?: string | null } = {},
): Promise<RecurringJobState<TChannel> | null> {
  const existing = await ctx.getState<RecurringJobState<TChannel>>(STATE_KEY);
  if (!existing) return null;
  if (existing.lifecycle === "completed") return existing;
  const nowIso = new Date(await ctx.nowMs()).toISOString();
  const cleanReason =
    typeof opts.reason === "string" && opts.reason.trim().length > 0
      ? opts.reason.trim().slice(0, 200)
      : null;
  const updated: RecurringJobState<TChannel> = {
    ...existing,
    lifecycle: "paused",
    generation: existing.generation + 1,
    nextRunAtIso: null,
    pauseReason: cleanReason,
    updatedAtIso: nowIso,
  };
  await ctx.setState(STATE_KEY, updated);
  return updated;
}

export async function resumeRecurringJob<TChannel extends string = string>(
  ctx: RecurringJobContext,
): Promise<RecurringJobState<TChannel> | null> {
  const existing = await ctx.getState<RecurringJobState<TChannel>>(STATE_KEY);
  if (!existing) return null;
  if (existing.lifecycle === "completed") return existing;
  const nowMs = await ctx.nowMs();
  const nowIso = new Date(nowMs).toISOString();
  const nextGen = existing.generation + 1;
  const nextTargetMs = computeNextWindowTargetMs(nowMs, existing.intervalSec);
  const updated: RecurringJobState<TChannel> = {
    ...existing,
    lifecycle: "active",
    generation: nextGen,
    nextRunAtIso: new Date(nextTargetMs).toISOString(),
    pauseReason: null,
    updatedAtIso: nowIso,
  };
  await ctx.setState(STATE_KEY, updated);
  if (ctx.scheduleNextTick) {
    const windowKey = computeRecurringWindowKey(existing.jobId, nextTargetMs, existing.intervalSec);
    await ctx.scheduleNextTick(nextTargetMs, nextGen, windowKey);
  }
  return updated;
}

interface ActionDelta {
  readonly outcome: RecurringJobOutcome;
  readonly ok: boolean;
  readonly error: string | null;
  readonly durationMs: number | null;
  readonly executedHost: string | null;
  readonly summary: string | null;
  readonly consecutiveFailures: number;
  readonly failuresTotal: number;
  readonly alertOpen: boolean;
  readonly lastAuditError: string | null;
  readonly lastAlertSyncError: string | null;
}

async function syncTelemetryAndAlerts<TChannel extends string>(
  ctx: RecurringJobContext,
  existing: RecurringJobState<TChannel>,
  windowKey: string,
  taskLabel: string,
  result: RecurringTaskRunResult,
): Promise<{
  consecutiveFailures: number;
  failuresTotal: number;
  alertOpen: boolean;
  lastAuditError: string | null;
  lastAlertSyncError: string | null;
}> {
  let lastAuditError: string | null = null;
  if (ctx.recordAudit) {
    lastAuditError = await ctx.runStep<string | null>(
      `recurring_audit:${windowKey}`,
      async () => {
        try {
          await ctx.recordAudit!({
            jobId: existing.jobId,
            taskName: taskLabel,
            scope: existing.scope,
            result,
          });
          return null;
        } catch (err) {
          // Never freeze the recurring cadence on telemetry outage, but surface the failure durably in state.
          return (err instanceof Error ? err.message : String(err)).slice(0, 240);
        }
      },
    );
  }

  const consecutiveFailures = result.ok ? 0 : existing.consecutiveFailures + 1;
  const failuresTotal = existing.failuresTotal + (result.ok ? 0 : 1);
  let alertOpen = existing.alertOpen;
  let lastAlertSyncError: string | null = null;

  const shouldOpen = !result.ok && consecutiveFailures >= existing.alertAfterConsecutiveFailures;
  const shouldResolve = result.ok && (existing.alertOpen || existing.consecutiveFailures > 0);
  if ((shouldOpen || shouldResolve) && ctx.onAlertSync) {
    const alertStep = await ctx.runStep<{ alertOpen: boolean; lastAlertSyncError: string | null }>(
      `recurring_alert:${windowKey}`,
      async () => {
        try {
          const sync = await ctx.onAlertSync!({
            jobId: existing.jobId,
            ok: result.ok,
            consecutiveFailures,
            error: result.error,
            executedHost: result.executedHost ?? null,
          });
          let nextAlertOpen = existing.alertOpen;
          if (sync.synced) {
            if (shouldOpen && sync.action === "opened") nextAlertOpen = true;
            else if (shouldResolve) nextAlertOpen = false;
          }
          return { alertOpen: nextAlertOpen, lastAlertSyncError: null };
        } catch (err) {
          return {
            alertOpen: existing.alertOpen,
            lastAlertSyncError: (err instanceof Error ? err.message : String(err)).slice(0, 240),
          };
        }
      },
    );
    alertOpen = alertStep.alertOpen;
    lastAlertSyncError = alertStep.lastAlertSyncError;
  }

  return { consecutiveFailures, failuresTotal, alertOpen, lastAuditError, lastAlertSyncError };
}

async function executeRecurringAction<TChannel extends string>(
  ctx: RecurringJobContext,
  gateway: ExternalEffectsGateway<TChannel>,
  existing: RecurringJobState<TChannel>,
  windowKey: string,
): Promise<ActionDelta> {
  if (existing.mode === "custom_task") {
    const taskName = existing.taskName;
    if (!taskName) {
      throw new Error(`Fail-closed: job '${existing.jobId}' has mode=custom_task without taskName`);
    }
    if (!ctx.executeTask) {
      throw new Error(`Fail-closed: executeTask hook missing for job '${existing.jobId}'`);
    }
    const result = await ctx.runStep<RecurringTaskRunResult>(
      `recurring_task:${windowKey}`,
      async () => {
        try {
          return await ctx.executeTask!({
            jobId: existing.jobId,
            taskName,
            scope: existing.scope,
            windowKey,
            payload: existing.payload,
          });
        } catch (taskErr) {
          return {
            ok: false,
            durationMs: 0,
            error: (taskErr instanceof Error ? taskErr.message : String(taskErr)).slice(0, 320),
          };
        }
      },
    );
    const telemetry = await syncTelemetryAndAlerts(ctx, existing, windowKey, taskName, result);

    return {
      outcome: result.ok ? "task_ok" : "task_failed",
      ok: result.ok,
      error: result.error,
      durationMs: result.durationMs,
      executedHost: result.executedHost ?? null,
      summary: result.summary ?? null,
      ...telemetry,
    };
  }

  const channel = existing.channel!;
  // Deterministic window-bound payload (omits volatile `runNumber` so retries of the same window
  // always derive the exact same `contentSha256` and `idempotencyKey`).
  const stepPayload = {
    ...existing.payload,
    recurringJobId: existing.jobId,
    recurringWindowKey: windowKey,
  };
  const contentSha256 = computeCanonicalContentSha256(stepPayload);

  const outcome = await ctx.runStep<EffectExecutionOutcome<TChannel>>(
    `recurring_tick:${windowKey}`,
    async () => {
      return gateway.execute({
        scope: existing.scope,
        entityId: windowKey,
        channel,
        contentSha256,
        payload: stepPayload,
      });
    },
  );

  const ok =
    outcome.error === null &&
    outcome.outcome !== "failed_terminal" &&
    outcome.outcome !== "ambiguous_hold";
  const telemetry = await syncTelemetryAndAlerts(ctx, existing, windowKey, String(channel), {
    ok,
    durationMs: 0,
    executedHost: null,
    summary: outcome.outcome,
    error: outcome.error,
  });

  return {
    outcome: outcome.outcome,
    ok,
    error: outcome.error,
    durationMs: null,
    executedHost: null,
    summary: outcome.outcome,
    ...telemetry,
  };
}

/**
 * Executes a single epoch-fenced recurring tick and schedules the next window atomically.
 *
 * Guarantees:
 * - Stale `expectedGeneration` or paused/completed lifecycle => strict no-op (0 external writes).
 * - Out-of-order / delayed tick for an already-passed window bucket (`bucketMs < lastWindowBucketMs`)
 *   => strict no-op (never rolls back `lastWindowKey` or forks the schedule).
 * - Duplicate tick for the same `windowKey` => strict no-op (0 duplicate writes), while preserving liveness.
 * - Transient task failures NEVER stall the recurring cadence.
 * - Reaching `maxRuns` transitions cleanly to `completed` and stops self-scheduling.
 */
export async function runRecurringJobTick<TChannel extends string = string>(
  ctx: RecurringJobContext,
  gateway: ExternalEffectsGateway<TChannel>,
  tick: RecurringJobTickInput,
): Promise<{ executed: boolean; reason: string; state: RecurringJobState<TChannel> | null }> {
  const existing = await ctx.getState<RecurringJobState<TChannel>>(STATE_KEY);
  if (!existing) {
    return { executed: false, reason: "not_found", state: null };
  }
  if (existing.lifecycle !== "active") {
    return { executed: false, reason: `lifecycle_${existing.lifecycle}`, state: existing };
  }
  if (tick.expectedGeneration !== existing.generation) {
    return { executed: false, reason: "stale_generation", state: existing };
  }
  if (existing.maxRuns !== null && existing.runsCompleted >= existing.maxRuns) {
    const doneState: RecurringJobState<TChannel> = {
      ...existing,
      lifecycle: "completed",
      nextRunAtIso: null,
      updatedAtIso: new Date(await ctx.nowMs()).toISOString(),
    };
    await ctx.setState(STATE_KEY, doneState);
    return { executed: false, reason: "max_runs_reached", state: doneState };
  }

  const nowMs = await ctx.nowMs();
  const windowKey =
    tick.windowKey ?? computeRecurringWindowKey(existing.jobId, nowMs, existing.intervalSec);
  const incomingBucketMs = parseRecurringWindowBucketMs(existing.jobId, windowKey);
  const lastBucketMs =
    existing.lastWindowBucketMs ??
    (existing.lastWindowKey
      ? parseRecurringWindowBucketMs(existing.jobId, existing.lastWindowKey)
      : null);

  // Reject out-of-order delayed ticks from strictly older time windows without mutating state or scheduling.
  if (incomingBucketMs !== null && lastBucketMs !== null && incomingBucketMs < lastBucketMs) {
    return { executed: false, reason: "stale_window_already_passed", state: existing };
  }

  if (existing.lastWindowKey === windowKey) {
    const existingNextMs = existing.nextRunAtIso ? Date.parse(existing.nextRunAtIso) : NaN;
    if (!Number.isFinite(existingNextMs) || existingNextMs <= nowMs) {
      const nextTargetMs = computeNextWindowTargetMs(nowMs, existing.intervalSec);
      const recovered: RecurringJobState<TChannel> = {
        ...existing,
        nextRunAtIso: new Date(nextTargetMs).toISOString(),
        updatedAtIso: new Date(nowMs).toISOString(),
      };
      await ctx.setState(STATE_KEY, recovered);
      if (ctx.scheduleNextTick) {
        const nextWindowKey = computeRecurringWindowKey(
          existing.jobId,
          nextTargetMs,
          existing.intervalSec,
        );
        await ctx.scheduleNextTick(nextTargetMs, existing.generation, nextWindowKey);
      }
      return { executed: false, reason: "duplicate_window_already_executed", state: recovered };
    }
    return { executed: false, reason: "duplicate_window_already_executed", state: existing };
  }

  const delta = await executeRecurringAction(ctx, gateway, existing, windowKey);

  const afterMs = await ctx.nowMs();
  const afterIso = new Date(afterMs).toISOString();
  const runsCompleted = existing.runsCompleted + 1;
  const reachedCap = existing.maxRuns !== null && runsCompleted >= existing.maxRuns;
  const nextTargetMs = reachedCap ? null : computeNextWindowTargetMs(afterMs, existing.intervalSec);
  const nextHighWaterMs =
    incomingBucketMs !== null
      ? Math.max(lastBucketMs ?? -Infinity, incomingBucketMs)
      : lastBucketMs;

  const updated: RecurringJobState<TChannel> = {
    ...existing,
    lifecycle: reachedCap ? "completed" : "active",
    runsCompleted,
    consecutiveFailures: delta.consecutiveFailures,
    failuresTotal: delta.failuresTotal,
    alertOpen: delta.alertOpen,
    lastWindowKey: windowKey,
    lastWindowBucketMs: nextHighWaterMs,
    lastRunAtIso: afterIso,
    lastSuccessAtIso: delta.ok ? afterIso : existing.lastSuccessAtIso,
    nextRunAtIso: nextTargetMs !== null ? new Date(nextTargetMs).toISOString() : null,
    lastOutcome: delta.outcome,
    lastDurationMs: delta.durationMs,
    lastExecutedHost: delta.executedHost,
    lastSummary: delta.summary,
    lastError: delta.error,
    lastAuditError: delta.lastAuditError,
    lastAlertSyncError: delta.lastAlertSyncError,
    updatedAtIso: afterIso,
  };
  await ctx.setState(STATE_KEY, updated);

  if (!reachedCap && nextTargetMs !== null && ctx.scheduleNextTick) {
    const nextWindowKey = computeRecurringWindowKey(
      existing.jobId,
      nextTargetMs,
      existing.intervalSec,
    );
    await ctx.scheduleNextTick(nextTargetMs, existing.generation, nextWindowKey);
  }

  return { executed: true, reason: delta.ok ? "executed" : "executed_with_error", state: updated };
}

/**
 * Executes a single on-demand manual/verification run immediately WITHOUT altering
 * `generation`, `runsCompleted` (`maxRuns` quota), `lastWindowKey`, or `nextRunAtIso` —
 * preserving the live scheduled loop intact.
 */
export async function triggerRecurringJobOnce<TChannel extends string = string>(
  ctx: RecurringJobContext,
  gateway: ExternalEffectsGateway<TChannel>,
  opts: { nonce?: string } = {},
): Promise<{
  executed: boolean;
  reason: string;
  windowKey: string | null;
  state: RecurringJobState<TChannel> | null;
}> {
  const existing = await ctx.getState<RecurringJobState<TChannel>>(STATE_KEY);
  if (!existing) {
    return { executed: false, reason: "not_found", windowKey: null, state: null };
  }
  const nowMs = await ctx.nowMs();
  const defaultNonce = `${nowMs}_${(existing.manualRunsCompleted ?? 0) + 1}`;
  const rawNonce = opts.nonce ?? defaultNonce;
  const cleanPrefix = rawNonce.replace(/[^a-zA-Z0-9:_-]/g, "_").slice(0, 32) || "nonce";
  const nonceDigest = createHash("sha256").update(rawNonce).digest("hex").slice(0, 24);
  const windowKey = `${existing.jobId}:manual:${cleanPrefix}_${nonceDigest}`;
  const seenManualKeys = existing.recentManualWindowKeys ?? [];
  if (seenManualKeys.includes(windowKey)) {
    return {
      executed: false,
      reason: "duplicate_manual_nonce",
      windowKey,
      state: existing,
    };
  }

  const delta = await executeRecurringAction(ctx, gateway, existing, windowKey);
  const afterIso = new Date(await ctx.nowMs()).toISOString();
  const nextManualKeys = [...seenManualKeys, windowKey].slice(-64);

  const updated: RecurringJobState<TChannel> = {
    ...existing,
    manualRunsCompleted: (existing.manualRunsCompleted ?? 0) + 1,
    recentManualWindowKeys: nextManualKeys,
    consecutiveFailures: delta.consecutiveFailures,
    failuresTotal: delta.failuresTotal,
    alertOpen: delta.alertOpen,
    lastRunAtIso: afterIso,
    lastSuccessAtIso: delta.ok ? afterIso : existing.lastSuccessAtIso,
    lastOutcome: delta.outcome,
    lastDurationMs: delta.durationMs,
    lastExecutedHost: delta.executedHost,
    lastSummary: delta.summary,
    lastError: delta.error,
    lastAuditError: delta.lastAuditError,
    lastAlertSyncError: delta.lastAlertSyncError,
    updatedAtIso: afterIso,
  };
  await ctx.setState(STATE_KEY, updated);

  return {
    executed: true,
    reason: delta.ok ? "triggered_ok" : "triggered_with_error",
    windowKey,
    state: updated,
  };
}
