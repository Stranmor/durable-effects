import {
  ExternalEffectsGateway,
  computeCanonicalContentSha256,
  normalizeContentSha256,
} from "../effects/gateway.ts";
import type { EffectExecutionOutcome } from "../effects/types.ts";
import { evaluateQuietHours } from "./quiet-hours.ts";

/**
 * Minimal durable execution context implemented identically by:
 * 1. Production durable engines (e.g. Restate Virtual Objects, Temporal workflows, custom PG runners)
 * 2. Deterministic Simulation Testing (`SimulatedClusterWorld`)
 *
 * Keeping state machines 100% pure over this interface guarantees ZERO drift
 * between chaos verification and production execution.
 */
export interface DurableExecutionContext {
  readonly key: string;
  nowMs(): Promise<number>;
  sleepUntil(targetMs: number, reason: string): Promise<void>;
  /**
   * Optional lock-free durable delayed wakeup (e.g. delayed self-send in Virtual Objects)
   * so `cancel()` executes immediately without blocking behind a long exclusive sleep lock.
   */
  scheduleWakeup?(targetMs: number, reason: string, payload: unknown): Promise<void>;
  runStep<T>(name: string, fn: () => Promise<T>): Promise<T>;
  getState<T>(name: string): Promise<T | null>;
  setState<T>(name: string, value: T): Promise<void>;
}

export type ObligationLifecycle =
  | "pending"
  | "sleeping_scheduled"
  | "sleeping_quiet_hours"
  | "executing"
  | "finalizing"
  | "completed"
  | "completed_with_hold"
  | "failed_terminal"
  | "cancelled";

export interface ObligationLegSpec<TChannel extends string = string> {
  readonly legId: string;
  readonly channel: TChannel;
  readonly payload: Record<string, unknown>;
}

export interface ObligationLegSummary<TChannel extends string = string> {
  readonly legId: string;
  readonly channel: TChannel;
  readonly outcome: EffectExecutionOutcome<TChannel>["outcome"];
  readonly externalId: string | null;
  readonly externalUrl: string | null;
  readonly alreadyExecuted: boolean;
  readonly requiresRepair: boolean;
  readonly error: string | null;
}

export interface ObligationInput<TChannel extends string = string> {
  readonly scope: string;
  readonly entityId: string;
  readonly contentSha256: string;
  readonly executionMode: "immediate" | "scheduled" | "quiet_hours_aware";
  readonly scheduledForIso?: string | null;
  readonly quietHours?: {
    readonly enabled: boolean;
    readonly utcOffsetMinutes?: number;
    readonly startHour?: number;
    readonly endHour?: number;
    readonly releaseTimeHHMM?: string;
  };
  readonly legs: readonly ObligationLegSpec<TChannel>[];
  /** Optional channel for automatic escalation when any leg enters `ambiguous_hold` or `failed_terminal`. */
  readonly escalationChannel?: TChannel;
  /** Optional channel for final completion/status callback (e.g. UI card update or webhook ack). */
  readonly finalizeChannel?: TChannel;
  readonly finalizePayload?: Record<string, unknown>;
  /**
   * Optional domain predicate classifying terminal leg errors as upstream cancellations
   * (so all-cancelled legs transition cleanly to `cancelled` while still running `finalizeChannel`).
   */
  readonly isCancellationError?: (error: string | null) => boolean;
}

export interface ObligationState<TChannel extends string = string> {
  readonly obligationKey: string;
  readonly scope: string;
  readonly entityId: string;
  readonly contentSha256: string;
  readonly lifecycle: ObligationLifecycle;
  readonly scheduledWakeupIso: string | null;
  readonly startedAtIso: string;
  readonly updatedAtIso: string;
  readonly completedAtIso: string | null;
  readonly legs: Record<string, ObligationLegSummary<TChannel>>;
  readonly finalized: boolean;
  readonly escalationEmitted: boolean;
  readonly attempts: number;
}

const STATE_KEY = "obligation";

function isConfirmedOutcome(outcome: EffectExecutionOutcome["outcome"]): boolean {
  return (
    outcome === "confirmed_fresh" ||
    outcome === "confirmed_cached" ||
    outcome === "confirmed_via_readback"
  );
}

/**
 * Marks a pending or sleeping obligation as cancelled so its delayed wakeup becomes a no-op.
 * Obligations already in `executing`, `finalizing`, or any terminal state cannot be cancelled
 * retroactively and are returned unchanged.
 */
export async function cancelObligation<TChannel extends string = string>(
  ctx: DurableExecutionContext,
): Promise<ObligationState<TChannel> | null> {
  const existing = await ctx.getState<ObligationState<TChannel>>(STATE_KEY);
  if (!existing) return null;
  if (
    existing.lifecycle !== "pending" &&
    existing.lifecycle !== "sleeping_scheduled" &&
    existing.lifecycle !== "sleeping_quiet_hours"
  ) {
    return existing;
  }
  const nowIso = new Date(await ctx.nowMs()).toISOString();
  const updated: ObligationState<TChannel> = {
    ...existing,
    lifecycle: "cancelled",
    scheduledWakeupIso: null,
    updatedAtIso: nowIso,
    completedAtIso: nowIso,
  };
  await ctx.setState(STATE_KEY, updated);
  return updated;
}

/**
 * Executes a durable multi-leg external obligation end-to-end:
 * 1. Fail-closed identity guard (`contentSha256`) across ALL lifecycle states.
 * 2. Idempotent terminal short-circuit (duplicate triggers return saved terminal state).
 * 3. Durable wait for explicit schedule and/or quiet hours (lock-free `scheduleWakeup` when available).
 * 4. Step-by-step leg execution through `ExternalEffectsGateway` (readback-first / at-most-once).
 * 5. `finalizing` barrier verifying escalation + final status callback outcomes before marking terminal.
 */
export async function runObligationWorkflow<TChannel extends string = string>(
  ctx: DurableExecutionContext,
  gateway: ExternalEffectsGateway<TChannel>,
  input: ObligationInput<TChannel>,
): Promise<ObligationState<TChannel>> {
  const normalizedContentSha256 = normalizeContentSha256(input.contentSha256);
  const existing = await ctx.getState<ObligationState<TChannel>>(STATE_KEY);

  // Fail-closed identity guard in ALL lifecycle states (including sleeping and finalizing)
  if (existing && existing.contentSha256 !== normalizedContentSha256) {
    throw new Error(
      `Fail-closed: Obligation key "${ctx.key}" already bound to contentSha256=${existing.contentSha256} (lifecycle=${existing.lifecycle}), refusing ${normalizedContentSha256}`,
    );
  }
  if (
    existing &&
    existing.completedAtIso !== null &&
    (existing.lifecycle === "completed" ||
      existing.lifecycle === "completed_with_hold" ||
      existing.lifecycle === "failed_terminal" ||
      existing.lifecycle === "cancelled")
  ) {
    return existing;
  }

  const nowMs = await ctx.nowMs();
  const nowIso = new Date(nowMs).toISOString();

  let state: ObligationState<TChannel> = existing
    ? {
        ...existing,
        attempts: existing.attempts + 1,
        updatedAtIso: nowIso,
      }
    : {
        obligationKey: ctx.key,
        scope: input.scope,
        entityId: input.entityId,
        contentSha256: normalizedContentSha256,
        lifecycle: "pending",
        scheduledWakeupIso: input.scheduledForIso ?? null,
        startedAtIso: nowIso,
        updatedAtIso: nowIso,
        completedAtIso: null,
        legs: {},
        finalized: false,
        escalationEmitted: false,
        attempts: 1,
      };
  await ctx.setState(STATE_KEY, state);

  // Once an obligation enters `executing` or `finalizing`, it NEVER regresses its lifecycle back
  // into `sleeping_scheduled` or `sleeping_quiet_hours` (so `cancelObligation()` can never
  // retroactively cancel an obligation whose legs may already have started externally).
  // - In `finalizing`: all external legs already finished; never sleep for quiet hours so
  //   internal escalation and `sync:finalize` settle immediately.
  // - In `executing`: if a pre-send retry crosses into quiet hours before remaining legs fire,
  //   defer until release time while preserving `lifecycle: "executing"` (non-cancellable).
  const hasStartedExecution =
    state.lifecycle === "executing" || state.lifecycle === "finalizing";

  // Step 1: Explicit scheduled time wakeup (only before execution starts)
  if (!hasStartedExecution && input.scheduledForIso) {
    const schedMs = Date.parse(input.scheduledForIso);
    const currentMs = await ctx.nowMs();
    if (Number.isFinite(schedMs) && schedMs > currentMs) {
      state = {
        ...state,
        lifecycle: "sleeping_scheduled",
        scheduledWakeupIso: new Date(schedMs).toISOString(),
        updatedAtIso: new Date(currentMs).toISOString(),
      };
      await ctx.setState(STATE_KEY, state);
      const reason = `scheduled_obligation:${input.scope}:${input.entityId}`;
      if (ctx.scheduleWakeup && schedMs - currentMs > 5_000) {
        await ctx.scheduleWakeup(schedMs, reason, input);
        return state;
      }
      await ctx.sleepUntil(schedMs, reason);
    }
  }

  // Step 2: Quiet-hours deferral before execution starts (unless `immediate`).
  // Once an obligation is in `executing`, check per-leg below so already-in-flight or held legs
  // recover immediately via readback / escalation without sleeping 11 hours, while brand-new
  // unstarted legs still defer until the legal window while preserving `lifecycle: "executing"`.
  const deferIfInQuietHours = async (preserveExecuting: boolean): Promise<boolean> => {
    if (!input.quietHours?.enabled || input.executionMode === "immediate") return false;
    const currentMs = await ctx.nowMs();
    const quiet = evaluateQuietHours({
      nowMs: currentMs,
      audience: "respect_window",
      utcOffsetMinutes: input.quietHours.utcOffsetMinutes ?? 0,
      quietStartHour: input.quietHours.startHour ?? 22,
      quietEndHour: input.quietHours.endHour ?? 9,
      releaseTimeHHMM: input.quietHours.releaseTimeHHMM ?? "09:00",
    });
    if (!quiet.inQuietHours || quiet.deferUntilMs === null) return false;
    state = {
      ...state,
      lifecycle: preserveExecuting ? "executing" : "sleeping_quiet_hours",
      scheduledWakeupIso: quiet.deferUntilIso,
      updatedAtIso: new Date(currentMs).toISOString(),
    };
    await ctx.setState(STATE_KEY, state);
    const reason = `quiet_hours_defer:${input.scope}:${input.entityId}`;
    if (ctx.scheduleWakeup && quiet.deferUntilMs - currentMs > 5_000) {
      await ctx.scheduleWakeup(quiet.deferUntilMs, reason, input);
      return true;
    }
    await ctx.sleepUntil(quiet.deferUntilMs, reason);
    return false;
  };

  if (!hasStartedExecution) {
    const suspended = await deferIfInQuietHours(false);
    if (suspended) return state;
  }

  // Re-check cancellation after wakeup
  const postWake = await ctx.getState<ObligationState<TChannel>>(STATE_KEY);
  if (postWake?.lifecycle === "cancelled") {
    return postWake;
  }

  if (state.lifecycle !== "finalizing") {
    const execStartMs = await ctx.nowMs();
    state = {
      ...state,
      lifecycle: "executing",
      scheduledWakeupIso: null,
      updatedAtIso: new Date(execStartMs).toISOString(),
    };
    await ctx.setState(STATE_KEY, state);
  }

  // Step 3: Execute every requested leg durably via ExternalEffectsGateway.
  const seenLegIds = new Set<string>();
  for (const leg of input.legs) {
    if (seenLegIds.has(leg.legId)) {
      throw new RangeError(`Duplicate legId in runObligationWorkflow: "${leg.legId}"`);
    }
    seenLegIds.add(leg.legId);
  }
  const updatedLegs: Record<string, ObligationLegSummary<TChannel>> = { ...state.legs };

  for (const leg of input.legs) {
    const prevLeg = updatedLegs[leg.legId];
    if (
      prevLeg &&
      (prevLeg.outcome === "confirmed_fresh" ||
        prevLeg.outcome === "confirmed_cached" ||
        prevLeg.outcome === "confirmed_via_readback" ||
        prevLeg.outcome === "ambiguous_hold" ||
        prevLeg.outcome === "failed_terminal")
    ) {
      continue;
    }

    const legContentSha256 = computeCanonicalContentSha256({
      parentContentSha256: normalizedContentSha256,
      legId: leg.legId,
      channel: leg.channel,
      payload: leg.payload,
    });

    // If we crossed into quiet hours before finishing all legs:
    // - For an already `in_flight_unknown` / `ambiguous_hold` / terminal leg, run `reconcileExisting()`
    //   immediately so readback confirmation & escalation NEVER sleep 11 hours, while guaranteeing
    //   ZERO fresh external writes inside quiet hours.
    // - If the leg has not started remotely (or readback proves it was never written), defer cleanly
    //   until the next legal window while preserving `lifecycle: "executing"` (non-cancellable).
    if (input.quietHours?.enabled && input.executionMode !== "immediate") {
      const checkMs = await ctx.nowMs();
      const quietCheck = evaluateQuietHours({
        nowMs: checkMs,
        audience: "respect_window",
        utcOffsetMinutes: input.quietHours.utcOffsetMinutes ?? 0,
        quietStartHour: input.quietHours.startHour ?? 22,
        quietEndHour: input.quietHours.endHour ?? 9,
        releaseTimeHHMM: input.quietHours.releaseTimeHHMM ?? "09:00",
      });
      if (quietCheck.inQuietHours) {
        const legIntent = {
          scope: input.scope,
          entityId: `${input.entityId}:${leg.legId}`,
          channel: leg.channel,
          contentSha256: legContentSha256,
          payload: leg.payload,
        };
        const reconciled = await ctx.runStep<EffectExecutionOutcome<TChannel> | null>(
          `leg:${leg.legId}:reconcile:a${state.attempts}`,
          async () => {
            const existingRec = await gateway.inspectEffect(legIntent);
            if (
              existingRec === null ||
              (existingRec.status !== "in_flight_unknown" &&
                existingRec.status !== "ambiguous_hold" &&
                existingRec.status !== "confirmed" &&
                existingRec.status !== "failed_terminal")
            ) {
              return null;
            }
            return gateway.reconcileExisting(legIntent);
          },
        );
        if (reconciled !== null) {
          updatedLegs[leg.legId] = {
            legId: leg.legId,
            channel: leg.channel,
            outcome: reconciled.outcome,
            externalId: reconciled.externalId,
            externalUrl: reconciled.externalUrl,
            alreadyExecuted: reconciled.alreadyExecuted,
            requiresRepair: reconciled.requiresRepair,
            error: reconciled.error,
          };
          state = {
            ...state,
            legs: { ...updatedLegs },
            updatedAtIso: new Date(await ctx.nowMs()).toISOString(),
          };
          await ctx.setState(STATE_KEY, state);
          continue;
        }
        const suspended = await deferIfInQuietHours(true);
        if (suspended) return state;
      }
    }

    const outcome = await ctx.runStep<EffectExecutionOutcome<TChannel>>(
      `leg:${leg.legId}`,
      async () => {
        return gateway.execute({
          scope: input.scope,
          entityId: `${input.entityId}:${leg.legId}`,
          channel: leg.channel,
          contentSha256: legContentSha256,
          payload: leg.payload,
        });
      },
    );

    updatedLegs[leg.legId] = {
      legId: leg.legId,
      channel: leg.channel,
      outcome: outcome.outcome,
      externalId: outcome.externalId,
      externalUrl: outcome.externalUrl,
      alreadyExecuted: outcome.alreadyExecuted,
      requiresRepair: outcome.requiresRepair,
      error: outcome.error,
    };
    state = {
      ...state,
      legs: { ...updatedLegs },
      updatedAtIso: new Date(await ctx.nowMs()).toISOString(),
    };
    await ctx.setState(STATE_KEY, state);
  }

  const summaries = input.legs
    .map((l) => updatedLegs[l.legId])
    .filter((s): s is ObligationLegSummary<TChannel> => Boolean(s));

  const allCancelledBySource =
    typeof input.isCancellationError === "function" &&
    summaries.length > 0 &&
    summaries.every(
      (s) => s.outcome === "failed_terminal" && input.isCancellationError!(s.error),
    );

  const anyHoldOrTerminal = !allCancelledBySource && summaries.some((s) => s.requiresRepair);
  const allTerminalFailed =
    !allCancelledBySource &&
    summaries.length > 0 &&
    summaries.every((s) => s.outcome === "failed_terminal");

  let finalLifecycle: ObligationLifecycle = allCancelledBySource
    ? "cancelled"
    : allTerminalFailed
      ? "failed_terminal"
      : anyHoldOrTerminal
        ? "completed_with_hold"
        : "completed";

  // Keep lifecycle in `finalizing` until BOTH escalation and finalization commit so a crash
  // right before Step 5 never leaves the final status callback unsynced.
  state = {
    ...state,
    lifecycle: "finalizing",
    updatedAtIso: new Date(await ctx.nowMs()).toISOString(),
  };
  await ctx.setState(STATE_KEY, state);

  // Step 4: Automatic escalation if any leg entered ambiguous_hold or failed_terminal
  if (anyHoldOrTerminal && input.escalationChannel && !state.escalationEmitted) {
    const repairItems = summaries.filter((s) => s.requiresRepair);
    const escHash = computeCanonicalContentSha256({
      scope: input.scope,
      entityId: input.entityId,
      repairItems: repairItems.map((r) => ({ l: r.legId, c: r.channel, o: r.outcome, e: r.error })),
    });
    const escOutcome = await ctx.runStep<EffectExecutionOutcome<TChannel>>(
      "emit:escalation",
      async () => {
        return gateway.execute({
          scope: input.scope,
          entityId: `${input.entityId}:escalation`,
          channel: input.escalationChannel!,
          contentSha256: escHash,
          payload: {
            scope: input.scope,
            entityId: input.entityId,
            repairItems,
          },
        });
      },
    );
    const escalationConfirmed = isConfirmedOutcome(escOutcome.outcome);
    state = {
      ...state,
      escalationEmitted: escalationConfirmed,
      updatedAtIso: new Date(await ctx.nowMs()).toISOString(),
    };
    await ctx.setState(STATE_KEY, state);
  }

  // Step 5: Guaranteed finalization callback (e.g. status card update / completion webhook)
  if (input.finalizeChannel && !state.finalized) {
    const finalPayload = {
      ...(input.finalizePayload ?? {}),
      scope: input.scope,
      entityId: input.entityId,
      finalLifecycle,
      legs: state.legs,
    };
    const finalHash = computeCanonicalContentSha256(finalPayload);
    const finOutcome = await ctx.runStep<EffectExecutionOutcome<TChannel>>(
      "sync:finalize",
      async () => {
        return gateway.execute({
          scope: input.scope,
          entityId: `${input.entityId}:finalize`,
          channel: input.finalizeChannel!,
          contentSha256: finalHash,
          payload: finalPayload,
        });
      },
    );
    const finalizedConfirmed = isConfirmedOutcome(finOutcome.outcome);
    if (!finalizedConfirmed && finalLifecycle === "completed") {
      finalLifecycle = "completed_with_hold";
    }
    state = {
      ...state,
      finalized: finalizedConfirmed,
      updatedAtIso: new Date(await ctx.nowMs()).toISOString(),
    };
    await ctx.setState(STATE_KEY, state);
  } else if (!input.finalizeChannel) {
    state = { ...state, finalized: true };
  }

  const doneIso = new Date(await ctx.nowMs()).toISOString();
  state = {
    ...state,
    lifecycle: finalLifecycle,
    completedAtIso: doneIso,
    updatedAtIso: doneIso,
  };
  await ctx.setState(STATE_KEY, state);
  return state;
}
