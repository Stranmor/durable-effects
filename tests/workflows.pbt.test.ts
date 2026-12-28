import { describe, expect, test } from "bun:test";
import * as fc from "fast-check";
import {
  ExternalEffectsGateway,
  InMemoryEffectLedger,
  computeCanonicalContentSha256,
  type EffectAdapterError,
} from "../src/effects/index.ts";
import {
  cancelObligation,
  computeNextWindowTargetMs,
  computeRecurringWindowKey,
  evaluateQuietHours,
  getOffsetDateParts,
  isHourInQuietWindow,
  pauseRecurringJob,
  resumeRecurringJob,
  runObligationWorkflow,
  runRecurringJobTick,
  scheduleRecurringJob,
  triggerRecurringJobOnce,
  type DurableExecutionContext,
  type ObligationInput,
  type RecurringJobContext,
} from "../src/workflows/index.ts";

describe("Workflows — Quiet Hours, Multi-Leg Obligations & Epoch-Fenced Recurring Scheduler", () => {
  test("PBT: evaluateQuietHours guarantees strict forward progress, legal release hour, and 24/7 bypass across all UTC offsets and release times", async () => {
    await fc.assert(
      fc.property(
        fc.integer({ min: Date.UTC(2025, 0, 1), max: Date.UTC(2028, 0, 1) }),
        fc.integer({ min: -720, max: 840 }),
        fc.integer({ min: 0, max: 23 }),
        fc.integer({ min: 0, max: 23 }),
        fc.integer({ min: 0, max: 59 }),
        fc.constantFrom<"respect_window" | "bypass_24x7">("respect_window", "bypass_24x7"),
        (nowMs, utcOffsetMinutes, startHour, endHour, releaseMinute, audience) => {
          const releaseTimeHHMM = `${String(endHour).padStart(2, "0")}:${String(releaseMinute).padStart(2, "0")}`;
          const decision = evaluateQuietHours({
            nowMs,
            audience,
            utcOffsetMinutes,
            quietStartHour: startHour,
            quietEndHour: endHour,
            releaseTimeHHMM,
          });
          if (audience === "bypass_24x7" || startHour === endHour) {
            expect(decision.inQuietHours).toBe(false);
            expect(decision.deferUntilMs).toBeNull();
            return;
          }
          if (decision.inQuietHours) {
            expect(decision.deferUntilMs).not.toBeNull();
            expect(decision.deferUntilMs!).toBeGreaterThan(nowMs);
            expect(decision.deferUntilMs! - nowMs).toBeLessThanOrEqual(24 * 60 * 60 * 1000);
            const releaseParts = getOffsetDateParts(decision.deferUntilMs!, utcOffsetMinutes);
            expect(isHourInQuietWindow(releaseParts.hour, startHour, endHour)).toBe(false);
            expect(releaseParts.minute).toBe(releaseMinute);
          } else {
            expect(decision.deferUntilMs).toBeNull();
          }
        },
      ),
      { numRuns: 300 },
    );
  });

  test("PBT: RecurringJob enforces epoch fencing, monotonic window rejection (stale T1 < T2), window dedup, and preservePaused", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 30, max: 3600 }),
        fc.integer({ min: 2, max: 5 }),
        async (intervalSec, maxRuns) => {
          const stateMap = new Map<string, unknown>();
          let nowMs = Date.UTC(2026, 5, 1, 10, 0, 0);
          let execCount = 0;
          const scheduledTicks: { targetMs: number; gen: number; windowKey: string }[] = [];

          const ledger = new InMemoryEffectLedger<"canary">();
          const gateway = new ExternalEffectsGateway<"canary">({
            ledger,
            adapters: {
              canary: {
                channel: "canary",
                deliveryClass: "idempotent_native",
                execute: async () => {
                  execCount++;
                  return { externalId: `run_${execCount}`, externalUrl: null };
                },
              },
            },
            now: () => new Date(nowMs),
          });

          const ctx: RecurringJobContext = {
            key: "job:pbt",
            nowMs: async () => nowMs,
            sleepUntil: async () => {},
            runStep: async (_name, fn) => fn(),
            getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
            setState: async <T>(k: string, v: T) => {
              stateMap.set(k, v);
            },
            scheduleNextTick: async (targetMs, gen, windowKey) => {
              scheduledTicks.push({ targetMs, gen, windowKey });
            },
          };

          const s1 = await scheduleRecurringJob(ctx, {
            jobId: "job-pbt",
            scope: "ops",
            mode: "effect_channel",
            channel: "canary",
            intervalSec,
            startImmediately: true,
            maxRuns,
          });
          expect(s1.generation).toBe(1);

          // Pause bumps generation to 2 -> stale tick with gen=1 MUST be a strict no-op!
          const paused = await pauseRecurringJob(ctx, { reason: "maintenance" });
          expect(paused?.lifecycle).toBe("paused");
          expect(paused?.generation).toBe(2);

          const staleTick = await runRecurringJobTick(ctx, gateway, { expectedGeneration: 1 });
          expect(staleTick.executed).toBe(false);
          expect(execCount).toBe(0);

          // Auto-heal with preservePaused=true MUST NOT unpause operator-paused job!
          const preserved = await scheduleRecurringJob(ctx, {
            jobId: "job-pbt",
            scope: "ops",
            mode: "effect_channel",
            channel: "canary",
            intervalSec,
            preservePaused: true,
            maxRuns,
          });
          expect(preserved.lifecycle).toBe("paused");

          // Resume bumps generation to 3
          const resumed = await resumeRecurringJob(ctx);
          expect(resumed?.generation).toBe(3);

          const executedWindows: string[] = [];
          for (let i = 0; i < maxRuns; i++) {
            nowMs = computeNextWindowTargetMs(nowMs, intervalSec) + 500;
            const wk = computeRecurringWindowKey("job-pbt", nowMs, intervalSec);
            const t1 = await runRecurringJobTick(ctx, gateway, { expectedGeneration: 3, windowKey: wk });
            expect(t1.executed).toBe(true);
            executedWindows.push(wk);

            // Duplicate tick in the exact same window is a strict no-op!
            const tDup = await runRecurringJobTick(ctx, gateway, { expectedGeneration: 3, windowKey: wk });
            expect(tDup.executed).toBe(false);

            // Delayed out-of-order tick from an OLDER window (T1 < T2) MUST be rejected with 0 writes & 0 schedule forks!
            if (executedWindows.length >= 2) {
              const schedBefore = scheduledTicks.length;
              const staleOld = await runRecurringJobTick(ctx, gateway, {
                expectedGeneration: 3,
                windowKey: executedWindows[0]!,
              });
              expect(staleOld.executed).toBe(false);
              expect(staleOld.state?.lastWindowKey).toBe(wk);
              expect(scheduledTicks.length).toBe(schedBefore);
            }
          }

          expect(execCount).toBe(maxRuns);
          const finalState = await ctx.getState<{ lifecycle: string }>("recurring_job");
          expect(finalState?.lifecycle).toBe("completed");
        },
      ),
      { numRuns: 40 },
    );
  });

  test("RecurringJob: manual triggerRecurringJobOnce preserves generation, nextRunAtIso & maxRuns quota and records audit/alert errors", async () => {
    const stateMap = new Map<string, unknown>();
    const nowMs = Date.UTC(2026, 5, 1, 12, 0, 0);
    let taskRuns = 0;
    const alerts: string[] = [];

    const ctx: RecurringJobContext = {
      key: "job:sync",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
      executeTask: async () => {
        taskRuns++;
        return {
          ok: taskRuns !== 1,
          durationMs: 12,
          executedHost: "worker-1",
          summary: taskRuns === 1 ? null : "synced",
          error: taskRuns === 1 ? "transient_timeout" : null,
        };
      },
      recordAudit: async () => {
        if (taskRuns === 1) throw new Error("telemetry_db_timeout");
      },
      onAlertSync: async ({ ok }) => {
        alerts.push(ok ? "resolved" : "opened");
        return { synced: true, action: ok ? "resolved" : "opened" };
      },
    };
    const gw = new ExternalEffectsGateway({ ledger: new InMemoryEffectLedger(), adapters: {} });

    const s0 = await scheduleRecurringJob(ctx, {
      jobId: "sync-1",
      scope: "ops",
      mode: "custom_task",
      taskName: "sync_catalog",
      intervalSec: 300,
      maxRuns: 2,
      alertAfterConsecutiveFailures: 1,
    });
    const origNextRun = s0.nextRunAtIso;

    // Trigger 1 fails -> opens alert, surfaces lastAuditError durably, does NOT consume scheduled runsCompleted!
    const t1 = await triggerRecurringJobOnce(ctx, gw, { nonce: "manual-1" });
    expect(t1.executed).toBe(true);
    expect(t1.state?.alertOpen).toBe(true);
    expect(t1.state?.generation).toBe(1);
    expect(t1.state?.runsCompleted).toBe(0);
    expect(t1.state?.manualRunsCompleted).toBe(1);
    expect(t1.state?.lastAuditError).toContain("telemetry_db_timeout");
    expect(t1.state?.nextRunAtIso).toBe(origNextRun);

    const t2 = await triggerRecurringJobOnce(ctx, gw, { nonce: "manual-2" });
    expect(t2.executed).toBe(true);
    expect(t2.state?.alertOpen).toBe(false);
    expect(t2.state?.consecutiveFailures).toBe(0);
    expect(t2.state?.runsCompleted).toBe(0);
    expect(t2.state?.manualRunsCompleted).toBe(2);
    expect(t2.state?.lastAuditError).toBeNull();
    expect(alerts).toEqual(["opened", "resolved"]);

    // Replaying an already-completed manual nonce is strictly idempotent (zero double-counting!)
    const t2Replay = await triggerRecurringJobOnce(ctx, gw, { nonce: "manual-2" });
    expect(t2Replay.executed).toBe(false);
    expect(t2Replay.reason).toBe("duplicate_manual_nonce");
    expect(t2Replay.state?.manualRunsCompleted).toBe(2);
    expect(t2Replay.state?.failuresTotal).toBe(t2.state?.failuresTotal);

    // Distinct nonces with identical sanitized prefixes or punctuation MUST NOT collide
    const tPunctA = await triggerRecurringJobOnce(ctx, gw, { nonce: "a/b" });
    const tPunctB = await triggerRecurringJobOnce(ctx, gw, { nonce: "a?b" });
    expect(tPunctA.executed).toBe(true);
    expect(tPunctB.executed).toBe(true);
    expect(tPunctA.windowKey).not.toBe(tPunctB.windowKey);

    const longPrefix = "x".repeat(70);
    const tLongA = await triggerRecurringJobOnce(ctx, gw, { nonce: `${longPrefix}-1` });
    const tLongB = await triggerRecurringJobOnce(ctx, gw, { nonce: `${longPrefix}-2` });
    expect(tLongA.executed).toBe(true);
    expect(tLongB.executed).toBe(true);
    expect(tLongA.windowKey).not.toBe(tLongB.windowKey);
  });

  test("runObligationWorkflow: lock-free cancel while sleeping, refusal to cancel once executing, and finalizeChannel verification", async () => {
    const stateMap = new Map<string, unknown>();
    let nowMs = Date.UTC(2026, 5, 1, 23, 15, 0);
    let scheduledTargetMs = 0;
    let writes = 0;

    const ledger = new InMemoryEffectLedger<"webhook" | "finalize">();
    const gateway = new ExternalEffectsGateway<"webhook" | "finalize">({
      ledger,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            writes++;
            return { externalId: "w1", externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
        finalize: {
          channel: "finalize",
          deliveryClass: "at_most_once_strict",
          execute: async () => ({ externalId: "f1", externalUrl: null }),
        },
      },
      now: () => new Date(nowMs),
    });

    const ctx: DurableExecutionContext = {
      key: "acme:order-500",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      scheduleWakeup: async (targetMs) => {
        scheduledTargetMs = targetMs;
      },
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
    };

    const input: ObligationInput<"webhook" | "finalize"> = {
      scope: "acme",
      entityId: "order-500",
      contentSha256: computeCanonicalContentSha256({ order: 500 }),
      executionMode: "quiet_hours_aware",
      quietHours: { enabled: true, utcOffsetMinutes: 0, startHour: 22, endHour: 9, releaseTimeHHMM: "09:00" },
      legs: [{ legId: "primary", channel: "webhook", payload: { ok: true } }],
    };

    const sleeping = await runObligationWorkflow(ctx, gateway, input);
    expect(sleeping.lifecycle).toBe("sleeping_quiet_hours");
    expect(scheduledTargetMs).toBe(Date.UTC(2026, 5, 2, 9, 0, 0));

    // Conflicting contentSha256 while sleeping fails closed
    await expect(
      runObligationWorkflow(ctx, gateway, { ...input, contentSha256: "f".repeat(64) }),
    ).rejects.toThrow("Fail-closed");

    // Cancel immediately while sleeping
    const cancelled = await cancelObligation<"webhook" | "finalize">(ctx);
    expect(cancelled?.lifecycle).toBe("cancelled");

    // Delayed wakeup observes cancelled state and executes 0 writes
    nowMs = scheduledTargetMs;
    const afterWake = await runObligationWorkflow(ctx, gateway, input);
    expect(afterWake.lifecycle).toBe("cancelled");
    expect(writes).toBe(0);

    // 2. Obligation already in `executing` CANNOT be cancelled retroactively
    const execStateMap = new Map<string, unknown>();
    const cancelAttemptsDuringExec: (string | null)[] = [];
    const execCtx: DurableExecutionContext = {
      key: "acme:order-501",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async (_n, fn) => {
        const res = await cancelObligation<"webhook" | "finalize">(execCtx);
        cancelAttemptsDuringExec.push(res?.lifecycle ?? null);
        return fn();
      },
      getState: async <T>(k: string) => (execStateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        execStateMap.set(k, v);
      },
    };
    const doneExec = await runObligationWorkflow(execCtx, gateway, {
      ...input,
      entityId: "order-501",
      executionMode: "immediate",
      contentSha256: computeCanonicalContentSha256({ order: 501 }),
    });
    expect(cancelAttemptsDuringExec).toEqual(["executing"]);
    expect(doneExec.lifecycle).toBe("completed");
    expect(writes).toBe(1);

    // 3. Configurable `isCancellationError` STILL runs `finalizeChannel` AND failed `sync:finalize` never reports green `completed`
    let finalizeCalls = 0;
    const finLedger = new InMemoryEffectLedger<"webhook" | "finalize">();
    const finGateway = new ExternalEffectsGateway<"webhook" | "finalize">({
      ledger: finLedger,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async (intent) => {
            if (intent.payload.cancel) {
              const e: EffectAdapterError = new Error("upstream_cancelled_410");
              e.definiteNotSent = true;
              e.terminal = true;
              throw e;
            }
            return { externalId: "w_ok", externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
        finalize: {
          channel: "finalize",
          deliveryClass: "at_most_once_strict",
          execute: async (intent) => {
            finalizeCalls++;
            if (intent.payload.failFinalize) {
              const e: EffectAdapterError = new Error("finalize_timeout_504");
              e.ambiguous = true;
              throw e;
            }
            return { externalId: `fin_${finalizeCalls}`, externalUrl: null };
          },
        },
      },
    });

    const cancelMap = new Map<string, unknown>();
    const cancelCtx: DurableExecutionContext = {
      key: "acme:order-502",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (cancelMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        cancelMap.set(k, v);
      },
    };
    const cancelledBySource = await runObligationWorkflow(cancelCtx, finGateway, {
      scope: "acme",
      entityId: "order-502",
      contentSha256: computeCanonicalContentSha256({ order: 502 }),
      executionMode: "immediate",
      legs: [{ legId: "l1", channel: "webhook", payload: { cancel: true } }],
      finalizeChannel: "finalize",
      isCancellationError: (err) => err === "upstream_cancelled_410",
    });
    expect(cancelledBySource.lifecycle).toBe("cancelled");
    expect(cancelledBySource.finalized).toBe(true);
    expect(finalizeCalls).toBe(1);

    // Failed sync:finalize MUST NOT mark finalized=true or green completed
    const brokenFinMap = new Map<string, unknown>();
    const brokenFinCtx: DurableExecutionContext = {
      key: "acme:order-503",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (brokenFinMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        brokenFinMap.set(k, v);
      },
    };
    const brokenFin = await runObligationWorkflow(brokenFinCtx, finGateway, {
      scope: "acme",
      entityId: "order-503",
      contentSha256: computeCanonicalContentSha256({ order: 503 }),
      executionMode: "immediate",
      legs: [{ legId: "l1", channel: "webhook", payload: { cancel: false } }],
      finalizeChannel: "finalize",
      finalizePayload: { failFinalize: true },
    });
    expect(brokenFin.finalized).toBe(false);
    expect(brokenFin.lifecycle).toBe("completed_with_hold");
  });

  test("runObligationWorkflow: crash-recovery retry across quiet-hours boundary NEVER regresses executing/finalizing back to sleeping_quiet_hours", async () => {
    const stateMap = new Map<string, unknown>();
    // Starts at 21:59:50Z (legal window, 10s before 22:00 quiet hours)
    let nowMs = Date.UTC(2026, 5, 1, 21, 59, 50);
    let webhookWrites = 0;
    let finalizeAttempts = 0;
    let wakeupCalls = 0;

    const ledger = new InMemoryEffectLedger<"webhook" | "finalize">();
    const gateway = new ExternalEffectsGateway<"webhook" | "finalize">({
      ledger,
      now: () => new Date(nowMs),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            webhookWrites++;
            // Leg completes at 22:00:05Z (inside quiet hours!)
            nowMs = Date.UTC(2026, 5, 1, 22, 0, 5);
            return { externalId: "wh_boundary_1", externalUrl: null };
          },
          readback: async () => ({ found: webhookWrites > 0, definitive: true, externalId: "wh_boundary_1" }),
        },
        finalize: {
          channel: "finalize",
          deliveryClass: "readback_verified",
          execute: async () => {
            finalizeAttempts++;
            if (finalizeAttempts === 1) {
              const e: EffectAdapterError = new Error("transient_finalize_503");
              e.definiteNotSent = true;
              throw e;
            }
            return { externalId: "fin_boundary_1", externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });

    const ctx: DurableExecutionContext = {
      key: "acme:boundary-600",
      nowMs: async () => nowMs,
      sleepUntil: async () => {
        wakeupCalls++;
      },
      scheduleWakeup: async () => {
        wakeupCalls++;
      },
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
    };

    const input = {
      scope: "acme",
      entityId: "boundary-600",
      contentSha256: computeCanonicalContentSha256({ order: 600 }),
      executionMode: "quiet_hours_aware" as const,
      quietHours: { enabled: true, startHour: 22, endHour: 9, utcOffsetMinutes: 0 },
      legs: [{ legId: "l1", channel: "webhook" as const, payload: { ok: true } }],
      finalizeChannel: "finalize" as const,
    };

    // Attempt 1: webhook succeeds at 22:00:05Z, finalize fails transiently -> stays in `finalizing`
    await expect(runObligationWorkflow(ctx, gateway, input)).rejects.toThrow("transient_finalize_503");
    const midState = stateMap.get("obligation") as { lifecycle: string };
    expect(midState.lifecycle).toBe("finalizing");

    // Attempt 2 retries at 22:00:15Z (inside quiet hours): MUST NOT sleep, MUST refuse cancel, MUST finalize immediately!
    nowMs = Date.UTC(2026, 5, 1, 22, 0, 15);
    const cancelRefused = await cancelObligation(ctx);
    expect(cancelRefused?.lifecycle).toBe("finalizing");

    const finalState = await runObligationWorkflow(ctx, gateway, input);
    expect(finalState.lifecycle).toBe("completed");
    expect(finalState.finalized).toBe(true);
    expect(wakeupCalls).toBe(0);
    expect(webhookWrites).toBe(1);
    expect(finalizeAttempts).toBe(2);
  });

  test("RecurringJob: uncaught exception in executeTask records failure, fires alert, and still schedules next tick", async () => {
    const stateMap = new Map<string, unknown>();
    let nowMs = Date.UTC(2026, 5, 1, 10, 0, 0);
    const scheduledTicks: number[] = [];
    const alerts: string[] = [];

    const ctx: RecurringJobContext = {
      key: "job:throw-test",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
      scheduleNextTick: async (targetMs) => {
        scheduledTicks.push(targetMs);
      },
      executeTask: async () => {
        throw new Error("unexpected_worker_exception");
      },
      onAlertSync: async ({ ok }) => {
        alerts.push(ok ? "resolved" : "opened");
        return { synced: true, action: ok ? "resolved" : "opened" };
      },
    };
    const gw = new ExternalEffectsGateway({ ledger: new InMemoryEffectLedger(), adapters: {} });
    await scheduleRecurringJob(ctx, {
      jobId: "throw-test",
      scope: "ops",
      mode: "custom_task",
      taskName: "fragile_sync",
      intervalSec: 300,
      alertAfterConsecutiveFailures: 1,
    });
    const tickRes = await runRecurringJobTick(ctx, gw, { expectedGeneration: 1 });
    expect(tickRes.executed).toBe(true);
    expect(tickRes.state?.lastOutcome).toBe("task_failed");
    expect(tickRes.state?.consecutiveFailures).toBe(1);
    expect(tickRes.state?.alertOpen).toBe(true);
    expect(tickRes.state?.lastError).toContain("unexpected_worker_exception");
    expect(scheduledTicks.length).toBeGreaterThanOrEqual(2); // initial schedule + post-failure next tick
    expect(alerts).toEqual(["opened"]);
  });

  test("RecurringJob: rescheduling with larger intervalSec and startImmediately executes cleanly instead of stalling on stale_window_already_passed", async () => {
    const stateMap = new Map<string, unknown>();
    let nowMs = Date.UTC(2026, 5, 1, 10, 1, 5); // 10:01:05Z (bucket 10:01:00Z for 60s)
    const scheduled: Array<{ targetMs: number; gen: number; windowKey: string }> = [];
    let taskRuns = 0;

    const ctx: RecurringJobContext = {
      key: "job:rescale-interval",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
      scheduleNextTick: async (targetMs, gen, windowKey) => {
        scheduled.push({ targetMs, gen, windowKey });
      },
      executeTask: async () => {
        taskRuns++;
        return { ok: true, durationMs: 5, error: null, summary: `run_${taskRuns}` };
      },
    };
    const gw = new ExternalEffectsGateway({ ledger: new InMemoryEffectLedger(), adapters: {} });

    await scheduleRecurringJob(ctx, {
      jobId: "rescale-interval",
      scope: "ops",
      mode: "custom_task",
      taskName: "sync",
      intervalSec: 60,
      startImmediately: true,
    });
    const firstTick = await runRecurringJobTick(ctx, gw, {
      expectedGeneration: 1,
      windowKey: scheduled[0]!.windowKey,
    });
    expect(firstTick.executed).toBe(true);
    expect(taskRuns).toBe(1);

    // 5 seconds later (10:01:10Z), widen intervalSec 60 -> 300 with startImmediately: true.
    // New 300s bucket is 10:00:00Z (< previous 60s bucket 10:01:00Z) — MUST NOT stall!
    nowMs = Date.UTC(2026, 5, 1, 10, 1, 10);
    const rescheduled = await scheduleRecurringJob(ctx, {
      jobId: "rescale-interval",
      scope: "ops",
      mode: "custom_task",
      taskName: "sync",
      intervalSec: 300,
      startImmediately: true,
    });
    expect(rescheduled.generation).toBe(2);
    expect(rescheduled.runsCompleted).toBe(1);
    expect(rescheduled.lastWindowBucketMs).toBeNull();

    const latestSched = scheduled[scheduled.length - 1]!;
    const secondTick = await runRecurringJobTick(ctx, gw, {
      expectedGeneration: latestSched.gen,
      windowKey: latestSched.windowKey,
    });
    expect(secondTick.executed).toBe(true);
    expect(secondTick.reason).toBe("executed");
    expect(taskRuns).toBe(2);
    expect(scheduled.length).toBeGreaterThanOrEqual(4); // gen1 init + gen1 next + gen2 init + gen2 next
  });

  test("runObligationWorkflow: in-flight leg crossing quiet hours runs readback immediately without sleeping 11h, while unstarted leg defers", async () => {
    const stateMap = new Map<string, unknown>();
    let nowMs = Date.UTC(2026, 5, 1, 21, 59, 55); // 5s before quiet hours
    let leg1Writes = 0;
    let leg2Writes = 0;
    let wakeups = 0;

    const ledger = new InMemoryEffectLedger<"leg1_ch" | "leg2_ch">();
    const gateway = new ExternalEffectsGateway<"leg1_ch" | "leg2_ch">({
      ledger,
      now: () => new Date(nowMs),
      adapters: {
        leg1_ch: {
          channel: "leg1_ch",
          deliveryClass: "readback_verified",
          execute: async () => {
            leg1Writes++;
            // Remote committed at 21:59:58Z, TCP drops at 22:00:02Z (inside quiet hours!)
            nowMs = Date.UTC(2026, 5, 1, 22, 0, 2);
            const e: EffectAdapterError = new Error("ECONNRESET_after_commit");
            e.ambiguous = true;
            throw e;
          },
          readback: async () => ({
            found: leg1Writes > 0,
            definitive: true,
            externalId: "ext_leg1_rb",
          }),
        },
        leg2_ch: {
          channel: "leg2_ch",
          deliveryClass: "readback_verified",
          execute: async () => {
            leg2Writes++;
            return { externalId: "ext_leg2", externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });

    const ctx: DurableExecutionContext = {
      key: "acme:inflight-qh-700",
      nowMs: async () => nowMs,
      sleepUntil: async () => {
        wakeups++;
      },
      scheduleWakeup: async () => {
        wakeups++;
      },
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
    };

    const input = {
      scope: "acme",
      entityId: "inflight-qh-700",
      contentSha256: computeCanonicalContentSha256({ order: 700 }),
      executionMode: "quiet_hours_aware" as const,
      quietHours: { enabled: true, startHour: 22, endHour: 9, utcOffsetMinutes: 0 },
      legs: [
        { legId: "l1", channel: "leg1_ch" as const, payload: { step: 1 } },
        { legId: "l2", channel: "leg2_ch" as const, payload: { step: 2 } },
      ],
    };

    // Attempt 1: leg 1 writes externally then drops TCP at 22:00:02Z -> throws RetryableEffectError
    await expect(runObligationWorkflow(ctx, gateway, input)).rejects.toThrow("ECONNRESET_after_commit");
    expect(leg1Writes).toBe(1);
    expect(leg2Writes).toBe(0);

    // Attempt 2 at 22:00:05Z (inside quiet hours): leg 1 recovers immediately via readback (0 new writes!),
    // then unstarted leg 2 defers cleanly until 09:00 while preserving lifecycle="executing" (non-cancellable).
    nowMs = Date.UTC(2026, 5, 1, 22, 0, 5);
    const mid = await runObligationWorkflow(ctx, gateway, input);
    expect(mid.legs.l1?.outcome).toBe("confirmed_via_readback");
    expect(mid.legs.l1?.externalId).toBe("ext_leg1_rb");
    expect(leg1Writes).toBe(1);
    expect(leg2Writes).toBe(0);
    expect(mid.lifecycle).toBe("executing");
    expect(wakeups).toBe(1);

    // Next morning at 09:00:00Z -> leg 2 executes and completes
    nowMs = Date.UTC(2026, 5, 2, 9, 0, 0);
    const done = await runObligationWorkflow(ctx, gateway, input);
    expect(done.lifecycle).toBe("completed");
    expect(leg1Writes).toBe(1);
    expect(leg2Writes).toBe(1);
  });

  test("runObligationWorkflow: in-flight leg proved ABSENT by readback during quiet hours NEVER executes fresh write at night (defers to morning)", async () => {
    const stateMap = new Map<string, unknown>();
    let nowMs = Date.UTC(2026, 5, 1, 21, 59, 55);
    let writeAttempts = 0;
    let committedRemotely = false;
    let wakeups = 0;

    const ledger = new InMemoryEffectLedger<"notify">();
    const gateway = new ExternalEffectsGateway<"notify">({
      ledger,
      now: () => new Date(nowMs),
      adapters: {
        notify: {
          channel: "notify",
          deliveryClass: "readback_verified",
          execute: async () => {
            writeAttempts++;
            if (writeAttempts === 1) {
              // Ambiguous network error BEFORE remote commit, crossing into 22:00:02Z quiet hours
              nowMs = Date.UTC(2026, 5, 1, 22, 0, 2);
              const e: EffectAdapterError = new Error("ETIMEDOUT_before_remote_commit");
              e.ambiguous = true;
              throw e;
            }
            committedRemotely = true;
            return { externalId: "ext_morning_write", externalUrl: null };
          },
          readback: async () => ({
            found: committedRemotely,
            definitive: true,
            externalId: committedRemotely ? "ext_morning_write" : null,
          }),
        },
      },
    });

    const ctx: DurableExecutionContext = {
      key: "acme:absent-qh-701",
      nowMs: async () => nowMs,
      sleepUntil: async () => {
        wakeups++;
      },
      scheduleWakeup: async () => {
        wakeups++;
      },
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
    };

    const input = {
      scope: "acme",
      entityId: "absent-qh-701",
      contentSha256: computeCanonicalContentSha256({ order: 701 }),
      executionMode: "quiet_hours_aware" as const,
      quietHours: { enabled: true, startHour: 22, endHour: 9, utcOffsetMinutes: 0 },
      legs: [{ legId: "l1", channel: "notify" as const, payload: { msg: "hi" } }],
    };

    // Attempt 1 fails ambiguously at 22:00:02Z leaving in_flight_unknown (absent remotely)
    await expect(runObligationWorkflow(ctx, gateway, input)).rejects.toThrow("ETIMEDOUT_before_remote_commit");
    expect(writeAttempts).toBe(1);

    // Attempt 2 at 22:00:05Z (inside quiet hours): readback proves absent -> MUST NOT write at night, defers to 09:00!
    nowMs = Date.UTC(2026, 5, 1, 22, 0, 5);
    const deferred = await runObligationWorkflow(ctx, gateway, input);
    expect(deferred.lifecycle).toBe("executing");
    expect(writeAttempts).toBe(1);
    expect(committedRemotely).toBe(false);
    expect(wakeups).toBe(1);

    // Morning at 09:00:00Z -> fresh write executes legally
    nowMs = Date.UTC(2026, 5, 2, 9, 0, 0);
    const completed = await runObligationWorkflow(ctx, gateway, input);
    expect(completed.lifecycle).toBe("completed");
    expect(completed.legs.l1?.externalId).toBe("ext_morning_write");
    expect(writeAttempts).toBe(2);
    expect(committedRemotely).toBe(true);
  });

  test("runObligationWorkflow: night-1 absent reconcile NEVER shadows night-2 recovery in a journaled durable runtime, and inspectEffect stays inside runStep", async () => {
    const stateMap = new Map<string, unknown>();
    const stepJournal = new Map<string, unknown>();
    let nowMs = Date.UTC(2026, 5, 1, 21, 59, 55);
    let writeAttempts = 0;
    let committedRemotely = false;
    let wakeups = 0;
    let inRunStepDepth = 0;
    let ledgerReadsOutsideRunStep = 0;

    const baseLedger = new InMemoryEffectLedger<"notify">();
    const ledger = new Proxy(baseLedger, {
      get(target, prop, receiver) {
        if (prop === "get") {
          return (...args: Parameters<typeof baseLedger.get>) => {
            if (inRunStepDepth === 0) ledgerReadsOutsideRunStep++;
            return target.get(...args);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    const gateway = new ExternalEffectsGateway<"notify">({
      ledger,
      now: () => new Date(nowMs),
      adapters: {
        notify: {
          channel: "notify",
          deliveryClass: "readback_verified",
          execute: async () => {
            writeAttempts++;
            if (writeAttempts === 1) {
              // Attempt 1 (Night 1): ambiguous error BEFORE remote commit
              nowMs = Date.UTC(2026, 5, 1, 22, 0, 2);
              const e: EffectAdapterError = new Error("ETIMEDOUT_night1_before_commit");
              e.ambiguous = true;
              throw e;
            }
            // Attempt 2 (Morning 1 -> Night 2): remote commits, ACK drops into Night 2 quiet hours!
            committedRemotely = true;
            nowMs = Date.UTC(2026, 5, 2, 22, 0, 2);
            const e: EffectAdapterError = new Error("ECONNRESET_night2_after_commit");
            e.ambiguous = true;
            throw e;
          },
          readback: async () => ({
            found: committedRemotely,
            definitive: true,
            externalId: committedRemotely ? "ext_night2_committed" : null,
          }),
        },
      },
    });

    const ctx: DurableExecutionContext = {
      key: "acme:night1-to-night2-702",
      nowMs: async () => nowMs,
      sleepUntil: async () => {
        wakeups++;
      },
      scheduleWakeup: async () => {
        wakeups++;
      },
      runStep: async <T>(name: string, fn: () => Promise<T>): Promise<T> => {
        // Real durable journal semantics: memoize completed steps by exact step name
        if (stepJournal.has(name)) {
          return structuredClone(stepJournal.get(name)) as T;
        }
        inRunStepDepth++;
        try {
          const val = await fn();
          stepJournal.set(name, structuredClone(val));
          return val;
        } finally {
          inRunStepDepth--;
        }
      },
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
    };

    const input = {
      scope: "acme",
      entityId: "night1-to-night2-702",
      contentSha256: computeCanonicalContentSha256({ order: 702 }),
      executionMode: "quiet_hours_aware" as const,
      quietHours: { enabled: true, startHour: 22, endHour: 9, utcOffsetMinutes: 0 },
      legs: [{ legId: "l1", channel: "notify" as const, payload: { msg: "two-night" } }],
    };

    // 1. Night 1 pre-commit drop
    await expect(runObligationWorkflow(ctx, gateway, input)).rejects.toThrow("ETIMEDOUT_night1_before_commit");
    // 2. Night 1 reconcile returns null (proved absent) -> defers to morning 1
    nowMs = Date.UTC(2026, 5, 1, 22, 0, 5);
    const deferredNight1 = await runObligationWorkflow(ctx, gateway, input);
    expect(deferredNight1.lifecycle).toBe("executing");
    expect(wakeups).toBe(1);

    // 3. Morning 1 executes, commits remotely, then drops ACK crossing into Night 2!
    nowMs = Date.UTC(2026, 5, 2, 9, 0, 0);
    await expect(runObligationWorkflow(ctx, gateway, input)).rejects.toThrow("ECONNRESET_night2_after_commit");
    expect(committedRemotely).toBe(true);
    expect(writeAttempts).toBe(2);

    // 4. Night 2 retry MUST recover immediately via readback (NOT replay stale night-1 null and sleep 11h!)
    nowMs = Date.UTC(2026, 5, 2, 22, 0, 5);
    const recoveredNight2 = await runObligationWorkflow(ctx, gateway, input);
    expect(recoveredNight2.lifecycle).toBe("completed");
    expect(recoveredNight2.legs.l1?.outcome).toBe("confirmed_via_readback");
    expect(recoveredNight2.legs.l1?.externalId).toBe("ext_night2_committed");
    expect(wakeups).toBe(1); // Did NOT sleep a second night!
    expect(writeAttempts).toBe(2); // Zero duplicate writes!
    expect(ledgerReadsOutsideRunStep).toBe(0); // All ledger I/O stayed strictly inside ctx.runStep!
  });

  test("RecurringJob: custom_task runs inside ctx.runStep so crash before setState NEVER double-executes on replay", async () => {
    const stateMap = new Map<string, unknown>();
    const stepJournal = new Map<string, unknown>();
    const nowMs = Date.UTC(2026, 5, 1, 12, 0, 0);
    let taskExecutions = 0;
    let crashNextSetStateAfterTask = false;

    const ctx: RecurringJobContext = {
      key: "job:custom-task-replay",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async <T>(name: string, fn: () => Promise<T>): Promise<T> => {
        if (stepJournal.has(name)) {
          return structuredClone(stepJournal.get(name)) as T;
        }
        const val = await fn();
        stepJournal.set(name, structuredClone(val));
        return val;
      },
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        if (crashNextSetStateAfterTask && taskExecutions > 0) {
          crashNextSetStateAfterTask = false;
          throw new Error("SIMULATED_CRASH_BEFORE_SET_STATE");
        }
        stateMap.set(k, v);
      },
      executeTask: async () => {
        taskExecutions++;
        return { ok: true, durationMs: 12, error: null, summary: "done_once" };
      },
    };
    const gw = new ExternalEffectsGateway({ ledger: new InMemoryEffectLedger(), adapters: {} });

    await scheduleRecurringJob(ctx, {
      jobId: "custom-task-replay",
      scope: "ops",
      mode: "custom_task",
      taskName: "daily_billing",
      intervalSec: 3600,
    });

    crashNextSetStateAfterTask = true;
    await expect(runRecurringJobTick(ctx, gw, { expectedGeneration: 1 })).rejects.toThrow(
      "SIMULATED_CRASH_BEFORE_SET_STATE",
    );
    expect(taskExecutions).toBe(1);

    // Replay of the exact same tick MUST reuse journaled runStep output with ZERO second execution!
    const replayed = await runRecurringJobTick(ctx, gw, { expectedGeneration: 1 });
    expect(replayed.executed).toBe(true);
    expect(replayed.state?.runsCompleted).toBe(1);
    expect(replayed.state?.lastSummary).toBe("done_once");
    expect(taskExecutions).toBe(1);
  });

  test("RecurringJob: recordAudit and onAlertSync run inside ctx.runStep so crash before setState NEVER duplicates audit or alert callbacks", async () => {
    const stateMap = new Map<string, unknown>();
    const stepJournal = new Map<string, unknown>();
    const nowMs = Date.UTC(2026, 5, 1, 13, 0, 0);
    let auditCalls = 0;
    let alertCalls = 0;
    let crashSetStateOnce = false;

    const ctx: RecurringJobContext = {
      key: "job:audit-alert-replay",
      nowMs: async () => nowMs,
      sleepUntil: async () => {},
      runStep: async <T>(name: string, fn: () => Promise<T>): Promise<T> => {
        if (stepJournal.has(name)) {
          return structuredClone(stepJournal.get(name)) as T;
        }
        const val = await fn();
        stepJournal.set(name, structuredClone(val));
        return val;
      },
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        if (crashSetStateOnce && alertCalls > 0) {
          crashSetStateOnce = false;
          throw new Error("CRASH_AFTER_ALERT_BEFORE_STATE");
        }
        stateMap.set(k, v);
      },
      executeTask: async () => ({
        ok: false,
        durationMs: 15,
        error: "downstream_500",
        summary: null,
      }),
      recordAudit: async () => {
        auditCalls++;
      },
      onAlertSync: async () => {
        alertCalls++;
        return { synced: true, action: "opened" };
      },
    };
    const gw = new ExternalEffectsGateway({ ledger: new InMemoryEffectLedger(), adapters: {} });

    await scheduleRecurringJob(ctx, {
      jobId: "audit-alert-replay",
      scope: "ops",
      mode: "custom_task",
      taskName: "sync_check",
      intervalSec: 3600,
      alertAfterConsecutiveFailures: 1,
    });

    crashSetStateOnce = true;
    await expect(runRecurringJobTick(ctx, gw, { expectedGeneration: 1 })).rejects.toThrow(
      "CRASH_AFTER_ALERT_BEFORE_STATE",
    );
    expect(auditCalls).toBe(1);
    expect(alertCalls).toBe(1);

    const replayed = await runRecurringJobTick(ctx, gw, { expectedGeneration: 1 });
    expect(replayed.executed).toBe(true);
    expect(replayed.state?.alertOpen).toBe(true);
    expect(auditCalls).toBe(1);
    expect(alertCalls).toBe(1);
  });

  test("runObligationWorkflow: binds each leg contentSha256 to leg.payload and normalizes uppercase parent contentSha256", async () => {
    const stateMap = new Map<string, unknown>();
    const ledger = new InMemoryEffectLedger<"webhook">();
    const seenLegHashes: string[] = [];
    const gw = new ExternalEffectsGateway<"webhook">({
      ledger,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async (intent) => {
            seenLegHashes.push(intent.contentSha256);
            return { externalId: `wh_${seenLegHashes.length}`, externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });
    const ctx: DurableExecutionContext = {
      key: "acme:per-leg-hash",
      nowMs: async () => Date.UTC(2026, 5, 1, 14, 0, 0),
      sleepUntil: async () => {},
      runStep: async (_n, fn) => fn(),
      getState: async <T>(k: string) => (stateMap.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        stateMap.set(k, v);
      },
    };

    const parentHashLower = computeCanonicalContentSha256({ order: "per-leg-1" });
    const done = await runObligationWorkflow(ctx, gw, {
      scope: "acme",
      entityId: "per-leg-1",
      contentSha256: parentHashLower.toUpperCase(),
      executionMode: "immediate",
      legs: [
        { legId: "l1", channel: "webhook", payload: { amount: 100 } },
        { legId: "l2", channel: "webhook", payload: { amount: 250 } },
      ],
    });
    expect(done.contentSha256).toBe(parentHashLower);
    expect(seenLegHashes.length).toBe(2);
    expect(seenLegHashes[0]).not.toBe(parentHashLower);
    expect(seenLegHashes[0]).not.toBe(seenLegHashes[1]);

    // Lowercase replay matches normalized stored uppercase digest cleanly
    const replay = await runObligationWorkflow(ctx, gw, {
      scope: "acme",
      entityId: "per-leg-1",
      contentSha256: parentHashLower,
      executionMode: "immediate",
      legs: [
        { legId: "l1", channel: "webhook", payload: { amount: 100 } },
        { legId: "l2", channel: "webhook", payload: { amount: 250 } },
      ],
    });
    expect(replay.lifecycle).toBe("completed");
    expect(seenLegHashes.length).toBe(2);

    // Duplicate legId inputs fail closed with RangeError
    const dupState = new Map<string, unknown>();
    const dupCtx: DurableExecutionContext = {
      ...ctx,
      key: "acme:dup-leg",
      getState: async <T>(k: string) => (dupState.get(k) as T | null) ?? null,
      setState: async <T>(k: string, v: T) => {
        dupState.set(k, v);
      },
    };
    await expect(
      runObligationWorkflow(dupCtx, gw, {
        scope: "acme",
        entityId: "dup-leg-1",
        contentSha256: parentHashLower,
        executionMode: "immediate",
        legs: [
          { legId: "dup", channel: "webhook", payload: { amount: 1 } },
          { legId: "dup", channel: "webhook", payload: { amount: 2 } },
        ],
      }),
    ).rejects.toThrow(RangeError);
  });
});
