import { RetryableEffectError, computeCanonicalContentSha256 } from "../effects/gateway.ts";
import {
  runObligationWorkflow,
  type ObligationInput,
  type ObligationState,
} from "../workflows/obligation.ts";
import { getOffsetDateParts, isHourInQuietWindow } from "../workflows/quiet-hours.ts";
import {
  QuorumUnavailableError,
  SIM_CLUSTER_NODES,
  SimulatedClusterWorld,
  SimulatedSleepSuspend,
  SimulatedWorkerCrashError,
  buildSimulatedObligationInput,
  type SimChannel,
  type SimExternalEffect,
  type SimFaultCounters,
} from "./cluster-sim.ts";
import { SeededPrng, computeSimulationHash } from "./prng.ts";

export interface DstSimulationConfig {
  readonly seed: number;
  readonly virtualDays: number;
  readonly obligationsPerDay?: number;
  readonly chaosIntensity?: "normal" | "brutal";
}

export interface DstInvariantViolation {
  readonly invariant: string;
  readonly detail: string;
  readonly virtualTimeIso: string;
}

export interface DstSimulationReport {
  readonly seed: number;
  readonly virtualDays: number;
  readonly elapsedWallMs: number;
  readonly totalObligations: number;
  readonly completedObligations: number;
  readonly completedWithHoldObligations: number;
  readonly totalExternalEffects: number;
  readonly totalWalletEntries: number;
  readonly duplicateEffects: number;
  readonly quietHoursViolations: number;
  readonly stuckFinalizations: number;
  readonly lostObligations: number;
  readonly balanceConservationErrors: number;
  readonly counters: SimFaultCounters;
  readonly violations: DstInvariantViolation[];
  readonly stateHash: string;
  readonly ok: boolean;
}

interface PendingObligationJob {
  readonly key: string;
  readonly input: ObligationInput<SimChannel>;
  nextRunAtMs: number;
  done: boolean;
  finalState: ObligationState<SimChannel> | null;
}

interface PendingWalletJob {
  readonly key: string;
  readonly accountId: string;
  readonly kind: "topup" | "debit" | "refund";
  readonly amountCents: number;
  readonly walletIdempotencyKey: string;
  nextRunAtMs: number;
  done: boolean;
}

function countDuplicateEffects(effects: readonly SimExternalEffect[]): number {
  const seen = new Set<string>();
  let dupes = 0;
  for (const e of effects) {
    const k = `${e.channel}:${e.scope}:${e.entityId}:${e.contentSha256}`;
    if (seen.has(k)) dupes++;
    else seen.add(k);
  }
  return dupes;
}

async function invokeObligationOnce(
  world: SimulatedClusterWorld,
  job: PendingObligationJob,
): Promise<void> {
  const ctx = world.createDurableContext(job.key);
  try {
    const finalState = await runObligationWorkflow(ctx, world.gateway, job.input);
    job.finalState = finalState;
    job.done = true;
  } catch (err) {
    if (err instanceof SimulatedSleepSuspend) {
      job.nextRunAtMs = Math.max(world.nowMs + 1_000, err.wakeAtMs);
      return;
    }
    if (
      err instanceof QuorumUnavailableError ||
      err instanceof SimulatedWorkerCrashError ||
      err instanceof RetryableEffectError
    ) {
      if (err instanceof RetryableEffectError && err.message.startsWith("Active in-flight lease")) {
        world.counters.activeLeaseBackoffs++;
      }
      job.nextRunAtMs = world.nowMs + world.prng.intBetween(2_000, 25_000);
      return;
    }
    throw err;
  }
}

async function invokeWalletOnce(
  world: SimulatedClusterWorld,
  job: PendingWalletJob,
): Promise<void> {
  const ctx = world.createDurableContext(job.key);
  try {
    await ctx.runStep("wallet:apply", async () => {
      return world.gateway.execute({
        scope: job.accountId,
        entityId: job.walletIdempotencyKey,
        channel: "wallet_ledger",
        idempotencyKey: `eff:wallet:${job.walletIdempotencyKey}`,
        contentSha256: computeCanonicalContentSha256({
          accountId: job.accountId,
          kind: job.kind,
          amountCents: job.amountCents,
          walletIdempotencyKey: job.walletIdempotencyKey,
        }),
        payload: {
          accountId: job.accountId,
          kind: job.kind,
          amountCents: job.amountCents,
          walletIdempotencyKey: job.walletIdempotencyKey,
        },
      });
    });
    job.done = true;
  } catch (err) {
    if (
      err instanceof QuorumUnavailableError ||
      err instanceof SimulatedWorkerCrashError ||
      err instanceof RetryableEffectError
    ) {
      if (err instanceof RetryableEffectError && err.message.startsWith("Active in-flight lease")) {
        world.counters.activeLeaseBackoffs++;
      }
      job.nextRunAtMs = world.nowMs + world.prng.intBetween(2_000, 20_000);
      return;
    }
    throw err;
  }
}

/**
 * Deterministic Simulation Testing (DST) Engine.
 *
 * Simulates `virtualDays` of continuous multi-tenant execution on a 3-node quorum &
 * network-partition fault model under relentless seeded chaos:
 * - Random node kills & restarts across `node-a`, `node-b`, `node-c`
 * - Symmetric network partitions (including temporary 2-of-3 quorum loss and clean recovery)
 * - Mid-flight worker SIGKILL right after external commit, before journal commit
 * - TCP ACK drops AFTER external APIs already persisted the write
 * - Duplicate client triggers on the exact same obligation & wallet operation
 * - Quiet-hours enforcement across all 24 hours of the day
 *
 * Verifies 2 continuous per-tick invariants (`ZERO_DUPLICATE_EXTERNAL_EFFECTS`,
 * `WALLET_BALANCE_CONSERVATION`) + 5 end-of-run convergence invariants and outputs
 * a bit-for-bit reproducible `stateHash` (8th verification check when replayed).
 */
export async function runDeterministicSimulation(
  config: DstSimulationConfig,
): Promise<DstSimulationReport> {
  const wallStart = Date.now();
  const prng = new SeededPrng(config.seed);
  const startMs = Date.UTC(2026, 0, 1, 0, 0, 0);
  const endMs = startMs + config.virtualDays * 24 * 60 * 60 * 1000;
  const drainEndMs = endMs + 24 * 60 * 60 * 1000;

  const brutal = config.chaosIntensity === "brutal";
  const world = new SimulatedClusterWorld(prng, startMs, {
    committedThenTcpDropProb: brutal ? 0.28 : 0.16,
    preSendTransientErrorProb: brutal ? 0.22 : 0.12,
    readbackTransientErrorProb: brutal ? 0.25 : 0.12,
    workerKillAfterStepProb: brutal ? 0.24 : 0.14,
    unreleasedLeaseCrashProb: brutal ? 0.45 : 0.25,
  });

  const violations: DstInvariantViolation[] = [];
  const jobs = new Map<string, PendingObligationJob>();
  const walletJobs = new Map<string, PendingWalletJob>();
  const obligationsPerDay = config.obligationsPerDay ?? 3;
  const tenants = ["tenant-alpha", "tenant-beta", "tenant-gamma"] as const;

  let nextEntitySeq = 100;
  let nextWalletSeq = 1;

  interface Arrival {
    atMs: number;
    kind: "obligation" | "duplicate_obligation" | "wallet" | "duplicate_wallet" | "fault";
    jobKey?: string;
    input?: ObligationInput<SimChannel>;
    walletJob?: PendingWalletJob;
  }
  const arrivals: Arrival[] = [];

  for (let day = 0; day < config.virtualDays; day++) {
    const dayStart = startMs + day * 24 * 60 * 60 * 1000;

    for (let i = 0; i < obligationsPerDay; i++) {
      const atMs = dayStart + prng.intBetween(0, 24 * 60 * 60 * 1000 - 60_000);
      const scope = prng.pick(tenants);
      const entityId = `ord-${nextEntitySeq++}`;
      const executionMode = prng.chance(0.35) ? "immediate" : "quiet_hours_aware";
      const channels: ("webhook_dispatch" | "message_delivery" | "payment_payout")[] = prng.chance(0.4)
        ? ["webhook_dispatch", "message_delivery", "payment_payout"]
        : ["webhook_dispatch", "message_delivery"];
      const scheduledForMs =
        executionMode === "quiet_hours_aware" && prng.chance(0.25)
          ? atMs + prng.intBetween(10 * 60_000, 120 * 60_000)
          : null;
      const input = buildSimulatedObligationInput({
        scope,
        entityId,
        executionMode,
        channels,
        scheduledForMs,
      });
      const key = `${scope}:${entityId}`;
      arrivals.push({ atMs, kind: "obligation", jobKey: key, input });

      if (prng.chance(0.45)) {
        arrivals.push({
          atMs: atMs + prng.intBetween(1_000, 3_600_000),
          kind: "duplicate_obligation",
          jobKey: key,
          input,
        });
      }
    }

    for (let w = 0; w < 2; w++) {
      const atMs = dayStart + prng.intBetween(0, 24 * 60 * 60 * 1000 - 60_000);
      const seq = nextWalletSeq++;
      const accountId = w === 0 ? "acct-a" : "acct-b";
      const roll = prng.intBetween(0, 99);
      const kind: "topup" | "debit" | "refund" = roll < 30 ? "topup" : roll < 80 ? "debit" : "refund";
      const amountCents =
        kind === "topup"
          ? prng.pick([5000, 10000, 25000] as const)
          : prng.pick([200, 500, 1500, 4000, 12000] as const);
      const walletIdempotencyKey = `tx-${seq}`;
      const key = `wallet:${walletIdempotencyKey}`;
      const walletJob: PendingWalletJob = {
        key,
        accountId,
        kind,
        amountCents,
        walletIdempotencyKey,
        nextRunAtMs: atMs,
        done: false,
      };
      arrivals.push({ atMs, kind: "wallet", jobKey: key, walletJob });
      if (prng.chance(0.5)) {
        arrivals.push({
          atMs: atMs + prng.intBetween(500, 120_000),
          kind: "duplicate_wallet",
          jobKey: key,
        });
      }
    }

    const faultsToday = prng.intBetween(1, brutal ? 4 : 2);
    for (let f = 0; f < faultsToday; f++) {
      arrivals.push({
        atMs: dayStart + prng.intBetween(0, 24 * 60 * 60 * 1000 - 60_000),
        kind: "fault",
      });
    }
  }

  arrivals.sort((a, b) => a.atMs - b.atMs);
  let arrivalIdx = 0;
  let guardTicks = 0;
  const maxTicks = config.virtualDays * 1600;

  while (world.nowMs <= drainEndMs && guardTicks++ < maxTicks) {
    world.healExpiredFaults();

    while (arrivalIdx < arrivals.length && arrivals[arrivalIdx]!.atMs <= world.nowMs) {
      const ev = arrivals[arrivalIdx++]!;
      if (ev.kind === "obligation" && ev.jobKey && ev.input) {
        world.registerPendingStatus(ev.input.scope, ev.input.entityId);
        jobs.set(ev.jobKey, {
          key: ev.jobKey,
          input: ev.input,
          nextRunAtMs: world.nowMs,
          done: false,
          finalState: null,
        });
      } else if (ev.kind === "duplicate_obligation" && ev.jobKey) {
        world.counters.duplicateTriggers++;
        const existing = jobs.get(ev.jobKey);
        if (existing) await invokeObligationOnce(world, existing);
      } else if (ev.kind === "wallet" && ev.jobKey && ev.walletJob) {
        walletJobs.set(ev.jobKey, ev.walletJob);
      } else if (ev.kind === "duplicate_wallet" && ev.jobKey) {
        world.counters.duplicateTriggers++;
        const existing = walletJobs.get(ev.jobKey);
        if (existing) await invokeWalletOnce(world, existing);
      } else if (ev.kind === "fault") {
        const target = prng.pick(SIM_CLUSTER_NODES);
        const durMs = prng.intBetween(2 * 60_000, 35 * 60_000);
        if (prng.chance(0.65)) world.killNode(target, durMs);
        else world.isolateNode(target, durMs);
      }
    }

    const dueJobs = Array.from(jobs.values())
      .filter((j) => !j.done && j.nextRunAtMs <= world.nowMs)
      .sort((a, b) => a.key.localeCompare(b.key));
    for (const job of dueJobs) await invokeObligationOnce(world, job);

    const dueWallets = Array.from(walletJobs.values())
      .filter((j) => !j.done && j.nextRunAtMs <= world.nowMs)
      .sort((a, b) => a.key.localeCompare(b.key));
    for (const wJob of dueWallets) await invokeWalletOnce(world, wJob);

    const dupCount = countDuplicateEffects(world.externalEffects);
    if (dupCount > 0 && violations.length < 20) {
      violations.push({
        invariant: "ZERO_DUPLICATE_EXTERNAL_EFFECTS",
        detail: `Detected ${dupCount} duplicate external effect(s) mid-simulation`,
        virtualTimeIso: new Date(world.nowMs).toISOString(),
      });
    }
    for (const [accountId, totals] of world.walletTotals.entries()) {
      const ledgerSum = world.walletLedger
        .filter((e) => e.accountId === accountId)
        .reduce((s, e) => s + e.signedCents, 0);
      const expectedBalance = 10_000 + ledgerSum;
      if ((totals.balanceCents < 0 || totals.balanceCents !== expectedBalance) && violations.length < 20) {
        violations.push({
          invariant: "WALLET_BALANCE_CONSERVATION",
          detail: `Mid-simulation balance drift on ${accountId}: balance=${totals.balanceCents} vs expected=${expectedBalance}`,
          virtualTimeIso: new Date(world.nowMs).toISOString(),
        });
      }
    }

    const nextTimes: number[] = [];
    if (arrivalIdx < arrivals.length) nextTimes.push(arrivals[arrivalIdx]!.atMs);
    for (const j of jobs.values()) {
      if (!j.done) nextTimes.push(Math.max(world.nowMs + 1_000, j.nextRunAtMs));
    }
    for (const j of walletJobs.values()) {
      if (!j.done) nextTimes.push(Math.max(world.nowMs + 1_000, j.nextRunAtMs));
    }
    for (const id of SIM_CLUSTER_NODES) {
      const d = world.nodes[id].downUntilMs;
      if (d !== null && d > world.nowMs) nextTimes.push(d);
    }
    if (nextTimes.length === 0) break;
    const nextMs = Math.min(...nextTimes);
    if (nextMs > drainEndMs) break;
    world.nowMs = Math.max(world.nowMs + 1, nextMs);
  }

  // Final heal & drain pass so all delayed/partitioned work converges cleanly
  world.nowMs = drainEndMs;
  world.healExpiredFaults();
  for (let pass = 0; pass < 16; pass++) {
    const unfinished = Array.from(jobs.values()).filter((j) => !j.done);
    const unfinishedW = Array.from(walletJobs.values()).filter((j) => !j.done);
    if (unfinished.length === 0 && unfinishedW.length === 0) break;
    for (const job of unfinished) {
      world.nowMs = Math.max(world.nowMs, job.nextRunAtMs);
      await invokeObligationOnce(world, job);
    }
    for (const wJob of unfinishedW) {
      world.nowMs = Math.max(world.nowMs, wJob.nextRunAtMs);
      await invokeWalletOnce(world, wJob);
    }
  }

  // Invariant 1: Zero duplicate external effects (including wallet entries)
  let duplicateEffects = countDuplicateEffects(world.externalEffects);
  const seenWalletKeys = new Set<string>();
  for (const e of world.walletLedger) {
    if (seenWalletKeys.has(e.walletIdempotencyKey)) duplicateEffects++;
    else seenWalletKeys.add(e.walletIdempotencyKey);
  }
  if (duplicateEffects > 0) {
    violations.push({
      invariant: "ZERO_DUPLICATE_EXTERNAL_EFFECTS",
      detail: `Final duplicate count = ${duplicateEffects}`,
      virtualTimeIso: new Date(world.nowMs).toISOString(),
    });
  }

  // Invariant 2: Quiet hours strictly respected for `quiet_hours_aware` obligations
  let quietHoursViolations = 0;
  for (const eff of world.externalEffects) {
    const baseEntity = eff.entityId.split(":")[0]!;
    const job = jobs.get(`${eff.scope}:${baseEntity}`);
    if (job && job.input.quietHours?.enabled && job.input.executionMode !== "immediate") {
      const local = getOffsetDateParts(eff.committedAtMs, job.input.quietHours.utcOffsetMinutes ?? 0);
      if (isHourInQuietWindow(local.hour, job.input.quietHours.startHour ?? 22, job.input.quietHours.endHour ?? 9)) {
        quietHoursViolations++;
        violations.push({
          invariant: "QUIET_HOURS_RESPECTED",
          detail: `${eff.scope}:${eff.entityId} (${eff.channel}) executed at ${local.hour}:${local.minute}`,
          virtualTimeIso: new Date(eff.committedAtMs).toISOString(),
        });
      }
    }
  }

  // Invariant 3: Zero lost obligations or wallet operations
  const lostObligations =
    Array.from(jobs.values()).filter((j) => !j.done).length +
    Array.from(walletJobs.values()).filter((j) => !j.done).length;
  if (lostObligations > 0) {
    violations.push({
      invariant: "ZERO_LOST_OBLIGATIONS",
      detail: `${lostObligations} durable obligation(s) failed to converge`,
      virtualTimeIso: new Date(world.nowMs).toISOString(),
    });
  }

  // Invariant 4: Zero stuck finalization callbacks
  let stuckFinalizations = 0;
  for (const rec of world.statusCallbacks.values()) {
    if (!rec.synced || rec.finalLifecycle === "pending") stuckFinalizations++;
  }
  if (stuckFinalizations > 0) {
    violations.push({
      invariant: "ZERO_STUCK_FINALIZATIONS",
      detail: `${stuckFinalizations} status callback(s) remained unsynced`,
      virtualTimeIso: new Date(world.nowMs).toISOString(),
    });
  }

  // Invariant 5: Every readback_verified leg physically committed in the external world
  for (const job of jobs.values()) {
    for (const leg of job.input.legs) {
      if (leg.channel === "webhook_dispatch" || leg.channel === "message_delivery") {
        const present = world.externalEffects.some(
          (e) => e.channel === leg.channel && e.scope === job.input.scope && e.entityId === `${job.input.entityId}:${leg.legId}`,
        );
        if (!present) {
          violations.push({
            invariant: "READBACK_VERIFIED_COMPLETENESS",
            detail: `Missing ${leg.channel} commit for ${job.key}`,
            virtualTimeIso: new Date(world.nowMs).toISOString(),
          });
        }
      }
    }
  }

  // Invariant 6: Every `ambiguous_hold` escalated to `escalation_queue` (zero silent drops)
  for (const rec of world.ledger.snapshot()) {
    if (rec.status === "ambiguous_hold") {
      const baseEntity = rec.entityId.split(":")[0]!;
      const hasEsc = Array.from(world.escalations.values()).some(
        (d) => d.payload.scope === rec.scope && d.payload.entityId === baseEntity,
      );
      if (!hasEsc) {
        violations.push({
          invariant: "AMBIGUOUS_HOLD_ALWAYS_ESCALATED",
          detail: `Held effect ${rec.idempotencyKey} missing escalation record`,
          virtualTimeIso: new Date(world.nowMs).toISOString(),
        });
      }
    }
  }

  // Invariant 7: Exact integer-cent wallet balance & append-only ledger conservation
  // Verifies cached account totals against the append-only wallet ledger sum (initial + topups - debits + refunds >= 0).
  let balanceConservationErrors = 0;
  for (const [accountId, totals] of world.walletTotals.entries()) {
    const entries = world.walletLedger.filter((e) => e.accountId === accountId);
    const ledgerTopups = entries
      .filter((e) => e.kind === "topup")
      .reduce((acc, e) => acc + e.signedCents, 0);
    const ledgerDebits = entries
      .filter((e) => e.kind === "debit")
      .reduce((acc, e) => acc + Math.abs(e.signedCents), 0);
    const ledgerRefunds = entries
      .filter((e) => e.kind === "refund")
      .reduce((acc, e) => acc + e.signedCents, 0);
    const accountingBalance = 10_000 + ledgerTopups - ledgerDebits + ledgerRefunds;
    const lastEntryBalance = entries.length > 0 ? entries[entries.length - 1]!.balanceAfterCents : 10_000;

    if (
      totals.balanceCents < 0 ||
      totals.balanceCents !== accountingBalance ||
      totals.balanceCents !== lastEntryBalance ||
      totals.totalTopupCents !== ledgerTopups ||
      totals.totalDebitsCents !== ledgerDebits ||
      totals.totalRefundsCents !== ledgerRefunds
    ) {
      balanceConservationErrors++;
      violations.push({
        invariant: "WALLET_BALANCE_CONSERVATION",
        detail: `${accountId}: balance=${totals.balanceCents}/${accountingBalance}/${lastEntryBalance}, topup=${totals.totalTopupCents}/${ledgerTopups}, debits=${totals.totalDebitsCents}/${ledgerDebits}, refunds=${totals.totalRefundsCents}/${ledgerRefunds}`,
        virtualTimeIso: new Date(world.nowMs).toISOString(),
      });
    }
  }

  const completedObligations = Array.from(jobs.values()).filter(
    (j) => j.finalState?.lifecycle === "completed",
  ).length;
  const completedWithHoldObligations = Array.from(jobs.values()).filter(
    (j) => j.finalState?.lifecycle === "completed_with_hold",
  ).length;

  const stateHash = computeSimulationHash({
    seed: config.seed,
    virtualDays: config.virtualDays,
    effects: world.externalEffects.map((e) => ({
      c: e.channel,
      s: e.scope,
      e: e.entityId,
      id: e.externalId,
      t: e.committedAtMs,
    })),
    statuses: Array.from(world.statusCallbacks.values())
      .sort((a, b) => `${a.scope}:${a.entityId}`.localeCompare(`${b.scope}:${b.entityId}`))
      .map((s) => ({ s: s.scope, e: s.entityId, l: s.finalLifecycle, ok: s.synced })),
    wallets: Array.from(world.walletTotals.entries()).sort((a, b) => a[0].localeCompare(b[0])),
    walletLedger: world.walletLedger.map((e) => ({
      id: e.entryId,
      a: e.accountId,
      k: e.kind,
      s: e.signedCents,
      b: e.balanceAfterCents,
      ik: e.walletIdempotencyKey,
      t: e.appliedAtMs,
    })),
    escalations: Array.from(world.escalations.values())
      .sort((a, b) => a.idempotencyKey.localeCompare(b.idempotencyKey))
      .map((e) => ({ k: e.idempotencyKey, t: e.createdAtMs })),
    ledger: world.ledger.snapshot().map((r) => ({
      k: r.idempotencyKey,
      s: r.status,
      a: r.attemptCount,
      e: r.externalId,
    })),
    counters: world.counters,
  });

  return {
    seed: config.seed,
    virtualDays: config.virtualDays,
    elapsedWallMs: Date.now() - wallStart,
    totalObligations: jobs.size,
    completedObligations,
    completedWithHoldObligations,
    totalExternalEffects: world.externalEffects.length,
    totalWalletEntries: world.walletLedger.length,
    duplicateEffects,
    quietHoursViolations,
    stuckFinalizations,
    lostObligations,
    balanceConservationErrors,
    counters: { ...world.counters },
    violations,
    stateHash,
    ok: violations.length === 0,
  };
}
