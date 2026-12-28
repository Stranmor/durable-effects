import { describe, expect, test } from "bun:test";
import {
  QuorumUnavailableError,
  ReplayDeterminismError,
  SeededPrng,
  SimulatedClusterWorld,
  SimulatedSleepSuspend,
  SimulatedWorkerCrashError,
  buildSimulatedObligationInput,
  runDeterministicSimulation,
} from "../src/dst/index.ts";
import { RetryableEffectError } from "../src/effects/index.ts";
import { runObligationWorkflow } from "../src/workflows/index.ts";

describe("Deterministic Simulation Testing (DST) — Chaos Engine & Hard Invariants", () => {
  test("Post-commit TCP drop + 1-of-3 node kill converges via readback with ZERO duplicate writes", async () => {
    const prng = new SeededPrng(1182026);
    const startMs = Date.UTC(2026, 5, 1, 14, 0, 0);
    const world = new SimulatedClusterWorld(prng, startMs, {
      committedThenTcpDropProb: 1.0, // Every write commits remotely, THEN drops TCP ACK!
      preSendTransientErrorProb: 0,
      readbackTransientErrorProb: 0,
      workerKillAfterStepProb: 0,
    });

    const input = buildSimulatedObligationInput({
      scope: "tenant-alpha",
      entityId: "ord-118",
      executionMode: "immediate",
      channels: ["webhook_dispatch", "message_delivery"],
    });
    const key = "tenant-alpha:ord-118";
    world.registerPendingStatus("tenant-alpha", "ord-118");

    // Attempt 1: webhook commits remotely, then TCP resets!
    await expect(
      runObligationWorkflow(world.createDurableContext(key), world.gateway, input),
    ).rejects.toBeInstanceOf(RetryableEffectError);
    expect(world.externalEffects.filter((e) => e.channel === "webhook_dispatch").length).toBe(1);

    // Kill 1 of 3 cluster nodes (2/3 quorum still holds)
    world.killNode("node-a", 60 * 60_000);
    expect(world.hasQuorum()).toBe(true);

    // Attempt 2 on surviving 2/3 quorum: webhook recovers via readback (0 dupes!), message commits then drops ACK
    await expect(
      runObligationWorkflow(world.createDurableContext(key), world.gateway, input),
    ).rejects.toBeInstanceOf(RetryableEffectError);
    expect(world.externalEffects.filter((e) => e.channel === "webhook_dispatch").length).toBe(1);
    expect(world.externalEffects.filter((e) => e.channel === "message_delivery").length).toBe(1);

    // Disable drop on final status callback & converge on Attempt 3
    world.faultRates.committedThenTcpDropProb = 0;
    const finalState = await runObligationWorkflow(world.createDurableContext(key), world.gateway, input);

    expect(finalState.lifecycle).toBe("completed");
    expect(finalState.finalized).toBe(true);
    expect(finalState.legs.webhook_dispatch?.outcome).toBe("confirmed_via_readback");
    expect(finalState.legs.message_delivery?.outcome).toBe("confirmed_via_readback");
    expect(world.externalEffects.length).toBe(2);
    expect(world.statusCallbacks.get("tenant-alpha:ord-118")?.synced).toBe(true);
  });

  test("Quiet-hours sleep survives temporary 2-of-3 quorum loss and executes strictly at 09:00 UTC", async () => {
    const prng = new SeededPrng(9000);
    const startMs = Date.UTC(2026, 5, 1, 23, 30, 0);
    const world = new SimulatedClusterWorld(prng, startMs, {
      committedThenTcpDropProb: 0,
      preSendTransientErrorProb: 0,
      readbackTransientErrorProb: 0,
      workerKillAfterStepProb: 0,
    });
    const input = buildSimulatedObligationInput({
      scope: "tenant-beta",
      entityId: "ord-120",
      executionMode: "quiet_hours_aware",
      channels: ["webhook_dispatch", "message_delivery"],
    });
    const key = "tenant-beta:ord-120";
    world.registerPendingStatus("tenant-beta", "ord-120");

    let wakeAtMs = 0;
    try {
      await runObligationWorkflow(world.createDurableContext(key), world.gateway, input);
      throw new Error("Expected SimulatedSleepSuspend");
    } catch (err) {
      expect(err).toBeInstanceOf(SimulatedSleepSuspend);
      wakeAtMs = (err as SimulatedSleepSuspend).wakeAtMs;
    }

    expect(new Date(wakeAtMs).toISOString()).toBe("2026-06-02T09:00:00.000Z");
    expect(world.externalEffects.length).toBe(0);

    // Kill 2 nodes overnight -> quorum lost -> execution fails closed with QuorumUnavailableError
    world.killNode("node-b", 4 * 60 * 60_000);
    world.killNode("node-c", 4 * 60 * 60_000);
    expect(world.hasQuorum()).toBe(false);
    await expect(
      runObligationWorkflow(world.createDurableContext(key), world.gateway, input),
    ).rejects.toBeInstanceOf(QuorumUnavailableError);

    world.nowMs = wakeAtMs;
    world.healExpiredFaults();
    expect(world.hasQuorum()).toBe(true);

    const state = await runObligationWorkflow(world.createDurableContext(key), world.gateway, input);
    expect(state.lifecycle).toBe("completed");
    expect(world.externalEffects.length).toBe(2);
    expect(world.externalEffects.every((e) => e.committedAtMs === wakeAtMs)).toBe(true);
  });

  test("Finalizing barrier: worker SIGKILL right before final status callback stays finalizing and completes on retry with 0 duplicate legs", async () => {
    const prng = new SeededPrng(55555);
    const startMs = Date.UTC(2026, 5, 1, 10, 0, 0);
    const world = new SimulatedClusterWorld(prng, startMs, {
      committedThenTcpDropProb: 0,
      preSendTransientErrorProb: 0,
      readbackTransientErrorProb: 0,
      workerKillAfterStepProb: 0,
    });
    const input = buildSimulatedObligationInput({
      scope: "tenant-alpha",
      entityId: "ord-505",
      executionMode: "immediate",
      channels: ["webhook_dispatch"],
    });
    const key = "tenant-alpha:ord-505";
    world.registerPendingStatus("tenant-alpha", "ord-505");

    const baseCtx = world.createDurableContext(key);
    let injected = false;
    const crashingCtx = {
      ...baseCtx,
      runStep: async <T>(name: string, fn: () => Promise<T>): Promise<T> => {
        if (name === "sync:finalize" && !injected) {
          injected = true;
          throw new SimulatedWorkerCrashError("SIGKILL before sync:finalize");
        }
        return baseCtx.runStep(name, fn);
      },
    };

    await expect(runObligationWorkflow(crashingCtx, world.gateway, input)).rejects.toBeInstanceOf(
      SimulatedWorkerCrashError,
    );
    const mid = world.objectStates.get(key)?.get("obligation") as {
      lifecycle: string;
      finalized: boolean;
      completedAtIso: string | null;
    };
    expect(mid.lifecycle).toBe("finalizing");
    expect(mid.finalized).toBe(false);
    expect(mid.completedAtIso).toBeNull();

    const done = await runObligationWorkflow(world.createDurableContext(key), world.gateway, input);
    expect(done.lifecycle).toBe("completed");
    expect(done.finalized).toBe(true);
    expect(world.externalEffects.length).toBe(1);
    expect(world.statusCallbacks.get("tenant-alpha:ord-505")?.synced).toBe(true);
  });

  test("ReplayDeterminismError: catches illegal nested ctx.nowMs() inside ctx.runStep()", async () => {
    const world = new SimulatedClusterWorld(new SeededPrng(77), Date.UTC(2026, 5, 1, 10, 0, 0), {
      committedThenTcpDropProb: 0,
      preSendTransientErrorProb: 0,
      readbackTransientErrorProb: 0,
      workerKillAfterStepProb: 0,
    });
    const ctx = world.createDurableContext("determinism-check");
    await expect(
      ctx.runStep("bad-step", async () => {
        return ctx.nowMs();
      }),
    ).rejects.toBeInstanceOf(ReplayDeterminismError);
  });

  test("DST Scale Proof: 25 normal + 10 brutal seeds × 30 virtual days (1,050 days) = 0 invariant violations", async () => {
    let totalObligations = 0;
    let totalNodeKills = 0;
    let totalWorkerKills = 0;
    let totalTcpDrops = 0;
    let totalReadbackSaves = 0;
    let totalLeaseBackoffs = 0;

    for (let i = 0; i < 25; i++) {
      const rep = await runDeterministicSimulation({ seed: 2001 + i, virtualDays: 30, chaosIntensity: "normal" });
      expect(rep.violations).toEqual([]);
      expect(rep.ok).toBe(true);
      expect(rep.duplicateEffects).toBe(0);
      expect(rep.lostObligations).toBe(0);
      expect(rep.stuckFinalizations).toBe(0);
      expect(rep.quietHoursViolations).toBe(0);
      expect(rep.balanceConservationErrors).toBe(0);
      totalObligations += rep.totalObligations;
      totalNodeKills += rep.counters.nodeKills;
      totalWorkerKills += rep.counters.workerMidFlightKills;
      totalTcpDrops += rep.counters.committedThenTcpDropped;
      totalReadbackSaves += rep.counters.readbackVerifiedSaves;
      totalLeaseBackoffs += rep.counters.activeLeaseBackoffs;
    }

    for (let i = 0; i < 10; i++) {
      const rep = await runDeterministicSimulation({ seed: 9001 + i, virtualDays: 30, chaosIntensity: "brutal" });
      expect(rep.violations).toEqual([]);
      expect(rep.ok).toBe(true);
      expect(rep.duplicateEffects).toBe(0);
      expect(rep.lostObligations).toBe(0);
      expect(rep.stuckFinalizations).toBe(0);
      expect(rep.quietHoursViolations).toBe(0);
      expect(rep.balanceConservationErrors).toBe(0);
      totalObligations += rep.totalObligations;
      totalNodeKills += rep.counters.nodeKills;
      totalWorkerKills += rep.counters.workerMidFlightKills;
      totalTcpDrops += rep.counters.committedThenTcpDropped;
      totalReadbackSaves += rep.counters.readbackVerifiedSaves;
      totalLeaseBackoffs += rep.counters.activeLeaseBackoffs;
    }

    // Anti-theater assertions: prove chaos fired heavily and readback-first + active leases actually prevented dupes
    expect(totalObligations).toBeGreaterThan(2500);
    expect(totalNodeKills).toBeGreaterThan(500);
    expect(totalWorkerKills).toBeGreaterThan(500);
    expect(totalTcpDrops).toBeGreaterThan(500);
    expect(totalReadbackSaves).toBeGreaterThan(500);
    expect(totalLeaseBackoffs).toBeGreaterThan(100);
  }, 30_000);

  test("Bit-for-bit determinism: identical seed yields identical SHA-256 stateHash; distinct seeds diverge", async () => {
    const runA = await runDeterministicSimulation({ seed: 424242, virtualDays: 14, chaosIntensity: "brutal" });
    const runB = await runDeterministicSimulation({ seed: 424242, virtualDays: 14, chaosIntensity: "brutal" });
    const runC = await runDeterministicSimulation({ seed: 424243, virtualDays: 14, chaosIntensity: "brutal" });

    expect(runA.ok).toBe(true);
    expect(runA.stateHash).toBe(runB.stateHash);
    expect(runA.counters).toEqual(runB.counters);
    expect(runA.stateHash).not.toBe(runC.stateHash);
  });

  test("Overlapping worker race in simulated world: active lease blocks concurrent worker during in-flight write and heals after lease expiry", async () => {
    const startMs = Date.UTC(2026, 5, 1, 14, 0, 0);
    const world = new SimulatedClusterWorld(new SeededPrng(31415), startMs, {
      committedThenTcpDropProb: 0,
      preSendTransientErrorProb: 0,
      readbackTransientErrorProb: 0,
      workerKillAfterStepProb: 0,
    });
    const input = buildSimulatedObligationInput({
      scope: "tenant-alpha",
      entityId: "ord-lease-race",
      executionMode: "immediate",
      channels: ["webhook_dispatch"],
    });
    const leg = input.legs[0]!;
    const entityId = `${input.entityId}:${leg.legId}`;
    const key = "eff:lease:sim:1";

    // Acquire an active 30s in-flight lease as Worker A (simulating slow/SIGKILLed worker before commit)
    const acquired = await world.ledger.beginAttempt({
      idempotencyKey: key,
      scope: input.scope,
      entityId,
      channel: "webhook_dispatch",
      deliveryClass: "readback_verified",
      contentSha256: input.contentSha256,
      nowIso: new Date(world.nowMs).toISOString(),
      leaseExpiresAtIso: new Date(world.nowMs + 30_000).toISOString(),
    });
    expect(acquired.acquired).toBe(true);

    // Worker B arrives 10s later (lease still active) -> MUST back off with RetryableEffectError (0 writes)
    world.nowMs += 10_000;
    await expect(
      world.gateway.execute({
        idempotencyKey: key,
        scope: input.scope,
        entityId,
        channel: "webhook_dispatch",
        contentSha256: input.contentSha256,
        payload: leg.payload,
      }),
    ).rejects.toBeInstanceOf(RetryableEffectError);
    expect(world.externalEffects.length).toBe(0);

    // Advance past 30s lease expiry -> Worker B proves absence via readback, takes over via CAS, writes ONCE
    world.nowMs += 25_000;
    const outcome = await world.gateway.execute({
      idempotencyKey: key,
      scope: input.scope,
      entityId,
      channel: "webhook_dispatch",
      contentSha256: input.contentSha256,
      payload: leg.payload,
    });
    expect(outcome.outcome).toBe("confirmed_fresh");
    expect(outcome.attemptCount).toBe(2);
    expect(world.externalEffects.length).toBe(1);
  });
});
