#!/usr/bin/env node
import { runDeterministicSimulation } from "./dst/simulator.ts";

interface ParsedFlags {
  readonly seeds: number;
  readonly days: number;
  readonly startSeed: number;
  readonly brutal: boolean;
  readonly verifyReplay: boolean;
  readonly asJson: boolean;
}

function parsePositiveInt(name: string, raw: string): number {
  if (!/^\d+$/.test(raw)) {
    throw new Error(`Invalid value for ${name}: "${raw}" (expected positive integer)`);
  }
  const n = Number(raw);
  if (!Number.isSafeInteger(n) || n < 1) {
    throw new Error(`Invalid value for ${name}: "${raw}" (must be >= 1)`);
  }
  return n;
}

function parseCliFlags(args: readonly string[]): ParsedFlags {
  let seeds = 25;
  let days = 30;
  let startSeed = 1001;
  let brutal = false;
  let verifyReplay = false;
  let asJson = false;

  for (let i = 0; i < args.length; i++) {
    const token = args[i]!;
    let flag = token;
    let inlineVal: string | null = null;
    const eqIdx = token.indexOf("=");
    if (eqIdx > 0) {
      flag = token.slice(0, eqIdx);
      inlineVal = token.slice(eqIdx + 1);
    }

    const takeValue = (): string => {
      if (inlineVal !== null) return inlineVal;
      if (i + 1 >= args.length) {
        throw new Error(`Missing value for flag ${flag}`);
      }
      return args[++i]!;
    };

    switch (flag) {
      case "--seeds":
        seeds = parsePositiveInt("--seeds", takeValue());
        break;
      case "--days":
        days = parsePositiveInt("--days", takeValue());
        break;
      case "--start-seed":
        startSeed = parsePositiveInt("--start-seed", takeValue());
        break;
      case "--brutal":
        if (inlineVal !== null) throw new Error("Flag --brutal does not accept a value");
        brutal = true;
        break;
      case "--verify-replay":
        if (inlineVal !== null) throw new Error("Flag --verify-replay does not accept a value");
        verifyReplay = true;
        break;
      case "--json":
        if (inlineVal !== null) throw new Error("Flag --json does not accept a value");
        asJson = true;
        break;
      default:
        throw new Error(`Unknown flag: ${token}`);
    }
  }

  return { seeds, days, startSeed, brutal, verifyReplay, asJson };
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const cmd = args[0] ?? "dst";

  if (cmd === "--help" || cmd === "-h" || cmd === "help") {
    console.log(
      [
        "durable-effects — Deterministic Chaos Simulation CLI",
        "",
        "Usage:",
        "  durable-effects dst [--seeds 50] [--days 30] [--start-seed 1001] [--brutal] [--verify-replay] [--json]",
        "",
        "Options:",
        "  --seeds <N>       Number of distinct PRNG seeds to simulate (default: 25)",
        "  --days <D>        Virtual days per seed (default: 30)",
        "  --start-seed <S>  Starting PRNG seed (default: 1001)",
        "  --brutal          Enable brutal fault injection rates (24–28% mid-flight crash/TCP drop)",
        "  --verify-replay   Re-run seed #1 and verify bit-for-bit identical SHA-256 stateHash",
        "  --json            Print machine-readable JSON summary",
      ].join("\n"),
    );
    return;
  }

  if (cmd !== "dst") {
    console.error(`Unknown command: ${cmd}. Run with --help for usage.`);
    process.exit(2);
  }

  let parsed: ParsedFlags;
  try {
    parsed = parseCliFlags(args.slice(1));
  } catch (err) {
    console.error(err instanceof Error ? err.message : String(err));
    process.exit(2);
  }

  const { seeds, days, startSeed, brutal, verifyReplay, asJson } = parsed;

  const wallStart = Date.now();
  let totalObligations = 0;
  let totalExternalEffects = 0;
  let totalWalletEntries = 0;
  let totalNodeKills = 0;
  let totalPartitions = 0;
  let totalWorkerKills = 0;
  let totalTcpDrops = 0;
  let totalReadbackSaves = 0;
  let totalStrictHolds = 0;
  let totalLeaseBackoffs = 0;
  let totalDuplicateTriggers = 0;
  let totalViolations = 0;
  let firstSeedHash = "";
  let replayMatched: boolean | null = null;

  for (let i = 0; i < seeds; i++) {
    const seed = startSeed + i;
    const rep = await runDeterministicSimulation({
      seed,
      virtualDays: days,
      chaosIntensity: brutal ? "brutal" : "normal",
    });
    if (i === 0) firstSeedHash = rep.stateHash;
    totalObligations += rep.totalObligations;
    totalExternalEffects += rep.totalExternalEffects;
    totalWalletEntries += rep.totalWalletEntries;
    totalNodeKills += rep.counters.nodeKills;
    totalPartitions += rep.counters.partitions;
    totalWorkerKills += rep.counters.workerMidFlightKills;
    totalTcpDrops += rep.counters.committedThenTcpDropped;
    totalReadbackSaves += rep.counters.readbackVerifiedSaves;
    totalStrictHolds += rep.counters.strictAmbiguousHolds;
    totalLeaseBackoffs += rep.counters.activeLeaseBackoffs;
    totalDuplicateTriggers += rep.counters.duplicateTriggers;
    totalViolations += rep.violations.length;
  }

  if (verifyReplay) {
    const replay = await runDeterministicSimulation({
      seed: startSeed,
      virtualDays: days,
      chaosIntensity: brutal ? "brutal" : "normal",
    });
    replayMatched = replay.stateHash === firstSeedHash;
    if (!replayMatched) totalViolations++;
  }

  const elapsedMs = Date.now() - wallStart;
  const summary = {
    ok: totalViolations === 0,
    seeds,
    virtualDaysPerSeed: days,
    totalVirtualDays: seeds * days,
    chaosIntensity: brutal ? "brutal" : "normal",
    elapsedWallMs: elapsedMs,
    obligationsProcessed: totalObligations,
    externalEffectsCommitted: totalExternalEffects,
    walletLedgerEntries: totalWalletEntries,
    faultsInjected: {
      nodeKills: totalNodeKills,
      networkPartitions: totalPartitions,
      workerMidFlightKills: totalWorkerKills,
      postCommitTcpDrops: totalTcpDrops,
      duplicateTriggers: totalDuplicateTriggers,
    },
    safeguardsTriggered: {
      readbackVerifiedSaves: totalReadbackSaves,
      strictAmbiguousHolds: totalStrictHolds,
      activeLeaseBackoffs: totalLeaseBackoffs,
    },
    invariantViolations: totalViolations,
    seed0StateHash: firstSeedHash,
    replayBitForBitMatch: replayMatched,
  };

  if (asJson) {
    console.log(JSON.stringify(summary, null, 2));
  } else {
    console.log(`\ndurable-effects DST (${seeds} seeds × ${days} virtual days = ${seeds * days} days, ${brutal ? "BRUTAL" : "normal"} chaos)`);
    console.log("─".repeat(78));
    console.log(`  Wall time:                ${elapsedMs} ms`);
    console.log(`  Obligations converged:    ${totalObligations} (${totalExternalEffects} external effects, ${totalWalletEntries} wallet entries)`);
    console.log(`  Faults injected:          ${totalNodeKills} node kills | ${totalPartitions} partitions | ${totalWorkerKills} worker SIGKILLs`);
    console.log(`                            ${totalTcpDrops} post-commit TCP drops | ${totalDuplicateTriggers} duplicate triggers`);
    console.log(`  Safeguards triggered:     ${totalReadbackSaves} readback saves (prevented dupes)`);
    console.log(`                            ${totalStrictHolds} strict holds | ${totalLeaseBackoffs} lease backoffs`);
    console.log(`  Invariant violations:     ${totalViolations}`);
    console.log(`  Seed #${startSeed} stateHash:     ${firstSeedHash.slice(0, 32)}...`);
    if (verifyReplay) {
      console.log(`  Bit-for-bit replay match: ${replayMatched ? "YES (exact SHA-256 match)" : "NO (DETERMINISM MISMATCH)"}`);
    }
    console.log("─".repeat(78));
  }

  if (totalViolations > 0) process.exit(1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
