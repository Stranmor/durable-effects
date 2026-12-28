import {
  ExternalEffectsGateway,
  computeCanonicalContentSha256,
} from "../effects/gateway.ts";
import { InMemoryEffectLedger } from "../effects/ledger.ts";
import type {
  EffectAdapter,
  EffectAdapterError,
  EffectIntent,
  EffectReadbackResult,
  EffectWriteResult,
} from "../effects/types.ts";
import type { DurableExecutionContext, ObligationInput } from "../workflows/obligation.ts";
import { SeededPrng } from "./prng.ts";

export type SimNodeId = "node-a" | "node-b" | "node-c";
export const SIM_CLUSTER_NODES: readonly SimNodeId[] = ["node-a", "node-b", "node-c"];

export type SimChannel =
  | "webhook_dispatch"
  | "message_delivery"
  | "payment_payout"
  | "wallet_ledger"
  | "status_callback"
  | "escalation_queue";

export interface SimClusterNodeState {
  readonly id: SimNodeId;
  alive: boolean;
  reachable: Set<SimNodeId>;
  downUntilMs: number | null;
}

export interface SimExternalEffect {
  readonly channel: "webhook_dispatch" | "message_delivery" | "payment_payout";
  readonly scope: string;
  readonly entityId: string;
  readonly contentSha256: string;
  readonly idempotencyKey: string;
  readonly externalId: string;
  readonly externalUrl: string;
  readonly committedAtMs: number;
}

export interface SimStatusRecord {
  readonly scope: string;
  readonly entityId: string;
  finalLifecycle: string;
  synced: boolean;
  updatedAtMs: number;
  updatesCount: number;
}

export interface SimWalletEntry {
  readonly entryId: number;
  readonly accountId: string;
  readonly kind: "topup" | "debit" | "refund";
  readonly signedCents: number;
  readonly balanceAfterCents: number;
  readonly walletIdempotencyKey: string;
  readonly appliedAtMs: number;
}

export interface SimWalletTotals {
  balanceCents: number;
  totalTopupCents: number;
  totalDebitsCents: number;
  totalRefundsCents: number;
}

export interface SimFaultCounters {
  nodeKills: number;
  partitions: number;
  quorumLosses: number;
  workerMidFlightKills: number;
  committedThenTcpDropped: number;
  readbackVerifiedSaves: number;
  readbackTransientErrors: number;
  strictAmbiguousHolds: number;
  activeLeaseBackoffs: number;
  duplicateTriggers: number;
}

export class QuorumUnavailableError extends Error {
  readonly retryable = true;
  constructor(message: string) {
    super(message);
    this.name = "QuorumUnavailableError";
  }
}

export class SimulatedSleepSuspend extends Error {
  constructor(
    readonly wakeAtMs: number,
    readonly reason: string,
  ) {
    super(`DST_SLEEP_UNTIL:${wakeAtMs}:${reason}`);
    this.name = "SimulatedSleepSuspend";
  }
}

export class SimulatedWorkerCrashError extends Error {
  readonly retryable = true;
  constructor(message: string) {
    super(message);
    this.name = "SimulatedWorkerCrashError";
  }
}

/**
 * Thrown immediately in DST if a workflow invokes any durable context operation
 * (`nowMs`, `sleepUntil`, `runStep`, `getState`, `setState`) nested inside a `runStep()`
 * closure, catching non-deterministic replay bugs before they hit production.
 */
export class ReplayDeterminismError extends Error {
  readonly retryable = false;
  constructor(message: string) {
    super(message);
    this.name = "ReplayDeterminismError";
  }
}

export interface SimFaultRates {
  committedThenTcpDropProb: number;
  preSendTransientErrorProb: number;
  readbackTransientErrorProb: number;
  workerKillAfterStepProb: number;
  /** Probability an ambiguous mid-flight crash simulates abrupt SIGKILL (leaving lease unreleased until TTL). */
  unreleasedLeaseCrashProb?: number;
}

/**
 * Simulated 3-node quorum & network-partition fault model + independent ground-truth external world.
 *
 * Deterministically injects:
 * - Node crashes and restarts (`node-a`, `node-b`, `node-c`)
 * - Symmetric network partitions (quorum holds iff >=2 alive nodes are mutually connected)
 * - Mid-flight worker SIGKILL right AFTER remote write, BEFORE journal commit
 * - Dropped TCP ACKs AFTER external API already persisted the side-effect
 * - Transient readback failures (gateway must fail closed and retry readback, never duplicate)
 */
export class SimulatedClusterWorld {
  nowMs: number;
  readonly nodes: Record<SimNodeId, SimClusterNodeState>;
  readonly ledger = new InMemoryEffectLedger<SimChannel>();
  readonly objectStates = new Map<string, Map<string, unknown>>();
  readonly stepJournals = new Map<string, Map<string, unknown>>();

  /** Independent ground-truth external world state (NOT deduplicated — proves gateway safety). */
  readonly externalEffects: SimExternalEffect[] = [];
  readonly statusCallbacks = new Map<string, SimStatusRecord>();
  readonly escalations = new Map<
    string,
    { idempotencyKey: string; payload: Record<string, unknown>; createdAtMs: number }
  >();
  readonly walletTotals = new Map<string, SimWalletTotals>();
  readonly walletLedger: SimWalletEntry[] = [];

  readonly counters: SimFaultCounters = {
    nodeKills: 0,
    partitions: 0,
    quorumLosses: 0,
    workerMidFlightKills: 0,
    committedThenTcpDropped: 0,
    readbackVerifiedSaves: 0,
    readbackTransientErrors: 0,
    strictAmbiguousHolds: 0,
    activeLeaseBackoffs: 0,
    duplicateTriggers: 0,
  };

  private nextExtSeq = 1;
  private nextWalletEntryId = 1;
  readonly gateway: ExternalEffectsGateway<SimChannel>;

  constructor(
    readonly prng: SeededPrng,
    startMs: number,
    readonly faultRates: SimFaultRates,
  ) {
    this.nowMs = startMs;
    this.nodes = {
      "node-a": { id: "node-a", alive: true, reachable: new Set(SIM_CLUSTER_NODES), downUntilMs: null },
      "node-b": { id: "node-b", alive: true, reachable: new Set(SIM_CLUSTER_NODES), downUntilMs: null },
      "node-c": { id: "node-c", alive: true, reachable: new Set(SIM_CLUSTER_NODES), downUntilMs: null },
    };

    const adapters: Record<SimChannel, EffectAdapter<SimChannel>> = {
      webhook_dispatch: this.buildExternalAdapter("webhook_dispatch", "readback_verified"),
      message_delivery: this.buildExternalAdapter("message_delivery", "readback_verified"),
      payment_payout: this.buildExternalAdapter("payment_payout", "at_most_once_strict"),
      wallet_ledger: this.buildWalletAdapter(),
      status_callback: this.buildStatusCallbackAdapter(),
      escalation_queue: this.buildEscalationAdapter(),
    };

    // Simulate abrupt worker SIGKILL mid-flight leaving an active lease unreleased until TTL expires
    const baseRelease = this.ledger.releaseAttemptLease.bind(this.ledger);
    this.ledger.releaseAttemptLease = async (input) => {
      if (this.prng.chance(this.faultRates.unreleasedLeaseCrashProb ?? 0)) {
        return;
      }
      return baseRelease(input);
    };

    this.gateway = new ExternalEffectsGateway<SimChannel>({
      ledger: this.ledger,
      adapters,
      now: () => new Date(this.nowMs),
      leaseDurationMs: 15_000,
      onAmbiguousHold: async () => {
        this.counters.strictAmbiguousHolds++;
      },
    });
  }

  getQuorumLeader(): SimNodeId | null {
    const aliveNodes = SIM_CLUSTER_NODES.filter((id) => this.nodes[id].alive);
    if (aliveNodes.length < 2) return null;
    for (const candidate of aliveNodes) {
      const peers = aliveNodes.filter(
        (other) =>
          other === candidate ||
          (this.nodes[candidate].reachable.has(other) && this.nodes[other].reachable.has(candidate)),
      );
      if (peers.length >= 2) return candidate;
    }
    return null;
  }

  hasQuorum(): boolean {
    return this.getQuorumLeader() !== null;
  }

  killNode(id: SimNodeId, downDurationMs: number): void {
    const n = this.nodes[id];
    if (!n.alive) return;
    n.alive = false;
    n.downUntilMs = this.nowMs + downDurationMs;
    this.counters.nodeKills++;
    if (!this.hasQuorum()) this.counters.quorumLosses++;
  }

  isolateNode(id: SimNodeId, durationMs: number): void {
    this.counters.partitions++;
    for (const other of SIM_CLUSTER_NODES) {
      if (other !== id) {
        this.nodes[id].reachable.delete(other);
        this.nodes[other].reachable.delete(id);
      }
    }
    this.nodes[id].downUntilMs = Math.max(this.nodes[id].downUntilMs ?? 0, this.nowMs + durationMs);
    if (!this.hasQuorum()) this.counters.quorumLosses++;
  }

  healExpiredFaults(): void {
    for (const id of SIM_CLUSTER_NODES) {
      const n = this.nodes[id];
      if (n.downUntilMs !== null && this.nowMs >= n.downUntilMs) {
        n.alive = true;
        n.downUntilMs = null;
        for (const other of SIM_CLUSTER_NODES) {
          n.reachable.add(other);
          this.nodes[other].reachable.add(id);
        }
      }
    }
  }

  registerPendingStatus(scope: string, entityId: string): void {
    const k = `${scope}:${entityId}`;
    this.statusCallbacks.set(k, {
      scope,
      entityId,
      finalLifecycle: "pending",
      synced: false,
      updatedAtMs: this.nowMs,
      updatesCount: 0,
    });
  }

  createDurableContext(key: string): DurableExecutionContext {
    if (!this.objectStates.has(key)) this.objectStates.set(key, new Map());
    if (!this.stepJournals.has(key)) this.stepJournals.set(key, new Map());
    const kv = this.objectStates.get(key)!;
    const journal = this.stepJournals.get(key)!;
    let inRunStepDepth = 0;

    const assertNotInsideRunStep = (opName: string): void => {
      if (inRunStepDepth > 0) {
        throw new ReplayDeterminismError(
          `Illegal nested ctx.${opName}() inside ctx.runStep(...) on key "${key}"`,
        );
      }
    };

    return {
      key,
      nowMs: async () => {
        assertNotInsideRunStep("nowMs");
        return this.nowMs;
      },
      sleepUntil: async (targetMs: number, reason: string) => {
        assertNotInsideRunStep("sleepUntil");
        if (!this.hasQuorum()) {
          throw new QuorumUnavailableError(`Cannot persist timer "${reason}" without quorum`);
        }
        if (targetMs > this.nowMs) {
          throw new SimulatedSleepSuspend(targetMs, reason);
        }
      },
      runStep: async <T>(name: string, fn: () => Promise<T>): Promise<T> => {
        assertNotInsideRunStep(`runStep(${name})`);
        if (!this.hasQuorum()) {
          throw new QuorumUnavailableError(`Cannot execute step "${name}" without 2/3 quorum`);
        }
        if (journal.has(name)) {
          return structuredClone(journal.get(name)) as T;
        }
        inRunStepDepth++;
        let result: T;
        try {
          result = await fn();
        } finally {
          inRunStepDepth--;
        }
        // Simulate worker SIGKILL right AFTER external side-effect committed, BEFORE journal commit
        if (this.prng.chance(this.faultRates.workerKillAfterStepProb)) {
          this.counters.workerMidFlightKills++;
          throw new SimulatedWorkerCrashError(`SIGKILL before journal commit of step "${name}"`);
        }
        if (!this.hasQuorum()) {
          throw new QuorumUnavailableError(`Lost quorum committing step "${name}"`);
        }
        journal.set(name, structuredClone(result));
        return result;
      },
      getState: async <T>(name: string): Promise<T | null> => {
        assertNotInsideRunStep(`getState(${name})`);
        if (!this.hasQuorum()) {
          throw new QuorumUnavailableError(`Cannot read state "${name}" without quorum`);
        }
        return kv.has(name) ? (structuredClone(kv.get(name)) as T) : null;
      },
      setState: async <T>(name: string, value: T): Promise<void> => {
        assertNotInsideRunStep(`setState(${name})`);
        if (!this.hasQuorum()) {
          throw new QuorumUnavailableError(`Cannot write state "${name}" without quorum`);
        }
        kv.set(name, structuredClone(value));
      },
    };
  }

  private buildExternalAdapter(
    channel: "webhook_dispatch" | "message_delivery" | "payment_payout",
    deliveryClass: "readback_verified" | "at_most_once_strict",
  ): EffectAdapter<SimChannel> {
    return {
      channel,
      deliveryClass,
      execute: async (intent: EffectIntent<SimChannel>, idempotencyKey: string): Promise<EffectWriteResult> => {
        if (this.prng.chance(this.faultRates.preSendTransientErrorProb)) {
          const err: EffectAdapterError = new Error(`simulated_pre_send_503:${channel}`);
          err.definiteNotSent = true;
          err.terminal = false;
          throw err;
        }

        const seq = this.nextExtSeq++;
        const externalId = `${channel}_${seq}`;
        const externalUrl = `https://remote.example/${channel}/${seq}`;

        // Commit to independent external world!
        this.externalEffects.push({
          channel,
          scope: intent.scope,
          entityId: intent.entityId,
          contentSha256: intent.contentSha256,
          idempotencyKey,
          externalId,
          externalUrl,
          committedAtMs: this.nowMs,
        });

        // The killer fault: remote side ALREADY committed, then TCP dropped before ACK returned!
        if (this.prng.chance(this.faultRates.committedThenTcpDropProb)) {
          this.counters.committedThenTcpDropped++;
          const err: EffectAdapterError = new Error(`ECONNRESET_after_remote_commit:${channel}`);
          err.definiteNotSent = false;
          err.ambiguous = true;
          throw err;
        }

        return { externalId, externalUrl };
      },
      readback:
        deliveryClass === "readback_verified"
          ? async (_intent: EffectIntent<SimChannel>, record): Promise<EffectReadbackResult> => {
              if (this.prng.chance(this.faultRates.readbackTransientErrorProb)) {
                this.counters.readbackTransientErrors++;
                return { found: false, definitive: false, detail: "simulated_readback_timeout" };
              }
              const hit = this.externalEffects.find(
                (e) => e.channel === channel && e.idempotencyKey === record.idempotencyKey,
              );
              if (hit) {
                this.counters.readbackVerifiedSaves++;
                return {
                  found: true,
                  definitive: true,
                  externalId: hit.externalId,
                  externalUrl: hit.externalUrl,
                  detail: "confirmed_on_remote",
                };
              }
              return { found: false, definitive: true, detail: "confirmed_absent_on_remote" };
            }
          : undefined,
    };
  }

  private buildWalletAdapter(): EffectAdapter<SimChannel> {
    return {
      channel: "wallet_ledger",
      deliveryClass: "idempotent_native",
      execute: async (intent: EffectIntent<SimChannel>, idempotencyKey: string): Promise<EffectWriteResult> => {
        if (this.prng.chance(this.faultRates.preSendTransientErrorProb)) {
          const err: EffectAdapterError = new Error("simulated_db_connect_error");
          err.definiteNotSent = true;
          err.terminal = false;
          throw err;
        }
        const accountId = String(intent.payload.accountId ?? "");
        const kind = String(intent.payload.kind ?? "topup") as SimWalletEntry["kind"];
        const amountCents = Math.max(1, Math.trunc(Number(intent.payload.amountCents ?? 0)));
        const walletIdem = String(intent.payload.walletIdempotencyKey ?? idempotencyKey);

        if (!this.walletTotals.has(accountId)) {
          this.walletTotals.set(accountId, {
            balanceCents: 10_000,
            totalTopupCents: 0,
            totalDebitsCents: 0,
            totalRefundsCents: 0,
          });
        }

        const existing = this.walletLedger.find((e) => e.walletIdempotencyKey === walletIdem);
        if (existing) {
          return {
            externalId: String(existing.entryId),
            externalUrl: null,
            meta: { balanceAfterCents: existing.balanceAfterCents, idempotentReplay: true },
          };
        }

        const totals = this.walletTotals.get(accountId)!;
        if (kind === "debit" && totals.balanceCents < amountCents) {
          const err: EffectAdapterError = new Error(
            `insufficient_balance:have=${totals.balanceCents}:need=${amountCents}`,
          );
          err.definiteNotSent = true;
          err.terminal = true;
          throw err;
        }

        const signedCents = kind === "debit" ? -amountCents : amountCents;
        totals.balanceCents += signedCents;
        if (kind === "topup") totals.totalTopupCents += amountCents;
        if (kind === "debit") totals.totalDebitsCents += amountCents;
        if (kind === "refund") totals.totalRefundsCents += amountCents;

        const entry: SimWalletEntry = {
          entryId: this.nextWalletEntryId++,
          accountId,
          kind,
          signedCents,
          balanceAfterCents: totals.balanceCents,
          walletIdempotencyKey: walletIdem,
          appliedAtMs: this.nowMs,
        };
        this.walletLedger.push(entry);

        if (this.prng.chance(this.faultRates.committedThenTcpDropProb)) {
          this.counters.committedThenTcpDropped++;
          const err: EffectAdapterError = new Error("ECONNRESET_after_wallet_commit");
          err.definiteNotSent = false;
          err.ambiguous = true;
          throw err;
        }

        return {
          externalId: String(entry.entryId),
          externalUrl: null,
          meta: { balanceAfterCents: totals.balanceCents, idempotentReplay: false },
        };
      },
      readback: async (intent: EffectIntent<SimChannel>, record): Promise<EffectReadbackResult> => {
        if (this.prng.chance(this.faultRates.readbackTransientErrorProb)) {
          this.counters.readbackTransientErrors++;
          return { found: false, definitive: false, detail: "simulated_wallet_readback_timeout" };
        }
        const walletIdem = String(intent.payload.walletIdempotencyKey ?? record.idempotencyKey);
        const hit = this.walletLedger.find((e) => e.walletIdempotencyKey === walletIdem);
        if (hit) {
          this.counters.readbackVerifiedSaves++;
          return {
            found: true,
            definitive: true,
            externalId: String(hit.entryId),
            externalUrl: null,
            detail: "confirmed_in_wallet_ledger",
          };
        }
        return { found: false, definitive: true, detail: "absent_in_wallet_ledger" };
      },
    };
  }

  private buildStatusCallbackAdapter(): EffectAdapter<SimChannel> {
    return {
      channel: "status_callback",
      deliveryClass: "readback_verified",
      execute: async (intent: EffectIntent<SimChannel>): Promise<EffectWriteResult> => {
        const scope = String(intent.payload.scope);
        const entityId = String(intent.payload.entityId);
        const finalLifecycle = String(intent.payload.finalLifecycle);
        const k = `${scope}:${entityId}`;
        const prev = this.statusCallbacks.get(k);
        if (prev) {
          prev.finalLifecycle = finalLifecycle;
          prev.synced = true;
          prev.updatedAtMs = this.nowMs;
          prev.updatesCount++;
        } else {
          this.statusCallbacks.set(k, {
            scope,
            entityId,
            finalLifecycle,
            synced: true,
            updatedAtMs: this.nowMs,
            updatesCount: 1,
          });
        }
        if (this.prng.chance(this.faultRates.committedThenTcpDropProb)) {
          this.counters.committedThenTcpDropped++;
          const err: EffectAdapterError = new Error("ECONNRESET_after_status_callback");
          err.ambiguous = true;
          throw err;
        }
        return { externalId: k, externalUrl: null };
      },
      readback: async (intent: EffectIntent<SimChannel>): Promise<EffectReadbackResult> => {
        const k = `${String(intent.payload.scope)}:${String(intent.payload.entityId)}`;
        const rec = this.statusCallbacks.get(k);
        if (rec && rec.synced && rec.finalLifecycle === String(intent.payload.finalLifecycle)) {
          return { found: true, definitive: true, externalId: k, externalUrl: null };
        }
        return { found: false, definitive: true };
      },
    };
  }

  private buildEscalationAdapter(): EffectAdapter<SimChannel> {
    return {
      channel: "escalation_queue",
      deliveryClass: "idempotent_native",
      execute: async (intent: EffectIntent<SimChannel>, idempotencyKey: string): Promise<EffectWriteResult> => {
        if (!this.escalations.has(idempotencyKey)) {
          this.escalations.set(idempotencyKey, {
            idempotencyKey,
            payload: intent.payload,
            createdAtMs: this.nowMs,
          });
        }
        return { externalId: idempotencyKey, externalUrl: null };
      },
      readback: async (_intent: EffectIntent<SimChannel>, record): Promise<EffectReadbackResult> => {
        const hit = this.escalations.get(record.idempotencyKey);
        return hit
          ? { found: true, definitive: true, externalId: hit.idempotencyKey, externalUrl: null }
          : { found: false, definitive: true };
      },
    };
  }
}

export function buildSimulatedObligationInput(opts: {
  scope: string;
  entityId: string;
  executionMode: "immediate" | "quiet_hours_aware";
  channels: readonly ("webhook_dispatch" | "message_delivery" | "payment_payout")[];
  scheduledForMs?: number | null;
}): ObligationInput<SimChannel> {
  const contentSha256 = computeCanonicalContentSha256({
    scope: opts.scope,
    entityId: opts.entityId,
    channels: opts.channels,
  });
  return {
    scope: opts.scope,
    entityId: opts.entityId,
    contentSha256,
    executionMode: opts.executionMode,
    scheduledForIso: opts.scheduledForMs ? new Date(opts.scheduledForMs).toISOString() : null,
    quietHours: {
      enabled: true,
      utcOffsetMinutes: 0,
      startHour: 22,
      endHour: 9,
      releaseTimeHHMM: "09:00",
    },
    legs: opts.channels.map((ch) => ({
      legId: ch,
      channel: ch,
      payload: { scope: opts.scope, entityId: opts.entityId, channel: ch },
    })),
    escalationChannel: "escalation_queue",
    finalizeChannel: "status_callback",
    finalizePayload: { scope: opts.scope, entityId: opts.entityId },
  };
}
