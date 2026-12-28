import { describe, expect, test } from "bun:test";
import * as fc from "fast-check";
import {
  ExternalEffectsGateway,
  InMemoryEffectLedger,
  PostgresEffectLedger,
  RetryableEffectError,
  canonicalJson,
  computeCanonicalContentSha256,
  computeEffectIdempotencyKey,
  isTestRuntimeEnv,
  type EffectAdapter,
  type EffectAdapterError,
  type EffectIntent,
  type EffectLedgerStore,
  type EffectReadbackResult,
  type EffectWriteResult,
} from "../src/effects/index.ts";

type FaultStep = "pre_send_transient" | "write_then_ack_drop" | "readback_inconclusive" | "clean";
type TestChannel = "webhook" | "payout" | "notification";

function deepPermuteKeys(val: unknown): unknown {
  if (val === null || typeof val !== "object") return val;
  if (val instanceof Date || val instanceof RegExp || val instanceof Uint8Array) return val;
  if (Array.isArray(val)) return val.map(deepPermuteKeys);
  const rec = val as Record<string, unknown>;
  const out = Object.create(null) as Record<string, unknown>;
  for (const k of Object.keys(rec).reverse()) {
    Object.defineProperty(out, k, {
      value: deepPermuteKeys(rec[k]),
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }
  return out;
}

describe("ExternalEffectsGateway — PBT, lease concurrency, fencing & fail-closed invariants", () => {
  test("PBT: arbitrary sequences of pre-send errors, post-commit TCP drops, and inconclusive readbacks NEVER cause >1 external write on readback_verified channels", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.constantFrom<FaultStep>(
            "pre_send_transient",
            "write_then_ack_drop",
            "readback_inconclusive",
            "clean",
          ),
          { minLength: 1, maxLength: 14 },
        ),
        fc.stringMatching(/^[a-z][a-z0-9_-]{1,12}$/),
        fc.integer({ min: 1, max: 99_999 }),
        fc.string({ minLength: 1, maxLength: 80 }),
        async (faultScript, scope, orderId, body) => {
          const ledger = new InMemoryEffectLedger<TestChannel>();
          const externalWrites: { key: string; seq: number }[] = [];
          let stepIdx = 0;
          const nextFault = (): FaultStep => (stepIdx < faultScript.length ? faultScript[stepIdx++]! : "clean");

          const adapter: EffectAdapter<TestChannel> = {
            channel: "webhook",
            deliveryClass: "readback_verified",
            execute: async (_intent: EffectIntent<TestChannel>, idempotencyKey: string): Promise<EffectWriteResult> => {
              const fault = nextFault();
              if (fault === "pre_send_transient") {
                const err: EffectAdapterError = new Error("dns_temp_fail");
                err.definiteNotSent = true;
                err.terminal = false;
                throw err;
              }
              const seq = externalWrites.length + 1;
              externalWrites.push({ key: idempotencyKey, seq });
              if (fault === "write_then_ack_drop") {
                const err: EffectAdapterError = new Error("tcp_reset_after_commit");
                err.definiteNotSent = false;
                err.ambiguous = true;
                throw err;
              }
              return { externalId: `wh_${seq}`, externalUrl: `https://api.example/${scope}/${seq}` };
            },
            readback: async (_intent, record): Promise<EffectReadbackResult> => {
              const fault = nextFault();
              if (fault === "readback_inconclusive") {
                return { found: false, definitive: false, detail: "timeout_504" };
              }
              const hit = externalWrites.find((w) => w.key === record.idempotencyKey);
              if (hit) {
                return {
                  found: true,
                  definitive: true,
                  externalId: `wh_${hit.seq}`,
                  externalUrl: `https://api.example/${scope}/${hit.seq}`,
                };
              }
              return { found: false, definitive: true };
            },
          };

          const gateway = new ExternalEffectsGateway<TestChannel>({
            ledger,
            adapters: { webhook: adapter },
            now: () => new Date("2026-06-01T10:00:00.000Z"),
          });

          const intent: EffectIntent<TestChannel> = {
            scope,
            entityId: `order:${orderId}`,
            channel: "webhook",
            contentSha256: computeCanonicalContentSha256({ scope, orderId, body }),
            payload: { body },
          };

          let confirmedOutcome = null;
          for (let attempt = 0; attempt < 30; attempt++) {
            try {
              confirmedOutcome = await gateway.execute(intent);
              break;
            } catch (err) {
              expect(err).toBeInstanceOf(RetryableEffectError);
              expect(externalWrites.length).toBeLessThanOrEqual(1);
            }
          }

          expect(confirmedOutcome).not.toBeNull();
          expect(["confirmed_fresh", "confirmed_via_readback", "confirmed_cached"]).toContain(
            confirmedOutcome!.outcome,
          );
          expect(externalWrites.length).toBe(1);

          const replay = await gateway.execute(intent);
          expect(replay.outcome).toBe("confirmed_cached");
          expect(replay.alreadyExecuted).toBe(true);
          expect(externalWrites.length).toBe(1);
        },
      ),
      { numRuns: 100 },
    );
  });

  test("PBT: at_most_once_strict (non-idempotent payout) NEVER executes a blind second write after ambiguity", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 8 }),
        fc.stringMatching(/^[a-z][a-z0-9_-]{1,10}$/),
        fc.integer({ min: 1, max: 5000 }),
        async (retryCount, scope, payoutId) => {
          const ledger = new InMemoryEffectLedger<TestChannel>();
          let externalWriteCalls = 0;
          const holds: string[] = [];

          const payoutAdapter: EffectAdapter<TestChannel> = {
            channel: "payout",
            deliveryClass: "at_most_once_strict",
            execute: async (): Promise<EffectWriteResult> => {
              externalWriteCalls++;
              const err: EffectAdapterError = new Error("upstream_502_after_submit");
              err.definiteNotSent = false;
              err.ambiguous = true;
              throw err;
            },
          };

          const gateway = new ExternalEffectsGateway<TestChannel>({
            ledger,
            adapters: { payout: payoutAdapter },
            now: () => new Date("2026-06-01T10:00:00.000Z"),
            onAmbiguousHold: async (ev) => {
              holds.push(ev.idempotencyKey);
            },
          });

          const intent: EffectIntent<TestChannel> = {
            scope,
            entityId: `payout:${payoutId}`,
            channel: "payout",
            contentSha256: computeCanonicalContentSha256({ scope, payoutId }),
            payload: { amountCents: 15000 },
          };

          for (let i = 0; i < retryCount; i++) {
            const out = await gateway.execute(intent);
            expect(out.outcome).toBe("ambiguous_hold");
            expect(out.requiresRepair).toBe(true);
          }

          expect(externalWriteCalls).toBe(1);
          expect(holds.length).toBe(1);
        },
      ),
      { numRuns: 60 },
    );
  });

  test("PBT: canonicalJson is invariant under deep recursive key permutation and lossless across Date, Map, Set, RegExp, and undefined vs null", async () => {
    const nestedArb = fc.letrec((tie) => ({
      value: fc.oneof(
        { depthSize: "small" },
        fc.string({ maxLength: 16 }),
        fc.integer({ min: -10_000, max: 10_000 }),
        fc.boolean(),
        fc.constant(null),
        fc.date({ min: new Date("2000-01-01T00:00:00.000Z"), max: new Date("2040-01-01T00:00:00.000Z") }),
        fc.array(tie("value"), { maxLength: 4 }),
        fc.dictionary(fc.string({ minLength: 1, maxLength: 8 }), tie("value"), { maxKeys: 4 }),
      ),
    })).value;

    await fc.assert(
      fc.property(
        fc.dictionary(fc.string({ minLength: 1, maxLength: 8 }), nestedArb, { minKeys: 1, maxKeys: 6 }),
        (obj) => {
          const permuted = deepPermuteKeys(obj);
          expect(canonicalJson(obj)).toBe(canonicalJson(permuted));
          expect(computeCanonicalContentSha256(obj)).toBe(computeCanonicalContentSha256(permuted));
        },
      ),
      { numRuns: 100 },
    );

    // Distinct non-plain values MUST NOT collapse to "{}" or collide with null
    expect(canonicalJson({ d: new Date("2026-01-01T00:00:00.000Z") })).not.toBe(
      canonicalJson({ d: new Date("2099-12-31T00:00:00.000Z") }),
    );
    expect(canonicalJson({ x: undefined })).not.toBe(canonicalJson({ x: null }));
    expect(canonicalJson({ m: new Map([["a", 1]]) })).not.toBe(canonicalJson({ m: new Map([["b", 2]]) }));
    expect(canonicalJson({ s: new Set([1, 2]) })).toBe(canonicalJson({ s: new Set([2, 1]) }));
    expect(canonicalJson({ r: /abc/i })).not.toBe(canonicalJson({ r: /xyz/g }));
    expect(canonicalJson({ n: Number.NaN })).not.toBe(canonicalJson({ n: null }));

    // Tagged JS built-ins MUST NEVER collide with plain JSON objects carrying $-prefixed keys
    expect(canonicalJson({ createdAt: new Date("2026-01-01T00:00:00.000Z") })).not.toBe(
      canonicalJson({ createdAt: { $date: "2026-01-01T00:00:00.000Z" } }),
    );
    expect(canonicalJson({ amount: 123n })).not.toBe(canonicalJson({ amount: { $bigint: "123" } }));
    expect(canonicalJson({ u: undefined })).not.toBe(canonicalJson({ u: { $undefined: true } }));
    expect(canonicalJson({ n: Number.NaN })).not.toBe(canonicalJson({ n: { $number: "NaN" } }));
    expect(canonicalJson({ r: /abc/i })).not.toBe(canonicalJson({ r: { $flags: "i", $regexp: "abc" } }));
    expect(canonicalJson({ b: new Uint8Array([1, 2, 3]) })).not.toBe(
      canonicalJson({ b: { $bytes: Buffer.from([1, 2, 3]).toString("base64") } }),
    );
    expect(canonicalJson({ m: new Map([["a", 1]]) })).not.toBe(canonicalJson({ m: { $map: [["a", 1]] } }));
    expect(canonicalJson({ s: new Set([1]) })).not.toBe(canonicalJson({ s: { $set: [1] } }));
    expect(canonicalJson({ $date: "x" })).not.toBe(canonicalJson({ $$date: "x" }));

    // PBT: arbitrary $-prefixed keys remain injective across single vs double $ prefixes
    await fc.assert(
      fc.property(fc.string({ minLength: 1, maxLength: 12 }), fc.string({ maxLength: 16 }), (suffix, val) => {
        const k1 = `$${suffix}`;
        const k2 = `$$${suffix}`;
        expect(canonicalJson({ [k1]: val })).not.toBe(canonicalJson({ [k2]: val }));
      }),
      { numRuns: 100 },
    );

    // Sparse arrays MUST serialize holes deterministically as valid JSON (never "[1,,3]")
    const sparse: unknown[] = [1, , 3]; // eslint-disable-line no-sparse-arrays
    const sparseSerialized = canonicalJson(sparse);
    expect(sparseSerialized).toBe('[1,{"$undefined":true},3]');
    expect(() => JSON.parse(sparseSerialized)).not.toThrow();
    expect(canonicalJson(new Array(2))).toBe('[{"$undefined":true},{"$undefined":true}]');

    // Circular structures fail closed instead of overflowing the call stack
    const cyclic: Record<string, unknown> = { a: 1 };
    cyclic.self = cyclic;
    expect(() => canonicalJson(cyclic)).toThrow("circular");
  });

  test("PBT: computeEffectIdempotencyKey is collision-free even when scope, channel, or entityId contain ':' delimiters and fails closed on non-64-hex digests", async () => {
    const validShaA = "a".repeat(64);
    const validShaB = "deadbeef".repeat(8);
    await fc.assert(
      fc.property(
        fc.tuple(
          fc.string({ minLength: 1, maxLength: 12 }),
          fc.string({ minLength: 1, maxLength: 12 }),
          fc.string({ minLength: 1, maxLength: 12 }),
        ),
        fc.tuple(
          fc.string({ minLength: 1, maxLength: 12 }),
          fc.string({ minLength: 1, maxLength: 12 }),
          fc.string({ minLength: 1, maxLength: 12 }),
        ),
        (t1, t2) => {
          fc.pre(t1[0] !== t2[0] || t1[1] !== t2[1] || t1[2] !== t2[2]);
          const k1 = computeEffectIdempotencyKey({
            scope: t1[0],
            channel: t1[1],
            entityId: t1[2],
            contentSha256: validShaA,
          });
          const k2 = computeEffectIdempotencyKey({
            scope: t2[0],
            channel: t2[1],
            entityId: t2[2],
            contentSha256: validShaA,
          });
          expect(k1).not.toBe(k2);
        },
      ),
      { numRuns: 150 },
    );

    // Classic delimiter-smuggling collision pair MUST produce distinct keys
    const a = computeEffectIdempotencyKey({
      scope: "org",
      channel: "webhook",
      entityId: "a:1",
      contentSha256: validShaB,
    });
    const b = computeEffectIdempotencyKey({
      scope: "org:webhook",
      channel: "a",
      entityId: "1",
      contentSha256: validShaB,
    });
    expect(a).not.toBe(b);

    // Non-64-hex contentSha256 fails closed
    for (const badHash of ["", "deadbeef", "g".repeat(64), `${"a".repeat(63)} `]) {
      expect(() =>
        computeEffectIdempotencyKey({
          scope: "org",
          channel: "webhook",
          entityId: "inv-1",
          contentSha256: badHash,
        }),
      ).toThrow("64-character hex SHA-256");
    }
  });

  test("Active lease protection: overlapping Worker B arriving BEFORE Worker A writes remotely backs off cleanly (0 dupes, 0 false holds)", async () => {
    for (const channel of ["webhook", "payout"] as const) {
      let nowMs = Date.UTC(2026, 5, 1, 10, 0, 0);
      const ledger = new InMemoryEffectLedger<TestChannel>();
      let externalWrites = 0;
      let holdNotifications = 0;
      let releaseWorkerA!: () => void;
      const workerAEntered = new Promise<void>((resolve) => {
        releaseWorkerA = resolve;
      });
      let unblockWorkerA!: () => void;
      const workerABarrier = new Promise<void>((resolve) => {
        unblockWorkerA = resolve;
      });

      const adapter: EffectAdapter<TestChannel> = {
        channel,
        deliveryClass: channel === "payout" ? "at_most_once_strict" : "readback_verified",
        execute: async () => {
          releaseWorkerA();
          // Critical realism: Worker A waits BEFORE writing to remote API!
          await workerABarrier;
          externalWrites++;
          return { externalId: `${channel}_${externalWrites}`, externalUrl: null };
        },
        readback:
          channel === "webhook"
            ? async () =>
                externalWrites > 0
                  ? { found: true, definitive: true, externalId: `webhook_${externalWrites}` }
                  : { found: false, definitive: true }
            : undefined,
      };

      const gateway = new ExternalEffectsGateway<TestChannel>({
        ledger,
        adapters: { [channel]: adapter },
        now: () => new Date(nowMs),
        leaseDurationMs: 30_000,
        onAmbiguousHold: async () => {
          holdNotifications++;
        },
      });

      const intent: EffectIntent<TestChannel> = {
        scope: "acme",
        entityId: `overlap:${channel}`,
        channel,
        contentSha256: computeCanonicalContentSha256({ channel, overlap: true }),
        payload: { ok: true },
      };

      // Worker A starts and pauses mid-flight BEFORE remote commit
      const promiseA = gateway.execute(intent);
      await workerAEntered;

      // 50ms later (well inside 30s lease), Worker B arrives while externalWrites === 0
      nowMs += 50;
      await expect(gateway.execute(intent)).rejects.toBeInstanceOf(RetryableEffectError);
      expect(externalWrites).toBe(0);
      expect(holdNotifications).toBe(0);

      // Worker A finishes cleanly -> strictly 1 remote write, 0 false holds!
      unblockWorkerA();
      const outcomeA = await promiseA;
      expect(outcomeA.outcome).toBe("confirmed_fresh");
      expect(externalWrites).toBe(1);
      expect(holdNotifications).toBe(0);

      const replay = await gateway.execute(intent);
      expect(replay.outcome).toBe("confirmed_cached");
      expect(externalWrites).toBe(1);
    }
  });

  test("Crash lease expiry & stale attempt fencing: expired lease recovers via readback+CAS and fences out stale Worker A", async () => {
    let nowMs = Date.UTC(2026, 5, 1, 10, 0, 0);
    const ledger = new InMemoryEffectLedger<TestChannel>();
    let remoteCount = 0;

    // Simulate Worker A acquiring attempt #1 with a 10s lease and then hanging/SIGKILLing
    const key = "eff:lease:fence:1";
    const hash = computeCanonicalContentSha256({ order: 42 });
    const a1 = await ledger.beginAttempt({
      idempotencyKey: key,
      scope: "acme",
      entityId: "order:42",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: hash,
      nowIso: new Date(nowMs).toISOString(),
      leaseExpiresAtIso: new Date(nowMs + 10_000).toISOString(),
    });
    expect(a1.acquired).toBe(true);
    expect(a1.record.attemptCount).toBe(1);

    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger,
      now: () => new Date(nowMs),
      leaseDurationMs: 10_000,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            remoteCount++;
            return { externalId: `wh_${remoteCount}`, externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });

    const intent: EffectIntent<TestChannel> = {
      idempotencyKey: key,
      scope: "acme",
      entityId: "order:42",
      channel: "webhook",
      contentSha256: hash,
      payload: { order: 42 },
    };

    // At +5s lease is still active -> Worker B backs off
    nowMs += 5_000;
    await expect(gateway.execute(intent)).rejects.toBeInstanceOf(RetryableEffectError);
    expect(remoteCount).toBe(0);

    // At +11s lease expired -> Worker B takes over attempt #2 via readback+CAS
    nowMs += 6_000;
    const takeOver = await ledger.beginAttempt({
      idempotencyKey: key,
      scope: "acme",
      entityId: "order:42",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: hash,
      nowIso: new Date(nowMs).toISOString(),
      leaseExpiresAtIso: new Date(nowMs + 10_000).toISOString(),
      allowInFlightTakeover: true,
      expectedAttemptCount: 1,
    });
    expect(takeOver.acquired).toBe(true);
    expect(takeOver.record.attemptCount).toBe(2);

    // Stale Worker A (attempt #1) wakes up late and tries markFailed, markAmbiguousHold, markConfirmed -> ALL FENCED OUT!
    const staleFail = await ledger.markFailed({
      idempotencyKey: key,
      terminal: true,
      error: "stale_worker_a_error",
      nowIso: new Date(nowMs + 100).toISOString(),
      expectedAttemptCount: 1,
    });
    expect(staleFail.status).toBe("in_flight_unknown");
    expect(staleFail.attemptCount).toBe(2);

    const staleHold = await ledger.markAmbiguousHold({
      idempotencyKey: key,
      error: "stale_worker_a_hold",
      nowIso: new Date(nowMs + 200).toISOString(),
      expectedAttemptCount: 1,
    });
    expect(staleHold.status).toBe("in_flight_unknown");

    const staleConf = await ledger.markConfirmed({
      idempotencyKey: key,
      externalId: "wrong_ext_from_stale_a",
      externalUrl: null,
      nowIso: new Date(nowMs + 300).toISOString(),
      expectedAttemptCount: 1,
    });
    expect(staleConf.status).toBe("in_flight_unknown");
    expect(staleConf.externalId).toBeNull();

    // Legitimate Worker B (attempt #2) confirms; subsequent confirm cannot mutate externalId
    const validConf = await ledger.markConfirmed({
      idempotencyKey: key,
      externalId: "valid_ext_b",
      externalUrl: "https://api.example/b",
      nowIso: new Date(nowMs + 400).toISOString(),
      expectedAttemptCount: 2,
    });
    expect(validConf.status).toBe("confirmed");
    expect(validConf.externalId).toBe("valid_ext_b");

    const overwriteConf = await ledger.markConfirmed({
      idempotencyKey: key,
      externalId: "hijacked_ext",
      externalUrl: "https://evil.example",
      nowIso: new Date(nowMs + 500).toISOString(),
    });
    expect(overwriteConf.externalId).toBe("valid_ext_b");
    expect(overwriteConf.externalUrl).toBe("https://api.example/b");
  });

  test("Escalation reliability: failing onAmbiguousHold retries on next call WITHOUT re-executing external write, and never double-fires after hold_notified", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    let remoteWrites = 0;
    let notifyAttempts = 0;

    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger,
      onAmbiguousHold: async () => {
        notifyAttempts++;
        if (notifyAttempts === 1) throw new Error("pagerduty_503");
      },
      adapters: {
        payout: {
          channel: "payout",
          deliveryClass: "at_most_once_strict",
          execute: async () => {
            remoteWrites++;
            throw new Error("504_gateway_timeout");
          },
        },
      },
    });

    const intent: EffectIntent<TestChannel> = {
      scope: "acme",
      entityId: "payout:777",
      channel: "payout",
      contentSha256: computeCanonicalContentSha256({ p: 777 }),
      payload: { amount: 5000 },
    };

    // Call 1: remote fails -> persisted as ambiguous_hold -> onAmbiguousHold throws -> surfaces RetryableEffectError
    await expect(gateway.execute(intent)).rejects.toBeInstanceOf(RetryableEffectError);
    expect(remoteWrites).toBe(1);
    expect(notifyAttempts).toBe(1);

    // Call 2: retries ONLY onAmbiguousHold (succeeds, sets hold_notified=true) with ZERO new remote write
    const out2 = await gateway.execute(intent);
    expect(out2.outcome).toBe("ambiguous_hold");
    expect(remoteWrites).toBe(1);
    expect(notifyAttempts).toBe(2);

    // Call 3: hold_notified already persisted -> returns ambiguous_hold WITHOUT duplicate alert
    const out3 = await gateway.execute(intent);
    expect(out3.outcome).toBe("ambiguous_hold");
    expect(remoteWrites).toBe(1);
    expect(notifyAttempts).toBe(2);
  });

  test("Phase separation: transient ledger.markConfirmed failure after remote write NEVER downgrades effect to failed_retryable or ambiguous_hold", async () => {
    let nowMs = Date.UTC(2026, 5, 1, 10, 0, 0);
    const baseLedger = new InMemoryEffectLedger<TestChannel>();
    let failFirstConfirm = true;
    let remoteWrites = 0;
    let remoteKey: string | null = null;

    const flakyLedger: typeof baseLedger = Object.create(baseLedger);
    flakyLedger.markConfirmed = async (input) => {
      if (failFirstConfirm) {
        failFirstConfirm = false;
        const dbErr: EffectAdapterError = new Error("pg_connection_lost_during_confirm");
        dbErr.definiteNotSent = true; // Even a mislabelled error MUST NOT corrupt already-committed effect!
        throw dbErr;
      }
      return baseLedger.markConfirmed(input);
    };

    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger: flakyLedger,
      now: () => new Date(nowMs),
      leaseDurationMs: 5_000,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async (_intent, key) => {
            remoteWrites++;
            remoteKey = key;
            return { externalId: "wh_1", externalUrl: null };
          },
          readback: async (_intent, rec) =>
            rec.idempotencyKey === remoteKey
              ? { found: true, definitive: true, externalId: "wh_1" }
              : { found: false, definitive: true },
        },
      },
    });

    const intent: EffectIntent<TestChannel> = {
      scope: "acme",
      entityId: "order:mark-confirm-fail",
      channel: "webhook",
      contentSha256: computeCanonicalContentSha256({ order: "mark-confirm-fail" }),
      payload: {},
    };

    await expect(gateway.execute(intent)).rejects.toBeInstanceOf(RetryableEffectError);
    expect(remoteWrites).toBe(1);

    // Row stays in_flight_unknown (never downgraded to failed_retryable)
    const rec = await baseLedger.get(remoteKey!);
    expect(rec?.status).toBe("in_flight_unknown");

    // Once lease expires, retry heals via readback with ZERO duplicate remote write!
    nowMs += 6_000;
    const healed = await gateway.execute(intent);
    expect(healed.outcome).toBe("confirmed_via_readback");
    expect(healed.externalId).toBe("wh_1");
    expect(remoteWrites).toBe(1);
  });

  test("Fail-closed: mismatched contentSha256 or deliveryClass override throws without executing", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    let writes = 0;
    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            writes++;
            return { externalId: "1", externalUrl: "https://api.example/1" };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
        payout: {
          channel: "payout",
          deliveryClass: "at_most_once_strict",
          execute: async () => {
            writes++;
            return { externalId: "p1", externalUrl: null };
          },
        },
      },
    });

    const hashA = "a".repeat(64);
    const hashB = "b".repeat(64);

    // Invalid contentSha256 format fails closed before touching ledger or adapter
    await expect(
      gateway.execute({
        scope: "acme",
        entityId: "order:bad-hash",
        channel: "webhook",
        contentSha256: "not-even-a-hash",
        payload: {},
      }),
    ).rejects.toThrow("64-character hex SHA-256");
    expect(writes).toBe(0);

    // Attempting to downgrade an at_most_once_strict adapter via intent.deliveryClass fails closed!
    await expect(
      gateway.execute({
        scope: "acme",
        entityId: "payout:downgrade",
        channel: "payout",
        deliveryClass: "idempotent_native",
        contentSha256: hashA,
        payload: {},
      }),
    ).rejects.toThrow("Fail-closed");
    expect(writes).toBe(0);

    const fixedKey = computeEffectIdempotencyKey({
      scope: "acme",
      channel: "webhook",
      entityId: "order:101",
      contentSha256: hashA,
    });

    const res = await gateway.execute({
      idempotencyKey: fixedKey,
      scope: "acme",
      entityId: "order:101",
      channel: "webhook",
      contentSha256: hashA,
      payload: { text: "v1" },
    });
    expect(res.outcome).toBe("confirmed_fresh");
    expect(writes).toBe(1);

    await expect(
      gateway.execute({
        idempotencyKey: fixedKey,
        scope: "acme",
        entityId: "order:101",
        channel: "webhook",
        contentSha256: hashB,
        payload: { text: "tampered_v2" },
      }),
    ).rejects.toThrow("Fail-closed");
    expect(writes).toBe(1);
  });

  test("Fail-closed: readback_verified adapter missing readback() transitions to ambiguous_hold instead of blind retry", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    let writes = 0;
    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger,
      adapters: {
        notification: {
          channel: "notification",
          deliveryClass: "readback_verified",
          execute: async () => {
            writes++;
            throw new Error("socket_hangup");
          },
        },
      },
    });

    const intent: EffectIntent<TestChannel> = {
      scope: "acme",
      entityId: "order:102",
      channel: "notification",
      contentSha256: computeCanonicalContentSha256({ p: 102 }),
      payload: {},
    };

    await expect(gateway.execute(intent)).rejects.toBeInstanceOf(RetryableEffectError);
    expect(writes).toBe(1);

    const retry = await gateway.execute(intent);
    expect(retry.outcome).toBe("ambiguous_hold");
    expect(retry.requiresRepair).toBe(true);
    expect(writes).toBe(1);
  });

  test("Fail-closed: PostgresEffectLedger refuses test runtime without opt-in and refuses schema='public' in test runtime", () => {
    expect(isTestRuntimeEnv({ NODE_ENV: "test" })).toBe(true);
    expect(isTestRuntimeEnv({ NODE_ENV: "TEST" })).toBe(true);
    expect(isTestRuntimeEnv({ NODE_ENV: "production" })).toBe(false);

    const prevNodeEnv = process.env.NODE_ENV;
    const prevAllow = process.env.DURABLE_EFFECTS_ALLOW_TEST_PG;
    process.env.NODE_ENV = "test";
    delete process.env.DURABLE_EFFECTS_ALLOW_TEST_PG;
    try {
      expect(() => new PostgresEffectLedger({ query: async () => [] })).toThrow("Fail-closed");
      expect(
        () => new PostgresEffectLedger({ query: async () => [] }, { schema: "public", allowInTest: true }),
      ).toThrow("refuses schema='public'");
      const ok = new PostgresEffectLedger(
        { query: async () => [] },
        { schema: "isolated_test_schema", allowInTest: true },
      );
      expect(ok.qualifiedTable).toBe("isolated_test_schema.durable_external_effects");
    } finally {
      if (prevNodeEnv === undefined) delete process.env.NODE_ENV;
      else process.env.NODE_ENV = prevNodeEnv;
      if (prevAllow !== undefined) process.env.DURABLE_EFFECTS_ALLOW_TEST_PG = prevAllow;
    }
  });

  test("Ledger CAS parity: InMemoryEffectLedger handles planned, failed_retryable, lease-guarded CAS, and confirmed immutability", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    const base = {
      idempotencyKey: "eff:cas:test:1",
      scope: "acme",
      entityId: "order:55",
      channel: "webhook" as const,
      deliveryClass: "readback_verified" as const,
      contentSha256: "1111111111111111",
      nowIso: "2026-06-01T10:00:00.000Z",
      leaseExpiresAtIso: "2026-06-01T10:00:30.000Z",
    };

    // Seed a `planned` record and confirm it acquires cleanly
    ledger.seedRecord({
      ...base,
      status: "planned",
      attemptCount: 0,
      leaseExpiresAtIso: null,
      externalId: null,
      externalUrl: null,
      lastError: null,
      readbackCheckedAtIso: null,
      createdAtIso: base.nowIso,
      updatedAtIso: base.nowIso,
      meta: {},
    });

    const first = await ledger.beginAttempt(base);
    expect(first.acquired).toBe(true);
    expect(first.record.status).toBe("in_flight_unknown");
    expect(first.record.attemptCount).toBe(1);

    // Active lease blocks takeover even with matching expectedAttemptCount
    const activeLeaseBlock = await ledger.beginAttempt({
      ...base,
      nowIso: "2026-06-01T10:00:10.000Z",
      allowInFlightTakeover: true,
      expectedAttemptCount: 1,
    });
    expect(activeLeaseBlock.acquired).toBe(false);

    // After lease expires, exact CAS succeeds
    const validTakeover = await ledger.beginAttempt({
      ...base,
      nowIso: "2026-06-01T10:00:35.000Z",
      leaseExpiresAtIso: "2026-06-01T10:01:05.000Z",
      allowInFlightTakeover: true,
      expectedAttemptCount: 1,
    });
    expect(validTakeover.acquired).toBe(true);
    expect(validTakeover.record.attemptCount).toBe(2);

    await ledger.markConfirmed({
      idempotencyKey: base.idempotencyKey,
      externalId: "ext_777",
      externalUrl: "https://api.example/777",
      nowIso: "2026-06-01T10:00:40.000Z",
      expectedAttemptCount: 2,
    });

    const holdAfterConfirm = await ledger.markAmbiguousHold({
      idempotencyKey: base.idempotencyKey,
      error: "late_ambiguous_noise",
      nowIso: "2026-06-01T10:00:45.000Z",
    });
    expect(holdAfterConfirm.status).toBe("confirmed");

    const failAfterConfirm = await ledger.markFailed({
      idempotencyKey: base.idempotencyKey,
      terminal: true,
      error: "late_terminal_noise",
      nowIso: "2026-06-01T10:00:46.000Z",
    });
    expect(failAfterConfirm.status).toBe("confirmed");
  });

  test("Lease heartbeat & readback metadata resilience: ctx.renewLease() protects slow calls and recordReadbackCheck failure does not break confirmation", async () => {
    let nowMs = Date.UTC(2026, 5, 1, 14, 0, 0);
    const baseLedger = new InMemoryEffectLedger<TestChannel>();
    let failReadbackMeta = false;
    const ledgerProxy: EffectLedgerStore<TestChannel> = {
      get: (k) => baseLedger.get(k),
      beginAttempt: (i) => baseLedger.beginAttempt(i),
      markConfirmed: (i) => baseLedger.markConfirmed(i),
      markAmbiguousHold: (i) => baseLedger.markAmbiguousHold(i),
      markFailed: (i) => baseLedger.markFailed(i),
      renewAttemptLease: (i) => baseLedger.renewAttemptLease(i),
      releaseAttemptLease: (i) => baseLedger.releaseAttemptLease(i),
      markHoldNotified: (i) => baseLedger.markHoldNotified(i),
      recordReadbackCheck: async (i) => {
        if (failReadbackMeta) throw new Error("transient_pg_metadata_blip");
        return baseLedger.recordReadbackCheck(i);
      },
    };

    let remoteWrites = 0;
    let releaseSlow!: () => void;
    const slowGate = new Promise<void>((r) => {
      releaseSlow = r;
    });
    let markRenewed!: () => void;
    const renewedGate = new Promise<void>((r) => {
      markRenewed = r;
    });
    let renewed = false;
    let seenAttemptCount = 0;

    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger: ledgerProxy,
      leaseDurationMs: 10_000,
      now: () => new Date(nowMs),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async (_intent, _key, ctx) => {
            seenAttemptCount = ctx?.attemptCount ?? 0;
            // Advance clock 8s into the 10s lease and heartbeat +20s before remote commit
            nowMs += 8_000;
            renewed = (await ctx?.renewLease(20_000)) ?? false;
            markRenewed();
            await slowGate;
            remoteWrites++;
            return { externalId: "wh_renewed_1", externalUrl: null };
          },
          readback: async () => ({ found: true, definitive: true, externalId: "wh_rb_meta_1" }),
        },
      },
    });

    const payload = { order: "renew-1" };
    const intent = {
      scope: "acme",
      entityId: "renew-1",
      channel: "webhook" as const,
      contentSha256: computeCanonicalContentSha256(payload),
      payload,
    };

    const workerA = gateway.execute(intent);
    await renewedGate;
    expect(seenAttemptCount).toBe(1);
    expect(renewed).toBe(true);

    // Advance past original 10s lease (now at +15s), still well within renewed +28s lease -> Worker B MUST back off!
    nowMs += 7_000;
    await expect(gateway.execute(intent)).rejects.toThrow(RetryableEffectError);
    expect(remoteWrites).toBe(0);

    releaseSlow();
    const resA = await workerA;
    expect(resA.outcome).toBe("confirmed_fresh");
    expect(remoteWrites).toBe(1);

    // Second key: interrupted attempt recovers via readback even if recordReadbackCheck hits a transient DB blip
    const payload2 = { order: "rb-meta-blip" };
    const key2 = computeEffectIdempotencyKey({
      scope: "acme",
      channel: "webhook",
      entityId: "rb-meta-blip",
      contentSha256: computeCanonicalContentSha256(payload2),
    });
    await baseLedger.beginAttempt({
      idempotencyKey: key2,
      scope: "acme",
      entityId: "rb-meta-blip",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: computeCanonicalContentSha256(payload2),
      nowIso: new Date(nowMs - 60_000).toISOString(),
      leaseExpiresAtIso: new Date(nowMs - 30_000).toISOString(),
    });
    failReadbackMeta = true;
    const rbRes = await gateway.execute({
      scope: "acme",
      entityId: "rb-meta-blip",
      channel: "webhook",
      contentSha256: computeCanonicalContentSha256(payload2),
      payload: payload2,
    });
    expect(rbRes.outcome).toBe("confirmed_via_readback");
    expect(rbRes.externalId).toBe("wh_rb_meta_1");
  });

  test("Slow readback recomputes fresh attempt lease AFTER readback completes & markHoldNotified failure wraps in RetryableEffectError", async () => {
    let nowMs = Date.UTC(2026, 5, 1, 15, 0, 0);
    const baseLedger = new InMemoryEffectLedger<TestChannel>();
    let observedBeginLeaseMs = 0;
    let failMarkHoldNotified = false;

    const ledgerProxy: EffectLedgerStore<TestChannel> = {
      get: (k) => baseLedger.get(k),
      beginAttempt: async (i) => {
        if (i.allowInFlightTakeover && i.leaseExpiresAtIso) {
          observedBeginLeaseMs = Date.parse(i.leaseExpiresAtIso);
        }
        return baseLedger.beginAttempt(i);
      },
      markConfirmed: (i) => baseLedger.markConfirmed(i),
      markAmbiguousHold: (i) => baseLedger.markAmbiguousHold(i),
      markFailed: (i) => baseLedger.markFailed(i),
      renewAttemptLease: (i) => baseLedger.renewAttemptLease(i),
      releaseAttemptLease: (i) => baseLedger.releaseAttemptLease(i),
      recordReadbackCheck: (i) => baseLedger.recordReadbackCheck(i),
      markHoldNotified: async (i) => {
        if (failMarkHoldNotified) throw new Error("pg_connection_reset_on_hold_notified");
        return baseLedger.markHoldNotified(i);
      },
    };

    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger: ledgerProxy,
      leaseDurationMs: 30_000,
      now: () => new Date(nowMs),
      onAmbiguousHold: async () => {},
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => ({ externalId: "wh_after_slow_rb", externalUrl: null }),
          readback: async () => {
            // Simulate a 28s slow readback on a 30s lease!
            nowMs += 28_000;
            return { found: false, definitive: true };
          },
        },
        payout: {
          channel: "payout",
          deliveryClass: "at_most_once_strict",
          execute: async () => {
            throw new Error("ambiguous_drop");
          },
        },
      },
    });

    const p1 = { order: "slow-rb-lease" };
    const h1 = computeCanonicalContentSha256(p1);
    const k1 = computeEffectIdempotencyKey({ scope: "acme", channel: "webhook", entityId: "slow-rb-lease", contentSha256: h1 });
    await baseLedger.beginAttempt({
      idempotencyKey: k1,
      scope: "acme",
      entityId: "slow-rb-lease",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: h1,
      nowIso: new Date(nowMs - 60_000).toISOString(),
      leaseExpiresAtIso: new Date(nowMs - 30_000).toISOString(),
    });

    const res = await gateway.execute({
      scope: "acme",
      entityId: "slow-rb-lease",
      channel: "webhook",
      contentSha256: h1,
      payload: p1,
    });
    expect(res.outcome).toBe("confirmed_fresh");
    // Lease MUST be anchored at post-readback t0 + 28s + 30s = t0 + 58s (full 30s budget!)
    expect(observedBeginLeaseMs).toBe(Date.UTC(2026, 5, 1, 15, 0, 58));

    // markHoldNotified ledger failure MUST throw RetryableEffectError (consistent with Phase 2b markConfirmed)
    failMarkHoldNotified = true;
    const p2 = { payout: "hold-notified-err" };
    await expect(
      gateway.execute({
        scope: "acme",
        entityId: "hold-notified-err",
        channel: "payout",
        contentSha256: computeCanonicalContentSha256(p2),
        payload: p2,
      }),
    ).rejects.toBeInstanceOf(RetryableEffectError);
  });

  test("Uppercase hex contentSha256 canonicalizes to lowercase and markHoldNotified mutates ONLY ambiguous_hold rows", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    let writes = 0;
    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger,
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            writes++;
            return { externalId: `wh_case_${writes}`, externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });

    const payload = { invoice: "case-hex-1" };
    const lowerHash = computeCanonicalContentSha256(payload);
    const upperHash = lowerHash.toUpperCase();
    expect(
      computeEffectIdempotencyKey({ scope: "acme", channel: "webhook", entityId: "inv-case", contentSha256: upperHash }),
    ).toBe(
      computeEffectIdempotencyKey({ scope: "acme", channel: "webhook", entityId: "inv-case", contentSha256: lowerHash }),
    );

    const first = await gateway.execute({
      scope: "acme",
      entityId: "inv-case",
      channel: "webhook",
      contentSha256: upperHash,
      payload,
    });
    expect(first.outcome).toBe("confirmed_fresh");

    const second = await gateway.execute({
      scope: "acme",
      entityId: "inv-case",
      channel: "webhook",
      contentSha256: lowerHash,
      payload,
    });
    expect(second.outcome).toBe("confirmed_cached");
    expect(writes).toBe(1);

    // markHoldNotified MUST ignore in_flight_unknown and failed_terminal rows, mutating ONLY ambiguous_hold
    const inFlightKey = "eff:hold-filter:inflight";
    await ledger.beginAttempt({
      idempotencyKey: inFlightKey,
      scope: "acme",
      entityId: "hold-filter-1",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: lowerHash,
      nowIso: "2026-06-01T16:00:00.000Z",
      leaseExpiresAtIso: "2026-06-01T16:00:30.000Z",
    });
    await ledger.markHoldNotified({ idempotencyKey: inFlightKey, nowIso: "2026-06-01T16:00:01.000Z" });
    expect((await ledger.get(inFlightKey))?.meta.hold_notified).toBeUndefined();

    await ledger.markAmbiguousHold({
      idempotencyKey: inFlightKey,
      error: "ambiguous_timeout",
      nowIso: "2026-06-01T16:00:02.000Z",
      expectedAttemptCount: 1,
    });
    await ledger.markHoldNotified({ idempotencyKey: inFlightKey, nowIso: "2026-06-01T16:00:03.000Z" });
    expect((await ledger.get(inFlightKey))?.meta.hold_notified).toBe(true);
  });

  test("readback_verified without readback handler returns confirmed_cached if concurrent worker confirms before hold", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    const payload = { invoice: "race-confirm-no-rb" };
    const contentSha256 = computeCanonicalContentSha256(payload);
    const idempotencyKey = computeEffectIdempotencyKey({
      scope: "acme",
      channel: "webhook",
      entityId: "inv-no-rb-race",
      contentSha256,
    });
    await ledger.beginAttempt({
      idempotencyKey,
      scope: "acme",
      entityId: "inv-no-rb-race",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256,
      nowIso: "2026-06-01T10:00:00.000Z",
      leaseExpiresAtIso: "2026-06-01T10:00:10.000Z",
    });

    const racingLedger: typeof ledger = Object.create(ledger);
    racingLedger.markAmbiguousHold = async (input) => {
      await ledger.markConfirmed({
        idempotencyKey: input.idempotencyKey,
        externalId: "wh_raced_confirm",
        externalUrl: null,
        nowIso: "2026-06-01T10:00:15.000Z",
        expectedAttemptCount: 1,
      });
      return ledger.markAmbiguousHold(input);
    };

    let writes = 0;
    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger: racingLedger,
      now: () => new Date("2026-06-01T10:00:20.000Z"),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            writes++;
            return { externalId: "wh_dup", externalUrl: null };
          },
        },
      },
    });

    const out = await gateway.execute({
      scope: "acme",
      entityId: "inv-no-rb-race",
      channel: "webhook",
      contentSha256,
      payload,
    });
    expect(out.outcome).toBe("confirmed_cached");
    expect(out.externalId).toBe("wh_raced_confirm");
    expect(writes).toBe(0);
  });

  test("Caller-supplied idempotencyKey enforces full (scope, entityId, channel) binding and InMemoryEffectLedger validates leaseDurationMs", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    const payload = { amountCents: 1200 };
    const contentSha256 = computeCanonicalContentSha256(payload);

    // Invalid leaseDurationMs fails closed with RangeError (parity with PostgresEffectLedger)
    for (const badLease of [0, -10, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(
        ledger.beginAttempt({
          idempotencyKey: `bad-lease-${String(badLease)}`,
          scope: "tenant-a",
          entityId: "order-1",
          channel: "webhook",
          deliveryClass: "readback_verified",
          contentSha256,
          nowIso: "2026-06-01T10:00:00.000Z",
          leaseDurationMs: badLease,
        }),
      ).rejects.toThrow(RangeError);
    }

    const gateway = new ExternalEffectsGateway<TestChannel>({
      ledger,
      now: () => new Date("2026-06-01T10:00:00.000Z"),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => ({
            externalId: "ext_tenant_A",
            externalUrl: "https://a.example/secret",
          }),
          readback: async () => ({ found: false, definitive: true }),
        },
        notification: {
          channel: "notification",
          deliveryClass: "readback_verified",
          execute: async () => ({ externalId: "ext_notif", externalUrl: null }),
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });

    const aRes = await gateway.execute({
      idempotencyKey: "custom:shared-key",
      scope: "tenant-a",
      entityId: "order-1",
      channel: "webhook",
      contentSha256,
      payload,
    });
    expect(aRes.outcome).toBe("confirmed_fresh");
    expect(aRes.externalId).toBe("ext_tenant_A");

    // Different scope with identical custom key & payload MUST fail closed (never leak tenant A's receipt)
    await expect(
      gateway.execute({
        idempotencyKey: "custom:shared-key",
        scope: "tenant-b",
        entityId: "order-1",
        channel: "webhook",
        contentSha256,
        payload,
      }),
    ).rejects.toThrow("already bound to");

    // Different entityId MUST fail closed
    await expect(
      gateway.execute({
        idempotencyKey: "custom:shared-key",
        scope: "tenant-a",
        entityId: "order-2",
        channel: "webhook",
        contentSha256,
        payload,
      }),
    ).rejects.toThrow("already bound to");

    // Different channel MUST fail closed (even with same deliveryClass)
    await expect(
      gateway.execute({
        idempotencyKey: "custom:shared-key",
        scope: "tenant-a",
        entityId: "order-1",
        channel: "notification",
        contentSha256,
        payload,
      }),
    ).rejects.toThrow("already bound to");

    // Direct ledger beginAttempt also rejects cross-scope reuse
    await expect(
      ledger.beginAttempt({
        idempotencyKey: "custom:shared-key",
        scope: "tenant-b",
        entityId: "order-1",
        channel: "webhook",
        deliveryClass: "readback_verified",
        contentSha256,
        nowIso: "2026-06-01T10:01:00.000Z",
        leaseDurationMs: 10_000,
      }),
    ).rejects.toThrow("already bound to");
  });

  test("Contradictory non-definitive readback ({ found: true, definitive: false }) fails closed and omitted InMemory lease defaults to 30s", async () => {
    const ledger = new InMemoryEffectLedger<TestChannel>();
    const startIso = "2026-06-01T10:00:00.000Z";
    const started = await ledger.beginAttempt({
      idempotencyKey: "eff:default-lease",
      scope: "acme",
      entityId: "job:1",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: "aaaaaaaaaaaaaaaa",
      nowIso: startIso,
    });
    expect(started.acquired).toBe(true);
    expect(started.record.leaseExpiresAtIso).toBe("2026-06-01T10:00:30.000Z");
    const immediateTakeover = await ledger.beginAttempt({
      idempotencyKey: "eff:default-lease",
      scope: "acme",
      entityId: "job:1",
      channel: "webhook",
      deliveryClass: "readback_verified",
      contentSha256: "aaaaaaaaaaaaaaaa",
      nowIso: startIso,
      allowInFlightTakeover: true,
      expectedAttemptCount: 1,
    });
    expect(immediateTakeover.acquired).toBe(false);

    let nowMs = Date.UTC(2026, 5, 1, 10, 5, 0);
    const gw = new ExternalEffectsGateway<TestChannel>({
      ledger,
      leaseDurationMs: 1_000,
      now: () => new Date(nowMs),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async () => {
            throw new Error("socket_timeout");
          },
          readback: async () => ({
            found: true,
            definitive: false,
            externalId: "maybe_found",
            detail: "stale_replica_hint",
          }),
        },
      },
    });
    const payload = { op: "non_definitive_readback" };
    const sha = computeCanonicalContentSha256(payload);
    await expect(
      gw.execute({ scope: "acme", entityId: "nd:1", channel: "webhook", contentSha256: sha, payload }),
    ).rejects.toThrow("socket_timeout");
    nowMs += 2_000;
    await expect(
      gw.execute({ scope: "acme", entityId: "nd:1", channel: "webhook", contentSha256: sha, payload }),
    ).rejects.toThrow("Readback inconclusive");

    // Expired lease CANNOT be revived by renewAttemptLease, and active lease CANNOT be forced into ambiguous_hold via requireExpiredLease
    const leaseStart = "2026-06-01T12:00:00.000Z";
    await ledger.beginAttempt({
      idempotencyKey: "eff:lease-fence",
      scope: "acme",
      entityId: "wire:1",
      channel: "webhook",
      deliveryClass: "at_most_once_strict",
      contentSha256: "bbbbbbbbbbbbbbbb",
      nowIso: leaseStart,
      leaseDurationMs: 10_000,
    });
    // While lease is active (at +5s), recovery markAmbiguousHold with requireExpiredLease: true MUST NOT transition to ambiguous_hold
    const blockedHold = await ledger.markAmbiguousHold({
      idempotencyKey: "eff:lease-fence",
      error: "premature_recovery",
      nowIso: "2026-06-01T12:00:05.000Z",
      expectedAttemptCount: 1,
      requireExpiredLease: true,
    });
    expect(blockedHold.status).toBe("in_flight_unknown");
    // Renew while still active (+5s) succeeds
    expect(
      await ledger.renewAttemptLease({
        idempotencyKey: "eff:lease-fence",
        expectedAttemptCount: 1,
        nowIso: "2026-06-01T12:00:05.000Z",
        leaseDurationMs: 10_000,
      }),
    ).toBe(true);
    // After renewed lease expires (+20s), renewAttemptLease MUST return false (cannot revive expired lease)
    expect(
      await ledger.renewAttemptLease({
        idempotencyKey: "eff:lease-fence",
        expectedAttemptCount: 1,
        nowIso: "2026-06-01T12:00:20.000Z",
        leaseDurationMs: 10_000,
      }),
    ).toBe(false);
    // Once expired (+20s), markAmbiguousHold with requireExpiredLease: true transitions cleanly
    const validHold = await ledger.markAmbiguousHold({
      idempotencyKey: "eff:lease-fence",
      error: "expired_recovery",
      nowIso: "2026-06-01T12:00:20.000Z",
      expectedAttemptCount: 1,
      requireExpiredLease: true,
    });
    expect(validHold.status).toBe("ambiguous_hold");

    // ExternalEffectsGateway validates leaseDurationMs fail-closed with RangeError
    for (const badLease of [0, -100, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(
        () => new ExternalEffectsGateway({ ledger, adapters: {}, leaseDurationMs: badLease }),
      ).toThrow(RangeError);
    }

    // Fenced-out definiteNotSent failure MUST surface RetryableEffectError({ ambiguous: true }) instead of { ambiguous: false }
    let nowIso = "2026-06-01T13:00:00.000Z";
    const fencedLedger = new InMemoryEffectLedger<"webhook">();
    const fencedGw = new ExternalEffectsGateway<"webhook">({
      ledger: fencedLedger,
      leaseDurationMs: 5_000,
      now: () => new Date(nowIso),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async (_intent, key) => {
            // Simulate lease expiry and Worker B taking over attempt #2 before Worker A throws definiteNotSent
            nowIso = "2026-06-01T13:00:10.000Z";
            await fencedLedger.beginAttempt({
              idempotencyKey: key,
              scope: "acme",
              entityId: "fenced-1",
              channel: "webhook",
              deliveryClass: "readback_verified",
              contentSha256: computeCanonicalContentSha256({ x: 1 }),
              nowIso,
              leaseDurationMs: 5_000,
              allowInFlightTakeover: true,
              expectedAttemptCount: 1,
            });
            const err: EffectAdapterError = new Error("late_pre_send_400");
            err.definiteNotSent = true;
            throw err;
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });
    let fencedErr: unknown;
    try {
      await fencedGw.execute({
        scope: "acme",
        entityId: "fenced-1",
        channel: "webhook",
        contentSha256: computeCanonicalContentSha256({ x: 1 }),
        payload: { x: 1 },
      });
    } catch (e) {
      fencedErr = e;
    }
    expect(fencedErr).toBeInstanceOf(RetryableEffectError);
    expect((fencedErr as RetryableEffectError).ambiguous).toBe(true);

    // execCtx.renewLease() fails closed with RangeError on invalid extendByMs
    let renewErr: unknown;
    const badRenewGw = new ExternalEffectsGateway<"webhook">({
      ledger: new InMemoryEffectLedger<"webhook">(),
      adapters: {
        webhook: {
          channel: "webhook",
          deliveryClass: "readback_verified",
          execute: async (_intent, _key, ctx) => {
            try {
              await ctx!.renewLease(0);
            } catch (e) {
              renewErr = e;
            }
            return { externalId: "x", externalUrl: null };
          },
          readback: async () => ({ found: false, definitive: true }),
        },
      },
    });
    await badRenewGw.execute({
      scope: "acme",
      entityId: "bad-renew",
      channel: "webhook",
      contentSha256: computeCanonicalContentSha256({ a: 1 }),
      payload: { a: 1 },
    });
    expect(renewErr).toBeInstanceOf(RangeError);
  });
});
