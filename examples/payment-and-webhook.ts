/**
 * Runnable end-to-end demonstration of the "Post-Commit Crash Gap":
 *
 * 1. A webhook call commits on the remote API, then TCP resets before our process gets the ACK.
 *    On retry, `ExternalEffectsGateway` runs readback FIRST, discovers the remote commit, and
 *    promotes it to `confirmed_via_readback` with ZERO duplicate writes.
 * 2. A non-idempotent payout (`at_most_once_strict`) times out mid-flight.
 *    On retry, `ExternalEffectsGateway` refuses to blind-retry, transitions to `ambiguous_hold`,
 *    and fires `onAmbiguousHold` for operator/automated reconciliation.
 *
 * Run: `bun run demo`
 */
import {
  ExternalEffectsGateway,
  InMemoryEffectLedger,
  RetryableEffectError,
  computeCanonicalContentSha256,
  type EffectAdapterError,
} from "../src/effects/index.ts";

type DemoChannel = "webhook_dispatch" | "bank_payout";

async function main(): Promise<void> {
  const remoteWebhooks = new Map<string, { id: string; body: string }>();
  let webhookCalls = 0;
  let payoutCalls = 0;

  const ledger = new InMemoryEffectLedger<DemoChannel>();
  const gateway = new ExternalEffectsGateway<DemoChannel>({
    ledger,
    onAmbiguousHold: async (ev) => {
      console.log(`  [ESCALATION] Held key=${ev.idempotencyKey} reason="${ev.error}"`);
    },
    adapters: {
      webhook_dispatch: {
        channel: "webhook_dispatch",
        deliveryClass: "readback_verified",
        execute: async (intent, key) => {
          webhookCalls++;
          // Remote API commits the event...
          remoteWebhooks.set(key, { id: `wh_${webhookCalls}`, body: String(intent.payload.event) });
          // ...then TCP drops BEFORE our worker sees HTTP 200!
          if (webhookCalls === 1) {
            const err: EffectAdapterError = new Error("ECONNRESET after remote commit");
            err.definiteNotSent = false;
            err.ambiguous = true;
            throw err;
          }
          return { externalId: `wh_${webhookCalls}`, externalUrl: null };
        },
        readback: async (_intent, rec) => {
          const hit = remoteWebhooks.get(rec.idempotencyKey);
          return hit
            ? { found: true, definitive: true, externalId: hit.id, detail: "found_in_remote_log" }
            : { found: false, definitive: true, detail: "absent_in_remote_log" };
        },
      },
      bank_payout: {
        channel: "bank_payout",
        deliveryClass: "at_most_once_strict",
        execute: async () => {
          payoutCalls++;
          const err: EffectAdapterError = new Error("504 Gateway Timeout after wire transfer submit");
          err.definiteNotSent = false;
          err.ambiguous = true;
          throw err;
        },
      },
    },
  });

  console.log("\n=== Scenario 1: Readback-Verified Webhook (post-commit TCP reset) ===");
  const whIntent = {
    scope: "acme",
    entityId: "invoice-401",
    channel: "webhook_dispatch" as const,
    contentSha256: computeCanonicalContentSha256({ invoiceId: 401, event: "invoice.paid" }),
    payload: { event: "invoice.paid" },
  };
  try {
    await gateway.execute(whIntent);
  } catch (err) {
    if (err instanceof RetryableEffectError) {
      console.log(`  Attempt 1 interrupted: ${err.message} (remote commits=${remoteWebhooks.size})`);
    }
  }
  const whOutcome = await gateway.execute(whIntent);
  console.log(
    `  Attempt 2 outcome: ${whOutcome.outcome} | externalId=${whOutcome.externalId} | totalRemoteWrites=${webhookCalls}`,
  );

  console.log("\n=== Scenario 2: At-Most-Once Strict Payout (ambiguous 504 timeout) ===");
  const payoutIntent = {
    scope: "acme",
    entityId: "payout-902",
    channel: "bank_payout" as const,
    contentSha256: computeCanonicalContentSha256({ payoutId: 902, amountUsd: 2500 }),
    payload: { amountUsd: 2500 },
  };
  const p1 = await gateway.execute(payoutIntent);
  const p2 = await gateway.execute(payoutIntent);
  console.log(`  Attempt 1: ${p1.outcome} | Attempt 2 (retry): ${p2.outcome} | totalWireCalls=${payoutCalls}\n`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
