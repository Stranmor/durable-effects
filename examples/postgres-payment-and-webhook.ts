/**
 * Production PostgreSQL example using `PostgresEffectLedger` + `ExternalEffectsGateway`.
 *
 * Uses Bun's built-in `SQL` client via `wrapBunSql` (zero extra packages).
 * On Node.js (`>= 20`), swap `new SQL(connectionString)` + `wrapBunSql` for:
 *   `import { Pool } from "pg";`
 *   `const ledger = new PostgresEffectLedger<Channel>(wrapPgPool(new Pool({ connectionString })), { schema });`
 *
 * Run against any PostgreSQL 15+ instance (auto-creates and drops an isolated schema):
 *   DATABASE_URL="postgres://user:pass@127.0.0.1:5432/mydb" bun examples/postgres-payment-and-webhook.ts
 */
import { SQL } from "bun";
import {
  ExternalEffectsGateway,
  PostgresEffectLedger,
  RetryableEffectError,
  computeCanonicalContentSha256,
  wrapBunSql,
} from "../src/index.ts";

type Channel = "webhook_dispatch" | "wire_payout";

async function main(): Promise<void> {
  const connectionString = process.env.DATABASE_URL;
  if (!connectionString) {
    console.error("Set DATABASE_URL=postgres://... to run the live PostgreSQL example.");
    process.exit(1);
  }

  const sql = new SQL(connectionString);
  const schema = `durable_effects_demo_${Date.now().toString(36)}`;
  const remoteWebhooks = new Map<string, string>();
  let webhookCalls = 0;

  try {
    await sql.unsafe(`CREATE SCHEMA ${schema}`);
    const ledger = new PostgresEffectLedger<Channel>(wrapBunSql(sql), {
      schema,
      clockSource: "database",
    });

    const gateway = new ExternalEffectsGateway<Channel>({
      ledger,
      leaseDurationMs: 30_000,
      onAmbiguousHold: async ({ idempotencyKey, error }) => {
        console.log(`  [HOLD ESCALATED] ${idempotencyKey} -> ${error}`);
      },
      adapters: {
        webhook_dispatch: {
          channel: "webhook_dispatch",
          deliveryClass: "readback_verified",
          execute: async (_intent, idempotencyKey) => {
            webhookCalls++;
            remoteWebhooks.set(idempotencyKey, `wh_pg_${webhookCalls}`);
            if (webhookCalls === 1) {
              throw new Error("ECONNRESET_after_remote_commit");
            }
            return { externalId: `wh_pg_${webhookCalls}`, externalUrl: null };
          },
          readback: async (_intent, record) => {
            const id = remoteWebhooks.get(record.idempotencyKey);
            return id
              ? { found: true, definitive: true, externalId: id, externalUrl: null }
              : { found: false, definitive: true };
          },
        },
        wire_payout: {
          channel: "wire_payout",
          deliveryClass: "at_most_once_strict",
          execute: async (_intent, idempotencyKey) => ({
            externalId: `wire_${idempotencyKey.slice(-8)}`,
            externalUrl: null,
          }),
        },
      },
    });

    const payload = { invoiceId: "inv_pg_1001", amountCents: 24_900 };
    const intent = {
      scope: "demo-pg",
      entityId: "inv_pg_1001",
      channel: "webhook_dispatch" as const,
      contentSha256: computeCanonicalContentSha256(payload),
      payload,
    };

    try {
      await gateway.execute(intent);
    } catch (err) {
      if (!(err instanceof RetryableEffectError)) throw err;
      console.log(
        `Attempt 1 failed after remote commit (${err.message}); retrying via PostgreSQL readback...`,
      );
    }

    const recovered = await gateway.execute(intent);
    console.log(
      `Recovered on PostgreSQL: outcome=${recovered.outcome}, externalId=${recovered.externalId}, remoteWrites=${webhookCalls}`,
    );
  } finally {
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await sql.close().catch(() => {});
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
