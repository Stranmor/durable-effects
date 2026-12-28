import { describe, expect, test } from "bun:test";
import { SQL } from "bun";
import {
  ExternalEffectsGateway,
  PostgresEffectLedger,
  RetryableEffectError,
  computeCanonicalContentSha256,
  wrapBunSql,
  wrapPgPool,
  type EffectAdapterError,
  type SqlExecutor,
} from "../src/effects/index.ts";

describe("PostgresEffectLedger — SQL contract & live PostgreSQL integration", () => {
  test("SQL contract: validates schema/table identifiers strictly fail-closed and enforces 63-byte PG index limit", async () => {
    const seenSql: string[] = [];
    const noop: SqlExecutor = {
      query: async (sql) => {
        seenSql.push(sql);
        return [];
      },
    };
    expect(() => new PostgresEffectLedger(noop, { schema: "public; DROP TABLE users--", allowInTest: true })).toThrow(
      "Invalid PostgreSQL schema identifier",
    );
    expect(() => new PostgresEffectLedger(noop, { tableName: "bad-name!", allowInTest: true })).toThrow(
      "Invalid PostgreSQL table identifier",
    );
    for (const reserved of [
      "select",
      "order",
      "join",
      "cross",
      "outer",
      "inner",
      "full",
      "natural",
      "like",
      "ilike",
      "concurrently",
      "current_schema",
      "authorization",
      "binary",
      "freeze",
    ]) {
      expect(() => new PostgresEffectLedger(noop, { schema: reserved, allowInTest: true })).toThrow(
        "Invalid PostgreSQL schema identifier",
      );
      expect(() => new PostgresEffectLedger(noop, { tableName: reserved, allowInTest: true })).toThrow(
        "Invalid PostgreSQL table identifier",
      );
    }
    const longTableA = `${"a".repeat(50)}_alpha_12345`;
    const longTableB = `${"a".repeat(50)}_bravo_67890`;
    const validA = new PostgresEffectLedger(noop, {
      schema: "app_ledger",
      tableName: longTableA,
      allowInTest: true,
    });
    const validB = new PostgresEffectLedger(noop, {
      schema: "app_ledger",
      tableName: longTableB,
      allowInTest: true,
    });
    expect(validA.qualifiedTable).toBe(`app_ledger.${longTableA}`);
    // Concurrent ensureSchema calls on the same instance deduplicate into a single DDL pass
    await Promise.all([validA.ensureSchema(), validA.ensureSchema(), validA.ensureSchema()]);
    await validB.ensureSchema();
    // A fresh PostgresEffectLedger instance sharing the SAME SqlExecutor cleanly re-runs idempotent DDL
    // (critical if a table/schema was dropped and recreated out-of-band over a reused Pool).
    const freshValidA = new PostgresEffectLedger(noop, {
      schema: "app_ledger",
      tableName: longTableA,
      allowInTest: true,
    });
    await freshValidA.ensureSchema();
    const createIdxs = seenSql
      .filter((s) => s.includes("CREATE INDEX"))
      .map((s) => s.match(/CREATE INDEX IF NOT EXISTS ([a-z0-9_]+)/)?.[1] ?? "");
    expect(createIdxs.length).toBe(3);
    expect(createIdxs[0]!.length).toBeLessThanOrEqual(63);
    expect(createIdxs[1]!.length).toBeLessThanOrEqual(63);
    expect(createIdxs[0]).not.toBe(createIdxs[1]);
    expect(createIdxs[2]).toBe(createIdxs[0]);

    // When information_schema.columns & pg_indexes already report schema migrated, ensureSchema MUST NOT issue ALTER TABLE or CREATE INDEX
    const migratedSql: string[] = [];
    const alreadyMigratedExecutor: SqlExecutor = {
      query: async (sql) => {
        migratedSql.push(sql);
        if (sql.includes("information_schema.columns") || sql.includes("pg_indexes")) {
          return [{ present: 1 }];
        }
        return [];
      },
    };
    const migratedLedger = new PostgresEffectLedger(alreadyMigratedExecutor, {
      schema: "app_ledger",
      tableName: "existing_effects",
      allowInTest: true,
    });
    await migratedLedger.ensureSchema();
    expect(migratedSql.some((s) => s.includes("ALTER TABLE"))).toBe(false);
    expect(migratedSql.some((s) => s.includes("CREATE INDEX"))).toBe(false);

    // Verify ensureSchema retries PG SQLSTATE 23505 across 3+ consecutive catalog races on BOTH CREATE TABLE and CREATE INDEX
    let tableAttempts = 0;
    let indexAttempts = 0;
    const racingSql: SqlExecutor = {
      query: async (sql) => {
        if (sql.includes("CREATE TABLE")) {
          tableAttempts++;
          if (tableAttempts <= 3) {
            const err = new Error("duplicate key value violates unique constraint \"pg_type_typname_nsp_index\"");
            (err as { code?: string }).code = "23505";
            throw err;
          }
        }
        if (sql.includes("CREATE INDEX")) {
          indexAttempts++;
          if (indexAttempts <= 3) {
            const err = new Error("duplicate key value violates unique constraint \"pg_class_relname_nsp_index\"");
            (err as { code?: string }).code = "23505";
            throw err;
          }
        }
        return [];
      },
    };
    const raceLedger = new PostgresEffectLedger(racingSql, {
      schema: "app_ledger",
      tableName: "concurrent_boot",
      allowInTest: true,
    });
    await raceLedger.ensureSchema();
    expect(tableAttempts).toBe(4);
    expect(indexAttempts).toBe(4);

    // SQL-contract check for lease-expiry predicates in renewAttemptLease() and markAmbiguousHold(requireExpiredLease)
    for (const clockMode of ["database", "caller"] as const) {
      const captured: string[] = [];
      const mockExec: SqlExecutor = {
        query: async (sql) => {
          captured.push(sql);
          if (sql.includes("information_schema.columns") || sql.includes("pg_indexes")) {
            return [{ present: 1 }];
          }
          if (sql.includes("SELECT *")) {
            return [
              {
                idempotency_key: "eff:fence",
                scope: "acme",
                entity_id: "ord-1",
                channel: "webhook",
                delivery_class: "at_most_once_strict",
                content_sha256: "aaaaaaaaaaaaaaaa",
                status: "in_flight_unknown",
                attempt_count: 1,
                lease_expires_at: "2026-06-01T12:00:30.000Z",
                lease_active: true,
                external_id: null,
                external_url: null,
                last_error: null,
                readback_checked_at: null,
                meta_json: {},
                created_at: "2026-06-01T12:00:00.000Z",
                updated_at: "2026-06-01T12:00:00.000Z",
              },
            ];
          }
          return [];
        },
      };
      const contractLedger = new PostgresEffectLedger(mockExec, {
        schema: "app_ledger",
        tableName: "lease_contract",
        clockSource: clockMode,
        allowInTest: true,
      });
      const renewed = await contractLedger.renewAttemptLease({
        idempotencyKey: "eff:fence",
        expectedAttemptCount: 1,
        nowIso: "2026-06-01T12:00:40.000Z",
        leaseDurationMs: 10_000,
      });
      expect(renewed).toBe(false);
      await contractLedger.markAmbiguousHold({
        idempotencyKey: "eff:fence",
        error: "expired_check",
        nowIso: "2026-06-01T12:00:10.000Z",
        expectedAttemptCount: 1,
        requireExpiredLease: true,
      });
      const renewSql = captured.find((s) => s.includes("SET lease_expires_at =")) ?? "";
      const holdSql = captured.find((s) => s.includes("SET status = 'ambiguous_hold'")) ?? "";
      if (clockMode === "database") {
        expect(renewSql).toContain("lease_expires_at > clock_timestamp()");
        expect(holdSql).toContain("lease_expires_at <= clock_timestamp()");
      } else {
        expect(renewSql).toContain("lease_expires_at > $4::timestamptz");
        expect(holdSql).toContain("lease_expires_at <= $4::timestamptz");
      }
    }
  });

  test("SQL contract: issues parameterized ON CONFLICT DO NOTHING, lease-guarded CAS, attempt fencing, and confirmed immutability", async () => {
    const queries: { sql: string; params: readonly unknown[] }[] = [];
    const rowsByKey = new Map<string, Record<string, unknown>>();

    const mockSql: SqlExecutor = {
      async query(sql: string, params: readonly unknown[] = []): Promise<Record<string, unknown>[]> {
        queries.push({ sql, params });
        if (sql.includes("CREATE TABLE") || sql.includes("CREATE INDEX") || sql.includes("ALTER TABLE")) {
          return [];
        }
        if (sql.includes("INSERT INTO")) {
          const key = String(params[0]);
          if (rowsByKey.has(key)) return [];
          const row: Record<string, unknown> = {
            idempotency_key: key,
            scope: params[1],
            entity_id: params[2],
            channel: params[3],
            delivery_class: params[4],
            content_sha256: params[5],
            status: "in_flight_unknown",
            attempt_count: 1,
            lease_expires_at: params[8],
            external_id: null,
            external_url: null,
            last_error: null,
            readback_checked_at: null,
            meta_json: JSON.parse(String(params[6])),
            created_at: params[7],
            updated_at: params[7],
          };
          rowsByKey.set(key, row);
          return [row];
        }
        if (sql.includes("SELECT * FROM")) {
          const hit = rowsByKey.get(String(params[0]));
          return hit ? [hit] : [];
        }
        if (sql.includes("SET status = 'in_flight_unknown'") && sql.includes("AND attempt_count = $3")) {
          const hit = rowsByKey.get(String(params[0]));
          const nowMs = Date.parse(String(params[5]));
          const leaseMs = hit?.lease_expires_at ? Date.parse(String(hit.lease_expires_at)) : 0;
          if (
            hit &&
            hit.content_sha256 === params[1] &&
            hit.delivery_class === params[3] &&
            hit.status === "in_flight_unknown" &&
            Number(hit.attempt_count) === Number(params[2]) &&
            leaseMs <= nowMs
          ) {
            hit.attempt_count = Number(hit.attempt_count) + 1;
            hit.lease_expires_at = params[6];
            hit.updated_at = params[5];
            return [hit];
          }
          return [];
        }
        if (sql.includes("SET status = 'confirmed'")) {
          const hit = rowsByKey.get(String(params[0]));
          if (!hit || hit.status === "confirmed") return [];
          if (sql.includes("AND attempt_count = $7") && Number(hit.attempt_count) !== Number(params[6])) {
            return [];
          }
          hit.status = "confirmed";
          hit.lease_expires_at = null;
          hit.external_id = params[1] ?? hit.external_id;
          hit.external_url = params[2] ?? hit.external_url;
          hit.last_error = null;
          hit.updated_at = params[4];
          return [hit];
        }
        if (sql.includes("SET status = 'ambiguous_hold'")) {
          const hit = rowsByKey.get(String(params[0]));
          if (!hit || hit.status !== "in_flight_unknown") return [];
          hit.status = "ambiguous_hold";
          hit.lease_expires_at = null;
          hit.last_error = params[1];
          return [hit];
        }
        return [];
      },
    };

    const ledger = new PostgresEffectLedger(mockSql, {
      schema: "test_contract",
      clockSource: "caller",
      allowInTest: true,
    });
    const base = {
      idempotencyKey: "eff:sql:1",
      scope: "acme",
      entityId: "ord-1",
      channel: "webhook",
      deliveryClass: "readback_verified" as const,
      contentSha256: "aaaaaaaaaaaaaaaa",
      nowIso: "2026-06-01T12:00:00.000Z",
      leaseExpiresAtIso: "2026-06-01T12:00:30.000Z",
    };

    const r1 = await ledger.beginAttempt(base);
    expect(r1.acquired).toBe(true);
    expect(r1.record.attemptCount).toBe(1);

    // Active lease rejects CAS takeover before expiry
    const rActive = await ledger.beginAttempt({
      ...base,
      nowIso: "2026-06-01T12:00:10.000Z",
      allowInFlightTakeover: true,
      expectedAttemptCount: 1,
    });
    expect(rActive.acquired).toBe(false);

    // After lease expires, CAS takeover with exact attemptCount succeeds
    const r3 = await ledger.beginAttempt({
      ...base,
      nowIso: "2026-06-01T12:00:35.000Z",
      leaseExpiresAtIso: "2026-06-01T12:01:05.000Z",
      allowInFlightTakeover: true,
      expectedAttemptCount: 1,
    });
    expect(r3.acquired).toBe(true);
    expect(r3.record.attemptCount).toBe(2);

    // Stale attempt #1 markConfirmed is fenced out
    const staleConf = await ledger.markConfirmed({
      idempotencyKey: base.idempotencyKey,
      externalId: "wrong",
      externalUrl: null,
      nowIso: "2026-06-01T12:00:36.000Z",
      expectedAttemptCount: 1,
    });
    expect(staleConf.status).toBe("in_flight_unknown");

    // Attempt #2 confirms and stays immutable against late hold & late confirm
    const conf = await ledger.markConfirmed({
      idempotencyKey: base.idempotencyKey,
      externalId: "ext-1",
      externalUrl: "https://api.example/ext-1",
      nowIso: "2026-06-01T12:00:40.000Z",
      expectedAttemptCount: 2,
    });
    expect(conf.status).toBe("confirmed");

    const holdAfter = await ledger.markAmbiguousHold({
      idempotencyKey: base.idempotencyKey,
      error: "stale_noise",
      nowIso: "2026-06-01T12:00:41.000Z",
    });
    expect(holdAfter.status).toBe("confirmed");
    expect(queries.some((q) => q.sql.includes("ON CONFLICT (idempotency_key) DO NOTHING"))).toBe(true);
    expect(queries.some((q) => q.sql.includes("AND attempt_count = $3"))).toBe(true);
    expect(queries.some((q) => q.sql.includes("lease_expires_at <= $6::timestamptz"))).toBe(true);

    // Database clockSource mode MUST anchor hold_notified_at to PostgreSQL clock_timestamp(), not worker clock
    const dbClockQueries: Array<{ sql: string; params: readonly unknown[] }> = [];
    const dbClockLedger = new PostgresEffectLedger(
      {
        query: async <T>(sql: string, params: readonly unknown[] = []): Promise<T[]> => {
          dbClockQueries.push({ sql, params });
          return [] as T[];
        },
      },
      { schema: "test_contract_dbclock", clockSource: "database", allowInTest: true },
    );
    await dbClockLedger.markHoldNotified({
      idempotencyKey: "eff:sql:hold",
      nowIso: "1999-01-01T00:00:00.000Z",
    });
    const holdUpdate = dbClockQueries.find((q) => q.sql.includes("hold_notified_at"));
    expect(holdUpdate).toBeDefined();
    expect(holdUpdate!.sql).toContain("clock_timestamp()");
    expect(holdUpdate!.sql).toContain("AND status = 'ambiguous_hold'");
    expect(holdUpdate!.params).toEqual(["eff:sql:hold"]);
  });

  const pgUrl = process.env.TEST_DATABASE_URL?.trim();

  test.skipIf(!pgUrl)(
    "Live PostgreSQL integration: 10-way race, lease-guarded CAS, planned/failed_retryable, fencing, wrapPgPool & full ExternalEffectsGateway",
    async () => {
      const sql = new SQL(pgUrl!);
      const testSchema = `test_de_${Date.now().toString(36)}_${Math.floor(Math.random() * 1e6).toString(36)}`;
      try {
        await sql.unsafe(`CREATE SCHEMA ${testSchema}`);

        // Verify both wrapBunSql and wrapPgPool (node-postgres interface) against real PostgreSQL!
        const bunExec = wrapBunSql(sql);
        const pgPoolAdapter = wrapPgPool({
          query: async (text, values) => ({
            rows: await bunExec.query(text, values),
          }),
        });

        const ledger = new PostgresEffectLedger(pgPoolAdapter, {
          schema: testSchema,
          clockSource: "caller",
          allowInTest: true,
        });
        await ledger.ensureSchema();

        // Also test default database server-clock mode (`clock_timestamp()`) against real PostgreSQL!
        const dbClockLedger = new PostgresEffectLedger(bunExec, {
          schema: testSchema,
          allowInTest: true,
        });
        const dbKey = "eff:pg:dbclock:1";
        const dbLease = await dbClockLedger.beginAttempt({
          idempotencyKey: dbKey,
          scope: "tenant-dbclock",
          entityId: "ord-dbclock",
          channel: "webhook_dispatch",
          deliveryClass: "readback_verified",
          contentSha256: "aaaaaaaaaaaaaaaa1111111111111111",
          nowIso: new Date().toISOString(),
          leaseDurationMs: 25_000,
        });
        expect(dbLease.acquired).toBe(true);
        expect(dbLease.record.leaseActive).toBe(true);
        // Active DB-clock lease blocks CAS takeover even if a worker's local clock claims +1 hour!
        const skewedWorkerTakeover = await dbClockLedger.beginAttempt({
          idempotencyKey: dbKey,
          scope: "tenant-dbclock",
          entityId: "ord-dbclock",
          channel: "webhook_dispatch",
          deliveryClass: "readback_verified",
          contentSha256: "aaaaaaaaaaaaaaaa1111111111111111",
          nowIso: new Date(Date.now() + 3_600_000).toISOString(),
          leaseDurationMs: 25_000,
          allowInFlightTakeover: true,
          expectedAttemptCount: 1,
        });
        expect(skewedWorkerTakeover.acquired).toBe(false);
        // Active attempt can renew its lease via DB clock; stale attemptCount is fenced out
        const renewedOwn = await dbClockLedger.renewAttemptLease({
          idempotencyKey: dbKey,
          expectedAttemptCount: 1,
          nowIso: new Date().toISOString(),
          leaseDurationMs: 30_000,
        });
        expect(renewedOwn).toBe(true);
        const renewedStale = await dbClockLedger.renewAttemptLease({
          idempotencyKey: dbKey,
          expectedAttemptCount: 99,
          nowIso: new Date().toISOString(),
          leaseDurationMs: 30_000,
        });
        expect(renewedStale).toBe(false);
        // Active renewed DB-clock lease MUST NOT be forced into ambiguous_hold via requireExpiredLease: true
        const blockedDbHold = await dbClockLedger.markAmbiguousHold({
          idempotencyKey: dbKey,
          error: "premature_db_recovery",
          nowIso: new Date().toISOString(),
          expectedAttemptCount: 1,
          requireExpiredLease: true,
        });
        expect(blockedDbHold.status).toBe("in_flight_unknown");
        await dbClockLedger.releaseAttemptLease({
          idempotencyKey: dbKey,
          expectedAttemptCount: 1,
          nowIso: new Date().toISOString(),
          error: "released_after_drop",
        });
        const afterRelease = await dbClockLedger.get(dbKey);
        expect(afterRelease?.leaseActive).toBe(false);
        // Once lease has expired/released, renewAttemptLease MUST return false (cannot revive expired lease)
        const revivedAfterExpiry = await dbClockLedger.renewAttemptLease({
          idempotencyKey: dbKey,
          expectedAttemptCount: 1,
          nowIso: new Date().toISOString(),
          leaseDurationMs: 30_000,
        });
        expect(revivedAfterExpiry).toBe(false);
        // And markAmbiguousHold(..., { requireExpiredLease: true }) now transitions cleanly to ambiguous_hold
        const expiredDbHold = await dbClockLedger.markAmbiguousHold({
          idempotencyKey: dbKey,
          error: "expired_db_recovery",
          nowIso: new Date().toISOString(),
          expectedAttemptCount: 1,
          requireExpiredLease: true,
        });
        expect(expiredDbHold.status).toBe("ambiguous_hold");

        const key = "eff:pg:live:race:1";
        const base = {
          idempotencyKey: key,
          scope: "tenant-pg",
          entityId: "order-pg-1",
          channel: "webhook_dispatch",
          deliveryClass: "readback_verified" as const,
          contentSha256: "1234567890abcdef1234567890abcdef",
          nowIso: "2026-06-01T15:00:00.000Z",
          leaseExpiresAtIso: "2026-06-01T15:00:30.000Z",
          meta: { trace: "live-pg" },
        };

        // 1. 10 simultaneous contenders race on brand-new key -> strictly ONE wins INSERT ... ON CONFLICT DO NOTHING
        const raceResults = await Promise.all(Array.from({ length: 10 }, () => ledger.beginAttempt(base)));
        const winners = raceResults.filter((r) => r.acquired);
        expect(winners.length).toBe(1);
        expect(winners[0]!.record.attemptCount).toBe(1);

        // 2. Active lease blocks CAS takeover even with exact expectedAttemptCount
        const blockedByLease = await ledger.beginAttempt({
          ...base,
          nowIso: "2026-06-01T15:00:10.000Z",
          allowInFlightTakeover: true,
          expectedAttemptCount: 1,
        });
        expect(blockedByLease.acquired).toBe(false);

        // 3. After lease expires, exact CAS succeeds ONCE across 5 simultaneous contenders
        const casRace = await Promise.all(
          Array.from({ length: 5 }, () =>
            ledger.beginAttempt({
              ...base,
              nowIso: "2026-06-01T15:00:35.000Z",
              leaseExpiresAtIso: "2026-06-01T15:01:05.000Z",
              allowInFlightTakeover: true,
              expectedAttemptCount: 1,
            }),
          ),
        );
        expect(casRace.filter((r) => r.acquired).length).toBe(1);

        // 4. Stale attempt #1 fencing on markFailed / markAmbiguousHold / markConfirmed
        const fencedFail = await ledger.markFailed({
          idempotencyKey: key,
          terminal: true,
          error: "stale_attempt_1",
          nowIso: "2026-06-01T15:00:36.000Z",
          expectedAttemptCount: 1,
        });
        expect(fencedFail.status).toBe("in_flight_unknown");
        expect(fencedFail.attemptCount).toBe(2);

        // 5. recordReadbackCheck updates timestamp & meta
        await ledger.recordReadbackCheck({
          idempotencyKey: key,
          nowIso: "2026-06-01T15:00:37.000Z",
          detail: "probe_ok",
        });
        const afterRb = await ledger.get(key);
        expect(afterRb?.readbackCheckedAtIso).toBe("2026-06-01T15:00:37.000Z");
        expect(afterRb?.meta.last_readback_detail).toBe("probe_ok");

        // 6. Content hash & deliveryClass mismatch fail closed
        await expect(
          ledger.beginAttempt({ ...base, contentSha256: "ffffffffffffffffffffffffffffffff" }),
        ).rejects.toThrow("Fail-closed");
        await expect(
          ledger.beginAttempt({ ...base, deliveryClass: "idempotent_native" }),
        ).rejects.toThrow("Fail-closed");

        // 7. Confirm attempt #2 & verify immutability against late confirm, hold, and fail
        const confirmed = await ledger.markConfirmed({
          idempotencyKey: key,
          externalId: "pg_ext_42",
          externalUrl: "https://api.example/pg_ext_42",
          nowIso: "2026-06-01T15:00:40.000Z",
          readbackVerified: true,
          expectedAttemptCount: 2,
          meta: { verifiedBy: "live-pg-test" },
        });
        expect(confirmed.status).toBe("confirmed");
        expect(confirmed.meta.confirmed_via_readback).toBe(true);
        expect(confirmed.meta.trace).toBe("live-pg");

        const lateConfirm = await ledger.markConfirmed({
          idempotencyKey: key,
          externalId: "hijacked_99",
          externalUrl: "https://evil.example",
          nowIso: "2026-06-01T15:00:41.000Z",
        });
        expect(lateConfirm.externalId).toBe("pg_ext_42");

        const afterHold = await ledger.markAmbiguousHold({
          idempotencyKey: key,
          error: "late_noise",
          nowIso: "2026-06-01T15:00:42.000Z",
        });
        expect(afterHold.status).toBe("confirmed");

        const afterFail = await ledger.markFailed({
          idempotencyKey: key,
          terminal: true,
          error: "late_terminal",
          nowIso: "2026-06-01T15:00:43.000Z",
        });
        expect(afterFail.status).toBe("confirmed");

        // Confirmed rows are strictly immutable against late recordReadbackCheck and markHoldNotified too
        const beforeNoiseUpdatedAt = confirmed.updatedAtIso;
        await ledger.recordReadbackCheck({
          idempotencyKey: key,
          nowIso: "2026-06-01T15:05:00.000Z",
          detail: "stale_readback_after_confirm",
        });
        await ledger.markHoldNotified({
          idempotencyKey: key,
          nowIso: "2026-06-01T15:05:01.000Z",
        });
        const afterNoise = await ledger.get(key);
        expect(afterNoise?.updatedAtIso).toBe(beforeNoiseUpdatedAt);
        expect(afterNoise?.meta.hold_notified).toBeUndefined();
        expect(afterNoise?.meta.last_readback_detail).toBe("probe_ok");

        // 8. `planned` and `failed_retryable` transitions on live PG
        await bunExec.query(
          `INSERT INTO ${ledger.qualifiedTable}
           (idempotency_key, scope, entity_id, channel, delivery_class, content_sha256, status, attempt_count)
           VALUES ($1, 'tenant-pg', 'ord-planned', 'webhook_dispatch', 'readback_verified', $2, 'planned', 0)`,
          ["eff:pg:planned:1", "abcdef1234567890"],
        );
        const fromPlanned = await ledger.beginAttempt({
          idempotencyKey: "eff:pg:planned:1",
          scope: "tenant-pg",
          entityId: "ord-planned",
          channel: "webhook_dispatch",
          deliveryClass: "readback_verified",
          contentSha256: "abcdef1234567890",
          nowIso: "2026-06-01T15:01:00.000Z",
          leaseExpiresAtIso: "2026-06-01T15:01:30.000Z",
        });
        expect(fromPlanned.acquired).toBe(true);
        expect(fromPlanned.record.attemptCount).toBe(1);

        const retryableFail = await ledger.markFailed({
          idempotencyKey: "eff:pg:planned:1",
          terminal: false,
          error: "pre_send_503",
          nowIso: "2026-06-01T15:01:01.000Z",
          expectedAttemptCount: 1,
        });
        expect(retryableFail.status).toBe("failed_retryable");

        const fromRetryable = await ledger.beginAttempt({
          idempotencyKey: "eff:pg:planned:1",
          scope: "tenant-pg",
          entityId: "ord-planned",
          channel: "webhook_dispatch",
          deliveryClass: "readback_verified",
          contentSha256: "abcdef1234567890",
          nowIso: "2026-06-01T15:01:02.000Z",
          leaseExpiresAtIso: "2026-06-01T15:01:32.000Z",
        });
        expect(fromRetryable.acquired).toBe(true);
        expect(fromRetryable.record.attemptCount).toBe(2);

        // markHoldNotified MUST ignore in_flight_unknown and mutate ONLY ambiguous_hold
        await ledger.markHoldNotified({
          idempotencyKey: "eff:pg:planned:1",
          nowIso: "2026-06-01T15:01:03.000Z",
        });
        expect((await ledger.get("eff:pg:planned:1"))?.meta.hold_notified).toBeUndefined();
        await ledger.markAmbiguousHold({
          idempotencyKey: "eff:pg:planned:1",
          error: "timeout_hold",
          nowIso: "2026-06-01T15:01:04.000Z",
          expectedAttemptCount: 2,
        });
        await ledger.markHoldNotified({
          idempotencyKey: "eff:pg:planned:1",
          nowIso: "2026-06-01T15:01:05.000Z",
        });
        expect((await ledger.get("eff:pg:planned:1"))?.meta.hold_notified).toBe(true);

        // 9. Full ExternalEffectsGateway backed by live PostgresEffectLedger (post-commit TCP drop -> readback heal)
        const remoteLog = new Map<string, string>();
        let remoteCalls = 0;
        const gw = new ExternalEffectsGateway<"webhook_dispatch">({
          ledger: new PostgresEffectLedger<"webhook_dispatch">(bunExec, {
            schema: testSchema,
            allowInTest: true,
          }),
          adapters: {
            webhook_dispatch: {
              channel: "webhook_dispatch",
              deliveryClass: "readback_verified",
              execute: async (_intent, idemKey) => {
                remoteCalls++;
                remoteLog.set(idemKey, `live_wh_${remoteCalls}`);
                if (remoteCalls === 1) {
                  const e: EffectAdapterError = new Error("ECONNRESET_after_commit");
                  e.ambiguous = true;
                  throw e;
                }
                return { externalId: `live_wh_${remoteCalls}`, externalUrl: null };
              },
              readback: async (_intent, rec) => {
                const hit = remoteLog.get(rec.idempotencyKey);
                return hit
                  ? { found: true, definitive: true, externalId: hit }
                  : { found: false, definitive: true };
              },
            },
          },
        });
        const gwIntent = {
          scope: "tenant-pg-gw",
          entityId: "inv-live-1",
          channel: "webhook_dispatch" as const,
          contentSha256: computeCanonicalContentSha256({ inv: "live-1" }),
          payload: { inv: "live-1" },
        };
        await expect(gw.execute(gwIntent)).rejects.toBeInstanceOf(RetryableEffectError);
        const recovered = await gw.execute(gwIntent);
        expect(recovered.outcome).toBe("confirmed_via_readback");
        expect(recovered.externalId).toBe("live_wh_1");
        expect(remoteCalls).toBe(1);

        const byScope = await ledger.listByScope("tenant-pg");
        expect(byScope.length).toBe(2);
      } finally {
        await sql.unsafe(`DROP SCHEMA IF EXISTS ${testSchema} CASCADE`).catch(() => {});
        await sql.close().catch(() => {});
      }
    },
    60_000,
  );
});
