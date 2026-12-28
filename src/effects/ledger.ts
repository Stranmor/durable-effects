import { createHash } from "node:crypto";
import type {
  BeginAttemptResult,
  EffectDeliveryClass,
  EffectLedgerRecord,
  EffectLedgerStore,
  EffectStatus,
} from "./types.ts";

/**
 * Runtime-agnostic parameterized PostgreSQL executor.
 * Works identically with Bun's native `SQL` (`wrapBunSql`), `node-postgres` (`wrapPgPool`),
 * `postgres.js`, or any custom transaction runner.
 */
export interface SqlExecutor {
  query(sql: string, params?: readonly unknown[]): Promise<Record<string, unknown>[]>;
}

/**
 * Wraps Bun's built-in `SQL` client (`new SQL(url)` from `"bun"`) as a `SqlExecutor`.
 */
export function wrapBunSql(sqlClient: {
  unsafe: (query: string, values?: unknown[]) => Promise<unknown>;
}): SqlExecutor {
  return {
    async query(sql: string, params: readonly unknown[] = []): Promise<Record<string, unknown>[]> {
      const rows = await sqlClient.unsafe(sql, [...params]);
      return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
    },
  };
}

/**
 * Wraps a `node-postgres` (`pg.Pool` or `pg.Client`) instance as a `SqlExecutor`.
 */
export function wrapPgPool(pool: {
  query: (text: string, values?: unknown[]) => Promise<{ rows: Record<string, unknown>[] }>;
}): SqlExecutor {
  return {
    async query(sql: string, params: readonly unknown[] = []): Promise<Record<string, unknown>[]> {
      const res = await pool.query(sql, [...params]);
      return Array.isArray(res?.rows) ? res.rows : [];
    },
  };
}

/**
 * Fail-closed test runtime detector: prevents unit/PBT tests from ever
 * mutating a live PostgreSQL database unless explicitly opted in against
 * an isolated test schema.
 */
export function isTestRuntimeEnv(env: Record<string, string | undefined> = process.env): boolean {
  return Boolean(
    env.NODE_ENV?.toLowerCase() === "test" ||
      env.BUN_ENV?.toLowerCase() === "test" ||
      env.VITEST ||
      env.JEST_WORKER_ID ||
      env.PYTEST_CURRENT_TEST,
  );
}

function isLeaseActive(leaseExpiresAtIso: string | null, nowIso: string): boolean {
  if (!leaseExpiresAtIso) return false;
  const leaseMs = Date.parse(leaseExpiresAtIso);
  const nowMs = Date.parse(nowIso);
  return Number.isFinite(leaseMs) && Number.isFinite(nowMs) && nowMs < leaseMs;
}

/**
 * In-memory durable-semantics ledger used by DST simulation, unit tests, and PBT.
 * Enforces exact contract parity with `PostgresEffectLedger`:
 * - brand-new key mutual exclusion
 * - fail-closed `contentSha256` & `deliveryClass` binding
 * - active in-flight lease protection (`leaseExpiresAtIso`)
 * - atomic CAS takeover (`expectedAttemptCount` + expired lease)
 * - attempt fencing on `markConfirmed` / `markAmbiguousHold` / `markFailed` / `releaseAttemptLease`
 * - strict `confirmed` immutability
 */
export class InMemoryEffectLedger<TChannel extends string = string>
  implements EffectLedgerStore<TChannel>
{
  private readonly records = new Map<string, EffectLedgerRecord<TChannel>>();

  async get(idempotencyKey: string): Promise<EffectLedgerRecord<TChannel> | null> {
    const rec = this.records.get(idempotencyKey);
    return rec ? { ...rec, meta: { ...rec.meta } } : null;
  }

  /**
   * Test helper to seed a record (e.g. `"planned"` status) with exact schema parity.
   */
  seedRecord(record: EffectLedgerRecord<TChannel>): void {
    this.records.set(record.idempotencyKey, { ...record, meta: { ...record.meta } });
  }

  async beginAttempt(input: {
    idempotencyKey: string;
    scope: string;
    entityId: string;
    channel: TChannel;
    deliveryClass: EffectDeliveryClass;
    contentSha256: string;
    nowIso: string;
    leaseDurationMs?: number;
    leaseExpiresAtIso?: string;
    allowInFlightTakeover?: boolean;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<BeginAttemptResult<TChannel>> {
    const existing = this.records.get(input.idempotencyKey);
    if (existing) {
      if (
        existing.scope !== input.scope ||
        existing.entityId !== input.entityId ||
        existing.channel !== input.channel
      ) {
        throw new Error(
          `Fail-closed: Effect idempotency key "${input.idempotencyKey}" already bound to (${existing.scope}, ${existing.channel}, ${existing.entityId}), refusing mismatched (${input.scope}, ${input.channel}, ${input.entityId})`,
        );
      }
      if (existing.contentSha256 !== input.contentSha256) {
        throw new Error(
          `Fail-closed: Effect idempotency key collision with mismatched contentSha256 (${input.idempotencyKey}: stored=${existing.contentSha256} vs incoming=${input.contentSha256})`,
        );
      }
      if (existing.deliveryClass !== input.deliveryClass) {
        throw new Error(
          `Fail-closed: Effect deliveryClass mismatch on "${input.idempotencyKey}" (stored=${existing.deliveryClass} vs incoming=${input.deliveryClass})`,
        );
      }
      if (
        existing.status === "confirmed" ||
        existing.status === "failed_terminal" ||
        existing.status === "ambiguous_hold"
      ) {
        return { acquired: false, record: { ...existing, meta: { ...existing.meta } } };
      }
      if (existing.status === "in_flight_unknown") {
        if (
          !input.allowInFlightTakeover ||
          input.expectedAttemptCount === undefined ||
          input.expectedAttemptCount !== existing.attemptCount ||
          isLeaseActive(existing.leaseExpiresAtIso, input.nowIso)
        ) {
          return { acquired: false, record: { ...existing, meta: { ...existing.meta } } };
        }
      } else if (existing.status !== "planned" && existing.status !== "failed_retryable") {
        return { acquired: false, record: { ...existing, meta: { ...existing.meta } } };
      }
    }

    if (input.leaseDurationMs !== undefined) {
      if (!Number.isFinite(input.leaseDurationMs) || input.leaseDurationMs <= 0) {
        throw new RangeError(`Invalid leaseDurationMs: ${input.leaseDurationMs}`);
      }
    }
    const effectiveLeaseMs = input.leaseDurationMs ?? 30_000;
    const computedLeaseIso =
      input.leaseExpiresAtIso ??
      new Date(Date.parse(input.nowIso) + Math.max(1, Math.floor(effectiveLeaseMs))).toISOString();

    const next: EffectLedgerRecord<TChannel> = {
      idempotencyKey: input.idempotencyKey,
      scope: input.scope,
      entityId: input.entityId,
      channel: input.channel,
      deliveryClass: input.deliveryClass,
      contentSha256: input.contentSha256,
      status: "in_flight_unknown",
      attemptCount: (existing?.attemptCount ?? 0) + 1,
      leaseExpiresAtIso: computedLeaseIso,
      externalId: existing?.externalId ?? null,
      externalUrl: existing?.externalUrl ?? null,
      lastError: existing?.lastError ?? null,
      readbackCheckedAtIso: existing?.readbackCheckedAtIso ?? null,
      createdAtIso: existing?.createdAtIso ?? input.nowIso,
      updatedAtIso: input.nowIso,
      meta: { ...(existing?.meta ?? {}), ...(input.meta ?? {}) },
    };
    this.records.set(input.idempotencyKey, next);
    return { acquired: true, record: { ...next, meta: { ...next.meta } } };
  }

  async markConfirmed(input: {
    idempotencyKey: string;
    externalId: string | null;
    externalUrl: string | null;
    nowIso: string;
    readbackVerified?: boolean;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>> {
    const existing = this.records.get(input.idempotencyKey);
    if (!existing) {
      throw new Error(`Cannot confirm missing effect record: ${input.idempotencyKey}`);
    }
    // Confirmed and failed_terminal are strictly immutable against late/stale confirmation writes.
    if (existing.status === "confirmed" || existing.status === "failed_terminal") {
      return { ...existing, meta: { ...existing.meta } };
    }
    if (input.expectedAttemptCount !== undefined) {
      if (
        existing.status !== "in_flight_unknown" ||
        existing.attemptCount !== input.expectedAttemptCount
      ) {
        return { ...existing, meta: { ...existing.meta } };
      }
    } else if (
      existing.status !== "in_flight_unknown" &&
      existing.status !== "ambiguous_hold"
    ) {
      return { ...existing, meta: { ...existing.meta } };
    }

    const next: EffectLedgerRecord<TChannel> = {
      ...existing,
      status: "confirmed",
      leaseExpiresAtIso: null,
      externalId: input.externalId ?? existing.externalId,
      externalUrl: input.externalUrl ?? existing.externalUrl,
      lastError: null,
      readbackCheckedAtIso: input.readbackVerified ? input.nowIso : existing.readbackCheckedAtIso,
      updatedAtIso: input.nowIso,
      meta: {
        ...existing.meta,
        ...(input.meta ?? {}),
        ...(input.readbackVerified ? { confirmed_via_readback: true } : {}),
      },
    };
    this.records.set(input.idempotencyKey, next);
    return { ...next, meta: { ...next.meta } };
  }

  async markAmbiguousHold(input: {
    idempotencyKey: string;
    error: string;
    nowIso: string;
    expectedAttemptCount?: number;
    requireExpiredLease?: boolean;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>> {
    const existing = this.records.get(input.idempotencyKey);
    if (!existing) {
      throw new Error(`Cannot hold missing effect record: ${input.idempotencyKey}`);
    }
    if (existing.status !== "in_flight_unknown") {
      return { ...existing, meta: { ...existing.meta } };
    }
    if (
      input.expectedAttemptCount !== undefined &&
      existing.attemptCount !== input.expectedAttemptCount
    ) {
      return { ...existing, meta: { ...existing.meta } };
    }
    if (input.requireExpiredLease && isLeaseActive(existing.leaseExpiresAtIso, input.nowIso)) {
      return { ...existing, meta: { ...existing.meta } };
    }
    const next: EffectLedgerRecord<TChannel> = {
      ...existing,
      status: "ambiguous_hold",
      leaseExpiresAtIso: null,
      lastError: input.error.slice(0, 500),
      updatedAtIso: input.nowIso,
      meta: { ...existing.meta, ...(input.meta ?? {}) },
    };
    this.records.set(input.idempotencyKey, next);
    return { ...next, meta: { ...next.meta } };
  }

  async markFailed(input: {
    idempotencyKey: string;
    terminal: boolean;
    error: string;
    nowIso: string;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>> {
    const existing = this.records.get(input.idempotencyKey);
    if (!existing) {
      throw new Error(`Cannot fail missing effect record: ${input.idempotencyKey}`);
    }
    if (existing.status !== "in_flight_unknown") {
      return { ...existing, meta: { ...existing.meta } };
    }
    if (
      input.expectedAttemptCount !== undefined &&
      existing.attemptCount !== input.expectedAttemptCount
    ) {
      return { ...existing, meta: { ...existing.meta } };
    }
    const next: EffectLedgerRecord<TChannel> = {
      ...existing,
      status: input.terminal ? "failed_terminal" : "failed_retryable",
      leaseExpiresAtIso: null,
      lastError: input.error.slice(0, 500),
      updatedAtIso: input.nowIso,
      meta: { ...existing.meta, ...(input.meta ?? {}) },
    };
    this.records.set(input.idempotencyKey, next);
    return { ...next, meta: { ...next.meta } };
  }

  async renewAttemptLease(input: {
    idempotencyKey: string;
    expectedAttemptCount: number;
    nowIso: string;
    leaseDurationMs: number;
    leaseExpiresAtIso?: string;
  }): Promise<boolean> {
    const existing = this.records.get(input.idempotencyKey);
    if (
      !existing ||
      existing.status !== "in_flight_unknown" ||
      existing.attemptCount !== input.expectedAttemptCount ||
      !isLeaseActive(existing.leaseExpiresAtIso, input.nowIso)
    ) {
      return false;
    }
    const nowMs = Date.parse(input.nowIso);
    const nextExpiry =
      input.leaseExpiresAtIso ??
      new Date((Number.isFinite(nowMs) ? nowMs : Date.now()) + Math.max(1, Math.floor(input.leaseDurationMs))).toISOString();
    this.records.set(input.idempotencyKey, {
      ...existing,
      leaseExpiresAtIso: nextExpiry,
      updatedAtIso: input.nowIso,
    });
    return true;
  }

  async releaseAttemptLease(input: {
    idempotencyKey: string;
    expectedAttemptCount: number;
    nowIso: string;
    error?: string;
  }): Promise<void> {
    const existing = this.records.get(input.idempotencyKey);
    if (
      !existing ||
      existing.status !== "in_flight_unknown" ||
      existing.attemptCount !== input.expectedAttemptCount
    ) {
      return;
    }
    this.records.set(input.idempotencyKey, {
      ...existing,
      leaseExpiresAtIso: input.nowIso,
      lastError: input.error ? input.error.slice(0, 500) : existing.lastError,
      updatedAtIso: input.nowIso,
    });
  }

  async markHoldNotified(input: { idempotencyKey: string; nowIso: string }): Promise<void> {
    const existing = this.records.get(input.idempotencyKey);
    if (!existing || existing.status !== "ambiguous_hold") return;
    this.records.set(input.idempotencyKey, {
      ...existing,
      updatedAtIso: input.nowIso,
      meta: { ...existing.meta, hold_notified: true, hold_notified_at: input.nowIso },
    });
  }

  async recordReadbackCheck(input: {
    idempotencyKey: string;
    nowIso: string;
    detail?: string;
  }): Promise<void> {
    const existing = this.records.get(input.idempotencyKey);
    if (!existing || existing.status === "confirmed") return;
    this.records.set(input.idempotencyKey, {
      ...existing,
      readbackCheckedAtIso: input.nowIso,
      updatedAtIso: input.nowIso,
      meta: {
        ...existing.meta,
        ...(input.detail ? { last_readback_detail: input.detail.slice(0, 240) } : {}),
      },
    });
  }

  async listByScope(scope: string): Promise<EffectLedgerRecord<TChannel>[]> {
    const out: EffectLedgerRecord<TChannel>[] = [];
    for (const rec of this.records.values()) {
      if (rec.scope === scope) out.push({ ...rec, meta: { ...rec.meta } });
    }
    return out.sort((a, b) => a.idempotencyKey.localeCompare(b.idempotencyKey));
  }

  snapshot(): EffectLedgerRecord<TChannel>[] {
    return Array.from(this.records.values())
      .map((r) => ({ ...r, meta: { ...r.meta } }))
      .sort((a, b) => a.idempotencyKey.localeCompare(b.idempotencyKey));
  }
}

function normalizeIsoTimestamp(val: unknown): string {
  if (val instanceof Date) return val.toISOString();
  const s = String(val ?? "").trim();
  const parsed = Date.parse(s);
  return Number.isFinite(parsed) ? new Date(parsed).toISOString() : new Date(0).toISOString();
}

function parseJsonObject(val: unknown): Record<string, unknown> {
  if (val && typeof val === "object" && !Array.isArray(val)) {
    return val as Record<string, unknown>;
  }
  if (typeof val === "string" && val.trim()) {
    try {
      const parsed = JSON.parse(val);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      return {};
    }
  }
  return {};
}

function mapPgRow<TChannel extends string>(row: Record<string, unknown>): EffectLedgerRecord<TChannel> {
  return {
    idempotencyKey: String(row.idempotency_key),
    scope: String(row.scope),
    entityId: String(row.entity_id),
    channel: String(row.channel) as TChannel,
    deliveryClass: String(row.delivery_class) as EffectDeliveryClass,
    contentSha256: String(row.content_sha256),
    status: String(row.status) as EffectStatus,
    attemptCount: Number(row.attempt_count ?? 0),
    leaseExpiresAtIso:
      row.lease_expires_at != null ? normalizeIsoTimestamp(row.lease_expires_at) : null,
    leaseActive: typeof row.lease_active === "boolean" ? row.lease_active : undefined,
    externalId: row.external_id != null ? String(row.external_id) : null,
    externalUrl: row.external_url != null ? String(row.external_url) : null,
    lastError: row.last_error != null ? String(row.last_error) : null,
    readbackCheckedAtIso:
      row.readback_checked_at != null ? normalizeIsoTimestamp(row.readback_checked_at) : null,
    createdAtIso: normalizeIsoTimestamp(row.created_at),
    updatedAtIso: normalizeIsoTimestamp(row.updated_at),
    meta: parseJsonObject(row.meta_json),
  };
}

const VALID_PG_IDENT = /^[a-z_][a-z0-9_]{0,62}$/;
// Complete PostgreSQL 17 reserved keyword set (both "reserved" and
// "reserved (can be function or type)" from PostgreSQL SQL Key Words docs).
const PG_RESERVED_IDENTIFIERS = new Set([
  "all",
  "analyse",
  "analyze",
  "and",
  "any",
  "array",
  "as",
  "asc",
  "asymmetric",
  "authorization",
  "binary",
  "both",
  "case",
  "cast",
  "check",
  "collate",
  "collation",
  "column",
  "concurrently",
  "constraint",
  "create",
  "cross",
  "current_catalog",
  "current_date",
  "current_role",
  "current_schema",
  "current_time",
  "current_timestamp",
  "current_user",
  "default",
  "deferrable",
  "desc",
  "distinct",
  "do",
  "else",
  "end",
  "except",
  "false",
  "fetch",
  "for",
  "foreign",
  "freeze",
  "from",
  "full",
  "grant",
  "group",
  "having",
  "ilike",
  "in",
  "initially",
  "inner",
  "intersect",
  "into",
  "is",
  "isnull",
  "join",
  "lateral",
  "leading",
  "left",
  "like",
  "limit",
  "localtime",
  "localtimestamp",
  "natural",
  "not",
  "notnull",
  "null",
  "offset",
  "on",
  "only",
  "or",
  "order",
  "outer",
  "overlaps",
  "placing",
  "primary",
  "references",
  "returning",
  "right",
  "select",
  "session_user",
  "similar",
  "some",
  "symmetric",
  "system_user",
  "table",
  "tablesample",
  "then",
  "to",
  "trailing",
  "true",
  "union",
  "unique",
  "user",
  "using",
  "variadic",
  "verbose",
  "when",
  "where",
  "window",
  "with",
]);

function isValidPgIdentifier(ident: string): boolean {
  return VALID_PG_IDENT.test(ident) && !PG_RESERVED_IDENTIFIERS.has(ident);
}

const MAX_DDL_CATALOG_RACE_ATTEMPTS = 6;

async function runDdlWithCatalogRaceRetry(
  run: () => Promise<unknown>,
  maxAttempts = MAX_DDL_CATALOG_RACE_ATTEMPTS,
): Promise<void> {
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      await run();
      return;
    } catch (err) {
      if (!isPgUniqueCatalogRace(err) || attempt === maxAttempts) {
        throw err;
      }
      await new Promise((resolve) => setTimeout(resolve, 15 * attempt));
    }
  }
}

function buildScopeStatusIndexName(tableName: string): string {
  if (tableName.length <= 46) {
    return `idx_${tableName}_scope_st`;
  }
  const suffixHash = createHash("sha256").update(tableName).digest("hex").slice(0, 8);
  // 4 ("idx_") + 36 + 1 ("_") + 8 + 9 ("_scope_st") = 58 <= 63 bytes (PG NAMEDATALEN)
  return `idx_${tableName.slice(0, 36)}_${suffixHash}_scope_st`;
}

function isPgUniqueCatalogRace(err: unknown): boolean {
  const e = err as { code?: unknown; constraint?: unknown; message?: unknown } | null;
  if (!e) return false;
  if (String(e.code ?? "") === "23505") return true;
  const msg = String(e.message ?? "");
  return (
    msg.includes("pg_type_typname_nsp_index") ||
    msg.includes("pg_class_relname_nsp_index")
  );
}

export interface PostgresEffectLedgerOptions {
  readonly schema?: string;
  readonly tableName?: string;
  /**
   * Clock authority for distributed lease acquisition and expiry checks:
   * - `"database"` (default): uses PostgreSQL `clock_timestamp()`, eliminating multi-host worker clock skew.
   * - `"caller"`: uses caller-supplied `nowIso` / `leaseExpiresAtIso` (useful for deterministic clock tests).
   */
  readonly clockSource?: "database" | "caller";
  /** Permits running inside a test runtime against an isolated non-`public` schema. */
  readonly allowInTest?: boolean;
  /** Explicitly permits targeting the `public` schema inside a test runtime (use with care). */
  readonly allowPublicSchemaInTest?: boolean;
}

/**
 * Production PostgreSQL durable effects ledger.
 *
 * Persists every external intent as `in_flight_unknown` with an active PostgreSQL server-clock lease
 * BEFORE network I/O using atomic `INSERT ... ON CONFLICT DO NOTHING`, lease-guarded CAS takeover
 * (`WHERE status = 'in_flight_unknown' AND attempt_count = $3 AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())`),
 * attempt-fenced completion mutations, and strict `confirmed` immutability across all writes.
 */
export class PostgresEffectLedger<TChannel extends string = string>
  implements EffectLedgerStore<TChannel>
{
  private readonly schema: string;
  private readonly tableName: string;
  private readonly clockSource: "database" | "caller";
  private ensurePromise: Promise<void> | null = null;

  constructor(
    private readonly sql: SqlExecutor,
    opts: PostgresEffectLedgerOptions = {},
  ) {
    const schema = (opts.schema ?? "public").trim();
    const tableName = (opts.tableName ?? "durable_external_effects").trim();
    if (!isValidPgIdentifier(schema)) {
      throw new Error(`Invalid PostgreSQL schema identifier: "${schema}"`);
    }
    if (!isValidPgIdentifier(tableName)) {
      throw new Error(`Invalid PostgreSQL table identifier: "${tableName}"`);
    }
    if (isTestRuntimeEnv()) {
      const optedIn = Boolean(opts.allowInTest || process.env.DURABLE_EFFECTS_ALLOW_TEST_PG === "1");
      if (!optedIn) {
        throw new Error(
          "Fail-closed: PostgresEffectLedger refused in test runtime without explicit isolated schema opt-in",
        );
      }
      if (schema === "public" && !opts.allowPublicSchemaInTest) {
        throw new Error(
          "Fail-closed: PostgresEffectLedger refuses schema='public' in test runtime; use an isolated schema or set allowPublicSchemaInTest: true",
        );
      }
    }
    this.schema = schema;
    this.tableName = tableName;
    this.clockSource = opts.clockSource ?? "database";
  }

  get qualifiedTable(): string {
    return `${this.schema}.${this.tableName}`;
  }

  async ensureSchema(): Promise<void> {
    if (this.ensurePromise) return this.ensurePromise;

    const runDdl = async (): Promise<void> => {
      const createTableSql = `
        CREATE TABLE IF NOT EXISTS ${this.qualifiedTable} (
          idempotency_key TEXT PRIMARY KEY,
          scope TEXT NOT NULL,
          entity_id TEXT NOT NULL,
          channel TEXT NOT NULL,
          delivery_class TEXT NOT NULL,
          content_sha256 TEXT NOT NULL,
          status TEXT NOT NULL,
          attempt_count INTEGER NOT NULL DEFAULT 0,
          lease_expires_at TIMESTAMPTZ,
          external_id TEXT,
          external_url TEXT,
          last_error TEXT,
          readback_checked_at TIMESTAMPTZ,
          meta_json JSONB NOT NULL DEFAULT '{}'::jsonb,
          created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
      `;
      // PostgreSQL can raise SQLSTATE 23505 on pg_type_typname_nsp_index when multiple
      // processes execute CREATE TABLE IF NOT EXISTS concurrently on a fresh schema.
      await runDdlWithCatalogRaceRetry(() => this.sql.query(createTableSql));
      // Check pg catalog read-only before running ALTER TABLE ADD COLUMN so rolling restarts
      // against an already-migrated table never acquire an ACCESS EXCLUSIVE table lock.
      const leaseColRows = await this.sql.query(
        `
          SELECT 1 AS present
          FROM information_schema.columns
          WHERE table_schema = $1
            AND table_name = $2
            AND column_name = 'lease_expires_at'
          LIMIT 1
        `,
        [this.schema, this.tableName],
      );
      if (leaseColRows.length === 0) {
        await this.sql.query(`
          ALTER TABLE ${this.qualifiedTable}
          ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ
        `);
      }
      // Collision-free index identifier strictly within PostgreSQL's 63-byte NAMEDATALEN limit.
      const idxName = buildScopeStatusIndexName(this.tableName);
      // Check pg_indexes read-only before CREATE INDEX IF NOT EXISTS so rolling restarts
      // against already-migrated tables never take a ShareLock on the parent table.
      const idxRows = await this.sql.query(
        `
          SELECT 1 AS present
          FROM pg_indexes
          WHERE schemaname = $1
            AND tablename = $2
            AND indexname = $3
          LIMIT 1
        `,
        [this.schema, this.tableName, idxName],
      );
      if (idxRows.length === 0) {
        const createIndexSql = `
          CREATE INDEX IF NOT EXISTS ${idxName}
            ON ${this.qualifiedTable} (scope, status, updated_at DESC)
        `;
        // Concurrent CREATE INDEX IF NOT EXISTS across processes can raise 23505 on pg_class_relname_nsp_index.
        await runDdlWithCatalogRaceRetry(() => this.sql.query(createIndexSql));
      }
    };

    const promise = runDdl().catch((err) => {
      this.ensurePromise = null;
      throw err;
    });
    this.ensurePromise = promise;
    return promise;
  }

  async get(idempotencyKey: string): Promise<EffectLedgerRecord<TChannel> | null> {
    await this.ensureSchema();
    const selectClause =
      this.clockSource === "database"
        ? `SELECT *, (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp()) AS lease_active`
        : `SELECT *`;
    const rows = await this.sql.query(
      `${selectClause} FROM ${this.qualifiedTable} WHERE idempotency_key = $1`,
      [idempotencyKey],
    );
    if (!rows || rows.length === 0) return null;
    return mapPgRow<TChannel>(rows[0]!);
  }

  async beginAttempt(input: {
    idempotencyKey: string;
    scope: string;
    entityId: string;
    channel: TChannel;
    deliveryClass: EffectDeliveryClass;
    contentSha256: string;
    nowIso: string;
    leaseDurationMs?: number;
    leaseExpiresAtIso?: string;
    allowInFlightTakeover?: boolean;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<BeginAttemptResult<TChannel>> {
    await this.ensureSchema();
    const metaStr = JSON.stringify(input.meta ?? {});
    const useDbClock = this.clockSource === "database";
    let derivedDurationMs: number;
    if (input.leaseDurationMs !== undefined) {
      if (!Number.isFinite(input.leaseDurationMs) || input.leaseDurationMs <= 0) {
        throw new RangeError(`Invalid leaseDurationMs: ${input.leaseDurationMs}`);
      }
      derivedDurationMs = Math.max(1, Math.floor(input.leaseDurationMs));
    } else if (input.leaseExpiresAtIso) {
      const expMs = Date.parse(input.leaseExpiresAtIso);
      const nowParsed = Date.parse(input.nowIso);
      if (!Number.isFinite(expMs) || !Number.isFinite(nowParsed)) {
        throw new RangeError(
          `Invalid ISO timestamp for lease calculation (nowIso=${input.nowIso}, leaseExpiresAtIso=${input.leaseExpiresAtIso})`,
        );
      }
      derivedDurationMs = Math.max(1, expMs - nowParsed);
    } else {
      derivedDurationMs = 30_000;
    }
    const nowParsed = Date.parse(input.nowIso);
    const leaseIso =
      input.leaseExpiresAtIso ??
      new Date((Number.isFinite(nowParsed) ? nowParsed : Date.now()) + derivedDurationMs).toISOString();

    // 1. Atomic insert-if-absent (strict mutual exclusion when multiple callers race on a brand-new key)
    const inserted = useDbClock
      ? await this.sql.query(
          `
          INSERT INTO ${this.qualifiedTable} (
            idempotency_key, scope, entity_id, channel, delivery_class,
            content_sha256, status, attempt_count, lease_expires_at, meta_json, created_at, updated_at
          )
          VALUES (
            $1, $2, $3, $4, $5, $6, 'in_flight_unknown', 1,
            clock_timestamp() + ($8::double precision * interval '1 millisecond'),
            ($7::text)::jsonb, clock_timestamp(), clock_timestamp()
          )
          ON CONFLICT (idempotency_key) DO NOTHING
          RETURNING *, (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp()) AS lease_active
          `,
          [
            input.idempotencyKey,
            input.scope,
            input.entityId,
            input.channel,
            input.deliveryClass,
            input.contentSha256,
            metaStr,
            derivedDurationMs,
          ],
        )
      : await this.sql.query(
          `
          INSERT INTO ${this.qualifiedTable} (
            idempotency_key, scope, entity_id, channel, delivery_class,
            content_sha256, status, attempt_count, lease_expires_at, meta_json, created_at, updated_at
          )
          VALUES ($1, $2, $3, $4, $5, $6, 'in_flight_unknown', 1, $9::timestamptz, ($7::text)::jsonb, $8::timestamptz, $8::timestamptz)
          ON CONFLICT (idempotency_key) DO NOTHING
          RETURNING *
          `,
          [
            input.idempotencyKey,
            input.scope,
            input.entityId,
            input.channel,
            input.deliveryClass,
            input.contentSha256,
            metaStr,
            input.nowIso,
            leaseIso,
          ],
        );
    if (inserted.length > 0) {
      return { acquired: true, record: mapPgRow<TChannel>(inserted[0]!) };
    }

    // 2. Row already exists — verify scope, entityId, channel, contentSha256 & deliveryClass strictly fail-closed before any CAS transition.
    const existing = await this.get(input.idempotencyKey);
    if (!existing) {
      throw new Error(`beginAttempt race: row disappeared for ${input.idempotencyKey}`);
    }
    if (
      existing.scope !== input.scope ||
      existing.entityId !== input.entityId ||
      existing.channel !== input.channel
    ) {
      throw new Error(
        `Fail-closed: Effect idempotency key "${input.idempotencyKey}" already bound to (${existing.scope}, ${existing.channel}, ${existing.entityId}), refusing mismatched (${input.scope}, ${input.channel}, ${input.entityId})`,
      );
    }
    if (existing.contentSha256 !== input.contentSha256) {
      throw new Error(
        `Fail-closed: Effect idempotency key collision with mismatched contentSha256 (${input.idempotencyKey})`,
      );
    }
    if (existing.deliveryClass !== input.deliveryClass) {
      throw new Error(
        `Fail-closed: Effect deliveryClass mismatch on "${input.idempotencyKey}" (stored=${existing.deliveryClass} vs incoming=${input.deliveryClass})`,
      );
    }

    if (
      existing.status === "confirmed" ||
      existing.status === "failed_terminal" ||
      existing.status === "ambiguous_hold"
    ) {
      return { acquired: false, record: existing };
    }

    // 3. Strict atomic Compare-And-Swap (CAS) acquisition from `planned` or `failed_retryable`:
    if (existing.status === "planned" || existing.status === "failed_retryable") {
      const updated = useDbClock
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'in_flight_unknown',
                attempt_count = attempt_count + 1,
                lease_expires_at = clock_timestamp() + ($5::double precision * interval '1 millisecond'),
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($4::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND content_sha256 = $2
              AND delivery_class = $3
              AND status IN ('planned', 'failed_retryable')
            RETURNING *, (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp()) AS lease_active
            `,
            [
              input.idempotencyKey,
              input.contentSha256,
              input.deliveryClass,
              metaStr,
              derivedDurationMs,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'in_flight_unknown',
                attempt_count = attempt_count + 1,
                lease_expires_at = $6::timestamptz,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($4::text)::jsonb,
                updated_at = $5::timestamptz
            WHERE idempotency_key = $1
              AND content_sha256 = $2
              AND delivery_class = $3
              AND status IN ('planned', 'failed_retryable')
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.contentSha256,
              input.deliveryClass,
              metaStr,
              input.nowIso,
              leaseIso,
            ],
          );
      if (updated.length > 0) {
        return { acquired: true, record: mapPgRow<TChannel>(updated[0]!) };
      }
      const fresh = await this.get(input.idempotencyKey);
      return { acquired: false, record: fresh ?? existing };
    }

    // 4. Lease-guarded atomic CAS takeover of an expired `in_flight_unknown` attempt:
    const existingLeaseActive = useDbClock
      ? existing.leaseActive === true
      : isLeaseActive(existing.leaseExpiresAtIso, input.nowIso);

    if (
      existing.status === "in_flight_unknown" &&
      input.allowInFlightTakeover === true &&
      input.expectedAttemptCount !== undefined &&
      input.expectedAttemptCount === existing.attemptCount &&
      !existingLeaseActive
    ) {
      const updated = useDbClock
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'in_flight_unknown',
                attempt_count = attempt_count + 1,
                lease_expires_at = clock_timestamp() + ($6::double precision * interval '1 millisecond'),
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($5::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND content_sha256 = $2
              AND delivery_class = $4
              AND status = 'in_flight_unknown'
              AND attempt_count = $3
              AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
            RETURNING *, (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp()) AS lease_active
            `,
            [
              input.idempotencyKey,
              input.contentSha256,
              input.expectedAttemptCount,
              input.deliveryClass,
              metaStr,
              derivedDurationMs,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'in_flight_unknown',
                attempt_count = attempt_count + 1,
                lease_expires_at = $7::timestamptz,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($5::text)::jsonb,
                updated_at = $6::timestamptz
            WHERE idempotency_key = $1
              AND content_sha256 = $2
              AND delivery_class = $4
              AND status = 'in_flight_unknown'
              AND attempt_count = $3
              AND (lease_expires_at IS NULL OR lease_expires_at <= $6::timestamptz)
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.contentSha256,
              input.expectedAttemptCount,
              input.deliveryClass,
              metaStr,
              input.nowIso,
              leaseIso,
            ],
          );
      if (updated.length > 0) {
        return { acquired: true, record: mapPgRow<TChannel>(updated[0]!) };
      }
      const fresh = await this.get(input.idempotencyKey);
      return { acquired: false, record: fresh ?? existing };
    }

    return { acquired: false, record: existing };
  }

  async markConfirmed(input: {
    idempotencyKey: string;
    externalId: string | null;
    externalUrl: string | null;
    nowIso: string;
    readbackVerified?: boolean;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>> {
    await this.ensureSchema();
    const metaPatch = JSON.stringify({
      ...(input.meta ?? {}),
      ...(input.readbackVerified ? { confirmed_via_readback: true } : {}),
    });
    const hasFence = input.expectedAttemptCount !== undefined;
    const useDbClock = this.clockSource === "database";
    const rows = useDbClock
      ? hasFence
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'confirmed',
                lease_expires_at = NULL,
                external_id = COALESCE($2, external_id),
                external_url = COALESCE($3, external_url),
                last_error = NULL,
                readback_checked_at = CASE WHEN $4 THEN clock_timestamp() ELSE readback_checked_at END,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($5::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              AND attempt_count = $6
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.externalId,
              input.externalUrl,
              Boolean(input.readbackVerified),
              metaPatch,
              input.expectedAttemptCount,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'confirmed',
                lease_expires_at = NULL,
                external_id = COALESCE($2, external_id),
                external_url = COALESCE($3, external_url),
                last_error = NULL,
                readback_checked_at = CASE WHEN $4 THEN clock_timestamp() ELSE readback_checked_at END,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($5::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND status IN ('in_flight_unknown', 'ambiguous_hold')
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.externalId,
              input.externalUrl,
              Boolean(input.readbackVerified),
              metaPatch,
            ],
          )
      : hasFence
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'confirmed',
                lease_expires_at = NULL,
                external_id = COALESCE($2, external_id),
                external_url = COALESCE($3, external_url),
                last_error = NULL,
                readback_checked_at = CASE WHEN $4 THEN $5::timestamptz ELSE readback_checked_at END,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($6::text)::jsonb,
                updated_at = $5::timestamptz
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              AND attempt_count = $7
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.externalId,
              input.externalUrl,
              Boolean(input.readbackVerified),
              input.nowIso,
              metaPatch,
              input.expectedAttemptCount,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'confirmed',
                lease_expires_at = NULL,
                external_id = COALESCE($2, external_id),
                external_url = COALESCE($3, external_url),
                last_error = NULL,
                readback_checked_at = CASE WHEN $4 THEN $5::timestamptz ELSE readback_checked_at END,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($6::text)::jsonb,
                updated_at = $5::timestamptz
            WHERE idempotency_key = $1
              AND status IN ('in_flight_unknown', 'ambiguous_hold')
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.externalId,
              input.externalUrl,
              Boolean(input.readbackVerified),
              input.nowIso,
              metaPatch,
            ],
          );
    if (rows.length === 0) {
      const fresh = await this.get(input.idempotencyKey);
      if (fresh) return fresh;
      throw new Error(`Cannot confirm missing effect record: ${input.idempotencyKey}`);
    }
    return mapPgRow<TChannel>(rows[0]!);
  }

  async markAmbiguousHold(input: {
    idempotencyKey: string;
    error: string;
    nowIso: string;
    expectedAttemptCount?: number;
    requireExpiredLease?: boolean;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>> {
    await this.ensureSchema();
    const metaPatch = JSON.stringify(input.meta ?? {});
    const hasFence = input.expectedAttemptCount !== undefined;
    const useDbClock = this.clockSource === "database";
    const expiryClauseDb = input.requireExpiredLease
      ? "AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())"
      : "";
    const expiryClauseClient = input.requireExpiredLease
      ? "AND (lease_expires_at IS NULL OR lease_expires_at <= $4::timestamptz)"
      : "";
    const rows = useDbClock
      ? hasFence
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'ambiguous_hold',
                lease_expires_at = NULL,
                last_error = $2,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($3::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              AND attempt_count = $4
              ${expiryClauseDb}
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.error.slice(0, 500),
              metaPatch,
              input.expectedAttemptCount,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'ambiguous_hold',
                lease_expires_at = NULL,
                last_error = $2,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($3::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              ${expiryClauseDb}
            RETURNING *
            `,
            [input.idempotencyKey, input.error.slice(0, 500), metaPatch],
          )
      : hasFence
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'ambiguous_hold',
                lease_expires_at = NULL,
                last_error = $2,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($3::text)::jsonb,
                updated_at = $4::timestamptz
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              AND attempt_count = $5
              ${expiryClauseClient}
            RETURNING *
            `,
            [
              input.idempotencyKey,
              input.error.slice(0, 500),
              metaPatch,
              input.nowIso,
              input.expectedAttemptCount,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = 'ambiguous_hold',
                lease_expires_at = NULL,
                last_error = $2,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($3::text)::jsonb,
                updated_at = $4::timestamptz
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              ${expiryClauseClient}
            RETURNING *
            `,
            [input.idempotencyKey, input.error.slice(0, 500), metaPatch, input.nowIso],
          );
    if (rows.length === 0) {
      const fresh = await this.get(input.idempotencyKey);
      if (fresh) return fresh;
      throw new Error(`Cannot hold missing effect record: ${input.idempotencyKey}`);
    }
    return mapPgRow<TChannel>(rows[0]!);
  }

  async markFailed(input: {
    idempotencyKey: string;
    terminal: boolean;
    error: string;
    nowIso: string;
    expectedAttemptCount?: number;
    meta?: Record<string, unknown>;
  }): Promise<EffectLedgerRecord<TChannel>> {
    await this.ensureSchema();
    const status = input.terminal ? "failed_terminal" : "failed_retryable";
    const metaPatch = JSON.stringify(input.meta ?? {});
    const hasFence = input.expectedAttemptCount !== undefined;
    const useDbClock = this.clockSource === "database";
    const rows = useDbClock
      ? hasFence
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = $2,
                lease_expires_at = NULL,
                last_error = $3,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($4::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              AND attempt_count = $5
            RETURNING *
            `,
            [
              input.idempotencyKey,
              status,
              input.error.slice(0, 500),
              metaPatch,
              input.expectedAttemptCount,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = $2,
                lease_expires_at = NULL,
                last_error = $3,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($4::text)::jsonb,
                updated_at = clock_timestamp()
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
            RETURNING *
            `,
            [input.idempotencyKey, status, input.error.slice(0, 500), metaPatch],
          )
      : hasFence
        ? await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = $2,
                lease_expires_at = NULL,
                last_error = $3,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($4::text)::jsonb,
                updated_at = $5::timestamptz
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
              AND attempt_count = $6
            RETURNING *
            `,
            [
              input.idempotencyKey,
              status,
              input.error.slice(0, 500),
              metaPatch,
              input.nowIso,
              input.expectedAttemptCount,
            ],
          )
        : await this.sql.query(
            `
            UPDATE ${this.qualifiedTable}
            SET status = $2,
                lease_expires_at = NULL,
                last_error = $3,
                meta_json = COALESCE(meta_json, '{}'::jsonb) || ($4::text)::jsonb,
                updated_at = $5::timestamptz
            WHERE idempotency_key = $1
              AND status = 'in_flight_unknown'
            RETURNING *
            `,
            [input.idempotencyKey, status, input.error.slice(0, 500), metaPatch, input.nowIso],
          );
    if (rows.length === 0) {
      const fresh = await this.get(input.idempotencyKey);
      if (fresh) return fresh;
      throw new Error(`Cannot fail missing effect record: ${input.idempotencyKey}`);
    }
    return mapPgRow<TChannel>(rows[0]!);
  }

  async renewAttemptLease(input: {
    idempotencyKey: string;
    expectedAttemptCount: number;
    nowIso: string;
    leaseDurationMs: number;
    leaseExpiresAtIso?: string;
  }): Promise<boolean> {
    await this.ensureSchema();
    if (!Number.isFinite(input.leaseDurationMs) || input.leaseDurationMs <= 0) {
      throw new RangeError(`Invalid leaseDurationMs: ${input.leaseDurationMs}`);
    }
    const durationMs = Math.max(1, Math.floor(input.leaseDurationMs));
    if (this.clockSource === "database") {
      const rows = await this.sql.query(
        `
        UPDATE ${this.qualifiedTable}
        SET lease_expires_at = clock_timestamp() + ($3::double precision * interval '1 millisecond'),
            updated_at = clock_timestamp()
        WHERE idempotency_key = $1
          AND status = 'in_flight_unknown'
          AND attempt_count = $2
          AND lease_expires_at IS NOT NULL
          AND lease_expires_at > clock_timestamp()
        RETURNING idempotency_key
        `,
        [input.idempotencyKey, input.expectedAttemptCount, durationMs],
      );
      return rows.length > 0;
    }
    const nowParsed = Date.parse(input.nowIso);
    const nextExpiry =
      input.leaseExpiresAtIso ??
      new Date((Number.isFinite(nowParsed) ? nowParsed : Date.now()) + durationMs).toISOString();
    const rows = await this.sql.query(
      `
      UPDATE ${this.qualifiedTable}
      SET lease_expires_at = $3::timestamptz,
          updated_at = $4::timestamptz
      WHERE idempotency_key = $1
        AND status = 'in_flight_unknown'
        AND attempt_count = $2
        AND lease_expires_at IS NOT NULL
        AND lease_expires_at > $4::timestamptz
      RETURNING idempotency_key
      `,
      [input.idempotencyKey, input.expectedAttemptCount, nextExpiry, input.nowIso],
    );
    return rows.length > 0;
  }

  async releaseAttemptLease(input: {
    idempotencyKey: string;
    expectedAttemptCount: number;
    nowIso: string;
    error?: string;
  }): Promise<void> {
    await this.ensureSchema();
    if (this.clockSource === "database") {
      await this.sql.query(
        `
        UPDATE ${this.qualifiedTable}
        SET lease_expires_at = clock_timestamp(),
            last_error = COALESCE($3, last_error),
            updated_at = clock_timestamp()
        WHERE idempotency_key = $1
          AND status = 'in_flight_unknown'
          AND attempt_count = $2
        `,
        [
          input.idempotencyKey,
          input.expectedAttemptCount,
          input.error ? input.error.slice(0, 500) : null,
        ],
      );
      return;
    }
    await this.sql.query(
      `
      UPDATE ${this.qualifiedTable}
      SET lease_expires_at = $3::timestamptz,
          last_error = COALESCE($4, last_error),
          updated_at = $3::timestamptz
      WHERE idempotency_key = $1
        AND status = 'in_flight_unknown'
        AND attempt_count = $2
      `,
      [
        input.idempotencyKey,
        input.expectedAttemptCount,
        input.nowIso,
        input.error ? input.error.slice(0, 500) : null,
      ],
    );
  }

  async markHoldNotified(input: { idempotencyKey: string; nowIso: string }): Promise<void> {
    await this.ensureSchema();
    if (this.clockSource === "database") {
      await this.sql.query(
        `
        UPDATE ${this.qualifiedTable}
        SET meta_json = COALESCE(meta_json, '{}'::jsonb) || jsonb_build_object(
              'hold_notified', true,
              'hold_notified_at', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
            ),
            updated_at = clock_timestamp()
        WHERE idempotency_key = $1
          AND status = 'ambiguous_hold'
        `,
        [input.idempotencyKey],
      );
      return;
    }
    const metaPatch = JSON.stringify({ hold_notified: true, hold_notified_at: input.nowIso });
    await this.sql.query(
      `
      UPDATE ${this.qualifiedTable}
      SET meta_json = COALESCE(meta_json, '{}'::jsonb) || ($2::text)::jsonb,
          updated_at = $3::timestamptz
      WHERE idempotency_key = $1
        AND status = 'ambiguous_hold'
      `,
      [input.idempotencyKey, metaPatch, input.nowIso],
    );
  }

  async recordReadbackCheck(input: {
    idempotencyKey: string;
    nowIso: string;
    detail?: string;
  }): Promise<void> {
    await this.ensureSchema();
    const metaPatch = JSON.stringify(
      input.detail ? { last_readback_detail: input.detail.slice(0, 240) } : {},
    );
    if (this.clockSource === "database") {
      await this.sql.query(
        `
        UPDATE ${this.qualifiedTable}
        SET readback_checked_at = clock_timestamp(),
            meta_json = COALESCE(meta_json, '{}'::jsonb) || ($2::text)::jsonb,
            updated_at = clock_timestamp()
        WHERE idempotency_key = $1
          AND status <> 'confirmed'
        `,
        [input.idempotencyKey, metaPatch],
      );
      return;
    }
    await this.sql.query(
      `
      UPDATE ${this.qualifiedTable}
      SET readback_checked_at = $2::timestamptz,
          meta_json = COALESCE(meta_json, '{}'::jsonb) || ($3::text)::jsonb,
          updated_at = $2::timestamptz
      WHERE idempotency_key = $1
        AND status <> 'confirmed'
      `,
      [input.idempotencyKey, input.nowIso, metaPatch],
    );
  }

  async listByScope(scope: string): Promise<EffectLedgerRecord<TChannel>[]> {
    await this.ensureSchema();
    const selectClause =
      this.clockSource === "database"
        ? `SELECT *, (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp()) AS lease_active`
        : `SELECT *`;
    const rows = await this.sql.query(
      `${selectClause} FROM ${this.qualifiedTable} WHERE scope = $1 ORDER BY idempotency_key ASC`,
      [scope],
    );
    return rows.map((r) => mapPgRow<TChannel>(r));
  }
}
