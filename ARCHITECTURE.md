# Architecture & Failure Semantics

`durable-effects` solves a narrow, high-cost failure mode in distributed workflows, payment pipelines, and autonomous AI agent runtimes: **the Post-Commit Crash Gap** and **overlapping in-flight retry races**.

```
Worker A                 Ledger (PG)                External API
  |                          |                           |
  |-- Phase 1: beginAttempt->| INSERT in_flight_unknown  |
  |<-- acquired=true --------|   + lease_expires_at      |
  |    (attempt_count = 1)   |                           |
  |                          |                           |
  |-- Phase 2a: execute() ------------------------------>| [COMMITTED ON REMOTE]
  |                          |                           |
  |  (If Worker B arrives while now < lease_expires_at:  |
  |   Ledger/Gateway rejects with RetryableEffectError   |
  |   -> prevents overlapping retries while lease lives; |
  |   long calls extend lease via ctx.renewLease())      |
  |                          |                           |
  |     X  <---- TCP ECONNRESET / 502 / 504 / SIGKILL ---|
  |  (On caught ambiguous error: releaseAttemptLease     |
  |   expires lease immediately; on SIGKILL: TTL expires)|
  |                          |                           |
  | (Retry on surviving node after lease release/expiry) |
  |-- get(idempotencyKey) -->| status=in_flight_unknown  |
  |-- readback() --------------------------------------->| GET /recent or /status
  |<-- found=true, externalId ---------------------------|
  |-- markConfirmed() ------>| UPDATE status=confirmed   |
  |                          |                           |
  | Result: confirmed_via_readback (0 duplicate writes)  |
```

## 1. Why Standard Retry Loops & Workflow Journals Are Not Enough

Even with a durable workflow engine (Restate, Temporal, DBOS) or transactional outbox:

1. An activity calls an external API (webhook, bank transfer, chat message, social post, AI agent tool).
2. The remote service **accepts and commits** the mutation.
3. Before the HTTP response reaches the worker—or before the worker commits the activity result to the workflow journal—TCP resets, a proxy returns `502`/`504`, or the worker receives `SIGKILL`.
4. The orchestrator schedules a retry. Without a lease-guarded two-phase ledger + readback-first gate, the retry either races with a still-running slow attempt or issues a **second** remote write after a post-commit drop.

## 2. Three Explicit Delivery Classes

Every channel adapter declares its true remote capability rather than pretending all APIs support idempotency keys. Callers cannot override or downgrade an adapter's safety class via `intent.deliveryClass` (fail-closed mismatch check in both gateway and ledger):

| Delivery Class | Remote Capability | On Interrupted `in_flight_unknown` Retry | On Inconclusive Readback (`definitive: false`) |
|---|---|---|---|
| `readback_verified` | Remote API can be queried to verify whether the effect landed | Runs `adapter.readback()` FIRST. If found -> `confirmed_via_readback`. Only if `found: false && definitive: true` -> lease-guarded CAS takeover & re-execute. | **Fail closed**: throws `RetryableEffectError` and keeps `in_flight_unknown` (retries readback later, NEVER blind-writes). |
| `at_most_once_strict` | Remote API has neither native idempotency nor safe readback (e.g. bank wire, legacy RPC, non-queryable external API) | Optional best-effort readback if implemented; otherwise transitions to `ambiguous_hold` and retries `onAmbiguousHold` with at-least-once delivery (`hold_notified`). | Transitions to `ambiguous_hold` (`requiresRepair: true`). Zero blind duplicates. |
| `idempotent_native` | Remote system enforces native uniqueness on `idempotencyKey` (e.g. PostgreSQL unique index, Stripe `Idempotency-Key`) | Optional readback check, then lease-guarded CAS takeover and safe re-execution with the exact same `idempotencyKey`. | Proceeds via native idempotency key. |

## 3. PostgreSQL Mutual Exclusion, Leases & Fencing Model

`PostgresEffectLedger` enforces seven hard invariants at the SQL level (mirrored 1:1 by `InMemoryEffectLedger` for DST):

1. **Brand-new key mutual exclusion:**
   `INSERT INTO ... VALUES (..., 'in_flight_unknown', 1, $lease_expires_at, ...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`.
   Under 10-way concurrent calls on a new key, PostgreSQL guarantees strictly **one** caller receives `acquired: true`.
2. **Active execution lease (`lease_expires_at`, database-clock authoritative by default + heartbeat renewal):**
   By default (`clockSource: "database"`), `PostgresEffectLedger` computes lease deadlines, expiry checks, and row `updated_at`/`readback_checked_at` timestamps against PostgreSQL `clock_timestamp()` (`clock_timestamp() + ($ms::double precision * interval '1 millisecond')`, `lease_expires_at > clock_timestamp()`), so multi-host worker clock skew cannot prematurely break an active lease or produce backward timestamps. While a lease is active on an `in_flight_unknown` row, concurrent workers cannot perform CAS takeover or flip `at_most_once_strict` into `ambiguous_hold` — they back off cleanly with `RetryableEffectError`. Long-running adapters can heartbeat their lease via `ctx.renewLease()` (fenced by `attemptCount`), and on caught ambiguous network errors `releaseAttemptLease` immediately expires the attempt's lease so readback-first recovery proceeds without waiting for the crash TTL. (An explicit `clockSource: "caller"` mode is available for deterministic virtual-clock testing.)
   *Distributed-systems boundary:* `expectedAttemptCount` fences the **ledger row**, not an arbitrary third-party HTTP API that ignores fencing tokens. Always set `leaseDurationMs` above the remote HTTP timeout (or heartbeat via `ctx.renewLease()`), because if a legitimate slow call outlives its lease without renewing it, a second worker could observe `readback() -> absent` before the slow request commits and enter a CAS takeover.
3. **Content hash & delivery-class identity binding:**
   If a caller reuses an existing `idempotency_key` with a different canonical `contentSha256` or `deliveryClass`, both `ExternalEffectsGateway` and `PostgresEffectLedger` throw `Fail-closed` immediately before mutating any state. Default idempotency keys hash the JSON-encoded `(scope, channel, entityId, contentSha256)` tuple so delimiter smuggling (`:`) can never collide across tenants.
4. **Lease-guarded Compare-And-Swap (CAS) takeover:**
   An expired `in_flight_unknown` row can ONLY be taken over when the caller passes `allowInFlightTakeover: true` **and** the exact `expectedAttemptCount`:
   ```sql
   UPDATE durable_external_effects
   SET status = 'in_flight_unknown',
       attempt_count = attempt_count + 1,
       lease_expires_at = clock_timestamp() + ($6::double precision * interval '1 millisecond'),
       ...
   WHERE idempotency_key = $1
     AND content_sha256 = $2
     AND delivery_class = $4
     AND status = 'in_flight_unknown'
     AND attempt_count = $3
     AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
   RETURNING *
   ```
   If two retries finish readback simultaneously, strictly **one** wins the CAS increment.
5. **Attempt fencing & Phase 2a/2b separation:**
   `markConfirmed`, `markAmbiguousHold`, `markFailed`, and `releaseAttemptLease` enforce `WHERE status = 'in_flight_unknown' AND attempt_count = $expected`, preventing a slow zombie attempt from overwriting a newer attempt's state. Phase 2a (`adapter.execute()`) and Phase 2b (`ledger.markConfirmed()`) run in separate error boundaries so a transient database blip after a remote commit never downgrades the effect to `failed_retryable`.
6. **Confirmed immutability & at-least-once hold notification:**
   Once a row is `confirmed`, no late `markConfirmed`, `markAmbiguousHold`, `markFailed`, `recordReadbackCheck`, or `markHoldNotified` can mutate `status`, `external_id`, `external_url`, or `meta_json`. `markHoldNotified` strictly targets `status = 'ambiguous_hold'` rows so it cannot tag in-flight or terminal records. When an effect enters `ambiguous_hold`, `onAmbiguousHold` is never silently swallowed: `meta.hold_notified = true` is persisted only after the callback succeeds, delivering **at-least-once** alert reliability without re-executing the external write (alert handlers should be idempotent in case a worker crashes between callback delivery and persisting `hold_notified`).
7. **Fail-closed test runtime isolation & concurrent schema initialization:**
   `PostgresEffectLedger` checks `isTestRuntimeEnv()` (`NODE_ENV=test`, `BUN_ENV=test`, `VITEST`, `JEST_WORKER_ID`, `PYTEST_CURRENT_TEST`) and refuses instantiation without opt-in—and even with `allowInTest: true`, refuses `schema: "public"` unless `allowPublicSchemaInTest: true` is explicitly set. `ensureSchema()` deduplicates concurrent in-process DDL calls per ledger instance (so constructing a fresh ledger over a reused `Pool` cleanly re-verifies DDL if a schema was recreated out-of-band), retries PostgreSQL `23505` (`pg_type_typname_nsp_index` / `pg_class_relname_nsp_index`) on multi-process cold start, and derives collision-free index names strictly within PostgreSQL's 63-byte `NAMEDATALEN` limit.

## 4. Pure Workflows & Epoch-Fenced Recurring Scheduler

All workflow state machines (`runObligationWorkflow`, `scheduleRecurringJob`, `runRecurringJobTick`) are pure functions over `DurableExecutionContext`:

- **No hidden I/O or wall-clock reads:** time comes exclusively from `ctx.nowMs()`, state from `ctx.getState/setState`, and side effects (including recurring `executeTask`, `recordAudit`, and `onAlertSync` hooks) from `ctx.runStep`. Each obligation leg derives its own payload-bound `contentSha256` from `(parentContentSha256, legId, channel, payload)`. The exact same code runs in production and inside DST.
- **Lock-free delayed wakeups:** `ctx.scheduleWakeup` allows an obligation sleeping for quiet hours or a future timestamp to release its object lock so `cancelObligation()` executes immediately. Once an obligation enters `executing`, `cancelObligation()` refuses retroactive cancellation.
- **Verified finalizing barrier & non-regressive quiet hours:** once an obligation enters `executing` or `finalizing`, crash-recovery retries never regress `lifecycle` back to `sleeping_scheduled` or `sleeping_quiet_hours` (so `cancelObligation()` can never retroactively cancel an already-started obligation). In `finalizing`, quiet hours are bypassed so internal escalation and `sync:finalize` settle immediately; in `executing`, already-in-flight or held legs (`in_flight_unknown` / `ambiguous_hold`) recover immediately via readback or escalation without sleeping until morning, while brand-new unstarted legs crossing a quiet-hours boundary (e.g. `21:59:50 -> 22:00:19`) still defer until morning while preserving `lifecycle: "executing"`. `runObligationWorkflow` stays in `lifecycle: "finalizing"` across worker crashes and retryable errors until both `emit:escalation` (if needed) and `sync:finalize` settle; if either reaches `ambiguous_hold` or `failed_terminal`, the workflow transitions to `completed_with_hold` (`finalized: false`) rather than falsely reporting green `"completed"`.
- **Epoch-fenced & window-monotonic recurring jobs:** every `schedule`, `pause`, or `resume` increments a monotonic `generation`, and `lastWindowBucketMs` tracks the high-water mark of executed windows so both stale generations and delayed out-of-order ticks (`T1 < T2`) become zero-effect no-ops without rolling back state or forking schedules.

## 5. L4 HTTP/2 Active-Readiness Mesh Proxy & Multi-Node Client

- **Hung event-loop detection:** standard TCP health checks pass when a worker's event loop is deadlocked because the Linux kernel still completes the TCP 3-way handshake. `probeUpstreamHttp2Health` opens a real HTTP/2 (h2c) session and validates `GET /_healthz` returns `200 {"ok":true}` within a bounded byte limit (`16 KiB`).
- **Symmetric race-safe circuit breaker (`mergeProbeResult`) & socket hygiene:** stale background probes started before a fresher dial failure or fresher healthy check cannot clobber newer truth. Proxied sockets enforce TCP keep-alive and idle timeouts (`socketIdleTimeoutMs`) alongside `maxActiveConnections` backpressure.
- **Ambiguity preservation (`ClusterFailoverClient`):** HTTP `502`, `504`, `503` by default (opt in via `treat503AsPreAccept: true` only when your ingress guarantees pre-accept-only `503`s), request/body timeouts, and post-`200 OK` body-read or JSON-parse failures on mutating requests (`POST`) are strictly classified as ambiguous (`definitePreAcceptFailure: false`)—mutating requests fail closed after `200 OK` rather than blindly re-POSTing to another node. If node 1 fails ambiguously and failover to node 2 returns a deterministic `400`, `ClusterSubmitError.definitePreAcceptFailure` remains `false` so callers never execute an uncoordinated fallback.

## 6. Deterministic Simulation Testing (DST)

Inspired by FoundationDB and TigerBeetle, `src/dst/` runs the exact production workflow and gateway code inside a deterministic single-threaded event loop:

- **xoshiro128\*\*** PRNG with SplitMix32 seeding (`SeededPrng`) + virtual clock.
- **3-node quorum & network-partition fault model:** simulates node kills, symmetric partitions, temporary 2-of-3 quorum loss, and recovery (availability/partition model; intentionally does not model full Raft wire protocol or stale-leader reads).
- **Adversarial fault injection:** post-commit TCP resets, pre-send 503s, worker `SIGKILL` after remote commit before journal commit (including unreleased mid-flight leases exercising `activeLeaseBackoffs`), inconclusive readback timeouts, and duplicate client triggers. (Concurrent overlapping async worker execution is verified directly in `tests/dst-chaos.test.ts` and `tests/effects-gateway.pbt.test.ts`.)
- **Continuous + convergence invariants:** asserts `ZERO_DUPLICATE_EXTERNAL_EFFECTS` and `WALLET_CONSERVATION` on every simulation tick, plus 5 end-of-run convergence invariants after drain.
- **Replay determinism detector (`ReplayDeterminismError`):** immediately fails if any workflow illegally nests durable context operations inside `ctx.runStep()`.
- **Bit-for-bit verification:** hashes the entire final ground-truth external world (effects, status callbacks, escalations, full wallet ledger + totals, effect ledger, and fault counters) into a canonical SHA-256 `stateHash` and verifies exact replay equality.
