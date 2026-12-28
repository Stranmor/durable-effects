# Changelog

All notable changes to `durable-effects` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and semantic versioning.

## [1.0.0] - 2026-12-28

### Added

- **Two-phase PostgreSQL External Effects Gateway (`src/effects/`):**
  - Pre-I/O `in_flight_unknown` persistence via `INSERT ... ON CONFLICT DO NOTHING` with active execution leases anchored to PostgreSQL `clock_timestamp()` to eliminate worker clock skew.
  - Explicit non-downgradeable delivery classes (`readback_verified`, `at_most_once_strict`, `idempotent_native`).
  - Readback-first reconciliation, lease-guarded CAS takeover (`expectedAttemptCount`), attempt-fenced completion writes, explicit `ctx.renewLease()`, `confirmed` immutability, canonical `contentSha256` payload binding, and at-least-once `onAmbiguousHold` escalation (`hold_notified`).
  - Runtime-agnostic `SqlExecutor` adapters for both Bun (`wrapBunSql`) and Node.js `node-postgres` (`wrapPgPool`).
- **Pure Durable Workflows (`src/workflows/`):**
  - `runObligationWorkflow` with lock-free `scheduleWakeup` cancellation and verified `finalizing` barrier.
  - `evaluateQuietHours` fixed-offset timezone window math.
  - `RecurringJob` cronless epoch-fenced scheduler with monotonic `generation` and high-water mark rejection of out-of-order ticks.
- **Typed Contract Registry (`src/contracts/`):**
  - Zod-validated event/obligation routing with compile-time exhaustive handlers (`ExhaustiveContractHandlers` + `assertNever`) and retired queue `tombstones`.
- **L4 HTTP/2 Failover Proxy & Client (`src/transport/`):**
  - Transparent TCP/h2c proxy with real HTTP/2 `GET /_healthz` readiness probes, race-safe 3-tier circuit breaker (`mergeProbeResult`), TCP keep-alive, and `ClusterFailoverClient` preserving `definitePreAcceptFailure`.
- **Deterministic Simulation Testing (`src/dst/`):**
  - Seeded `xoshiro128**` PRNG, virtual clock, 3-node majority-quorum & network-partition chaos model, 8 automated invariants, and bit-for-bit SHA-256 `stateHash` replay verification.
- **Verification suite:** unit tests, `fast-check` property-based tests, transport failover tests, runnable post-commit crash demo (`examples/payment-and-webhook.ts`), and live PostgreSQL 17 integration tests in CI.
