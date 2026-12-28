# Changelog

All notable changes to `durable-effects` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and semantic versioning.

## [1.0.10] - 2026-12-28

### Fixed

- **Collision-free manual trigger nonce hashing (`src/workflows/recurring-job.ts`):** `triggerRecurringJobOnce()` now hashes the raw `opts.nonce` with SHA-256 when constructing `windowKey`, preventing collisions between distinct nonces that share a 64-character prefix or differ only in sanitized punctuation (e.g. `"a/b"` vs `"a?b"`).
- **Fail-closed `execCtx.renewLease()` validation & fenced `ambiguous_hold` escalation (`src/effects/gateway.ts`):** `execCtx.renewLease(extendByMs)` now throws `RangeError` on non-positive/non-finite durations instead of falling back silently, and a fenced-out `definiteNotSent` branch observing `ambiguous_hold` invokes `ensureHoldNotified()` consistently with all other hold return paths.
- **Duplicate `legId` rejection, HTTP `499`/path hardening, and failover counter accuracy (`src/workflows/obligation.ts`, `src/transport/cluster-client.ts`, `src/transport/mesh-proxy.ts`, `README.md`):** `runObligationWorkflow()` now rejects duplicate `legId` inputs with `RangeError`; `isDefinitePreAcceptFailure()` treats Nginx `499 Client Closed Request` as ambiguous (`false`) and `validateRelativePath()` rejects `\` and `..` segments; `MeshProxy` increments `failoverCount` only on actual failover transitions rather than every steady-state standby connection; and Usage Example 2 comments in `README.md` were cleaned of literal backticks.

## [1.0.9] - 2026-12-28

### Fixed

- **Aligned `ClusterFailoverClient.requestWithFailover()` with `isDefinitePreAcceptFailure()` on HTTP `409`/`412`/`423` (`src/transport/cluster-client.ts`):** `ClusterFailoverClient` now delegates 4xx pre-accept classification directly to `isDefinitePreAcceptFailure()`, so `409 Conflict`, `412 Precondition Failed`, and `423 Locked` fail closed on mutating requests with `definitePreAcceptFailure: false` instead of throwing `definitePreAcceptFailure: true`.
- **Strict IPv4 validation for all-numeric hostnames (`src/transport/mesh-proxy.ts`):** `isValidHost()` now validates hosts with all-numeric final labels via `node:net`'s `isIPv4()`, rejecting invalid numeric hosts such as `999.999.999.999`, `1.2.3`, and `123`.
- **Fail-closed option validation, fenced pre-send ambiguity, and manual trigger nonce idempotency (`src/effects/gateway.ts`, `src/transport/cluster-client.ts`, `src/workflows/recurring-job.ts`):** `ExternalEffectsGateway` (`leaseDurationMs`) and `ClusterFailoverClient` (`maxResponseBytes`) now throw `RangeError` on invalid values instead of falling back silently; a fenced-out `definiteNotSent` error surfaces `RetryableEffectError({ ambiguous: true })` (or `ambiguous_hold`) instead of claiming `{ ambiguous: false }`; and `triggerRecurringJobOnce()` deduplicates replayed manual `nonce` values without double-counting counters.
- **Live PostgreSQL & SQL-contract lease-expiry tests and README layout polish (`tests/`, `README.md`):** Added end-to-end `ClusterFailoverClient` `409`/`412`/`423` tests, SQL-contract and live PostgreSQL 17 tests for `requireExpiredLease` and expired-lease `renewAttemptLease()` rejection, wrapped long lines in Usage Example 1 to avoid horizontal scrolling at 1440px, and switched the architecture Mermaid diagram to top-down layout with clean spacing from GitHub's zoom overlay.

## [1.0.8] - 2026-12-28

### Fixed

- **Lease-expiry fencing on `renewAttemptLease()` and expired-lease `markAmbiguousHold()` (`src/effects/ledger.ts`, `src/effects/gateway.ts`, `src/effects/types.ts`):** `renewAttemptLease()` now requires an active (non-expired) lease so a stalled worker can never revive an expired lease, and recovery-path `markAmbiguousHold(..., { requireExpiredLease: true })` enforces `lease_expires_at <= now` so an active renewed lease on `at_most_once_strict` cannot be forced into a false `ambiguous_hold`.
- **Zero-lock index bootstrap on rolling restarts (`src/effects/ledger.ts`):** `PostgresEffectLedger.ensureSchema()` now checks `pg_indexes` read-only before executing `CREATE INDEX IF NOT EXISTS`, avoiding unnecessary `ShareLock` acquisition on already-migrated tables alongside the `information_schema.columns` check.
- **Ambiguous conflict HTTP status helper (`src/transport/cluster-client.ts`, `README.md`):** Excluded `409 Conflict`, `412 Precondition Failed`, and `423 Locked` from `isDefinitePreAcceptFailure()` and Usage Example 1's `definiteNotSent` fast-path *(end-to-end `ClusterFailoverClient.requestWithFailover()` alignment completed in `v1.0.9`)*.
- **Strict RFC 4291 IPv6 literal validation & workflow cleanup (`src/transport/mesh-proxy.ts`, `src/workflows/obligation.ts`):** Replaced the permissive IPv6 character-class regex in `isValidHost()` with `node:net`'s `isIPv6()` and removed an unreachable defensive branch in `runObligationWorkflow()`.

## [1.0.7] - 2026-12-28

### Fixed

- **Strict redirect rejection & non-blank idempotency key validation (`src/transport/cluster-client.ts`):** `ClusterFailoverClient` now passes `redirect: "error"` on every `fetch()` call (including `probeNodes`) so HTTP `301`/`302`/`303`/`307`/`308` responses never silently rewrite `POST` to `GET` or forward `idempotency-key`/custom headers to another host, and `postIdempotent()` rejects empty or whitespace-only `idempotencyKey` values fail-closed.
- **Lock-free rolling-restart schema bootstrap (`src/effects/ledger.ts`):** `PostgresEffectLedger.ensureSchema()` now checks `information_schema.columns` before issuing `ALTER TABLE ... ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ`, avoiding unnecessary `ACCESS EXCLUSIVE` table locks during rolling restarts against already-migrated tables.
- **Strict definitive readback promotion & ledger default lease parity (`src/effects/gateway.ts`, `src/effects/ledger.ts`):** `ExternalEffectsGateway` now requires `rb.found && rb.definitive` before promoting an effect to `confirmed_via_readback` (failing closed on contradictory `{ found: true, definitive: false }` responses), and `InMemoryEffectLedger.beginAttempt()` now defaults omitted lease durations to `30_000 ms` matching `PostgresEffectLedger`.
- **RFC 1035/1123 host label validation & README code-block wrapping (`src/transport/mesh-proxy.ts`, `README.md`):** `isValidHost()` now rejects leading/trailing dots, empty labels, and invalid label hyphens (e.g. `.evil`, `a..b`), and two long lines in Usage Example 1 were wrapped to prevent horizontal clipping at 1440px.

## [1.0.6] - 2026-12-28

### Fixed

- **Strict fail-closed mutating failover (`src/transport/cluster-client.ts`):** `ClusterFailoverClient` now stops immediately on the first ambiguous mutating failure (`502`, `504`, `500`, `408`, `429`, `503` unless `treat503AsPreAccept: true`, or ambiguous network/timeout error) instead of re-POSTing to remaining endpoints, while preserving automatic failover for definite pre-accept errors (`ECONNREFUSED`/`ENOTFOUND`/opt-in `503`) and all read-only `GET` requests.
- **Full `(scope, entityId, channel)` binding on caller-supplied `idempotencyKey` (`src/effects/gateway.ts`, `src/effects/ledger.ts`):** Both `ExternalEffectsGateway` and both ledgers (`InMemoryEffectLedger`, `PostgresEffectLedger`) now verify `scope`, `entityId`, and `channel` alongside `contentSha256` and `deliveryClass`, preventing cross-tenant/cross-channel cache leaks when callers supply custom keys.
- **Complete PostgreSQL 17 reserved keyword set & `InMemoryEffectLedger` lease validation parity (`src/effects/ledger.ts`):** Expanded `PG_RESERVED_IDENTIFIERS` to all PostgreSQL 17 reserved keywords (`join`, `cross`, `outer`, `inner`, `full`, `natural`, `like`, `ilike`, `concurrently`, `current_schema`, `authorization`, `binary`, `freeze`, etc.), and aligned `InMemoryEffectLedger.beginAttempt()` to throw `RangeError` on non-positive/non-finite `leaseDurationMs` matching `PostgresEffectLedger`.
- **Issue template & README polish (`.github/ISSUE_TEMPLATE/bug_report.yml`, `README.md`, `SECURITY.md`):** Updated the bug report template flag from `--seed` to `--start-seed`, removed raw Markdown backticks inside the TypeScript code example comment, and tightened the Architecture overview table.

## [1.0.5] - 2026-12-28

### Fixed

- **Sparse-array canonical JSON & fail-closed idempotency-key digests (`src/effects/gateway.ts`):** Iterated arrays by index in `canonicalJson()` so sparse array holes serialize deterministically as `{"$undefined":true}` (valid JSON, never `"[1,,3]"`), and enforced `normalizeContentSha256()` fail-closed inside `computeEffectIdempotencyKey()`.
- **PostgreSQL identifier guard & multi-way catalog race retries (`src/effects/ledger.ts`):** Rejected PostgreSQL reserved keywords in schema/table identifier validation and upgraded `PostgresEffectLedger.ensureSchema()` to retry SQLSTATE `23505` catalog races up to 6 attempts with bounded backoff for 3+ concurrent cold starts.
- **Transport endpoint validation & probe listener deduplication (`src/transport/cluster-client.ts`, `src/transport/mesh-proxy.ts`):** Validated every `ClusterFailoverClient` endpoint in the constructor (`http:`/`https:` scheme, valid hostname, no embedded credentials or query/fragment) and deduplicated `end`/`close` socket listeners in `probeUpstreamHttp2Health()`.
- **Release supply-chain & documentation polish (`.github/workflows/release.yml`, `README.md`):** Scoped release workflow permissions strictly to the release job (`permissions: {}` at top level), extracted release notes dynamically from `CHANGELOG.md`, documented `gh attestation verify` and optional `pg` peer installation, added the CodeQL badge, and distinguished deterministic `4xx` (`EffectAdapterError`) from ambiguous `5xx` errors in Usage Example 1.

## [1.0.4] - 2026-12-28

### Fixed

- **Linear-time endpoint normalization (`src/transport/cluster-client.ts`):** Replaced the trailing-slash regular expression in `ClusterFailoverClient` with an `O(n)` character scan (`trimTrailingSlashes`), resolving CodeQL `js/polynomial-redos`.

## [1.0.3] - 2026-12-28

### Fixed

- **Dependabot Bun ecosystem, CodeQL, & Node 24-native Actions (`.github/dependabot.yml`, `.github/workflows/`):** Switched `.github/dependabot.yml` from `npm` to `bun` so `bun.lock` updates run cleanly, added SHA-pinned CodeQL static analysis (`javascript-typescript` and `actions`), and bumped `actions/checkout` (`v7.0.1`), `actions/setup-node` (`v7.2.0`), and `actions/attest-build-provenance` (`v4.2.2`) to eliminate Node 20 deprecation warnings.
- **Concurrent confirmation consistency (`src/effects/gateway.ts`):** When a `readback_verified` adapter has no `readback` handler and a concurrent worker confirms the row before `markAmbiguousHold`, `ExternalEffectsGateway.execute()` now returns `confirmed_cached` immediately (matching `at_most_once_strict`).
- **Documentation accuracy & layout (`README.md`):** Aligned the headline DST wall-time note (`~2–4s`) with the measured benchmark and CI timings, and tightened the architecture diagram into a compact horizontal flow.

## [1.0.2] - 2026-12-28

### Fixed

- **Pure replay-safe recurring hooks (`src/workflows/recurring-job.ts`):** Wrapped both `ctx.recordAudit()` (`recurring_audit:<windowKey>`) and `ctx.onAlertSync()` (`recurring_alert:<windowKey>`) inside `ctx.runStep()`, and removed all remaining direct `Date.now()` calls from `src/workflows/` so every recurring job runs strictly over `DurableExecutionContext`.
- **Per-leg payload binding & case-insensitive SHA-256 normalization (`src/workflows/obligation.ts`, `src/effects/gateway.ts`):** Derived each obligation leg's `contentSha256` from `(parentContentSha256, legId, channel, payload)` so mutating a single leg's payload cannot silently reuse another leg's digest, and canonicalized valid 64-hex `contentSha256` inputs to lowercase across both `ExternalEffectsGateway` and `runObligationWorkflow`.
- **PostgreSQL ledger lifecycle & hold-state hygiene (`src/effects/ledger.ts`):** Scoped `PostgresEffectLedger.ensureSchema()` deduplication per ledger instance (removing the global `WeakMap` so a fresh ledger over a reused `Pool` cleanly re-verifies DDL after out-of-band table recreation) and tightened `markHoldNotified()` in both `InMemoryEffectLedger` and `PostgresEffectLedger` to mutate strictly `status = 'ambiguous_hold'` rows.
- **Fail-closed HTTP `503` default (`src/transport/cluster-client.ts`):** Changed `isDefinitePreAcceptFailure()` and `ClusterFailoverClient` to treat HTTP `503 Service Unavailable` as ambiguous (`false`) by default, with explicit opt-in `{ treat503AsPreAccept: true }` when an ingress guarantees pre-accept-only `503` responses.
- **Cross-version frozen lockfile & Node.js PG concurrency CI (`.github/workflows/ci.yml`, `bun.lock`, `examples/postgres-payment-and-webhook.ts`):** Normalized `bun.lock` to `lockfileVersion: 1` so both Bun `1.2.23` and Bun `1.5.0` enforce `bun install --frozen-lockfile` cleanly, expanded the Node.js 20/22 CI verification against live PostgreSQL 17 to cover 10-way concurrent races, active lease backoff, stale attempt fencing, and confirmed immutability, added a runnable live PostgreSQL example verified in CI, added `.github/dependabot.yml`, and refined `README.md` diagram & line widths for narrow desktop viewports.

## [1.0.1] - 2026-12-28

### Fixed

- **Quiet-hours obligation replay safety (`src/workflows/obligation.ts`):** Moved `gateway.inspectEffect()` inside `ctx.runStep()` and keyed quiet-hours reconcile steps per attempt (`leg:<id>:reconcile:a<attempts>`) so a night-1 `null` reconcile never shadows a night-2 post-commit recovery after morning re-execution.
- **Injective canonical hashing (`src/effects/gateway.ts`):** Escaped `$`-prefixed plain-object keys in `canonicalJson()` so tagged JS built-ins (`Date`, `bigint`, `RegExp`, `Uint8Array`, `Map`, `Set`, `undefined`, `NaN`/`±Infinity`) can never collide with plain JSON objects carrying `$date`/`$bigint`/etc.
- **Gateway lease & validation hardening (`src/effects/gateway.ts`, `src/effects/ledger.ts`):**
  - Recompute fresh attempt lease timestamps *after* `adapter.readback()` completes so slow readbacks never shrink the next attempt's lease budget.
  - Validate `intent.contentSha256` against a strict 64-character hex SHA-256 format (`Fail-closed`).
  - Wrap `ledger.markHoldNotified()` errors in `RetryableEffectError` for parity with Phase 2b `markConfirmed()`.
  - Anchor `hold_notified_at` in `PostgresEffectLedger.markHoldNotified()` to PostgreSQL `clock_timestamp()` when `clockSource: "database"`.
- **Replay-safe recurring custom tasks (`src/workflows/recurring-job.ts`):** Wrapped `mode: "custom_task"` `ctx.executeTask()` inside `ctx.runStep()` so crashes before `ctx.setState()` replay without double execution.
- **L4 HTTP/2 proxy reliability (`src/transport/mesh-proxy.ts`):** Fixed `rankUpstreamsForDial()` so expired-cooldown upstreams move to tier 1 (matching contract) and attached `close` listeners in `probeUpstreamHttp2Health()` so premature clean TCP closes settle immediately instead of waiting for `timeoutMs`.
- **Packaging, docs & supply-chain CI:** Disabled dangling `../src/` sourcemaps in `tsconfig.build.json`, declared optional `pg` peer dependency, aligned `SECURITY.md` identifier regex (`^[a-z_][a-z0-9_]{0,62}$`), pinned all GitHub Actions to 40-char commit SHAs, expanded CI to Node 20/22 (with subpath export + live `wrapPgPool` PostgreSQL 17 checks) and Bun 1.2/1.5, and added tag-triggered release workflow with SLSA build provenance attestation.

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
