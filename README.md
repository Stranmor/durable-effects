# durable-effects

**Two-phase external effects gateway with lease-guarded readback-first reconciliation, attempt fencing, cronless epoch-fenced scheduler, L4 HTTP/2 failover proxy, and Deterministic Simulation Testing (DST) in TypeScript.**

[![CI](https://github.com/Stranmor/durable-effects/actions/workflows/ci.yml/badge.svg)](https://github.com/Stranmor/durable-effects/actions/workflows/ci.yml)
[![CodeQL](https://github.com/Stranmor/durable-effects/actions/workflows/codeql.yml/badge.svg)](https://github.com/Stranmor/durable-effects/actions/workflows/codeql.yml)
[![Release](https://img.shields.io/github/v/release/Stranmor/durable-effects?display_name=tag)](https://github.com/Stranmor/durable-effects/releases)
[![Runtime: Node 20+ / Bun 1.2+](https://img.shields.io/badge/runtime-Node%2020%2B%20%7C%20Bun%201.2%2B-blue.svg)](package.json)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Built for production AI agent runtimes, payment/payout pipelines, and distributed workflows where calling an external API twice (or silently dropping an in-flight side effect on worker crash) is unacceptable. Works on **Bun `>= 1.2`** and **Node.js `>= 20`** (`ESM` + `.d.ts` build).

---

## The Problem: The Post-Commit Crash Gap

Standard retry loops—and even durable workflow engines—share a classic blind spot when calling external systems (payment rails, webhooks, messaging APIs, CRMs, AI tool calls):

1. Your worker sends a request to an external API.
2. The remote system **accepts and commits** the mutation.
3. Before the HTTP ACK reaches your worker (or before your worker commits its journal step), TCP resets, an upstream proxy returns `502`/`504`, or the worker receives `SIGKILL`.
4. Your orchestrator retries—and executes a **duplicate external side effect** (or two overlapping workers race mid-flight and write twice).

`durable-effects` closes this gap with a strict two-phase protocol persisted in PostgreSQL before any network I/O, active execution leases with explicit lease renewal (`ctx.renewLease()`) + ledger attempt fencing, explicit delivery classes per external target, and a seeded chaos simulator that proves zero duplicates across 1,500 brutal virtual days in a few seconds (~2–4s).

---

## Architecture at a Glance

```mermaid
flowchart LR
  Caller["Worker /\nAI Agent"] -->|"1. Prepare"| PG[("PG Ledger\nin_flight + lease")]
  PG -->|"2. Lease N"| Ext["External API"]
  Ext -->|"ACK"| Confirm["Fenced Commit\n(confirmed)"]
  Ext -.->|"Drop / SIGKILL"| RB{"3. After Lease:\nReadback First"}
  RB -->|"Found"| Reconciled["confirmed_\nvia_readback"]
  RB -->|"Absent"| CAS["CAS N+1"]
  CAS -.->|"Retry"| Ext
  RB -->|"Unknown / Strict"| Hold["ambiguous_hold\n+ Alert"]
  Confirm --> Safe(["0 Duplicate\nExternal Writes"])
  Reconciled --> Safe
  Hold --> Safe
```

| Module | Path | What It Guarantees |
|---|---|---|
| **External Effects Gateway & Ledger** | `src/effects/` | Persists `in_flight_unknown` + active execution lease (`lease_expires_at`, anchored to PostgreSQL `clock_timestamp()` by default to eliminate multi-host worker clock skew) via `INSERT ... ON CONFLICT DO NOTHING` *before* network I/O; blocks overlapping concurrent workers during live leases; enforces readback-first recovery, lease-guarded CAS takeover (`expectedAttemptCount`), attempt-fenced completion writes, `confirmed` immutability across all ledger methods, collision-free keys, at-least-once retryable `onAmbiguousHold` (`hold_notified` on `ambiguous_hold` rows only), case-normalized `contentSha256`, and fail-closed `deliveryClass` binding. Runtime-agnostic `SqlExecutor` (`wrapBunSql`, `wrapPgPool`). |
| **Pure Durable Workflows** | `src/workflows/` | `runObligationWorkflow` (multi-leg delivery with per-leg payload-bound `contentSha256`, lock-free `scheduleWakeup` cancellation, configurable `isCancellationError`, and verified `finalizing` barrier), `evaluateQuietHours` (fixed-offset timezone window math), and `RecurringJob` (cronless epoch-fenced scheduler with monotonic `generation`, monotonic window high-water mark rejecting delayed out-of-order ticks, and replay-safe `ctx.runStep()` wrapping for tasks, audits, and alerts). |
| **Typed Contract Registry** | `src/contracts/` | Zod-validated event/obligation router with compile-time exhaustive handler checks (`ExhaustiveContractHandlers` + `assertNever`) and explicit `tombstones` blocking retired legacy queues. |
| **L4 HTTP/2 Failover Proxy & Client** | `src/transport/` | Transparent TCP/h2c proxy with real HTTP/2 `GET /_healthz` readiness probing (catches frozen event loops with open TCP sockets), symmetric race-safe 3-tier circuit breaker (`mergeProbeResult`), TCP keep-alive & idle timeouts, connection backpressure, and `ClusterFailoverClient` preserving `definitePreAcceptFailure` (failing closed on `502`/`503`/`504`/timeouts — with opt-in `treat503AsPreAccept` — and on post-`200 OK` body failures for mutating requests, never blindly re-POSTing). |
| **Deterministic Chaos Simulator (DST)** | `src/dst/` | Seeded `xoshiro128**` PRNG + virtual clock + 3-node quorum & network-partition fault model injecting node kills, symmetric partitions, post-commit TCP drops, worker `SIGKILL`s, and replay determinism checks (`ReplayDeterminismError`) with bit-for-bit SHA-256 `stateHash` verification. |

Deep dive: see [ARCHITECTURE.md](./ARCHITECTURE.md).

---

## Three Explicit Delivery Classes

Instead of pretending every third-party API supports idempotency keys, each adapter declares its true remote semantics (callers cannot downgrade an adapter's class via `intent.deliveryClass`):

| Class | Behavior on Interrupted `in_flight_unknown` Retry (After Lease Expiry/Release) | Behavior if Readback Fails / Times Out |
|---|---|---|
| `readback_verified` | Queries remote system via `adapter.readback()` **first**. If found -> `confirmed_via_readback` (0 duplicate writes). Re-executes via atomic CAS **only** if `found: false && definitive: true`. | **Fails closed**: throws `RetryableEffectError` and keeps `in_flight_unknown` so readback is retried later (never blind-writes). |
| `at_most_once_strict` | Optional readback if supported; otherwise transitions immediately to `ambiguous_hold` and retries `onAmbiguousHold` with at-least-once delivery (`hold_notified`) without ever re-writing externally. | Transitions to `ambiguous_hold` (`requiresRepair: true`). Never blind-retries irreversible actions. |
| `idempotent_native` | Optional readback check, then atomic CAS takeover and safe re-execution with the exact same `idempotencyKey`. | Proceeds safely using the remote target's native idempotency key. |

While an active attempt still holds a live lease (`now < leaseExpiresAtIso`), concurrent workers back off cleanly with `RetryableEffectError` instead of racing into a duplicate write or tripping a false `ambiguous_hold`.

---

## Quick Start

### Install from Release Tarball (Node.js `>= 20` / Bun `>= 1.2`)

Every release publishes a prebuilt ESM + `.d.ts` tarball, `SHA256SUMS`, and Sigstore/SLSA v1 build provenance attestations on [GitHub Releases](https://github.com/Stranmor/durable-effects/releases):

```bash
BASE="https://github.com/Stranmor/durable-effects/releases/download/v1.0.5"
curl -fsSLO "${BASE}/durable-effects-1.0.5.tgz"
curl -fsSLO "${BASE}/SHA256SUMS"
sha256sum -c SHA256SUMS
gh attestation verify durable-effects-1.0.5.tgz --repo Stranmor/durable-effects
gh attestation verify SHA256SUMS --repo Stranmor/durable-effects

# Node.js (add optional peer `pg` if using `wrapPgPool`)
npm install ./durable-effects-1.0.5.tgz pg

# Bun (built-in `bun` SQL driver works with `wrapBunSql` without `pg`)
bun add ./durable-effects-1.0.5.tgz
```

### Build & Run from Source

Requires [Bun](https://bun.sh) (`>= 1.2`) for running the test suite, and ships a standard ESM + `.d.ts` build (`dist/`) verified on **Node.js `>= 20`** (`wrapPgPool` for `node-postgres`).

```bash
git clone https://github.com/Stranmor/durable-effects.git
cd durable-effects
bun install

# 1. Strict TypeScript check & Node.js ESM build
bun run typecheck && bun run build

# 2. Unit, Property-Based (fast-check), Transport & Chaos tests
bun test

# 3. Runnable post-commit crash demo
bun run demo

# 4. Run 1,500 virtual days of BRUTAL chaos + bit-for-bit replay check
bun run dst

# 5. Or run the compiled CLI directly on Node.js >= 20
node dist/cli.js dst --seeds=10 --days=30 --brutal --verify-replay
```

### Live PostgreSQL Example & Integration Test

To run the standalone PostgreSQL example (`examples/postgres-payment-and-webhook.ts`) and live PostgreSQL test suite (10-way concurrent `INSERT ... ON CONFLICT DO NOTHING` race, active lease blocking, lease-expired CAS takeover, attempt fencing, `planned`/`failed_retryable` transitions, `confirmed` immutability, `wrapPgPool`, and full `ExternalEffectsGateway` recovery against a real PostgreSQL instance using an auto-created & auto-dropped temporary schema):

```bash
DATABASE_URL="postgres://user:pass@127.0.0.1:5432/mydb" \
  bun examples/postgres-payment-and-webhook.ts
TEST_DATABASE_URL="postgres://user:pass@127.0.0.1:5432/mydb" bun test
```

---

## Measured DST Output (50 Seeds × 30 Virtual Days = 1,500 Brutal Days)

```text
$ bun src/cli.ts dst --seeds 50 --days 30 --brutal --verify-replay

durable-effects DST (50 seeds × 30 virtual days = 1500 days, BRUTAL chaos)
──────────────────────────────────────────────────────────────────────────────
  Wall time:                2531 ms
  Obligations converged:    4500 (10760 external effects, 2946 wallet entries)
  Faults injected:          2369 node kills | 1353 partitions | 6123 worker SIGKILLs
                            5030 post-commit TCP drops | 3488 duplicate triggers
  Safeguards triggered:     3106 readback saves (prevented dupes)
                            486 strict holds | 1541 lease backoffs
  Invariant violations:     0
  Seed #1001 stateHash:     459623ed33e6b2bcd8ca17d2e0492c53...
  Bit-for-bit replay match: YES (exact SHA-256 match)
──────────────────────────────────────────────────────────────────────────────
```

*(Wall time is typically ~1.6–7s depending on CPU load.)*

Every run asserts **2 continuous per-tick invariants** (zero duplicate external effects, exact integer-cent wallet balance & append-only ledger conservation) + **5 post-drain ground-truth invariants** (quiet-hours compliance, zero lost obligations, zero stuck finalization callbacks, readback-verified delivery completeness, mandatory escalation of every `ambiguous_hold`) + **bit-for-bit replay determinism** (**8 checks total**). Inside the single-threaded DST event loop, `lease backoffs` exercises contention against unreleased mid-flight crash leases (while simultaneous overlapping async workers are covered directly in `tests/dst-chaos.test.ts` and `tests/effects-gateway.pbt.test.ts`).

---

## Usage Examples

### 1. Payment / Webhook Gateway on PostgreSQL

```ts
import { Pool } from "pg"; // or `import { SQL } from "bun"` with `wrapBunSql`
import {
  ExternalEffectsGateway,
  PostgresEffectLedger,
  computeCanonicalContentSha256,
  wrapPgPool,
  type EffectAdapterError,
} from "durable-effects";

type Channel = "webhook_dispatch" | "wire_payout";

const ledger = new PostgresEffectLedger<Channel>(
  wrapPgPool(new Pool({ connectionString: process.env.DATABASE_URL })),
  { schema: "public" },
);

const gateway = new ExternalEffectsGateway<Channel>({
  ledger,
  leaseDurationMs: 30_000,
  onAmbiguousHold: async ({ idempotencyKey, error }) => {
    // If this alert fails, the gateway surfaces RetryableEffectError and retries
    // ONLY the notification on the next attempt — never the external write.
    await notifyPagerDuty({ idempotencyKey, error });
  },
  adapters: {
    webhook_dispatch: {
      channel: "webhook_dispatch",
      deliveryClass: "readback_verified",
      execute: async (intent, idempotencyKey) => {
        const res = await fetch("https://partner.example/hooks", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "idempotency-key": idempotencyKey,
          },
          body: JSON.stringify(intent.payload),
        });
        if (!res.ok) {
          const err: EffectAdapterError = new Error(`HTTP ${res.status}`);
          if (res.status >= 400 && res.status < 500 && res.status !== 408 && res.status !== 429) {
            // Deterministic 4xx rejection: side effect definitely did not commit remotely.
            err.definiteNotSent = true;
            err.terminal = true;
          }
          // 5xx, 408, 429, or network errors stay ambiguous so the next attempt runs readback first.
          throw err;
        }
        const data = (await res.json()) as { id: string };
        return { externalId: data.id, externalUrl: null };
      },
      readback: async (_intent, record) => {
        const q = encodeURIComponent(record.idempotencyKey);
        const res = await fetch(`https://partner.example/hooks?key=${q}`);
        if (!res.ok) {
          return { found: false, definitive: false, detail: `HTTP ${res.status}` };
        }
        const data = (await res.json()) as { id?: string };
        return data.id
          ? { found: true, definitive: true, externalId: data.id }
          : { found: false, definitive: true };
      },
    },
    wire_payout: {
      channel: "wire_payout",
      deliveryClass: "at_most_once_strict",
      execute: async (intent) => {
        const txId = await submitWireTransfer(intent.payload);
        return { externalId: txId, externalUrl: null };
      },
    },
  },
});

const payload = { invoiceId: "inv_401", amountCents: 19_900 };
const outcome = await gateway.execute({
  scope: "tenant-acme",
  entityId: "inv_401",
  channel: "webhook_dispatch",
  contentSha256: computeCanonicalContentSha256(payload),
  payload,
});
```

### 2. Guarding Autonomous AI Agent Tool Calls

When an LLM agent retries a tool call after a context retry, timeout, or worker restart, wrapping mutating tools (`send_email`, `issue_refund`, `create_crm_deal`) behind `ExternalEffectsGateway` binds each side effect to a canonical `contentSha256` and guarantees it executes at most once:

```ts
const toolPayload = {
  to: "ops@client.example",
  subject: "Invoice #401",
  body: "Payment received.",
};

const toolOutcome = await agentEffectsGateway.execute({
  scope: `agent:${sessionId}`,
  entityId: `step:${stepId}:send_email`,
  channel: "email_send", // declared `at_most_once_strict` or `readback_verified`
  contentSha256: computeCanonicalContentSha256(toolPayload),
  payload: toolPayload,
});
// On agent loop replay -> returns `confirmed_cached` immediately (0 duplicate emails).
```

---

## Design Trade-Offs & Non-Goals

- **Not a workflow engine replacement.** `durable-effects` is a library of pure state machines, a PostgreSQL effects ledger, transport primitives, and a DST harness. Pair it with Restate, Temporal, DBOS, or a PostgreSQL job worker for durable execution persistence.
- **Lease duration vs. external fencing boundary.** As in Martin Kleppmann's fencing-token analysis, `expectedAttemptCount` fences the **ledger row**, not an arbitrary third-party server that ignores fencing tokens. Configure `leaseDurationMs` comfortably above the external API's worst-case HTTP timeout—or call `ctx.renewLease()` (passed as the 3rd argument to `adapter.execute(intent, idempotencyKey, ctx)`) during long-running operations—and forward `idempotencyKey` / `ctx.attemptCount` whenever the remote API supports native idempotency or fencing.
- **No magic around broken third-party APIs.** If an upstream API supports neither idempotency keys nor queryable readback, exact-once delivery across arbitrary network partitions is mathematically impossible. `at_most_once_strict` makes that trade-off explicit by halting into `ambiguous_hold` + at-least-once escalation (`onAmbiguousHold` should be idempotent in case a worker crashes between callback delivery and persisting `hold_notified`) rather than silently corrupting state.
- **Quorum fault model scope.** `SimulatedClusterWorld` models a 3-node majority-quorum availability & symmetric network-partition matrix (quorum loss, recovery, mid-flight worker SIGKILLs, post-commit TCP drops), not full Raft wire protocol (log replication terms / AppendEntries / stale-leader reads).
- **Readback freshness responsibility.** Adapters implementing `readback()` must only return `{ found: false, definitive: true }` when they have affirmatively proven absence (clean `200` against an authoritative endpoint). Any timeout, `5xx`, or eventual-consistency uncertainty must return `{ found: false, definitive: false }`.

---

## Changelog & Security

- Release notes: [CHANGELOG.md](./CHANGELOG.md)
- Security model & reporting: [SECURITY.md](./SECURITY.md)

## License

MIT — see [LICENSE](./LICENSE).
