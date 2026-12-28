# Security Policy

## Security Boundaries & Guarantees

`durable-effects` enforces strict safety invariants at the persistence and transport boundary:

- **SQL identifier safety:** PostgreSQL schema/table identifiers in `PostgresEffectLedger` are strictly validated against an ASCII identifier allowlist (`^[a-z_][a-z0-9_]{0,62}$`) before SQL construction; all data values are bound exclusively via parameterized queries.
- **Fail-closed identity, payload & class binding:** Every idempotency key (derived or caller-supplied) binds `(scope, entityId, channel, contentSha256, deliveryClass)`. Callers cannot downgrade an adapter's delivery class or reuse an existing key across tenants, channels, entities, or conflicting payloads — mismatches fail closed.
- **No blind retries on ambiguous mutations:** `ClusterFailoverClient` fails closed immediately on `502`/`504`/timeout (and `503` unless `treat503AsPreAccept: true`) as well as post-`200 OK` body read failures for mutating requests, never automatically re-POSTing to another endpoint; `ExternalEffectsGateway` treats non-definitive readbacks fail-closed.
- **Fencing boundary clarity:** Ledger attempt fencing (`expectedAttemptCount`) protects ledger state transitions. For third-party APIs that do not enforce fencing tokens, configure `leaseDurationMs` above worst-case upstream timeouts and call `ctx.renewLease()` on long-running work.

## Reporting a Vulnerability

Please report security issues privately rather than opening a public issue:

- **GitHub Security Advisories:** use the *Report a vulnerability* button on the repository Security tab.
- **Direct contact:** `stranmor@gmail.com` or via [stranmor.com](https://stranmor.com/).

Include reproduction steps, runtime (Bun/Node.js + PostgreSQL version), and impact assessment. Confirmed issues will be patched with regression tests before public disclosure.
