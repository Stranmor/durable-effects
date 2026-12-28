# Security Policy

## Security Boundaries & Guarantees

`durable-effects` enforces strict safety invariants at the persistence and transport boundary:

- **SQL identifier safety:** PostgreSQL schema/table identifiers in `PostgresEffectLedger` are strictly validated against an ASCII identifier allowlist (`^[a-zA-Z_][a-zA-Z0-9_]*$`) before SQL construction; all data values are bound exclusively via parameterized queries.
- **Fail-closed payload & class binding:** Every idempotency key binds both canonical `contentSha256` and the adapter's declared `deliveryClass`. Callers cannot downgrade an adapter's delivery class via intent arguments, and conflicting payloads on an existing key fail closed.
- **No blind retries on ambiguous mutations:** `ClusterFailoverClient` never automatically re-POSTs mutating requests after `502`/`504`/timeout or post-`200 OK` body read failures; `ExternalEffectsGateway` treats non-definitive readbacks fail-closed.
- **Fencing boundary clarity:** Ledger attempt fencing (`expectedAttemptCount`) protects ledger state transitions. For third-party APIs that do not enforce fencing tokens, configure `leaseDurationMs` above worst-case upstream timeouts and call `ctx.renewLease()` on long-running work.

## Reporting a Vulnerability

Please report security issues privately rather than opening a public issue:

- **GitHub Security Advisories:** use the *Report a vulnerability* button on the repository Security tab.
- **Direct contact:** `stranmor@gmail.com` or via [stranmor.com](https://stranmor.com/).

Include reproduction steps, runtime (Bun/Node.js + PostgreSQL version), and impact assessment. Confirmed issues will be patched with regression tests before public disclosure.
