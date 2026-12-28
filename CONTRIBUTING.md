# Contributing to durable-effects

Thank you for your interest in contributing to `durable-effects`.

## Development Setup

```bash
git clone https://github.com/Stranmor/durable-effects.git
cd durable-effects
bun install
```

## Verification Before Opening a Pull Request

Every change must pass strict TypeScript checks, ESM build, unit/PBT/chaos tests, and deterministic replay:

```bash
bun run typecheck
bun run build
bun test
bun run demo
bun run dst
node dist/cli.js dst --seeds 5 --days 10 --brutal --verify-replay
```

If you touch `src/effects/ledger.ts` or SQL queries, also verify against live PostgreSQL 17:

```bash
TEST_DATABASE_URL="postgres://durable_test@127.0.0.1:5432/durable_test_db" bun test
```

## Engineering Guidelines

- **Keep state machines pure:** Workflow modules in `src/workflows/` must perform all external I/O inside `ctx.runStep()` and never read wall-clock time directly (`ctx.nowMs()` only).
- **Test invariants, not just happy paths:** Add property-based tests (`fast-check`) or deterministic fault-injection regressions for every bug fix.
- **Security issues:** Never open a public issue for a vulnerability — see [SECURITY.md](./SECURITY.md).
