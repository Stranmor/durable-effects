## Summary

- What changed and why?

## Verification

- [ ] `bun run typecheck && bun run build`
- [ ] `bun test` (including new regression / PBT tests)
- [ ] `bun run dst` (0 invariant violations + bit-for-bit replay match)
- [ ] `TEST_DATABASE_URL=... bun test` (if PostgreSQL ledger/SQL was touched)
