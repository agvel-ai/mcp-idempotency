# Changelog

## 0.1.0 (2026-12-28)

First version, for go-sdk v1.9.1.

- `Retry` (client) and `Dedupe` (server) middleware
- `OneShot`, `Repeatable` and `Transactional` tools, with `Check`, `StatusTool`
  and `ResolveOutcome`
- `NewKey` and `StepKey`
- Stores: `postgresstore`, `sqlitestore`, `filestore` and `MemoryStore`, with the
  `storetest` suite
