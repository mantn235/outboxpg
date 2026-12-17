# Changelog

All notable changes are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). Before v1.0.0, minor versions may break the API; breaking changes are listed under **Changed**.

## [Unreleased]

### Added

- `Outbox.MigrationSQL(v)` returns the step from schema version v−1 to v, for upgrades with goose, atlas or golang-migrate.
- A build runs on a newer schema version when that version's `min_reader` admits it (docs/DESIGN.md §9.1). `Migrate` then does nothing, instead of returning `ErrSchemaVersion`.

### Changed

- `Migrate` sets a 2 s `lock_timeout` and retries lock timeouts and deadlocks, so a migration that alters a table in use cannot stall producers for longer than that.
- `Migrate` serialises on a lock of its own per schema, no longer on (`LockClass`, 0).
- The operator functions (`ListDead`, `Requeue`, `Discard`, `ForceResign`, `Stats`) check the schema version first, at the cost of one round trip, and return `ErrNotMigrated` or `ErrSchemaVersion`.
- `Relay.Run` returns a permission error (`42501`) at start instead of retrying it forever.

## [0.1.1] - 2026-12-18

### Changed

- Documented that every producer of a schema must use the same `Config.LockClass`. A mismatch is not detected and can publish a key out of order.

## [0.1.0] - 2026-12-18

### Added

- `Outbox.Enqueue` (pgx) and `Outbox.EnqueueSQL` (`database/sql` with the pgx stdlib driver): append messages in the caller's transaction, in one round trip, with a per-key advisory lock that makes per-key commit order hold.
- `Relay`: an embedded relay with a database lease, term-fenced failure writes, a byte- and row-bounded read window, per-key sequential publishing with bounded concurrency, idle backoff and `Wake`.
- Failure classes `Permanent`, `RetryAfter` and `Unavailable`; dead messages hold their key; a circuit breaker for broker outages.
- Operator API: `ListDead`, `Requeue`, `Discard`, `ForceResign`, `Stats`.
- `Migrate` (idempotent, safe to run concurrently) and `SchemaSQL` for external migration tools. Schema version 1.
- `Message.ID` is a standard library `uuid.UUID`; `Enqueue` assigns `uuid.NewV7()` when it is zero.
- `Observer` events for metrics, tracing and logging.
- `GrantSQL` for least-privilege producer and relay roles.
- The `enqueue()` function runs with `search_path = pg_catalog, pg_temp`, so a caller's `search_path` cannot change what it resolves.

[Unreleased]: https://github.com/mantn235/outboxpg/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/mantn235/outboxpg/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/mantn235/outboxpg/releases/tag/v0.1.0
