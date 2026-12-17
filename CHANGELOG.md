# Changelog

All notable changes are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). Before v1.0.0, minor versions may break the API; breaking changes are listed under **Changed**.

## [Unreleased]

### Added

- `Outbox.Enqueue` (pgx) and `Outbox.EnqueueSQL` (`database/sql` with the pgx stdlib driver): append messages in the caller's transaction, in one round trip, with a per-key advisory lock that makes per-key commit order hold.
- `Relay`: an embedded relay with a database lease, term-fenced failure writes, a byte- and row-bounded read window, per-key sequential publishing with bounded concurrency, idle backoff and `Wake`.
- Failure classes `Permanent`, `RetryAfter` and `Unavailable`; dead messages hold their key; a circuit breaker for broker outages.
- `ChainPublisher` for destinations that keep the order of pipelined sends.
- Operator API: `ListDead`, `Requeue`, `Discard`, `ForceResign`, `Stats`.
- `Migrate` (idempotent, safe to run concurrently) and `SchemaSQL` for external migration tools. Schema version 1.
- `ID`: UUIDv7 by default, `DeterministicID` (UUIDv5) for replays.
- `Observer` events for metrics and tracing.
- `GrantSQL` for least-privilege producer and relay roles.
