# Changelog

All notable changes are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). Before v1.0.0, minor versions may break the API; breaking changes are listed under **Changed**.

## [Unreleased]

## [0.4.2] - 2026-12-19

Two fixes in the relay for a destination that is only partly down. No API change; the schema stays at version 2.

### Added

- [examples/kafka/gate.go](examples/kafka/gate.go): a `Publisher` wrapper that keeps unreachable Kafka partitions from stalling the healthy ones, and `scripts/partial.sh`, which measures it, also for slow partitions and outages of an hour. DESIGN §6 explains partial outages.

### Fixed

- After a full read window in which every key failed fast, the relay waited `PollInterval` before reading on. With a long backlog of keys that could not be delivered, those keys were due again before the relay got past them, and healthy keys behind them were starved. It now reads on at once when the failed keys are delayed for at least `PollInterval`.
- While the circuit breaker was open, the relay probed only the oldest message. If the destination came back for other keys but not for that one, for example a Kafka cluster with one partition still without a leader, no key was delivered until it did. Each probe now takes a different key. A partial outage alone could open the breaker, when a pass happened to hold only keys of the broken part.

## [0.4.1] - 2026-12-19

Documentation and examples only: the library behaves as in v0.4.0, and the schema stays at version 2. If a consumer deduplicates by `Delivery.Seq`, read the entry under Fixed.

### Added

- The Kafka soak test runs against three replicated brokers with `BROKERS=3`, killing one or two at a time. `examples/kafka/cmd/fence` shows what Kafka transactions do and do not fence when a leader is paused.

### Changed

- README, Limitations, is split into what consumers must handle, what the design trades for order, and what has not been verified. The notes on `Wake` and isolation levels moved to Operations, and `LockClass` to Upgrading. New: messages are only as durable as the database's commits.

### Fixed

- The documentation of `Delivery.Seq` in v0.4.0 said that a failover never moves it back. It does when committed transactions are lost: promoting an asynchronous standby that was behind, or a crash with `synchronous_commit = off`. Consumers that deduplicate by `Seq` then drop new messages without an error. The README now says when this happens and how to move the sequence forward; `bench/experiments/seq_failover.sh` measures it.

## [0.4.0] - 2026-12-19

The schema stays at version 2; no migration is needed.

### Added

- [examples/kafka](examples/kafka): a Kafka publisher with franz-go, in its own module, checked with `publishertest` against an in-process Kafka, and a soak test that runs producer, two relays and a verifying consumer against PostgreSQL 18 and Kafka 4.4 for hours while Kafka, the leader and PostgreSQL are killed. CI runs the example's tests.
- `Stats.SlotXminAge`: the age, in transactions, of the oldest xmin a replication slot holds. A slot of a standby with `hot_standby_feedback` keeps it after the standby is gone, holding back vacuum with no session to see.
- The relay's goroutines carry the pprof labels `outboxpg=relay` and `outboxpg_schema=<schema>`, so CPU and goroutine profiles separate the relay from the application.
- `Outbox.CheckPrivileges` checks the privilege rules that `Migrate` does not enforce: the owner of `enqueue()` is not a superuser, no other role holds `INSERT` on `messages` (table-level or on some columns), no role but a superuser is a member of the owner, and `PUBLIC` may not execute `enqueue()`. It returns an error wrapping the new `ErrUnsafePrivileges` that lists every finding.
- Package `publishertest` checks a `Publisher` against the parts of its contract a test can observe: concurrent keys, a cancelled context, a rejected message (must be `Permanent`), a silent destination (must return when the context ends) and an outage (must not be `Permanent`). Fault hooks are optional.
- `Event.Class` says how the relay treated the failure of an `EventFailed` or `EventDead`: `FailureTransient`, `FailurePermanent`, `FailureRetryAfter`, `FailureUnavailable`, or `FailureAborted` when the relay cancelled the publish itself. `FailureClass.String` gives a stable metric label, so observers no longer classify errors again.
- `Delivery.Seq`: the message's position in its schema's queue. It grows with commit order within a key and stays the same on every attempt, so a consumer can deduplicate a key by keeping the highest `Seq` it applied, instead of every ID. It has gaps, compares only within one schema, and a point-in-time recovery or restore can move it back. The Kafka example sends it in the `outbox-seq` header.
- `ClassOf(err)` returns the class that `Permanent`, `RetryAfter` or `Unavailable` gave to an error, so a publisher's tests can check its classification.

### Changed

- `TestReleasedMigrationsUnchanged` pins the SHA-256 of each released migration, so an edit of a released one fails CI. The pinned values match every tag since each version's release.
- README and DESIGN say to call `Stats` on the primary (it fails on a hot standby, which cannot read the UNLOGGED lease table) and how to shard by schema when one leader is not enough.

### Fixed

- A leader cut off from the database could keep publishing up to one `LeaseRenew` past its local expiry (`LeaseTTL − LeaseRenew` after the last good renewal), because it checked only when a renewal returned, on renew ticks. With the defaults the local expiry falls between ticks, so 2 of the 3 s safety margin were lost. A timer now ends the term at the local expiry, and a renewal never runs past it. The leader still stopped before the database expired the lease.

## [0.3.0] - 2026-12-18

### Added

- `Event.Duration` is set for `EventFailed`: how long the failed publish took, including the wait for `PublishTimeout`. Before, it was zero, so a publisher that timed out looked the same as one that failed at once.

### Changed

- CI runs the integration tests through PgBouncer 1.26.2 in transaction mode. README, Compatibility, says how to configure pgx behind such a pooler.

### Fixed

- The relay's read sorted the whole backlog when `holds` and `delays` had never been analyzed, which autovacuum may never do because they change only on failures: 98–117 ms instead of 1.1–1.3 ms per read with 200k messages waiting. `Migrate` now analyzes the outbox tables when one of them has no statistics, as after a fresh install or a restore, and `SchemaSQL` ends with the same `ANALYZE`.
- `Stats.OldestTransaction` counts prepared transactions (`pg_prepared_xacts`), from `PREPARE TRANSACTION`. A forgotten one holds back vacuum and slows the relay's reads with no session in `pg_stat_activity`, so it reported 0.

## [0.2.1] - 2026-12-18

### Changed

- Documented that `Migrate` does not check that the schema owner is not a superuser, and does not revoke column-level `INSERT` grants on `messages` or grants made after it ran, with a query that lists every role that can insert directly.

## [0.2.0] - 2026-12-18

### Added

- Schema version 2. `enqueue()` locks keys in the `LockClass` recorded when `Migrate` ran, so producers with different `Config.LockClass` no longer miss each other's locks and publish a key out of order. Its `lock_class` argument is ignored but kept, so v0.1.x producers still work.
- The relay re-checks the schema version when it acquires the lease and on every renewal, at no extra round trip. A migration to a version this build cannot run on cancels in-flight publishes, releases the lease, and ends `Run` with `ErrSchemaVersion`.
- `Outbox.MigrationSQL(v)` returns the step from schema version v−1 to v, for upgrades with goose, atlas or golang-migrate.
- A build runs on a newer schema version when that version's `min_reader` admits it (docs/DESIGN.md §9.1). `Migrate` then does nothing, instead of returning `ErrSchemaVersion`.

### Changed

- **Breaking:** schema version 2 makes `enqueue()` `SECURITY DEFINER`, revokes `INSERT` on `messages` from every role but the schema owner, and revokes `EXECUTE` on `enqueue()` from `PUBLIC`. Direct inserts into `messages` fail; `Enqueue` is the only way in. The schema owner must not be a superuser. `GrantSQL` no longer grants the producer `INSERT` or the sequence. See README, Upgrading.
- `Migrate` sets a 2 s `lock_timeout` and retries lock timeouts and deadlocks, so a migration that alters a table in use cannot stall producers for longer than that.
- `Migrate` serialises on a lock of its own per schema, no longer on (`LockClass`, 0).
- The operator functions (`ListDead`, `Requeue`, `Discard`, `ForceResign`, `Stats`) check the schema version first, at the cost of one round trip, and return `ErrNotMigrated` or `ErrSchemaVersion`.
- `Relay.Run` returns a permission error (`42501`) at start instead of retrying it forever.

### Fixed

- `GrantSQL` quotes role names whose names contain `__S__` or `__LOCKCLASS__` correctly. It used to render the schema into them, which broke the quoting.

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

[Unreleased]: https://github.com/mantn235/outboxpg/compare/v0.4.2...HEAD
[0.4.2]: https://github.com/mantn235/outboxpg/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/mantn235/outboxpg/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/mantn235/outboxpg/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/mantn235/outboxpg/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/mantn235/outboxpg/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/mantn235/outboxpg/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/mantn235/outboxpg/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/mantn235/outboxpg/releases/tag/v0.1.0
