# outboxpg design

This document explains how outboxpg delivers committed messages in per-key commit order, why each part is shaped the way it is, and how the tests try to break it. The problem and the product decisions are in [PROBLEM.md](../PROBLEM.md); this document assumes them.

## 1. Model

- A **message** is appended by `Enqueue` inside the caller's transaction, into one table, `messages`, numbered by one sequence (`seq`).
- The **relay** is embedded in every replica of the service. A lease in the database elects one **leader**. The leader repeatedly runs a **pass**: read a window of rows, publish them, and delete what the broker acknowledged.
- Messages with the same non-empty **key** are published one after the other, in `seq` order. Different keys publish concurrently.

The whole design rests on one claim: **within a key, `seq` order is commit order, and the relay never publishes a row while an earlier row of its key is unpublished.**

The relay hands `seq` to the publisher as `Delivery.Seq`. A row keeps its `seq` through retries, a dead hold and a requeue, so every copy of a message carries the same number, and any copy that arrives after a later message of its key carries a lower one. A consumer can therefore deduplicate a key by keeping its highest applied `seq`. The promise is narrow on purpose: monotonic within a key and a schema, as long as the database keeps what it committed. A sequence with `CACHE 1` WAL-logs 32 values ahead, so a crash that loses no WAL moves it forward and leaves a gap. Losing WAL moves it back: the relay publishes a row as soon as it is visible, which under asynchronous replication, or with `synchronous_commit = off`, is before the row is safe. `bench/experiments/seq_failover.sh` publishes up to 140, promotes a standby that had stopped at 40, and gets 67 next. The numbers 67–140 are then used twice, and a consumer that keeps the highest `seq` drops the second use.

The remedy is operational: `setval` past every number handed out, before producers write (README, Deduplicating by `Seq`). The library cannot do it, because producers may write to the new primary before any relay has looked at it. An epoch could: PostgreSQL's timeline changes on every promotion and point-in-time recovery, and if `enqueue()` stored it with each row, comparing (timeline, `seq`) would order old rows before new ones across both. It has to be stored at enqueue, not stamped at publish, or a redelivery after a promotion would look new. It does not cover a logical restore into a new cluster, and it costs a column and a schema version, so it is left out until someone needs it.

## 2. Invariants

| | Invariant | Enforced by |
|---|---|---|
| I1 | Within one key, if a row is visible, every lower-`seq` row of that key is visible (committed) too. | The producer lock in `enqueue()`, the only way to insert (§3). |
| I2 | One pass reads from one snapshot. | The read is a single statement. |
| I3 | The read never hides a row that could block its key. A keyed row that is not yet due is returned and blocks its key in this pass; keys that are held or delayed are excluded whole. | The read query and `plan` (§4.2). |
| I4 | Rows of one key in one pass are published sequentially, and the chain stops at its first failure. | `publishEach`. |
| I5 | Only the current leader changes rows on the failure path. | Every retry, delay and dead write carries a lease guard on holder and term (§5). |

From I1–I4: when the relay publishes row *r* of key *k*, every earlier row of *k* is visible (I1). It was either published and deleted, or it is in the same window ahead of *r* (I2, I3) and was published first (I4). Or it is held or delayed, and then *r* is not read at all (I3).

## 3. Producer

`Enqueue` validates every message in Go first: limits, UTF-8, no NUL. One invalid message writes nothing and leaves the caller's transaction usable. Then it makes **one round trip**, a call to the plpgsql function `enqueue(lock_class, lock_keys[], ids[], keys[], types[], headers[], payloads[])`, which:

1. takes `pg_advisory_xact_lock(lock_class, fnv32a(key))` for each distinct key, **in ascending hash order**. Sorting by key name would deadlock, because two keys can hash in the opposite order of their names;
2. inserts the rows in input order, each taking `nextval` **after** its locks.

Why this gives I1: transactions that enqueue for the same key hold its lock until they commit or roll back. A second transaction for the key cannot take a `seq` until the first has finished, so a lower `seq` of a key always commits (or vanishes) before a higher one is even assigned. A hash collision only serialises two unrelated keys; it never breaks order.

Why advisory locks rather than a row lock on a keys table: no extra table, no extra write per message, no bloat. The two-argument form, with its own class (`0x6f627067`), never collides with the application's single-`bigint` advisory locks.

**The schema owns the lock (since schema version 2).** I1 holds only if every transaction that inserts a row takes the key's lock in the same class. In version 1 the class came from each process's `Config.LockClass`, passed to `enqueue()` as an argument, and producers held `INSERT` on `messages`. Two producers configured with different classes took different locks for the same key, so neither waited and a higher `seq` could commit while a lower one was still open; `TestEnqueueSameKeyAcrossLockClasses` reproduced it. A producer could also insert directly and skip the lock. Version 2 closes both:

- `enqueue()` locks in the class recorded when the migration ran, and ignores its `lock_class` argument, which stays in the signature so builds of version 1 still call it.
- `enqueue()` is `SECURITY DEFINER`, running as the schema owner, with its `search_path` pinned and no dynamic SQL. `INSERT` on `messages` is revoked from every role but the owner, and `EXECUTE` on `enqueue()` from `PUBLIC`, which PostgreSQL grants by default. A producer needs only `USAGE` on the schema and `EXECUTE` on the function, so `enqueue()` is the only way to insert.

The lock keys stay the Go FNV-1a hashes the caller passes, so locks taken before and after the migration are the same for a producer whose class is the recorded one. The owner must not be a superuser: a definer function runs with its owner's rights. `TestNonSuperuserOwner` runs that setup end to end. Neither that nor "no other role can insert" is enforced by `Migrate`: the migration revokes the table-level grants that exist when it runs, not column-level grants or later ones. `CheckPrivileges` checks both, and `TestCheckPrivileges` breaks each rule in turn; [SECURITY.md](../SECURITY.md) gives the reasons.

The sequence uses `CACHE 1`. Cached sequence values interleave across sessions, which is harmless for correctness but makes `seq` order further from commit order across keys, and makes the measurements harder to reason about.

**Measured cost.** At 8 clients, three 10-second pgbench runs, same session:

| Producer | Median |
|---|---|
| Bare table with an advisory lock | 10.2k tx/s |
| The `enqueue()` function | 9.6k tx/s |
| A single-statement SQL alternative | 8.0k tx/s |

The function stays. See [bench/README.md](../bench/README.md).

## 4. Relay

### 4.1 Schema

| Table | Role |
|---|---|
| `messages` | One row per pending or dead message. Only a primary key, so retry updates can be HOT. `fillfactor=90`; autovacuum thresholds are absolute (1,000 rows), not a fraction of a table that is usually near-empty. |
| `holds` | One row per key blocked by a dead message: `(key, head_seq)`. It is written **in the same statement** that marks the row dead, so a dead keyed row never exists without its hold. |
| `delays` | One row per key whose head waits for a retry: `(key, until)`. It is written in the same statement as the retry. Expired rows are removed by the delete that follows each pass. |
| `leader` | UNLOGGED, one row: holder, term, expiry. A crash or failover empties it, which only forces an election. A hot standby cannot read UNLOGGED tables, so `Stats`, which reads the lease, must run on the primary (seen on PostgreSQL 18.7, 2026-12-18). |
| `schema_version` | Applied versions. The relay refuses to run on a version it does not know. |

Delivered rows are **deleted**, never marked. Marking would leave the table growing and turn every read into a scan past history.

### 4.2 One pass

1. **Read.** One statement: rows with `dead_at IS NULL`, excluding held keys and keys delayed into the future, plus unkeyed rows that are not due. It returns them in `seq` order, `LIMIT ReadWindow`, cut where the running payload size passes `MaxWindowBytes` (a window function). The first row is always kept, so a single large payload still makes progress. Each row carries `due = available_at <= now()`. All timing uses the **database clock**, never the relay's.
2. **Plan.** Rows become chains: a keyed chain holds that key's due rows, in order, up to the first row that is not due. Each due unkeyed row is its own chain.
3. **Publish.** Up to `MaxInFlightKeys` chains run at once; within a chain, one message at a time. Each publish has its own `PublishTimeout`. A panic in the publisher is recovered and counts as an error.
4. **Delete** the acknowledged rows by `seq`, in one statement, even if shutdown began meanwhile.
5. **Record failures** in one batch: retry with backoff, delay, or dead (§6).

**Why rows are read from the head and not from a cursor.** A cursor (`seq > last_seen`) skips rows whose transaction committed after a higher `seq` was read: lost messages. A safe frontier can be computed from `pg_snapshot_xmin`, and it was measured. It does not stop being blocked while any writer is open. The head read is simpler, and its cost stays small (§8).

**Why not `SKIP LOCKED`.** Order: with `SKIP LOCKED` any worker can take any row, so per-key order needs another mechanism anyway. One leader makes order trivial and leaves the throughput bound with the broker, where it is anyway. Libraries that let every instance take rows still give order only by serialising an ordering unit: a topic in hatchet-dev/pgoutbox (a row lock on the topic held through the publish) and in gruelbox/transaction-outbox (`ordered` topics are processed single-threaded), a consumer group in Watermill's SQL subscriber. outboxpg's unit is the key, with up to `MaxInFlightKeys` keys at once in one leader (surveyed on 2026-12-18). Past one leader, shard by schema (README, Performance).

**Why delayed keys are excluded and not just blocked.** An earlier version blocked them in `plan` only. A key with more pending rows than `ReadWindow`, whose head was waiting for a retry, then filled every window, and all other keys starved until the retry. `TestRelayDelayedKeyDoesNotStarveOthers` reproduced that before the `delays` table fixed it.

### 4.3 Wake-ups and idle cost

After a pass that read nothing, the wait doubles from `PollInterval` up to `IdleInterval`. Idle databases, and serverless compute, are then not kept busy. A full window that made progress starts the next pass at once. Delaying a failed key for at least `PollInterval` is progress too: its rows leave the window, and the rows behind them can be read before it returns. `Wake()` cuts any wait short, but only in the leader's own process; another replica's commit waits at most `IdleInterval` (default 1 s; an idle pass is one indexed read, measured at about 0.3 ms p50). There is no `LISTEN/NOTIFY`: it needs a dedicated session connection, which PgBouncer transaction mode breaks, and polling with wake-ups is enough.

## 5. Leadership

- **Acquire:** an upsert that succeeds only if the lease is free or expired (database clock), and increments the term.
- **Renew** every `LeaseRenew`, which must be less than `LeaseTTL / 2`. Renewal uses `GREATEST`, so a late duplicate never moves the expiry back. It must match holder and term.
- **Local expiry.** The leader treats its lease as lost after `LeaseTTL − LeaseRenew` without a successful renewal, measured from when the last successful renewal was *sent*. That is earlier than the database can expire it, so a healthy leader stops before a successor can start. A timer ends the term at that local expiry, and each renewal's deadline is the earlier of `LeaseRenew` and the local expiry, so the whole `LeaseRenew` margin holds whether renewals hang or fail at once. Before v0.4.0 the check ran only when a renewal returned, which happens on renew ticks, so when the local expiry fell between two ticks the leader noticed it up to one `LeaseRenew` late, whether renewals hung or failed at once. With the defaults (10 s and 3 s) it falls 1 s after a tick: by arithmetic, not measured, the leader published 2 s past it and kept 1 s of the 3 s margin. `TestLeaderStopsPublishingWhenRenewStalls` cuts a publishing leader off its database both ways; measured on 2026-12-18 (TTL 3 s, renew 0.7 s): it stopped 0.4–0.8 ms after its local expiry, about 700 ms before the lease expired, and the standby started about 1.3 s after that. With the check on ticks only, it stopped about 500 ms after its local expiry in both cases.
- **Crash.** A leader that dies without releasing leaves the lease to expire; the standby takes over within `LeaseTTL` plus one `LeaseRenew`. Measured with `kill -9` (TTL 1 s): longest delivery gap 983–997 ms. Rows acknowledged in the pass that was running are not yet deleted, so they are published again: duplicates are bounded by one read window (112–124 of 800 in the test), not by the publishes in flight. Deleting per acknowledgement would bound them tighter at the cost of one statement per message.
- **Losing the lease** cancels in-flight publishes at once. They are aborted, and no failure is recorded, because their outcome is unknown. The next leader publishes them again: at-least-once.
- **Fencing.** Every failure-path write is guarded by `EXISTS (leader WHERE holder = me AND term = my_term AND expires_at > now())`. An ex-leader that wakes up late cannot retry, delay or dead-letter anything. The dead write also requires the row to still exist, so it cannot hold a key whose head the new leader already delivered. Deletes of acknowledged rows are unguarded: deleting a published row is always correct.
- **Release** on shutdown sets the expiry to `LEAST(expiry, now())`, after all publishes have returned, so a standby takes over within one `LeaseRenew`.
- **`ForceResign` bumps the term** instead of expiring the lease. The leader's next renewal and all its guarded writes fail at once, and a successor still waits for the lease to run out. Expiring the lease immediately would let a successor publish while the old leader has not noticed yet. `TestForceResignFencesTheLeader` covers it; the chaos test revokes the lease while it runs.

**Known gap.** Fencing reaches the database, not the broker. A leader frozen for longer than `LeaseTTL` (a VM pause, `SIGSTOP`) can complete a publish after its successor started. No library-side mechanism closes this without broker support for fencing tokens. Kafka's transactional ids come close: measured in [examples/kafka](../examples/kafka/README.md#fencing-with-transactions), they reject the old leader's late write, but they order producers by when each claimed the id, not by lease term, so a leader paused before its claim still gets through, and they cost throughput. The example does not use them. `TestFailoverSIGSTOPBeyondLease` reproduces the overlap every run (about 300 duplicates), and saw no reordering in three runs; that is luck of timing, not a guarantee. Keep `LeaseTTL` well above the worst pause.

## 6. Failures

| Publisher returns | Attempt counted | Effect |
|---|---|---|
| `nil` | — | Deleted. |
| plain error | yes | Retried after `Backoff(attempt)`; the key is delayed until then. After `MaxAttempts`, dead. |
| `Permanent(err)` | yes | Dead now; the key is held. |
| `RetryAfter(err, d)` | no | Delayed by `d`; the key waits. |
| `Unavailable(err)` | no | Stops starting new publishes in this pass and opens the breaker. |
| (publish aborted by shutdown or lease loss) | no | Nothing is written. |

**Circuit breaker.** A broker outage must not burn attempts and dead-letter the backlog. The breaker opens on any `Unavailable`. It also opens when **three or more distinct keys** fail with plain errors in a pass that acknowledged nothing. One bad message fails one key; an outage fails all of them. Plain errors in the pass that opened it are not counted. While open, each pass publishes **one probe message** after a delay that doubles from 1 s to 30 s. Each probe takes the head of a different key: a failed probe records nothing, so probing only the oldest message would stop every key for as long as that one's partition stays down. The first acknowledgement closes it.

**Partial outage.** When part of the destination does not answer, such as some partitions of a Kafka topic, its keys compete with the healthy ones for three things:

| Shared | How unreachable keys use it up | What protects it |
|---|---|---|
| The pass | It ends with its slowest chain, and nothing new is read until then. | The publisher gives up early, see below. |
| The `MaxInFlightKeys` slots | Each key holds one for a whole `PublishTimeout`. | The same. |
| The read window | It holds the oldest rows, and the backlog of keys that cannot be delivered is the oldest. | A failed key is delayed, and its rows leave the window. After a full window that delayed a key for at least `PollInterval`, the relay reads again at once, so it gets past such a backlog before the keys return. |

The breaker does not help. While healthy keys are acknowledged this is no outage to it, and if it opens, because a window held only unreachable keys, it pauses the healthy ones too. The relay sees keys, not which of them share a fate; the publisher knows. So the isolation belongs in the publisher: return `RetryAfter` at once for a part known to be down, with a wait that grows with the age of the message, because the backlog to read past grows too. A part that is slow but answers still holds the pass; give it its own schema and relay. [examples/kafka/gate.go](../examples/kafka/gate.go) does this per partition, with measurements in its [README](../examples/kafka/README.md#a-partial-outage).

**Dead messages and holds.** A dead keyed message holds its key: none of the key's later messages is published. Skipping it would break order for every consumer, and the product decision is not to offer a skip mode. `Requeue` resets the message and releases the hold atomically, so it is published again ahead of its followers. `Discard` deletes it and releases the hold. Both act only if that exact message is the key's dead head. Unkeyed dead messages hold nothing.

**Stored error text** passes through `ErrorText`, a redaction hook. It is stripped of NUL, made valid UTF-8, and cut to 2 KiB on a rune boundary.

## 7. Bounds

| Resource | Bound |
|---|---|
| Producer memory | O(messages in the call). Limits per call: 1 MiB payload, 64 headers or 16 KiB, 10,000 messages, 1,000 keys, 64 MiB. Hard caps are also enforced by `CHECK` constraints. |
| Relay memory | One window: at most `ReadWindow` rows and about `MaxWindowBytes` of payload, plus one row. Nothing accumulates across passes. |
| Goroutines | Up to `MaxInFlightKeys` publishers, plus the renewal loop and a shutdown watcher. `TestRelayWakeAndNoGoroutineLeak` checks they all exit. |
| Connections | One for the pass and one for renewal at a time, from the pool you pass. Give the relay its own small pool if your request pool is tight. |
| Statements per message | About 2/N in a pass of N rows: one read and one delete. |

## 8. Degradation under long transactions

A transaction open for minutes, such as a report or an idle-in-transaction session, keeps deleted rows from being vacuumed. The head read then steps over them. Measured on 2026-12-17 with [bench/experiments/head_scan.sh](../bench/experiments/head_scan.sh): 200k unremovable dead tuples cost about 8–10 ms per read (1,632 buffers), against 0.1 ms after the snapshot is released and VACUUM runs. Cost grows linearly; delivery slows but does not stop. `Stats.OldestTransaction` and `Stats.DeadTuples` expose the cause. A forgotten prepared transaction (two-phase commit) has the same effect without any session, so `OldestTransaction` counts `pg_prepared_xacts` too. So does a replication slot that keeps the xmin of a standby that ran with `hot_standby_feedback` and is gone; its age has no start time, so `Stats.SlotXminAge` reports it in transactions ([bench/experiments/slot_xmin.sh](../bench/experiments/slot_xmin.sh): after the standby stopped, the slot kept its xmin, and 1,000 transactions later `SlotXminAge` read 1,006 on 2026-12-18).

**Planner statistics.** The read walks the `seq` index and stops at the window only if the planner knows that `holds` and `delays` are small. They change only when publishes fail, so autovacuum may never analyze them, and a table that was never analyzed is assumed to hold rows. The planner then estimates that the anti-joins exclude almost every message, and sorts the whole backlog instead. Measured on 2026-12-18 with [bench/experiments/read_plan.sh](../bench/experiments/read_plan.sh): a read of 1,000 rows from a 200k backlog took 98–117 ms without statistics (the sort spills to disk) and 1.1–1.3 ms with them; from a 20k backlog, 40,298 buffers against 19. `Migrate` therefore analyzes the three tables when one of them was never analyzed (`pg_class.reltuples < 0`), which covers a fresh install and a restore, and `SchemaSQL` ends with the same `ANALYZE`. `TestReadWalksTheIndexWithABacklog` checks the plan. Rewriting the anti-joins as `NOT IN (subquery)` avoids the dependence on statistics but was rejected: with 300k delayed keys the subquery no longer fits in `work_mem`, is not hashed, and one read took 30 s against 0.55 s.

## 9. Migration

Schema versions are a list of migrations, each with its version, its `min_reader` (§9.1) and its SQL, which records its own row in `schema_version`. The text of a released migration never changes.

`Migrate` applies every pending version in one transaction, so a failure leaves the previous version intact. It first takes an advisory lock on (`0x6f62706d`, hash of the schema name), so callers for one schema exclude each other whatever their `LockClass`, and never wait for a producer's key lock. It is idempotent. A caller that waited on the lock can still check `IF NOT EXISTS` against a catalog snapshot from before the winner's commit, and fail with a duplicate-object error; `Migrate` retries that case in a new transaction. `TestMigrateIdempotentAndConcurrent` runs 8 concurrent callers.

A statement that alters a table in use waits for every transaction on that table, and while it waits, every new statement on the table queues behind it: one long producer transaction plus one migration would stall every producer. `Migrate` therefore sets `lock_timeout` to 2 s, and retries a lock timeout or deadlock in a new transaction, with a growing pause, up to 10 attempts. `TestMigrateLockTimeout` holds a reader on `messages` during an `ALTER TABLE` and checks that a producer queued behind the migration waits under 4 s.

`SchemaSQL()` installs the latest version for teams with their own migration tool, and `MigrationSQL(v)` returns the step from `v−1` to `v`, for upgrades with such a tool. `TestInstallPathsMatch` checks that `Migrate`, `SchemaSQL` and `MigrationSQL` applied one version at a time build the same catalog: tables and their options, columns, constraints, indexes, sequences, functions with their body and settings, privileges, and the recorded versions.

### 9.1 Compatibility between builds and schema versions

**Status:** implemented. Schema version 2 records `min_reader`; the decision table is used by `Migrate`, the relay at start, on acquiring the lease and on every renewal, and the operator functions.

**Today (v1).** A build knows one schema version, `schemaVersion`. The relay requires the database to hold exactly that version, and checks it once, when `Run` starts. `Enqueue` and the operator calls do not check it. With a second schema version this means:

- a rolling deploy stops: a replica of the old build that restarts after the migration refuses to run;
- a binary rollback after a migration is impossible;
- a relay that was already running when the migration ran does not notice it;
- a producer of the old build that calls a changed `enqueue()` gets `ErrNotMigrated`, which names the wrong cause.

**Model.** Each schema version *V* records `min_reader(V)`: the lowest build schema version whose code, producer and relay, still runs correctly on a database at *V*. A build that knows version *N* decides as follows:

| Database at *V* | Build *N* |
|---|---|
| *V* < *N* | Refuses: the database needs `Migrate`. |
| *V* = *N* | Runs. |
| *V* > *N* and `min_reader(V)` ≤ *N* | Runs: the newer schema is compatible with this build. |
| *V* > *N* and `min_reader(V)` > *N* | Refuses with `ErrSchemaVersion`. |

`min_reader` is stored next to the version in `schema_version`, written by the migration that creates that version. Version 1 has `min_reader = 1`.

**Who checks, and when.**

- The relay checks at start, and again when it acquires the lease and on every renewal, in the same statement, so it costs no extra round trip. When the check fails it cancels in-flight publishes, as on a lost lease, releases the lease, and `Run` returns the error. Running on a schema it does not understand is worse than stopping. `TestRelayStopsWhenSchemaChanges` covers it.
- `Enqueue` keeps its single round trip and does not check in advance. It cannot ask afterwards either: when PostgreSQL reports the enqueue function missing (`42883`), the caller's transaction is already aborted, and `Enqueue` has no other connection. It returns `ErrNotMigrated`, whose documentation names both causes. A migration must therefore keep `enqueue()` callable the way older builds call it for as long as its `min_reader` admits them.
- Operator calls are not on a hot path: they check before every call, at the cost of one extra round trip.
- The relay treats a permission error (`42501`) at start as fatal too: retrying cannot fix missing grants, and retrying forever would look like an outage.

**Rules for a new migration.**

- An additive change keeps `min_reader`: a new table, a new nullable column or one with a constant default, a new index, a function body that older code calls the same way and that keeps I1–I5.
- Anything older code could misread raises `min_reader` to the new version: changing what a column means, dropping or renaming an object, changing the signature of `enqueue()` or how it orders and locks, changing what the relay must do for an invariant to hold.
- When unsure, raise it. A wrong "compatible" lets an old build run on a schema it misreads, which can break order without an error; a wrong "incompatible" only costs an ordered deploy.
- Each migration grants on the objects it creates, so roles granted with `GrantSQL` keep working.

**Deploy order.**

- `min_reader` unchanged: run `Migrate`, then roll out the new build. Old and new replicas can run side by side, and rolling the binary back stays possible.
- `min_reader` raised: stop every relay of the schema, and every producer if `enqueue()` changed how it is called; run `Migrate`; start the new build. Delivery pauses for that time; nothing is lost, because messages wait in the table.

**The first migration that introduces this model.** Builds up to v0.1.x read only `max(version)` and require it to equal 1, so they refuse any version 2 when they start, whatever its `min_reader`. Version 2 has `min_reader = 1` and is safe for v0.1.x code that is already running: its relay reads and writes the same tables with the same statements, and its producer calls `enqueue()` with the same arguments, of which the class is now ignored. So upgrading from v0.1.x needs no ordered deploy: run `Migrate`, then roll out; a v0.1.x replica that restarts before it is replaced refuses to start, and the others keep working.

**Tests a migration must pass.**

- A fresh install at *N* and an upgrade from version 1 through *N* produce the same catalog: tables, columns, constraints, functions with their settings, and grants (`TestInstallPathsMatch`, `TestUpgradeFromV1`).
- A released migration's SQL never changes: `TestReleasedMigrationsUnchanged` pins its SHA-256 and its `min_reader`.
- When `min_reader(N)` ≤ *N* − 1, older code must still run on *N*. Running the previous release's test suite against a migrated database is not practical, because those tests run their own `Migrate`, which refuses a newer schema. Instead the migration states why each statement the older build sends still works, and a test exercises the older calling convention where it changed. For version 2 these are `TestEnqueueSameKeyAcrossLockClasses`, which calls `enqueue()` with another class, and the relay tests, whose statements are those of v0.1.x apart from the lease queries.

**Considered and rejected.**

- Keep the exact match: safe, but every schema change then needs the ordered deploy, and no binary rollback is possible. It stays the behaviour for any migration that raises `min_reader`.
- Accept any newer version: makes deploys easy, and lets an old build run on a schema it misreads, silently.

Out of scope here, and needed before a migration alters a table that is in use: a `lock_timeout` with retries for each step, a hash of each applied migration to detect drift, and steps that cannot run in a transaction, such as `CREATE INDEX CONCURRENTLY`.

## 10. How the tests try to break it

| Test | What it would catch |
|---|---|
| `TestOrderingUnderChaos` | Reordering or loss. Two relays, a publisher that fails (10 %), throttles (3 %) and has 300 ms outages, while the lease is revoked every 1.5 s. A model of per-key versions in the same transactions checks the first-delivery order, completeness, and that no rolled-back message is delivered. |
| `TestOrderingCheckerCatchesMissingLock` | A checker that cannot fail. The same workload with the producer lock removed must report violations, and does (thousands per run). |
| `TestOrderingIsolationLevels` | Order under READ COMMITTED, REPEATABLE READ and SERIALIZABLE. |
| `TestStaleTermWritesAreRejected` | Writes from a fenced ex-leader. |
| `TestRelayDeliverySeq` | A `Delivery.Seq` that changes between attempts of one message, or that does not grow with commit order within a key. |
| `TestLeaderStopsPublishingWhenRenewStalls` | A leader cut off from the database (connections that hang, or that fail at once) that keeps publishing more than 100 ms past its local expiry, after its lease expired, or after the standby started. |
| `TestFailoverKill9`, `TestFailoverSIGSTOP…` | Loss, reordering and the takeover gap when a leader process (a real child process) is killed or frozen. |
| `TestLeastPrivilegeRoles` | Missing or excessive privileges in `GrantSQL`: a producer that can insert past `enqueue()`, or a role without `EXECUTE` that can call it. |
| `TestCheckPrivileges` | A rule of SECURITY.md broken without a report: each of a column grant, a table grant, a grant to `PUBLIC`, `EXECUTE` for `PUBLIC` and membership in the owner must produce its finding, and the clean setup none. |
| `TestUpgradeRevokesDirectInsert` | A version 1 grant of `INSERT` that survives the upgrade. |
| `TestEnqueueSameKeyAcrossLockClasses` | Producers with different `LockClass` that do not serialise a key. |
| `TestRelayDeadHoldsKeyOthersFlow`, `…MaxAttemptsThenDiscard` | Holds, `Requeue` order, `Discard`. |
| `TestRelayUnavailable…`, `TestRelayPlainErrorsOnManyKeysAreAnOutage` | Outages burning attempts or dead-lettering. |
| `TestRelayShutdownGrace…` | Lost acknowledgements on shutdown; attempts counted for aborted publishes. |
| `TestRelayDelayedKeyDoesNotStarveOthers` | Head-of-line blocking across keys. |
| `TestEnqueueSerializesSameKey`, `…NoDeadlockAcrossKeyOrders` | I1, and lock-order deadlocks. |
| `TestRelayEventsCarryFailureClass`, `TestRelayCarriesPprofLabels` | Observers that cannot tell failure classes apart; profiles that cannot separate the relay. |
| `TestStatsReportsSlotXmin` | A slot that keeps a gone standby's xmin, invisible to `Stats` ([slot_xmin.sh](../bench/experiments/slot_xmin.sh) sets one up). |
| `TestReleasedMigrationsUnchanged` | An edit of a released migration that leaves the catalog the same. |
| `publishertest` | A publisher that a silent destination holds past its context, or that marks an outage `Permanent` (its own tests run two such publishers and must fail). |
| Unit and fuzz tests | IDs (RFC 9562 vector), validation, `plan`, breaker states, text truncation. |

The recorder publisher also asserts, in every relay test, that a key is never published concurrently. All tests run with `-race`.

Writing these tests found these bugs, each fixed before this document was written:
- the lease guard was spliced into the SQL after the schema was rendered, so every failure-path write failed;
- `ForceResign` let a successor overlap the old leader;
- concurrent `Migrate` failed on a stale catalog snapshot;
- delayed keys starved other keys.
