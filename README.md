# outboxpg

[![Go Reference](https://pkg.go.dev/badge/github.com/mantn235/outboxpg.svg)](https://pkg.go.dev/github.com/mantn235/outboxpg)
[![ci](https://github.com/mantn235/outboxpg/actions/workflows/ci.yml/badge.svg)](https://github.com/mantn235/outboxpg/actions/workflows/ci.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/mantn235/outboxpg/badge)](https://scorecard.dev/viewer/?uri=github.com/mantn235/outboxpg)

A transactional outbox for PostgreSQL and Go, with per-key commit-order delivery.

```text
go get github.com/mantn235/outboxpg
```

> **Status: pre-release (v0.4.2).** The API may still change before v1.0.0. Upgrading from v0.1.x changes privileges: read [Upgrading](#upgrading) first. The test suite, including a model-based ordering test with a negative control, passes with `-race` on PostgreSQL 15 to 19 in CI, and through PgBouncer in transaction mode, for every pull request, and locally on PostgreSQL 18.7 (2026-12-18). v0.1.x was also run locally on 15.20, 16.16, 17.12 and 19.0 (2026-12-17). No production use is known. Read [Limitations](#limitations) before adopting it.

## What it solves

A service that writes to its database and then publishes an event can lose the event (crash between the two) or publish an event for a write that rolled back. outboxpg appends the event **in the same transaction** as the write, and a relay embedded in the service forwards committed events to your broker.

| Guarantee | Meaning |
|---|---|
| Atomic append | A message exists if and only if your transaction commits. |
| At-least-once | Every committed message is published at least once, unless an operator discards it. Consumers deduplicate by `Message.ID`. |
| Per-key commit order | For one `Key`, the *first* publication of each message follows commit order. Retries of an earlier message can still arrive after newer ones. Different keys, and empty keys, have no relative order. |
| No silent loss | A message leaves the outbox only after the publisher acknowledges it, or through `Discard`. |
| Isolation of failures | A message that fails permanently blocks **only its key**. Other keys keep flowing. A broker outage pauses delivery instead of burning retry attempts. |

## Does it fit?

**Use it** when you run Go services on PostgreSQL 15 or newer, need events that never disagree with your data, and need order per aggregate (order, account, user), at up to a few thousand messages per second per database.

**Use something else** when:

- you need more than about 10k msg/s from one database, or events from many services' tables without code changes. Use CDC: Debezium or a logical-replication reader.
- you need global order across keys. One partition, one consumer; no outbox gives you more than that cheaply.
- you need a job queue with priorities, schedules or workflows. Use River, or a similar job queue.
- the destination is the same PostgreSQL database. Write the rows directly; you need no outbox.

## Quick start

```go
ob, err := outboxpg.New(outboxpg.Config{}) // schema "outboxpg"
if err != nil { ... }

// Once per deploy, before the new build starts. With goose, atlas or golang-migrate,
// apply ob.SchemaSQL() to install, and ob.MigrationSQL(v) for each later version.
if err := ob.Migrate(ctx, pool); err != nil { ... }

// At startup, in every replica: one leads, the others stand by.
relay, err := ob.NewRelay(pool, publisher, outboxpg.RelayConfig{})
if err != nil { ... }
go func() {
    // Run returns nil when ctx is cancelled, and an error only when the
    // schema is not migrated or has an unknown version.
    if err := relay.Run(ctx); err != nil { ... }
}()

// In your request path: same transaction as your own write.
err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
    if _, err := tx.Exec(ctx, `UPDATE orders SET status = 'paid' WHERE id = $1`, id); err != nil {
        return err
    }
    return ob.Enqueue(ctx, tx, outboxpg.Message{
        Key:     id,             // the aggregate id
        Type:    "order.paid",
        Payload: payload,        // opaque bytes, typically JSON or protobuf
    })
})
if err == nil {
    relay.Wake() // optional: deliver now instead of at the next poll
}
```

`database/sql` users call `ob.EnqueueSQL(ctx, sqlTx, msgs...)` with the [pgx stdlib driver](https://pkg.go.dev/github.com/jackc/pgx/v5/stdlib). The relay needs a `*pgxpool.Pool`. Runnable versions are in [example_test.go](example_test.go).

### Writing a Publisher

```go
publisher := outboxpg.PublisherFunc(func(ctx context.Context, d outboxpg.Delivery) error {
    err := kafka.Produce(ctx, d.Key, d.Payload, header("message-id", d.ID.String()))
    switch {
    case isRecordInvalid(err):
        return outboxpg.Permanent(err)                 // dead now; its key waits for an operator
    case isThrottled(err):
        return outboxpg.RetryAfter(err, 2*time.Second) // wait, count no attempt
    case isBrokerDown(err):
        return outboxpg.Unavailable(err)               // pause delivery, count no attempt
    }
    return err // nil = durably accepted; anything else is retried with backoff
})
```

Return `Permanent` only for a fault of that one message. An error every message would get, such as failed authentication or an unknown endpoint, is an outage: return `Unavailable`, or every message becomes dead. A complete HTTP webhook publisher is in [example_test.go](example_test.go) (`ExamplePublisherFunc_webhook`), and a Kafka publisher with franz-go, with a soak test against a real Kafka, in [examples/kafka](examples/kafka).

The contract, in short:
1. Return nil only after the broker has **durably** accepted the message, for example Kafka `acks=all`.
2. Route by `Delivery.Key`, for example as the Kafka record key, so the broker keeps per-key order.
3. Pass `Delivery.ID` and `Delivery.Seq` along so consumers can deduplicate (see below). Trace context, such as a W3C `traceparent`, travels the same way: put it in `Message.Headers` when you enqueue, and copy the headers when you publish.
4. Honour `ctx`.

The relay never calls `Publish` concurrently for the same key.

**Deduplicating by `Seq`.** `Delivery.Seq` is the message's position in the schema's queue. Within a key it grows in commit order, and a message keeps it on every attempt, so a duplicate never carries a higher `Seq` than what came after it. A consumer that stores the last `Seq` it applied per key, in the same transaction as the effect, can drop every message at or below it. That covers both duplicates and an old duplicate arriving after a newer message, with one row per key instead of one per message. It holds within one schema of one database. `Seq` has gaps, so a gap is not a loss. Unkeyed messages have no order; deduplicate them by `ID`.

> [!WARNING]
> `Seq` goes back when PostgreSQL loses committed transactions, and consumers then drop **new** messages as duplicates, without an error. Measured with [seq_failover.sh](bench/experiments/seq_failover.sh) on PostgreSQL 18.7:
>
> | Event | Next `Seq` |
> |---|---|
> | Crash; promotion of a standby that had caught up, or of a synchronous one | Forward |
> | Promotion of an asynchronous standby that was behind; crash with `synchronous_commit = off` | **Back**: 140 was published, the next was 67 |
> | Point-in-time recovery, restore from backup | **Back** |
>
> After any event in the last two rows, and before producers write again, move the sequence past every number handed out, with a margin no backlog can reach: `SELECT setval('outboxpg.seq', last_value + 1000000000) FROM outboxpg.seq`. If you cannot put that step into your failover, as with automatic failover to an asynchronous standby, deduplicate by `ID` instead.

Check a publisher with [`publishertest.Run`](publishertest): it publishes to several keys at once, and, through hooks you provide, makes the destination reject a message, go silent and go down. It fails when a silent destination holds `Publish` past its context, or when an outage comes back `Permanent`. Durability and per-key routing depend on the broker; test them against the real one.

### Testing your integration

Run the relay against a test database, with a publisher that records what it receives. Give each test package its own `Config.Schema`; `DROP SCHEMA <name> CASCADE` removes the outbox.

```go
var mu sync.Mutex
var got []outboxpg.Delivery
record := outboxpg.PublisherFunc(func(_ context.Context, d outboxpg.Delivery) error {
    mu.Lock()
    defer mu.Unlock()
    got = append(got, d)
    return nil
})
relay, err := ob.NewRelay(pool, record, outboxpg.RelayConfig{PollInterval: 10 * time.Millisecond})
if err != nil {
    t.Fatal(err)
}
ctx, cancel := context.WithCancel(context.Background())
done := make(chan error, 1)
go func() { done <- relay.Run(ctx) }()
t.Cleanup(func() {
    cancel()
    if err := <-done; err != nil {
        t.Error(err)
    }
})
```

Before `Migrate`, `Enqueue` and the operator calls return errors that wrap `ErrNotMigrated`.

### Choosing the key

Use the aggregate id. `Enqueue` takes a transaction-scoped advisory lock per distinct key, so two transactions that enqueue for the same key commit one after the other. That costs nothing when they already lock the aggregate's row. A coarser key (a tenant) serialises more of your writes. An empty key means "no order".

## Operations

| Need | Call |
|---|---|
| Monitoring | `ob.Stats(ctx, pool)`: pending, dead, held keys, oldest due message age (delivery lag), leader, term, `n_dead_tup`, oldest open transaction, age of the oldest slot xmin. Poll every 15–60 s, on the primary: on a hot standby `Stats` fails with `cannot access temporary or unlogged relations during recovery`, because the lease table is UNLOGGED. |
| Alert on | `HeldKeys > 0` (a key is blocked by a dead message); `OldestDue` above your SLO; `OldestTransaction` of minutes, or a `SlotXminAge` that keeps growing (both slow the relay's reads). Profiles: the relay's goroutines carry the pprof label `outboxpg=relay`. |
| Inspect dead messages | `ob.ListDead(ctx, pool, limit)`, including how many messages wait behind each. |
| Deliver again, in order | `ob.Requeue(ctx, pool, key, id)` |
| Drop for good | `ob.Discard(ctx, pool, key, id)`: the only way a message leaves without being published. |
| Unstick a leader | `ob.ForceResign(ctx, pool)`: the leader stops within `LeaseRenew`; a new one starts within `LeaseTTL`. |
| Least-privilege roles | `ob.GrantSQL("app_producer", "app_relay")` returns the GRANTs: the producer may only call `enqueue()`; the relay role runs the relay and the operator calls. Neither needs to own the schema. Run it as the owner, which must not be a superuser, after each `Migrate` that changes the version. Grant nobody else `INSERT` on `messages`, not even on some columns: that skips the per-key lock. `ob.CheckPrivileges(ctx, pool)` checks both rules and returns `ErrUnsafePrivileges` with what it found ([SECURITY.md](SECURITY.md)). |
| After a restore, or a failover that lost commits | If consumers deduplicate by `Seq`, move the sequence forward before producers write (see [Deduplicating by `Seq`](#writing-a-publisher)). After a restore, also run `Migrate` as the owner again: it analyzes the outbox tables when they have no planner statistics, without which the relay's read sorts the whole backlog ([DESIGN §8](docs/DESIGN.md#8-degradation-under-long-transactions)). With your own migration tool, run `ANALYZE` on `messages`, `holds` and `delays` once. |
| Metrics, tracing and logs | `RelayConfig.Observer` receives an `Event` per publish, failure, dead message, pass, leadership change and breaker change. A failure carries its `FailureClass` (transient, permanent, retry_after, unavailable, aborted), a stable metric label. Events never carry payloads or headers. It is the only hook: log from it ([example](example_test.go)). |

Defaults: poll 250 ms, backing off to 1 s when idle; read window 1,000 rows or 32 MiB; 64 keys in flight; 20 attempts with jittered exponential backoff (100 ms up to 30 s); lease 10 s, renewed every 3 s; 10 s shutdown grace.

Two behaviours to know:

- **`Wake` is local.** It starts a pass only in the relay of the same process. With several replicas, an event committed on a standby replica after an idle period waits for the leader's next poll: measured 4.5–4.8 s with a 5 s `IdleInterval`, and 0.5–0.8 s with the 1 s default.
- **REPEATABLE READ and SERIALIZABLE:** a transaction that waited on another's key lock may fail with a serialization error when it then touches the rows that transaction changed. That is normal for those levels; retry as you already do.

## Performance

Measured on 2026-12-17 on a laptop (Apple M4, 10 cores; PostgreSQL 18.7, `fsync=on`, `synchronous_commit=on`) with **varying background load**, so read these as ranges, not as a benchmark of record. Method, scripts and raw numbers are in [bench/README.md](bench/README.md).

| What | Result |
|---|---|
| `Enqueue`, 1 message per transaction, 256 B | 1 client: about 3–4k tx/s (about 250 µs, of which about 120 µs is the commit flush). 32 clients: about 9–12k tx/s. Same as the identical SQL through pgbench: the Go side adds little. |
| Relay, no-op publisher (its own ceiling) | 33k–141k msg/s from a 100k–200k backlog |
| Relay, 5 ms broker ack, 64 keys in flight | 7.7k–10.3k msg/s; theoretical bound 64 / 5 ms = 12.8k |
| Relay allocations | about 21 allocations, about 2.1 KB per message |
| One read of 1,000 rows from a 200k backlog (2026-12-18, [read_plan.sh](bench/experiments/read_plan.sh)) | 1.1–1.3 ms. Before v0.3.0, when `holds` and `delays` were never analyzed, 98–117 ms. |
| Head read with 200k dead tuples held by a long transaction | about 8–10 ms per read, against 0.1 ms after vacuum. Delivery slows down; it does not stop. |

Throughput per key is bounded by 1 / broker ack latency, because each message waits for the previous one of its key. That is the price of per-key order. Pipelining several messages of one key per round trip is not offered: it would need a publisher contract for partial acknowledgement, and no measurement has shown the need yet.

**More than one leader's worth.** One leader per schema is the design: it keeps per-key order without coordination ([DESIGN §5](docs/DESIGN.md#5-leadership)). When one leader is not enough, shard by schema: give each shard its own `Config.Schema`, `Migrate` each, run one relay per schema, and have producers pick the schema by a stable hash of the key. Order holds within a key as long as the key always maps to the same schema; moving keys between shards needs the old shard drained first. Each schema has its own lease, `Stats` and dead messages, so monitor each. Sharding has not been measured. Before sharding, try a higher `MaxInFlightKeys`: draining into a single-broker Kafka on a laptop, 64 gave 3.7k–3.9k msg/s and 256 gave 4.6k–8.1k ([bench](bench/README.md#draining-into-kafka)).

## Limitations

Notes on running it (`Wake`, isolation levels) are under [Operations](#operations), and `LockClass` under [Upgrading](#upgrading).

**What your consumers must handle.** Any outbox has these; here is what they look like in this one.

- **Order is per key, first publication only.** Consumers must deduplicate, and must tolerate an old duplicate arriving after a newer message. Keeping the last `Delivery.Seq` per key does both (see Publishing).
- **Duplicates on failover are bounded by one read window, not by the publishes in flight.** Acknowledged rows are deleted at the end of each pass, in one statement, so a leader that crashes mid-pass leaves them to be published again. Measured: 112–124 duplicates when a leader with 800 pending messages was killed with `kill -9`. A smaller `ReadWindow` lowers the bound and costs throughput.
- **A paused leader can overlap with its successor.** The relay stops publishing before its lease can expire, by its own clock. A process frozen for longer than the lease (a VM pause, `SIGSTOP`) can still finish an in-flight publish after a successor started. This can reorder a key or duplicate a message. Its database writes are fenced by the lease term, but its broker sends are not. The failover tests freeze a leader past its lease: the two leaders overlapped every time, with about 300 duplicates and, in three runs, no reordering. Keep `LeaseTTL` well above your worst pause. The relay cannot close this alone, and Kafka's transactions close it only in part, at a cost ([measured](examples/kafka/README.md#fencing-with-transactions)). Consumers that deduplicate by `Seq` are not affected by it.
- **The outbox is as durable as its database.** The relay publishes a row as soon as it is committed and visible. If PostgreSQL then loses that commit, as when an asynchronous standby that was behind is promoted, committed messages that were not yet published are gone, and consumers may hold events whose data no longer exists. `Seq` also goes back (see [Deduplicating by `Seq`](#writing-a-publisher)). Use synchronous replication if you cannot accept that.

**What the design trades for order.**

- **One leader per database schema.** Throughput is that of one relay, by design; this keeps order simple. Use separate schemas to split independent streams.
- **A slow part of the destination slows every key.** A pass waits for its slowest publish. With a third of the Kafka partitions down, the others fell from 200 to 4.8 messages/s with a plain publisher. If a part can go down by itself, such as a partition or a webhook host, isolate it in the publisher as [gate.go](examples/kafka/gate.go) does. A part that answers slowly needs its own schema ([measurements](examples/kafka/README.md#a-partial-outage)).

**What has not been verified.**

- **Verified only on one machine.** An 8-hour soak with Kafka 4.4 and PostgreSQL 18, killing the leader, Kafka and PostgreSQL in turn, lost and reordered nothing in 8.5 million messages, with 461 duplicates ([result](examples/kafka/README.md#the-soak-test)). That run used a single Kafka broker; a 90-minute one with three brokers, killing one or two at a time, lost and reordered nothing in 1.6 million messages, with 575 duplicates. Both ran on one laptop. A network partition between brokers, managed PostgreSQL and cloud volumes have not been tested.

## Compatibility

- **Go:** 1.27 or newer. `Message.ID` is a `uuid.UUID` from the standard library's `uuid` package, added in Go 1.27.
- **PostgreSQL:** 15–19 (the supported majors as of 2026-12-17).
- **Drivers:** pgx v5 for the relay; pgx or `database/sql` with the pgx stdlib driver for `Enqueue`.
- **Poolers:** PgBouncer in transaction mode works: CI runs the integration tests through PgBouncer 1.26.2 (`pool_mode = transaction`, image defaults otherwise). The library takes only transaction-level locks and settings, and the relay needs no session. Set pgx to `default_query_exec_mode=cache_describe` (or `exec`) behind such a pooler. With pgx's default `cache_statement`, a statement that fails to parse, as on a schema that is not migrated yet, breaks its connection the next time it runs (`FATAL: prepared statement name is already in use`, 08P01) instead of returning `ErrNotMigrated`. That was observed on 2026-12-18 with pgx v5.13.0 and PgBouncer 1.26.2, and not without the pooler. Session mode needs nothing.
- **Other:** no extensions, no superuser; one schema of tables.

## Upgrading

Each build knows a schema version, and runs on a database at that version, or at a newer one that still admits it (`min_reader`, [DESIGN §9.1](docs/DESIGN.md#91-compatibility-between-builds-and-schema-versions)). Run `Migrate` (or apply `MigrationSQL(v)` with your tool) before rolling out a build that needs a newer version, as the schema owner, then run `GrantSQL` again.

**From v0.1.x (schema 1) to v0.2 (schema 2).** Schema 2 admits v0.1.x code, so no ordered deploy is needed:

1. Run `Migrate` of v0.2 with the same `Config.LockClass` your producers use (the default, unless you changed it). It records that class in `enqueue()`, makes `enqueue()` a `SECURITY DEFINER` function, and revokes table-level `INSERT` on `messages` from every role but the owner. Check that the owner is not a superuser, and that no role keeps a column-level `INSERT` grant: `CheckPrivileges` does both (v0.4.0 or later; [SECURITY.md](SECURITY.md) has the query for older versions). `Migrate` checks neither.
2. Run `GrantSQL` of v0.2. The producer no longer needs `INSERT` or the sequence.
3. Roll out v0.2. A v0.1.x replica keeps working until it is replaced, but refuses to start again on schema 2, so replace rather than restart it.

**`LockClass` is fixed when the schema reaches version 2.** `Migrate` records the class of the `Outbox` that runs it, and producers' own `Config.LockClass` is ignored from then on; run that `Migrate` with the class your producers used. Changing the class later is not supported. On a schema still at version 1 (v0.1.x), every producer must use the same `LockClass`, or a key can be published out of order.

Anything that inserted into `messages` directly, instead of through `Enqueue`, stops working at step 1. That is intended: such inserts skipped the per-key lock.

## Design

[PROBLEM.md](PROBLEM.md) states the problem and the product decisions. [docs/DESIGN.md](docs/DESIGN.md) explains the mechanism, its invariants, and how the tests try to break them.

Not related to `hatchet-dev/pgoutbox` or other projects with similar names.

## License

Apache-2.0. See [LICENSE](LICENSE).
