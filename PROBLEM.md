# outboxpg — problem statement

Transactional outbox for PostgreSQL with per-key commit-order delivery. Module: `github.com/mantn235/outboxpg`.

- **Status:** Accepted framing; no design yet.
- **Date:** 2026-12-17.
- **Scope:** What the package must solve, for whom, how well, and how we will know. It does **not** describe how. Design comes next, and it must answer every item in §4 and meet §6–§8.
- **Evidence labels:** *measured* (run by us, with its environment), *sourced* (a named external source), *estimate* (arithmetic or judgement, still to be measured).

---

## 1. The root problem

**The dual-write problem.** A service must change its database and tell other services about it. Two writes into two systems cannot be atomic, so a crash between them causes one of two failures:

- a **lost event**: the state changed and nobody was told;
- a **phantom event**: a change was announced that never happened.

The **transactional outbox pattern** turns that distributed write into a local one:

1. The event is written to an outbox table in the same transaction as the business change.
2. A **message relay** forwards committed events to a broker, either as a **polling publisher** or by **transaction log tailing** (CDC).

The pattern is a commodity. A new package is justified only if it solves the hard problems *around* the pattern (§4) better than the existing options, and proves that it does.

## 2. Boundary of responsibility

| The package owns | The package does not own |
|---|---|
| Appending a message atomically, inside the caller's transaction | The transaction lifecycle (begin, commit, rollback) |
| Forwarding to a broker with the published delivery guarantee | The broker: topics, partitions, durability settings |
| A stable message identity, so consumers can deduplicate | The consumer side: idempotent consumer, inbox |
| Order within the published scope | Serialisation, schema registry, payload content |
| Operability: metrics, handling of failed messages, admin actions | Business routing, payload transformation |

## 3. Goals

| # | Goal | Precise meaning |
|---|---|---|
| G1 | **Atomicity** of state and event | *Transactional messaging*: a message exists if and only if the transaction commits |
| G2 | **Delivery guarantee** | *At-least-once*. Exactly-once across two systems is impossible without broker-side transactions. *Effectively-once* is reached only together with an idempotent consumer |
| G3 | **Ordering guarantee** | One level, precisely defined (§5.1): per-key **commit order**, not insertion order, applied to the **first** publication of each message. Later duplicates are allowed |
| G4 | **No silent loss** | A message leaves only after a broker acknowledgement or an explicit discard. Durability is at most PostgreSQL's own (`synchronous_commit`, asynchronous replicas) |
| G5 | **Failure isolation** | A failure in one key never stalls the others. No cross-key head-of-line blocking |
| G6 | **Bounded latency and throughput** | Published, measured numbers, with their environment (§6, §7) |
| G7 | **Graceful degradation** | Long transactions, broker outages and DB failovers slow delivery down. They never corrupt it or stop it |
| G8 | **Operability** | Lag metrics, detection of stuck keys, admin actions (requeue, discard, replay with audit), runbooks |
| G9 | **Portability** | Stock managed PostgreSQL, connection poolers, least privilege (§5.4) |
| G10 | **Minimal surface** | Few concepts and few dependencies. An API that is hard to misuse (*pit of success*) |
| G11 | **Safe evolution** | SemVer, *expand/contract* schema migrations, *rolling upgrades* with producers and relays on different versions |
| G12 | **Verifiability** | Every guarantee is backed by a test that would fail on a wrong implementation |

## 4. Problem space

Each problem is named, and each must be answered by the design. "Evidence" is what we already observed in earlier implementations and reviews.

| # | Problem | Substance | Evidence |
|---|---|---|---|
| P1 | **Commit order ≠ insertion order** | *Visibility gap*: a row with a smaller sequence number commits later. Sequences are non-transactional. A sequence `CACHE` > 1 interleaves values across sessions | *Measured*: one implementation published `[step2, step1]`. `CACHE 10` produced 1, 11, 2. A reviewed library that orders by application timestamp published `step2` before `step1` |
| P2 | **Cursor / high-water mark** | Reading `seq > cursor` skips rows that commit late. Using a cursor only as a hint, with periodic rescans, still breaks per-key order | *Measured*: a committed row was lost behind a cursor. The hint variant published `K1/step2` before `K1/step1` |
| P3 | **Read-path hiding** | Filtering the read (by delay, by dead state) hides a key's head, so a later row of the same key overtakes it | *Measured*: a query filtering `available_at <= now() AND dead_at IS NULL` returned `2:K 4:J` while `1:K` was delayed and `1:J` was dead |
| P4 | **Relay coordination** | One consumer per key at a time requires *leader election / leases*. That raises *split-brain*, *zombie workers*, and *fencing tokens*. **Fencing does not extend to the broker** | *Measured*: a plain `SET` renewal moved a lease backwards; `GREATEST` did not. A truncated UUIDv7 used as a worker id repeated within about 65 s |
| P5 | **Acknowledgement gap** | Publishing and then marking or deleting is not atomic, so duplicates are certain. Each broker's acknowledgement semantics differ | A reviewed library marked delivery with an already-cancelled context, which turned every shutdown into duplicates |
| P6 | **Failure classification** | *Message-scoped failure* (poison) must be told apart from *systemic failure* (broker outage), *throttling*, and *self-shutdown* (context cancellation) | *Measured*: shutdown marked healthy messages dead. *Estimate*: a 2–4 min broker outage would dead-letter the whole backlog under default retry settings |
| P7 | **Poison message vs ordering** | A dead-letter queue conflicts with per-key order. The choice is between *blocking* the key and *skipping*, which leaves a gap | A reviewed library skips dead messages silently |
| P8 | **Head-of-line blocking, fairness, bounded window** | Blocked rows occupy the read window. A hot key can starve others. A window bounded only by row count can hold row count × maximum payload in memory, for example 1,000 × 1 MiB = 1 GiB | *Measured*: a correlated per-row ordering check took about 1 s per claim behind 100k rows of one key, against 0.09 ms without it |
| P9 | **PostgreSQL as a queue: MVCC** | Dead tuples, vacuum, an *xmin horizon* held by long transactions, the *HOT update* ratio, index bloat, table growth, retention | *Measured*: "100000 dead but not yet removable" while one unrelated transaction was open. 0 of 200 state updates were HOT on a table with 7 indexes. A `LIMIT 100` head scan over 200k unremovable dead tuples took 0.90–0.97 ms (823 buffers) |
| P10 | **Wakeup, latency, idle cost** | Polling vs `LISTEN/NOTIFY`. Polling forever keeps serverless compute (Neon, Aurora Serverless) awake and billed | *Sourced* (Recall.ai, 03/2025): `NOTIFY` takes a database-wide lock at commit |
| P11 | **Producer-side contention** | Any serialisation point, the shared *advisory lock budget*, long business transactions, batch size, large payloads (TOAST), and interaction with *isolation levels* | *Measured* with default settings: 12,000 advisory locks in one transaction succeeded; 15,000 failed with `out of shared memory` |
| P12 | **Cancellation and shutdown semantics** | Cleanup must not use a cancelled context. Every DB call needs a deadline. pgx closes the connection when a query's context is cancelled | *Measured*: a deadline closed the connection; an already-cancelled context made pgx refuse to send; `context.WithoutCancel` succeeded |
| P13 | **Infrastructure compatibility** | PgBouncer transaction mode (session locks, prepared statements), RDS Proxy, failover (unlogged tables, loss on asynchronous replicas), `pg_dump` and logical replication behaviour for sequences, and `idle_in_transaction_session_timeout` | *Measured*: the idle timeout closes the whole connection, and pgx reports `broken pipe`, not a `PgError`. `pg_dump` emits `setval`. Logical replication does not copy sequences |
| P14 | **Message contract** | *Message identity* (UUIDv7, or UUIDv5 for deterministic replays), *envelope* (CloudEvents or not), headers, payload versioning, size limits, encoding-agnostic payloads | — |
| P15 | **Observability** | Lag must count **due** rows only. Also: stuck keys, leader, breaker state, dead tuples, xmin age | *Measured*: a lag metric that counted scheduled-but-not-due rows reported 48 h |
| P16 | **Security** | Injection through identifiers (schema name), PII retention, secrets leaking into stored errors, least-privilege roles | — |
| P17 | **Verification** | Concurrency bugs appear only under *interleaved* transactions. This needs *model-based testing*, *fault injection* (kill, pause, connection loss), and every isolation level | A reviewed library with thousands of lines of sequential tests did not catch P1 |
| P18 | **Scale ceiling and escape hatch** | One leader has a ceiling. Beyond it: CDC, *logical decoding*, `pg_logical_emit_message`, each with the risk of a slot retaining WAL | Real ceiling not yet measured (§6) |
| P19 | **OSS sustainability** | API stability, *dependency hygiene*, *bus factor*, honest documentation ("production-hardened" only once proven). Generated scaffolding does not substitute for correctness | Lesson from reviewing a 226-repository, single-author, agent-driven portfolio |

## 5. Product decisions

These are decisions about the product, not about the design.

### 5.1 Ordering: per-key commit order

| Option | Gains | Costs |
|---|---|---|
| None | Simplest; many workers with `SKIP LOCKED` | No difference from existing libraries, so no reason to exist |
| **Per-key** | Matches real needs: state machines (created → paid → shipped), consumers that apply deltas, projections. Matches Kafka's partition model | Must solve P1–P4 and P7–P8. A hot key is capped at 1 / broker-ack-latency |
| Total | Easy to explain | The whole system becomes one sequential stream, about 200 msg/s at 5 ms per ack (*estimate*). Almost nobody needs it |

**Decision:** per-key commit order. An empty key means "no ordering requirement". The choice is made per message, with no global flag. Consumers that upsert by aggregate version do not need order, and they use an empty key.

**Revisit if** measurement on realistic infrastructure shows per-key order pushing throughput below 1k msg/s.

### 5.2 Poison messages: block the key, no skip option

- Skipping breaks the core promise silently.
- A "skip" setting would make that promise configurable off. The legitimate opt-out already exists per message: use an empty key.

**Decision:** a dead message blocks its key until an operator acts. Three conditions keep blocking rare and recoverable:
- outages are told apart from poison messages, and an outage opens a circuit breaker without counting attempts (P6);
- blocked keys raise an alert;
- operators get requeue and discard, with an audit trail.

### 5.3 Target scale

These are design targets and *estimates*, to be measured (§6, §8).

- Sustained **1–5k msg/s** per database, with bursts to about 10k.
- **p99 commit → publish < 1 s**, dominated by the polling interval and the broker's latency.
- A hot key reaches about 200 msg/s with sequential publishing at 5 ms per ack, and more with a pipelining publisher.
- **Rationale:** most services emit hundreds of events per second. Teams at 10k msg/s and above usually run a platform with Debezium already.
- **Beyond this, recommend:** Debezium or logical decoding for high throughput, and Kafka transactions for exactly-once into Kafka.

### 5.4 Required environments

- Stock managed PostgreSQL (RDS, Cloud SQL, Supabase, Neon).
- PgBouncer in transaction mode.
- A least-privilege role, with no extensions, no superuser, and **no `wal_level=logical` requirement**. If logical WAL is acceptable, CDC is the better tool, and this package has no reason to exist for that user.
- PostgreSQL 15–19: the community-supported majors, checked on 2026-12-17. 14 reached EOL on 2026-11-12, and 19.0 was released on 2026-11-19.
- The relay connects to the **primary** only.
- **Not supported:** CockroachDB, YugabyteDB, Aurora DSQL. Their advisory locks and sequence behaviour differ.

### 5.5 Drivers: producer on pgx and database/sql; relay on pgx

- The producer is the only integration point with the user's transaction. Users of ent, gorm, bun and sqlx all go through `database/sql`.
- The producer path is a handful of statements. A driver-neutral form, such as multi-row `VALUES` without arrays, avoids driver-specific encoding.
- The relay owns its own pool, so it can stay on pgx.
- Tests cover the pgx stdlib driver. Others are documented as untested.

### 5.6 Deployment: an embedded library

- The relay runs inside the user's service, and a lease makes N replicas safe.
- A sidecar or standalone binary would need broker-specific configuration, therefore bundled adapters, therefore scope explosion.
- Users who want isolation run the same binary as a separate deployment, behind a flag. The docs show how.

### 5.7 Broker adapters: interface, examples, conformance suite

- The core ships only the publisher interface.
- Examples for Kafka (franz-go) and NATS JetStream live in a separate module.
- A **publisher conformance suite** lets adapter authors test their own adapter against the contract:
  - acknowledge only after durable acceptance;
  - honour the context;
  - route by key.
- Misconfigured adapters (no `acks=all`, no key partitioning) are the most common way users lose order or durability. The suite addresses that without making the core depend on any broker SDK.
- Official adapters come after v1, on demand.

### 5.8 Consumer side: identity and a documented recipe

- The package provides identity (`message_id`, `key`, `type`, standard headers).
- The docs show an inbox recipe: a `processed_messages` table with `ON CONFLICT DO NOTHING` in the consumer's transaction, plus aggregate-version checks.
- No inbox helper for now. Consumers may not use PostgreSQL, and an inbox brings its own retention and ordering problems. Revisit on real demand, as a separate package.

### Summary

| Question | Decision |
|---|---|
| Ordering | Per-key commit order; empty key = unordered |
| Poison message | Block the key; no skip; breaker for outages; operator tools |
| Scale | 1–5k msg/s, p99 < 1 s (*estimate*, to be measured); beyond that, CDC |
| Environment | Managed PostgreSQL, PgBouncer transaction mode, least privilege, PG 15–19 |
| Driver | Producer on pgx and `database/sql`; relay on pgx |
| Deployment | Embedded library; replica-safe through a lease |
| Adapters | Interface, examples in a separate module, conformance suite |
| Consumer | Identity and a documented recipe |

The common thread is **a narrow promise, proven, that runs everywhere, in a scope one maintainer can sustain.**

## 6. Throughput ceiling model

Every architecture has a ceiling. The package must **publish a measured one, with its environment**, and point beyond it to CDC.

```text
throughput = min( producer commit rate,
                  relay DB rate (read + delete),
                  broker rate = keys in flight / broker ack latency )

per key    ≤ 1 / broker ack latency      (unless the publisher pipelines in order)
```

The per-key bound follows from per-key order itself. Each message is sent only after the previous one of the same key is acknowledged. The database cannot change this bound.

**First measurement, for direction only.** It was run on PostgreSQL 18.7 on a 10-core laptop, with a local SSD, `synchronous_commit=on`, and `wal_sync_method=open_datasync`. The table was minimal: sequence, key, 256 B payload. The tool was pgbench, on 2026-12-17.

| Part | Result |
|---|---|
| Producer: one message per transaction, with a per-key advisory lock | 15.4k tps with 1 client; 46k with 8; 64k with 32. A re-run the same afternoon gave 4.3k, 3.8k–10.2k and 9.6k under background load; see `bench/README.md` |
| Relay, DB side only: read and delete 1,000 rows per statement | Drained 1M rows in under 6 s, which is more than 170k rows/s |
| Relay against 8 concurrent producers | Producers at 38k msg/s; the relay kept up (82 rows left); `n_dead_tup` peaked at 1.3M |

**Caveats.**
- Local commits are unrealistically fast. Whether macOS actually flushed to media was not checked.
- Cloud volumes have higher commit latency, which was not measured.
- No broker was involved, no payload transfer to a client, and no long transactions were running.

**Conclusion:** for a single-table design that reads from the head and deletes, the database is rarely the first bottleneck. The broker round trip and the per-key bound are. For example, 64 keys in flight at 5 ms per ack gives about 12.8k msg/s, and one hot key about 200 msg/s (*estimate*).

*Sourced* reference point: Hatchet v1 reported that `SKIP LOCKED` queues struggled above about 5k tasks/s. That system does more updates per item than a pure outbox, so the numbers are not directly comparable.

## 7. Performance and memory budgets

These are design targets. Allocation and memory bounds are enforced in code and by CI. Throughput and latency are committed only as published measurements.

### 7.1 Producer (on the user's request path)

| Metric | Target | Why |
|---|---|---|
| Round trips | **Exactly 1 per call**: locks and inserts pipelined | Each round trip adds about 0.3–1 ms to the request in the same AZ (*estimate*) |
| Added latency over a plain `INSERT` | p99 ≤ 0.5 ms in the same AZ | The outbox should be invisible to the user |
| DB write cost per message | 1 heap tuple, 1 primary-key entry, and its WAL. No secondary index, no trigger | Every extra index is an extra write for *every* message |
| Memory | O(batch). No payload copy, because pgx encodes from the slice. Upper bound `MaxBytesPerCall` | Avoid doubling memory on the request path |
| Allocations | O(1) per message, excluding the payload. `-benchmem` benchmarks gate CI | Allocations are stable enough to gate. Timings are not |
| Locks | Held from enqueue to commit, on that key only | Costs nothing when the key is the aggregate id, because the aggregate's row lock already serialises those writers |

### 7.2 Relay

| Metric | Target | Notes |
|---|---|---|
| Sustained throughput | **≥ 5k msg/s** with one leader, 64 keys in flight, 5 ms broker ack, 256 B–4 KiB payloads | The theoretical ceiling is 64 / 5 ms ≈ 12.8k. Re-measure on RDS with Kafka |
| Hot key | ≈ 1 / broker ack latency | Documented as a physical limit of per-key order |
| Commit → publish latency | p50 ≈ poll interval / 2 + broker latency; **p99 < 1 s** steady state; a few ms with an in-process wake-up | — |
| DB statements per message | ≈ 2 / N for a pass of N rows | Amortised read and delete |
| Connections | ≤ 2 per replica | Does not consume the user's pool |
| CPU | < 1 core at 5k msg/s, excluding the broker client | The relay is I/O-bound |
| Degradation under a long transaction | Read latency grows roughly linearly with unremovable dead tuples; **delivery never stops** | *Measured* (2026-12-17, `bench/experiments/head_scan.sh`): 7.8–9.8 ms per `LIMIT 100` head read with 200k dead tuples, against 0.1 ms after vacuum. An earlier figure of 0.9 ms was not reproduced. |
| Failover | Delivery gap ≤ lease TTL + renew interval (about 10–13 s); duplicates ≤ one read window at failover (corrected 2026-12-17: acknowledged rows are deleted per pass, so a crash republishes the pass; measured 112–124 of 800) | A shorter TTL detects a dead leader faster, but loses the lease to long GC pauses more easily |

### 7.3 Relay memory

| Metric | Target |
|---|---|
| Read window | Bounded by **rows and bytes**. `MaxWindowBytes` is about 32 MiB by default (*estimate*), so 1,000 × 1 MiB can never be loaded at once (P8) |
| Steady RSS | < 64 MiB, plus payloads in flight |
| Goroutines | ≤ keys in flight + 2, fixed, independent of backlog |
| State across passes | None, so nothing accumulates over time |

### 7.4 Idle cost

- Polling every 250 ms is about 4 queries/s, forever. N replicas following the lease add about N/3 queries/s.
- On Neon or Aurora Serverless, that keeps compute awake and billed.
- **Target: idle backoff.** When empty, stretch the poll interval up to about 5 s. Return to the fast cadence on a wake-up or a full batch (P10).

### 7.5 Deliberately not optimised

- No custom zero-allocation `bytea` scanning. pgx is fast enough, and early micro-optimisation hurts readability.
- No `LISTEN/NOTIFY` for latency (P10).
- No targets above about 10k msg/s. That is CDC territory.

## 8. Success criteria

1. **Order and no loss are proven** by a model-based test, with interleaved commits, on every isolation level and every supported PostgreSQL major. The test must first **fail on a known-wrong implementation**. A test that never failed proves nothing.
2. **Chaos produces neither loss nor false dead-lettering:** relay killed or paused past the lease, connections terminated, broker outage.
3. **Published measurements** of throughput, latency and degradation under long transactions, each with its environment.
4. **Works through PgBouncer transaction mode** under the least-privilege roles.
5. **Memory and allocation bounds** are enforced by CI.
6. A new user can tell from the README, within five minutes, **whether the package fits** their case, and what to use if it does not.

**How each kind of claim is verified:**

| Kind | Method | CI gate |
|---|---|---|
| Allocations and memory | `-benchmem` benchmarks; a memory-bound test with large payloads | **Yes** (stable) |
| Throughput and latency | A separate harness with three axes (payload size, keys in flight, simulated broker latency); results in `RESULTS.md` with the environment | No (CI machines are noisy) |
| Degradation | Soak test with a long transaction; `n_dead_tup` and latency over time | No (local or scheduled) |
| Failover | Kill or `SIGSTOP` the leader; measure the delivery gap and duplicates | No (scheduled) |

## 9. Non-goals

- Exactly-once delivery to a broker.
- Cross-key or global order.
- Job-queue features: priority, cron, workflows.
- Deduplication on behalf of consumers.
- Throughput beyond a **published, measured** ceiling, with its environment stated. The per-key rate is bounded by 1 / broker-ack-latency unless the publisher pipelines in order.

## 10. Open questions before design

1. The message envelope: CloudEvents attributes as headers, or a minimal native set?
2. Whether to offer an in-transaction "flush" mode when the destination is the same database.
3. ~~The module name and repository.~~ **Decided 2026-12-17: `outboxpg`** (`github.com/mantn235/outboxpg`). It names the category, so it is discoverable, and no GitHub repository used the name on that date. Rejected: `pgoutbox` (3 repositories, including `hatchet-dev/pgoutbox`), `goutbox` (two existing Go outbox modules on pkg.go.dev), `pgcourier` (does not say what it is).
4. The measurement environment for §6–§7. Proposed: RDS on gp3 in the same AZ as the service, with Kafka `acks=all`.
