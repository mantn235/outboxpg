# Benchmarks and experiments

Two kinds of measurement live here:

| What | Where | Measures |
|---|---|---|
| Ceiling model | [ceiling/](ceiling/) (pgbench) | What PostgreSQL itself does for append, head read and delete, without outboxpg. This is the bound in PROBLEM.md §6. |
| Package benchmarks | [../bench_test.go](../bench_test.go) (`go test -bench`) | `Enqueue` and the relay on top of PostgreSQL. |
| Degradation | [experiments/head_scan.sh](experiments/head_scan.sh) | The relay's head read while a long transaction keeps deleted rows alive. |
| Planner statistics | [experiments/read_plan.sh](experiments/read_plan.sh) | The relay's read on a backlog when `holds` and `delays` were never analyzed. |
| Slot xmin | [experiments/slot_xmin.sh](experiments/slot_xmin.sh) | A replication slot that keeps a gone standby's xmin, as `Stats.SlotXminAge` reports it. |
| `SECURITY DEFINER` | [experiments/definer_cost.sh](experiments/definer_cost.sh) | What `SECURITY DEFINER` and the pinned `search_path` cost `enqueue()`. |
| Sequence after failover | [experiments/seq_failover.sh](experiments/seq_failover.sh) | Whether the outbox sequence, and so `Delivery.Seq`, can go back after a crash or a promotion. |
| Drain into Kafka | [examples/kafka/scripts/drain.sh](../examples/kafka/scripts/drain.sh) | How fast one leader drains a backlog into a real Kafka. Needs Docker. |

Everything uses the standard libpq variables (`PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE`), or `OUTBOXPG_TEST_DSN` for Go. Point them at a **scratch database**: the scripts create and drop their own tables (`bench_ob`, `bench_head`), and the Go benchmarks use random `obtest_*` schemas.

```sh
# PostgreSQL alone
CLIENTS="1 8 32" SECONDS_PER_RUN=10 BACKLOG=1000000 bench/ceiling/run.sh
DEAD=200000 bench/experiments/head_scan.sh
BACKLOG=200000 bench/experiments/read_plan.sh
bench/experiments/slot_xmin.sh   # needs the cluster of scripts/testdb.sh

# The package
export OUTBOXPG_TEST_DSN='host=... dbname=...'
go test -run '^$' -bench 'Enqueue' -benchtime 5s -benchmem .
go test -run '^$' -bench 'RelayDrain' -benchtime 200000x -count 3 -benchmem .
```

`BenchmarkRelayDrain` reports `msg/s`. `ack=0s` uses a publisher that returns at once, the relay's own ceiling. `ack=5ms` models a broker round trip with 64 keys in flight, the case PROBLEM.md §7.2 budgets. For `BenchmarkEnqueue*`, `ns/op` is wall time per transaction across all clients, so throughput is 1e9 / ns_op.

## Results

### Environment (2026-12-17)

- Apple M4 laptop, 10 cores, 24 GiB, local SSD, macOS.
- PostgreSQL 18.7 (Homebrew), on a Unix socket:
  - `fsync=on`, `synchronous_commit=on`, `wal_sync_method=open_datasync`, `full_page_writes=on`;
  - `shared_buffers=128MB`, `max_wal_size=1GB`.
- Go 1.27.5; pgx v5.13.0.
- **Background load:** a VM process (OrbStack) used between 0.5 and 2.7 cores during the runs. Results varied by up to about 2× between identical runs, so they are reported as ranges. Treat them as direction, not as a benchmark of record. Whether macOS flushed the drive's write cache on `fsync` was not checked; commits are likely faster than on a server.

### Producer

| Run | 1 client | 8 clients | 32 clients |
|---|---|---|---|
| Ceiling, `ceiling/producer.sql`, morning | 15.4k tx/s | 46k | 64k |
| Ceiling, same script, afternoon (`run.sh`) | 4.3k | 3.8k–10.2k | 9.6k |
| outboxpg `enqueue()` via pgbench, `-M prepared` | 3.1k–7.3k | 4.6k–10.6k | 11.2k |
| `BenchmarkEnqueue` (Go, pgx) | 3.8k (263 µs) | 6.9k | 12.3k |

The large drop between morning and afternoon is the same script on the same database, so it comes from the machine, not the code.

The comparison that holds is the one from the same session, at 8 clients, three 10 s runs each, run in rotation:

| Producer | Runs | Median |
|---|---|---|
| Bare table with an advisory lock | 10,248 / 11,795 / 9,841 | 10.2k |
| outboxpg `enqueue()` | 10,642 / 4,631 / 9,645 | 9.6k |
| A single-statement SQL alternative | 7,621 / 7,978 / 8,796 | 8.0k |

The function adds no cost beyond the noise, and the Go client adds little over pgbench. A sequential loop of 2,000 transactions in Go breaks down as: begin 32 µs, enqueue 99 µs, commit 116 µs (the WAL flush).

Allocations per `Enqueue` call: 46 allocations and 1.8 KB for one message; 107 allocations and 20 KB for ten.

### Relay

| Run | Result |
|---|---|
| Ceiling: one session, `ceiling/drain.sql` (read and delete 1,000 rows) | 1M rows in 7.0 s, 142k rows/s; morning run: under 6 s |
| Ceiling: 8 producers and the drain together | producers at 6.6k tx/s, 85 rows left at the end; morning run: 38k tx/s, 82 rows left, `n_dead_tup` peaked at 1.3M |
| `BenchmarkRelayDrain/ack=0s` | 33k–141k msg/s (backlog of 100k–200k over 10,000 keys) |
| `BenchmarkRelayDrain/ack=5ms` | 7.7k–10.3k msg/s; bound 64 / 5 ms = 12.8k |
| Relay allocations | 21 allocations and 2.1 KB per message |

PROBLEM.md §7.2 targets at least 5k msg/s at a 5 ms ack with 64 keys in flight. The measured range is above it.

### Long transactions

`experiments/head_scan.sh` measures with `DEAD=200000`: rows deleted while a REPEATABLE READ transaction stays open, then `ORDER BY seq LIMIT 100`.

| State | Buffers | Execution time |
|---|---|---|
| Snapshot held, 200k dead tuples | 1,632 | 7.8–9.8 ms |
| After release and VACUUM | 3 | 0.1 ms |

An earlier note in PROBLEM.md gave 0.9 ms for the first case. That figure was not reproduced, and the record now uses the numbers above.

### Planner statistics

`experiments/read_plan.sh` on 2026-12-18 (same laptop, PostgreSQL 18.7, throwaway cluster from `scripts/testdb.sh`, which runs with `fsync=off`; the read does not write). `messages` analyzed, 1,000 keys, window 1,000 rows. Three runs each:

| Backlog | `holds` and `delays` | Buffers | Execution time |
|---|---|---|---|
| 200k | never analyzed | 2,945 hit, plus a sort that spills to temp files | 98–117 ms |
| 200k | analyzed | 20 | 1.1–1.3 ms |
| 20k | never analyzed | 40,298 | 6.9–7.2 ms |
| 20k | analyzed | 19 | 1.1–1.2 ms |

`Migrate` analyzes the tables when one of them was never analyzed, from v0.3.0 (docs/DESIGN.md §8). `BenchmarkRelayDrain` builds a fresh schema each run, so its `ack=0s` numbers above were taken without these statistics.

### The sequence after a crash or a failover

`experiments/seq_failover.sh` on 2026-12-19, PostgreSQL 18.7. 40 rows, then 100 more; "seen" is the highest `seq` visible on the primary before it broke, which a relay may have published.

| Case | Seen | Highest row that survived | Next `seq` | |
|---|---|---|---|---|
| Crash, `synchronous_commit = on` | 140 | 140 | 166 | forward |
| Crash, `synchronous_commit = off`, WAL not flushed | 140 | 40 | 67 | **back** |
| Promote a standby that had caught up | 140 | 140 | 166 | forward |
| Promote an asynchronous standby cut off after 40 | 140 | 40 | 67 | **back** |
| The same with synchronous replication | 40 | 40 | 67 | forward: the 100 commits never became visible |
| Asynchronous and behind, then `setval` | 140 | 40 | 1,000,067 | forward |

### `SECURITY DEFINER`

`experiments/definer_cost.sh` on 2026-12-19 (PostgreSQL 18.7, the `fsync=off` cluster of `scripts/testdb.sh`, so the commit hides less of the function's cost). One client, one message per call, 9 rounds of 10 s, the four variants interleaved:

| Variant | Median tps | Against `invoker` |
|---|---|---|
| `SECURITY DEFINER`, `SET search_path` (version 2) | 28,470 | −2.4 % |
| `SECURITY DEFINER` only | 29,395 | +0.7 % |
| `SET search_path` only | 28,975 | −0.7 % |
| neither (as version 1) | 29,183 | — |

The difference, about 1 µs per call, is smaller than the spread between rounds of one variant (26.1k–30.1k for version 2; one round was disturbed and fell to 16k for two variants). So `SECURITY DEFINER` does not explain a slowdown larger than a few percent.

### Draining into Kafka

`examples/kafka/scripts/drain.sh` on 2026-12-19: 223k–233k messages of about 256 bytes over 1,000 keys, enqueued with no relay running, then one relay with the default `RelayConfig` except `MaxInFlightKeys`. Kafka 4.4.0, one broker, `acks=all`; PostgreSQL 18; both in a Docker Desktop VM with 1 CPU that other containers share. Three runs each, interleaved:

| `MaxInFlightKeys` | Messages per second | Mean publish time |
|---|---|---|
| 64 (default) | 3,736 / 3,738 / 3,865 | 14 ms |
| 256 | 4,610 / 7,120 / 8,105 | 22 ms |

At 64 the relay is near its bound of 64 / 14 ms = 4.5k/s: the wait for the broker limits it, and more keys in flight help. These are numbers of this VM, not of Kafka or of outboxpg in production.

### Failover

`failover_test.go`, with two relays in child processes, 800 messages over 20 keys, `LeaseTTL` 1 s, `LeaseRenew` 100 ms, and a table standing in for the broker. Three runs:

| Scenario | Lost | Order violations | Duplicates | Longest gap |
|---|---|---|---|---|
| `kill -9` the leader | 0 | 0 | 112–124 | 983–997 ms |
| `SIGSTOP` 300 ms, shorter than the lease | 0 | 0 | 0 | — |
| `SIGSTOP` longer than the lease, then `SIGCONT` | 0 | 0 (no guarantee) | 308–353 | — |

## Not measured yet

- Cloud volumes such as RDS gp3, where commit latency is higher.
- Throughput with a replicated Kafka. The runs above use one broker, so `acks=all` waits for the leader only. [examples/kafka](../examples/kafka/README.md) has a soak with three brokers, which measures faults, not throughput.
- Throughput through PgBouncer. CI only checks that the tests pass behind it.
- A soak of hours with a long transaction. The 8-hour soak in [examples/kafka](../examples/kafka/README.md) has none.
