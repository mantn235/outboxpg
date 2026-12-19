# Kafka publisher and soak test

An example `outboxpg.Publisher` for Kafka with [franz-go](https://github.com/twmb/franz-go), and a soak test that runs outboxpg against a real PostgreSQL and a real Kafka for hours, with faults. It is its own Go module, so the library does not depend on a Kafka client. It is an example, not a supported API: copy `publisher.go` and adapt it.

Versions checked on 2026-12-18: franz-go v1.22.4, Kafka 4.4.0 (`apache/kafka` image), PostgreSQL 18.

## The publisher

| Contract point | How `publisher.go` meets it |
|---|---|
| Durable acceptance | franz-go's defaults: `acks=all` and idempotent writes. Keep them. |
| Per-key order | `Delivery.Key` is the record key, so the default partitioner keeps a key on one partition. An empty key leaves the record unkeyed. |
| Deduplication | `Delivery.ID` goes in the `outbox-id` header, `Delivery.Type` in `outbox-type`, `Delivery.Seq` in `outbox-seq` (decimal), then the message's headers in key order. A consumer keeps the highest `outbox-seq` per record key and drops anything at or below it. Read the README's warning on failover to an asynchronous standby first. |
| Honour `ctx` | `Publish` returns `ctx.Err()` when `ctx` ends, even if the client still holds the record. |
| Error classes | `Classify`: `Permanent` for a record the broker rejects (`MESSAGE_TOO_LARGE`, `INVALID_RECORD`, …), `Unavailable` for errors every record would get (authorization, unknown topic, closed client, network), the error as is for the rest. |

Three things the tests found:

- **`ProduceSync` does not honour its context once the request is sent.** With idempotent writes franz-go does not fail a record after a request carrying it went out, because it cannot know whether the broker wrote it. Against a broker that never answers, `ProduceSync` blocked past its context; `TestPublishReturnsWhenContextEndsWhileBrokerIsSilent` hung until killed. `Publish` therefore waits on the produce promise or on `ctx`, whichever comes first. The record may still be written later: a timeout becomes a possible duplicate, never a loss. After a failover such a late copy can land after newer messages of its key that the next leader published, so consumers must drop IDs they have seen, as the README of outboxpg already asks.
- **An unreachable broker is a plain timeout.** franz-go retries the connection for as long as the context allows, so `Publish` returns `context.DeadlineExceeded` at `PublishTimeout`. That is a transient error: each message in flight counts one attempt, and the relay's breaker opens when three keys fail in a pass with no success. `RecordDeliveryTimeout` did not turn it into `ErrRecordTimeout` in a test against a closed in-process cluster, so the example does not rely on it.
- **`ProducerBatchMaxBytes` (default 1,000,012 bytes) fails a larger record at once** with `MESSAGE_TOO_LARGE`, which is `Permanent`: the message goes dead and its key waits for an operator. Raise it with the topic's `max.message.bytes` if you send large payloads.

`go test -race ./...` runs the publisher against `kfake`, an in-process Kafka, including `publishertest.Run`.

## A partial outage

When some partitions cannot take writes and the rest can, a plain `Publisher` lets the dead part stop the healthy one: [DESIGN §6](../../docs/DESIGN.md#6-failures) says why. `gate.go` isolates each partition:

```go
pub := kafkaoutbox.NewGate(kafkaoutbox.New(client, topic), kafkaoutbox.ByPartition(12), kafkaoutbox.GateConfig{})
```

After one publish goes unacknowledged for `AckTimeout` (5 s), the partition is blocked. Its messages get `RetryAfter` at once, which counts no attempt, except one probe every 5 s of at most 500 ms. The first acknowledgement opens it again.

Measured on 2026-12-19 with `scripts/partial.sh`: three brokers, 12 partitions with one replica each, 300 messages/s over 1,000 keys, broker 2 killed for 6 minutes, which left 4 partitions without a leader. Healthy keys receive 200 messages/s. One run each, on the laptop of the soak test:

| Publisher | Healthy keys delivered, from 30 s to 6 min into the run | Oldest at delivery |
|---|---|---|
| Plain, `PublishTimeout` 30 s (the default) | 4.8 msg/s | 358 s |
| Plain, `PublishTimeout` 5 s | 8.0 msg/s, then none: the breaker opened | 374 s |
| Plain, 5 s, timeouts returned as `RetryAfter` | 27 msg/s | 321 s |
| Gate, but probes may take 5 s | 45 msg/s in the first 100 s, then none | 272 s |
| Gate | 204 msg/s throughout | 3.8 s, after 5.3 s when the broker died |

No run lost or reordered a message, and none went dead. The gated run had 21 duplicates in 126,000 messages. The plain rows ran on v0.4.1, the last one on the relay that reads on after a full window of delayed keys; without that change the gated run fell behind again after about 3.5 minutes.

**Longer outages.** Each time blocked keys return, the relay has to read past their whole backlog, so a blocked key waits `RetryAfter` (5 s) or a sixtieth of its message's age, whichever is longer: a minute per hour. After an outage of an hour its messages therefore take up to a minute and a half to start flowing. Checked by enqueuing first the 1,000 messages per dead key that 55 minutes would leave, about 330,000 in all: over the next 3 minutes healthy keys got 201 msg/s, at most 9 s old. With a fixed 5 s wait they stopped within a minute.

**Slow partitions.** A gate does not help with a partition that answers, but slowly: below `AckTimeout` it stays open, and every pass waits for it. With 3 s per acknowledgement on a third of the partitions, healthy keys got about 33 msg/s, gate or no gate. An `AckTimeout` of 1 s treats such a partition as down: healthy keys got about 190 msg/s once settled, the slow partitions nothing, and at start-up the healthy ones were blocked too for some 20 s. If a destination is slow for long, give it its own schema and relay.

Limits: one run each. A partition below `min.insync.replicas` was tested against the in-process Kafka only; it behaves like a silent one. Unkeyed messages are not gated. Keep `AckTimeout` above the time a leader election takes in a rolling restart.

## The soak test

```sh
scripts/soak.sh 8h /path/to/out        # or 30m; RATE=300 messages/s by default
BROKERS=3 scripts/soak.sh 90m /path/to/out   # three brokers instead of one
```

It starts PostgreSQL 18 and Kafka 4.4 in Docker (images pinned by digest), builds `cmd/soak`, and runs five processes, each writing JSON lines to `OUT/<role>.jsonl`:

| Role | Does |
|---|---|
| `produce` | Enqueues `RATE` messages a second over 1,000 keys, numbered 1, 2, … per key, in transactions of `RATE/20`. Every 10 min one poison message of 2 MiB, which Kafka rejects. On exit, writes the last number of every key. A commit that returns an error is recorded as ambiguous. |
| `relay` ×2 | One relay each, `relay-a` and `relay-b`, with the default `RelayConfig` (lease 10 s, renew 3 s), so the soak measures the defaults. |
| `verify` | Reads the topic from the start. Per key: a number seen again is a duplicate (allowed), a number lower than the highest seen and not seen before is a reorder (a bug). On exit, every number up to the producer's last that never arrived is lost (a bug), unless its commit was ambiguous. |
| `stats` | `Stats` and the size, dead tuples and autovacuum count of the outbox tables every 30 s; discards dead poison messages. |

Faults, from `faults.log`: Kafka restarts every 20 min (graceful and killed in turn), the leading relay gets `SIGKILL` every 30 min and restarts 5 s later, PostgreSQL is killed and started every 2 h. `KAFKA_EVERY`, `RELAY_EVERY` and `PG_EVERY` change the intervals, in minutes. With `BROKERS=3` the topic has three replicas and `min.insync.replicas=2`, and the Kafka faults differ: one broker is killed for 20 s, a different one each time, and every fourth fault kills two for 45 s, which leaves too few replicas to acknowledge a write. At the end the producer stops, the relays drain the backlog, and `verify` writes its final counts to `verify.jsonl` (`kind` `verify` with `final`, then `verify_missing`).

### Result: 8 hours, 2026-12-18

Apple M4 laptop; Docker Desktop VM with 1 CPU and 6 GB, shared with unrelated containers; outboxpg at `fae627e` (v0.4.0 without later documentation), default `RelayConfig`, 300 messages/s.

| | |
|---|---|
| Messages committed | 8,483,145 |
| Lost | 0 |
| Out of order on first delivery | 0 |
| Duplicates | 461 (0.005 %) |
| Faults injected | 16 `SIGKILL` of the leader, 12 graceful restarts and 11 kills of Kafka, 4 kills of PostgreSQL |
| Poison messages | 48 sent, 48 dead and discarded, 0 delivered |
| Failed enqueues | 2,115 messages, all during the PostgreSQL kills, rolled back and not numbered; no ambiguous commit |
| Commit-to-consumer latency without a fault | median of the 30 s windows: p50 172 ms, p99 322 ms. Worst window away from a fault: p99 4.7 s |
| Relay memory | `runtime.MemStats.Sys` at most 31 MB, flat over the four quarters of the run |
| `messages` table | at most 12.5 MB, flat from the second quarter; at most 17,266 dead tuples in a sample |

Longest latency seen within 75 s of a fault, faults that overlapped another left out:

| Fault | Runs | Longest latency |
|---|---|---|
| Leader killed | 16 | 8.3–12.1 s; the lease has to run out (10 s TTL, retried every 3 s) |
| Kafka restarted gracefully | 8 | 5.9–31.5 s |
| Kafka killed and started | 11 | 15.3–25.7 s |

Where the 461 duplicates came from: 256 around the four PostgreSQL kills (64 each; a graceful Kafka restart had started 1–3 s earlier each time), 64 after one Kafka restart in which 64 publishes ran into `PublishTimeout`, 64 after one of the 16 leader kills, and 77 in a stall that the test did not inject. In that stall, 11:45–11:47 UTC, PostgreSQL statements timed out, Kafka took up to 12 s to acknowledge and the producer stood still, all at once; the lease changed hands twice and the longest latency was 48 s. Everything stalling together points at the laptop or the Docker VM, but the cause was not established.

An earlier run the same day stopped after 61 minutes because `soak.sh` did not survive a failed `docker restart` (fixed since). Drained by hand, it had 1,007,010 messages, 0 lost, 0 out of order, 278 duplicates.

### Result: three brokers, 90 minutes, 2026-12-18

The same laptop and VM, the library code of v0.4.0, 300 messages/s, `BROKERS=3 KAFKA_EVERY=4 RELAY_EVERY=12 PG_EVERY=30`.

| | |
|---|---|
| Messages committed | 1,610,040 |
| Lost | 0 |
| Out of order on first delivery | 0 |
| Duplicates | 575 (0.036 %) |
| Poison messages | 9 sent, 9 dead and discarded, 0 delivered; nothing else went dead |
| Failed enqueues | 630 messages, rolled back and not numbered; no ambiguous commit |
| Commit-to-consumer latency away from a fault | median of the 30 s windows: p50 187 ms, p99 396 ms |
| Relay memory | `runtime.MemStats.Sys` at most 32 MB |

| Fault | Runs | Longest latency | Duplicates |
|---|---|---|---|
| One broker killed for 20 s | 17 | 8.9–22.9 s | 0 |
| Two brokers killed for 45 s | 5 | 69.1–74.7 s, the outage included | 64 in four runs, 0 in one |
| Leader killed | 7 | 8.3–13.1 s | 64 in one run, 0 in six |
| PostgreSQL killed and started | 2 | 1.8–2.0 s | 105 and 150 |

With one broker down the topic still accepts writes, but delivery pauses while leadership of its partitions moves. With two down nothing can be acknowledged: the backlog waits in PostgreSQL (19,005 messages in the largest sample), no message goes dead, and it drains once the brokers are back.

Two stalls had no injected fault near them: at 20:43 and 21:07 UTC the longest latency reached 29 s and 18 s, with no duplicates and no change of leader. The producer, which only talks to PostgreSQL, slowed down at the same time, so it was not Kafka alone. The cause was not established.

The duplicate rate is not comparable with the 8-hour run: faults came about four times as often. All three brokers share one machine, so this covers a broker that dies, not a network partition between brokers or the latency between zones.

### Limits

In the 8-hour run, one Kafka broker, so `acks=all` means the leader only. In both, `docker kill` ends the processes but keeps the page cache, so it is a crash of PostgreSQL or Kafka, not a power loss; one laptop for everything, so the soak measures behaviour under faults, not capacity.

## Fencing with transactions

The relay cannot stop a leader that was paused past its lease from finishing a publish ([DESIGN §5](../../docs/DESIGN.md#5-leadership)). Kafka can reject an old producer: when a second producer claims the same transactional id, the broker refuses the first one's epoch. `cmd/fence` tries it against a real broker. A is the old leader, frozen while it publishes m1; B is its successor, which publishes m1 again and then m2.

```sh
go run ./cmd/fence order
go run ./cmd/fence throughput -n 10000
```

Result on 2026-12-19, Kafka 4.4.0, one broker, franz-go v1.22.4, five runs with the same outcome:

| Scenario | A `read_committed` consumer sees | What A got |
|---|---|---|
| Idempotent producers, as this example publishes | m0 m1 m2 **m1** | accepted |
| Both leaders share a transactional id | m0 m1 m2 | `INVALID_PRODUCER_EPOCH` |
| The same, but A was paused between winning the lease and claiming the id, and claims it after B | m1 m2 **m1** | accepted; B, the rightful leader, is fenced |

The third row is why a transactional id alone is not enough: Kafka orders claims by arrival, not by lease term. Closing it takes a check, after the claim and before the first publish, that the lease is still held. If A claims after B, A's check fails and A publishes nothing; B is fenced once and has to claim again. The relay has no hook for such a check today.

The cost, 10,000 messages of 256 bytes, three interleaved runs, on a Docker VM with 1 CPU shared with other containers:

| In flight | Idempotent, msg/s | Transactional, msg/s |
|---|---|---|
| 64 | 5,310 / 6,521 / 7,039 | 1,174 / 1,546 / 4,948 |
| 256 | 3,882 / 15,955 / 26,912 | 980 / 1,736 / 1,906 |

The runs vary a lot, but the transactional one was slower in each of the six pairs. One transactional id allows one transaction at a time, so concurrent publishes have to share transactions (33 messages each with 64 in flight, about 140 with 256), and each waits for the commit. Every consumer must also read with `read_committed`, or it sees the aborted records too.

So this example stays with idempotent writes. A stale copy is a duplicate, which a consumer has to handle anyway, and comparing `outbox-seq` drops it. Transactions would pay off for a consumer that can neither deduplicate nor compare, and then only with the lease check.
