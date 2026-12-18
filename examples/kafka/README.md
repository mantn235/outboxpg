# Kafka publisher and soak test

An example `outboxpg.Publisher` for Kafka with [franz-go](https://github.com/twmb/franz-go), and a soak test that runs outboxpg against a real PostgreSQL and a real Kafka for hours, with faults. It is its own Go module, so the library does not depend on a Kafka client. It is an example, not a supported API: copy `publisher.go` and adapt it.

Versions checked on 2026-12-18: franz-go v1.22.4, Kafka 4.4.0 (`apache/kafka` image), PostgreSQL 18.

## The publisher

| Contract point | How `publisher.go` meets it |
|---|---|
| Durable acceptance | franz-go's defaults: `acks=all` and idempotent writes. Keep them. |
| Per-key order | `Delivery.Key` is the record key, so the default partitioner keeps a key on one partition. An empty key leaves the record unkeyed. |
| Deduplication | `Delivery.ID` goes in the `outbox-id` header, `Delivery.Type` in `outbox-type`, `Delivery.Seq` in `outbox-seq` (decimal), then the message's headers in key order. A consumer keeps the highest `outbox-seq` per record key and drops anything at or below it. |
| Honour `ctx` | `Publish` returns `ctx.Err()` when `ctx` ends, even if the client still holds the record. |
| Error classes | `Classify`: `Permanent` for a record the broker rejects (`MESSAGE_TOO_LARGE`, `INVALID_RECORD`, …), `Unavailable` for errors every record would get (authorization, unknown topic, closed client, network), the error as is for the rest. |

Three things the tests found:

- **`ProduceSync` does not honour its context once the request is sent.** With idempotent writes franz-go does not fail a record after a request carrying it went out, because it cannot know whether the broker wrote it. Against a broker that never answers, `ProduceSync` blocked past its context; `TestPublishReturnsWhenContextEndsWhileBrokerIsSilent` hung until killed. `Publish` therefore waits on the produce promise or on `ctx`, whichever comes first. The record may still be written later: a timeout becomes a possible duplicate, never a loss. After a failover such a late copy can land after newer messages of its key that the next leader published, so consumers must drop IDs they have seen, as the README of outboxpg already asks.
- **An unreachable broker is a plain timeout.** franz-go retries the connection for as long as the context allows, so `Publish` returns `context.DeadlineExceeded` at `PublishTimeout`. That is a transient error: each message in flight counts one attempt, and the relay's breaker opens when three keys fail in a pass with no success. `RecordDeliveryTimeout` did not turn it into `ErrRecordTimeout` in a test against a closed in-process cluster, so the example does not rely on it.
- **`ProducerBatchMaxBytes` (default 1,000,012 bytes) fails a larger record at once** with `MESSAGE_TOO_LARGE`, which is `Permanent`: the message goes dead and its key waits for an operator. Raise it with the topic's `max.message.bytes` if you send large payloads.

`go test -race ./...` runs the publisher against `kfake`, an in-process Kafka, including `publishertest.Run`.

## The soak test

```sh
scripts/soak.sh 8h /path/to/out        # or 30m; RATE=300 messages/s by default
```

It starts PostgreSQL 18 and Kafka 4.4 in Docker (images pinned by digest), builds `cmd/soak`, and runs five processes, each writing JSON lines to `OUT/<role>.jsonl`:

| Role | Does |
|---|---|
| `produce` | Enqueues `RATE` messages a second over 1,000 keys, numbered 1, 2, … per key, in transactions of `RATE/20`. Every 10 min one poison message of 2 MiB, which Kafka rejects. On exit, writes the last number of every key. A commit that returns an error is recorded as ambiguous. |
| `relay` ×2 | One relay each, `relay-a` and `relay-b`, with the default `RelayConfig` (lease 10 s, renew 3 s), so the soak measures the defaults. |
| `verify` | Reads the topic from the start. Per key: a number seen again is a duplicate (allowed), a number lower than the highest seen and not seen before is a reorder (a bug). On exit, every number up to the producer's last that never arrived is lost (a bug), unless its commit was ambiguous. |
| `stats` | `Stats` and the size, dead tuples and autovacuum count of the outbox tables every 30 s; discards dead poison messages. |

Faults, from `faults.log`: Kafka restarts every 20 min (graceful and killed in turn), the leading relay gets `SIGKILL` every 30 min and restarts 5 s later, PostgreSQL is killed and started every 2 h. `KAFKA_EVERY`, `RELAY_EVERY` and `PG_EVERY` change the intervals, in minutes. At the end the producer stops, the relays drain the backlog, and `verify` writes its final counts to `verify.jsonl` (`kind` `verify` with `final`, then `verify_missing`).

Limits of this setup: one Kafka broker, so `acks=all` means the leader only; one laptop for everything, so the soak measures behaviour under faults, not capacity.
