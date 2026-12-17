package outboxpg

import (
	"context"
	mrand "math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Benchmarks need OUTBOXPG_TEST_DSN, like the integration tests. They measure
// this package on top of PostgreSQL; bench/ measures PostgreSQL alone. See
// bench/README.md for how to run both and how to read the numbers.

// benchPayload is the payload of every benchmark message: 256 zero bytes.
var benchPayload = make([]byte, 256)

// benchClients runs b.N transactions from n concurrent clients. ns/op is wall
// time per transaction, so 1e9/ns_op is the throughput.
func benchClients(b *testing.B, n int, tx func(ctx context.Context, rng *mrand.Rand) error) {
	var next atomic.Int64
	var wg sync.WaitGroup
	b.ResetTimer()
	for range n {
		wg.Go(func() {
			ctx := context.Background()
			rng := mrand.New(mrand.NewPCG(mrand.Uint64(), 0))
			for next.Add(1) <= int64(b.N) {
				if err := tx(ctx, rng); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// enqueueTx returns a client step that enqueues perTx messages of one random
// key, out of 10,000, in one transaction.
func enqueueTx(o *Outbox, perTx int) func(context.Context, *mrand.Rand) error {
	return func(ctx context.Context, rng *mrand.Rand) error {
		k := "agg-" + strconv.Itoa(rng.IntN(10_000))
		ms := make([]Message, perTx)
		for i := range ms {
			ms[i] = Message{Key: k, Type: "bench", Payload: benchPayload}
		}
		tx, err := testPool.Begin(ctx)
		if err != nil {
			return err
		}
		if err := o.Enqueue(ctx, tx, ms...); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		return tx.Commit(ctx)
	}
}

// BenchmarkEnqueue is one transaction per message, keyed over 10,000
// aggregates, with 256-byte payloads.
func BenchmarkEnqueue(b *testing.B) {
	for _, clients := range []int{1, 8, 32} {
		b.Run("clients="+strconv.Itoa(clients), func(b *testing.B) {
			o := newOutbox(b, Config{})
			benchClients(b, clients, enqueueTx(o, 1))
		})
	}
}

// BenchmarkEnqueueBatch10 appends ten messages of one key per transaction.
// ns/op is per transaction.
func BenchmarkEnqueueBatch10(b *testing.B) {
	for _, clients := range []int{1, 8, 32} {
		b.Run("clients="+strconv.Itoa(clients), func(b *testing.B) {
			o := newOutbox(b, Config{})
			benchClients(b, clients, enqueueTx(o, 10))
		})
	}
}

// BenchmarkRelayDrain measures how fast one relay empties a backlog of b.N
// messages over 10,000 keys. With ack=0 the publisher returns at once: the
// relay's own ceiling. With ack=5ms it models a broker round trip, the case
// PROBLEM.md section 7.2 budgets (64 keys in flight).
func BenchmarkRelayDrain(b *testing.B) {
	for _, ack := range []time.Duration{0, 5 * time.Millisecond} {
		b.Run("ack="+ack.String(), func(b *testing.B) { benchDrain(b, ack) })
	}
}

// benchDrain enqueues b.N messages, then times one relay draining them with a
// publisher that takes ack per message.
func benchDrain(b *testing.B, ack time.Duration) {
	o := newOutbox(b, Config{})
	const perTx = 1000
	for done := 0; done < b.N; done += perTx {
		ms := make([]Message, min(perTx, b.N-done))
		for i := range ms {
			ms[i] = Message{Key: "agg-" + strconv.Itoa((done+i)%10_000), Type: "bench", Payload: benchPayload}
		}
		enqueue(b, o, ms...)
	}
	var published atomic.Int64
	drained := make(chan struct{})
	obs := ObserverFunc(func(_ context.Context, e Event) {
		if e.Kind == EventPublished && published.Add(1) == int64(b.N) {
			close(drained)
		}
	})
	pub := PublisherFunc(func(ctx context.Context, _ Delivery) error {
		if ack > 0 {
			return sleepCtx(ctx, ack)
		}
		return nil
	})
	r, err := o.NewRelay(testPool, pub, RelayConfig{
		PollInterval: time.Millisecond, IdleInterval: 10 * time.Millisecond, Observer: obs,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(benchPayload)))
	b.ResetTimer()
	stop := runRelay(b, r)
	select {
	case <-drained:
	case <-time.After(10 * time.Minute):
		b.Fatal("relay did not drain")
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msg/s")
	stop()
}

// sleepCtx waits d and returns ctx.Err() if ctx ends first.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if !sleep(ctx, d) {
		return ctx.Err()
	}
	return nil
}
