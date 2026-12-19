package kafkaoutbox

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mantn235/outboxpg"
)

// lanePublisher acknowledges at once, except for keys in lane 1 while down.
type lanePublisher struct {
	down  atomic.Bool
	calls atomic.Int64 // publishes that reached lane 1
}

func (p *lanePublisher) Publish(ctx context.Context, d outboxpg.Delivery) error {
	if laneOfKey(d) != 1 {
		return nil
	}
	p.calls.Add(1)
	if !p.down.Load() {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// laneOfKey puts keys "bad…" in lane 1 and the rest in lane 0.
func laneOfKey(d outboxpg.Delivery) int {
	switch {
	case d.Key == "":
		return -1
	case d.Key[0] == 'b':
		return 1
	}
	return 0
}

// One timeout must release every publish that waits on the same lane, refuse
// later ones without trying, and leave the other lane alone.
func TestGateBlocksOnlyTheSilentLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &lanePublisher{}
		p.down.Store(true)
		g := NewGate(p, laneOfKey, GateConfig{AckTimeout: 5 * time.Second, RetryAfter: 5 * time.Second})
		start := time.Now()

		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- g.Publish(t.Context(), delivery("bad1")) }()
		time.Sleep(4 * time.Second)
		go func() { second <- g.Publish(t.Context(), delivery("bad2")) }()
		for _, c := range []chan error{first, second} {
			if err := <-c; outboxpg.ClassOf(err) != outboxpg.FailureRetryAfter {
				t.Fatalf("err = %v (class %v), want retry after", err, outboxpg.ClassOf(err))
			}
		}
		if took := time.Since(start); took != 5*time.Second {
			t.Fatalf("both returned after %v, want 5s: the second must not wait for its own timeout", took)
		}

		before := p.calls.Load()
		for i := range 100 {
			if err := g.Publish(t.Context(), delivery("bad"+strconv.Itoa(i))); outboxpg.ClassOf(err) != outboxpg.FailureRetryAfter {
				t.Fatalf("blocked publish: %v", err)
			}
			if err := g.Publish(t.Context(), delivery("good")); err != nil {
				t.Fatalf("healthy lane: %v", err)
			}
		}
		if n := p.calls.Load() - before; n != 0 {
			t.Fatalf("%d publishes reached the blocked lane", n)
		}
		if took := time.Since(start); took != 5*time.Second {
			t.Fatalf("blocked and healthy publishes took %v", took-5*time.Second)
		}
	})
}

// A blocked lane lets one probe through per RetryAfter and opens on its ack.
func TestGateProbesAndReopens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &lanePublisher{}
		p.down.Store(true)
		g := NewGate(p, laneOfKey, GateConfig{AckTimeout: 5 * time.Second, RetryAfter: 5 * time.Second})
		_ = g.Publish(t.Context(), delivery("bad"))

		time.Sleep(5 * time.Second)
		before := p.calls.Load()
		done := make(chan error, 10)
		for range 10 {
			go func() { done <- g.Publish(t.Context(), delivery("bad")) }()
		}
		for range 10 {
			if err := <-done; outboxpg.ClassOf(err) != outboxpg.FailureRetryAfter {
				t.Fatalf("while down: %v", err)
			}
		}
		if n := p.calls.Load() - before; n != 1 {
			t.Fatalf("%d probes in one interval, want 1", n)
		}

		p.down.Store(false)
		time.Sleep(5 * time.Second)
		for range 3 {
			if err := g.Publish(t.Context(), delivery("bad")); err != nil {
				t.Fatalf("after recovery: %v", err)
			}
		}
	})
}

// The relay recovers a panicking publisher, so a probe that panics must not
// leave the lane waiting for it forever.
func TestGateSurvivesAPanickingProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &lanePublisher{}
		p.down.Store(true)
		var explode atomic.Bool
		g := NewGate(publisherFunc(func(ctx context.Context, d outboxpg.Delivery) error {
			if explode.Load() {
				panic("boom")
			}
			return p.Publish(ctx, d)
		}), laneOfKey, GateConfig{})
		_ = g.Publish(t.Context(), delivery("bad"))
		time.Sleep(5 * time.Second)
		explode.Store(true)
		func() {
			defer func() { _ = recover() }()
			_ = g.Publish(t.Context(), delivery("bad"))
		}()
		explode.Store(false)
		p.down.Store(false)
		time.Sleep(5 * time.Second)
		if err := g.Publish(t.Context(), delivery("bad")); err != nil {
			t.Fatalf("the lane stayed blocked: %v", err)
		}
	})
}

type publisherFunc func(context.Context, outboxpg.Delivery) error

func (f publisherFunc) Publish(ctx context.Context, d outboxpg.Delivery) error { return f(ctx, d) }

// When the relay ends the context itself, the lane is not to blame.
func TestGateIgnoresTheRelaysCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &lanePublisher{}
		p.down.Store(true)
		g := NewGate(p, laneOfKey, GateConfig{})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := g.Publish(ctx, delivery("bad")); !errors.Is(err, context.DeadlineExceeded) || outboxpg.ClassOf(err) == outboxpg.FailureRetryAfter {
			t.Fatalf("err = %v, want the relay's own deadline", err)
		}
		p.down.Store(false)
		if err := g.Publish(t.Context(), delivery("bad")); err != nil {
			t.Fatalf("the lane was blocked: %v", err)
		}
	})
}

// ByPartition must agree with the partition the client really uses, or the
// gate blocks the wrong keys.
func TestByPartitionMatchesTheClient(t *testing.T) {
	cl := client(t, cluster(t))
	lane := ByPartition(3) // cluster seeds three partitions
	for i := range 50 {
		d := delivery("ord_" + strconv.Itoa(i))
		r, err := cl.ProduceSync(t.Context(), &kgo.Record{Topic: testTopic, Key: []byte(d.Key)}).First()
		if err != nil {
			t.Fatal(err)
		}
		if got := lane(d); got != int(r.Partition) {
			t.Fatalf("key %s: lane %d, partition %d", d.Key, got, r.Partition)
		}
	}
	if got := lane(delivery("")); got >= 0 {
		t.Fatalf("unkeyed lane = %d, want negative", got)
	}
}
