package kafkaoutbox

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mantn235/outboxpg"
)

// Gate keeps one unreachable partition from slowing down the others.
//
// A relay pass ends when its slowest key ends, so keys of a partition that
// does not answer hold the pass, and its MaxInFlightKeys slots, for the whole
// PublishTimeout, and every healthy key waits with them. The relay cannot
// tell which keys share a partition; the publisher can. Gate calls such a
// shared fate a lane. When a lane gives no acknowledgement within AckTimeout,
// Gate blocks it: publishes waiting on it return, and later ones return
// without trying, except one probe every RetryAfter. The first
// acknowledgement unblocks the lane.
//
// A blocked publish returns outboxpg.RetryAfter, so it counts no attempt and
// an outage cannot make its messages dead. It also means the relay's breaker
// stays closed, and each blocked key costs one UPDATE per RetryAfter.
//
// A slow lane is not a silent one. While a lane takes less than AckTimeout, it
// stays open and the pass waits for it.
//
// Like a PublishTimeout, giving up on a publish can duplicate it, never lose
// it: the broker may still write the record.
type Gate struct {
	next   outboxpg.Publisher
	laneOf func(outboxpg.Delivery) int
	cfg    GateConfig

	mu    sync.Mutex
	lanes map[int]*lane
}

// GateConfig sets the delays of a Gate. A zero field takes its default.
type GateConfig struct {
	// AckTimeout is how long a lane may take to acknowledge a message before
	// it counts as unreachable. It bounds how long an outage of one lane stalls
	// the others, once. Keep it below RelayConfig.PublishTimeout and above the
	// time a partition needs to elect a new leader in a routine restart, or
	// every restart causes duplicates. Default 5s.
	AckTimeout time.Duration
	// ProbeTimeout is how long a probe of a blocked lane may take. The pass
	// waits for the probe, so this is what a blocked lane keeps costing the
	// others, up to once per RetryAfter and lane. Default 500ms.
	ProbeTimeout time.Duration
	// RetryAfter is the delay between probes of a blocked lane, and the least
	// delay before a blocked key is tried again: a key whose message is older
	// than 60 times this waits longer, a minute per hour of age. Default 5s.
	RetryAfter time.Duration
}

// lane is the state of one lane, guarded by Gate.mu.
type lane struct {
	blocked   bool
	probing   bool          // one publish is testing the blocked lane
	nextProbe time.Time     // when the next one may start
	closed    chan struct{} // closed when the lane becomes blocked
}

var errLaneBlocked = errors.New("kafkaoutbox: partition is not acknowledging")

// NewGate wraps next. laneOf returns the lane of a delivery; a negative lane is
// not gated.
func NewGate(next outboxpg.Publisher, laneOf func(outboxpg.Delivery) int, cfg GateConfig) *Gate {
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = 5 * time.Second
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 500 * time.Millisecond
	}
	if cfg.RetryAfter <= 0 {
		cfg.RetryAfter = 5 * time.Second
	}
	return &Gate{next: next, laneOf: laneOf, cfg: cfg, lanes: make(map[int]*lane)}
}

// ByPartition returns a lane function for a topic with n partitions: the
// partition franz-go's default partitioner picks for the key. Unkeyed
// messages have no fixed partition and are not gated. If the topic has grown
// since, lanes no longer match partitions exactly: the gate then blocks some
// healthy keys during an outage, but correctness does not depend on it.
func ByPartition(n int) func(outboxpg.Delivery) int {
	p := kgo.StickyKeyPartitioner(nil).ForTopic("")
	return func(d outboxpg.Delivery) int {
		if d.Key == "" {
			return -1 // also keeps p stateless, so concurrent calls are safe
		}
		return p.Partition(&kgo.Record{Key: []byte(d.Key)}, n)
	}
}

// Publish publishes d through the gate.
func (g *Gate) Publish(ctx context.Context, d outboxpg.Delivery) error {
	id := g.laneOf(d)
	if id < 0 {
		return g.next.Publish(ctx, d)
	}
	l, closed, probe, ok := g.enter(id)
	if !ok {
		return g.later(d, errLaneBlocked)
	}

	timeout := g.cfg.AckTimeout
	if probe {
		timeout = g.cfg.ProbeTimeout
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if !probe {
		// Leave with the first publish that finds the lane blocked, instead of
		// each waiting for its own timeout.
		returned := make(chan struct{})
		defer close(returned)
		go func() {
			select {
			case <-closed:
				cancel()
			case <-returned:
			}
		}()
	}
	acked, gaveUp := false, false
	// Deferred, because the relay recovers a panic of next: a probe that never
	// left would keep the lane blocked for good.
	defer func() { g.leave(l, probe, acked, gaveUp) }()
	err := g.next.Publish(pctx, d)
	acked = err == nil
	gaveUp = err != nil && pctx.Err() != nil && ctx.Err() == nil
	if gaveUp {
		return g.later(d, err)
	}
	return err
}

// enter admits a publish to lane id, or reports false when it is blocked and
// not due for a probe.
func (g *Gate) enter(id int) (l *lane, closed <-chan struct{}, probe, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	l = g.lanes[id]
	if l == nil {
		l = &lane{closed: make(chan struct{})}
		g.lanes[id] = l
	}
	if l.blocked {
		if l.probing || time.Now().Before(l.nextProbe) {
			return nil, nil, false, false
		}
		l.probing, probe = true, true
	}
	return l, l.closed, probe, true
}

// leave records how a publish ended.
func (g *Gate) leave(l *lane, probe, acked, gaveUp bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if probe {
		l.probing = false
		l.nextProbe = time.Now().Add(g.cfg.RetryAfter)
	}
	switch {
	case acked && l.blocked:
		l.blocked, l.closed = false, make(chan struct{})
	case gaveUp && !l.blocked:
		l.blocked, l.nextProbe = true, time.Now().Add(g.cfg.RetryAfter)
		close(l.closed)
	}
}

// later delays d without counting an attempt.
func (g *Gate) later(d outboxpg.Delivery, err error) error {
	return outboxpg.RetryAfter(fmt.Errorf("partition blocked: %w", err), g.wait(d))
}

// wait returns how long a blocked d waits: RetryAfter or a sixtieth of its
// age, whichever is longer. Every time blocked keys return, the relay has to
// read past their whole backlog, which grows with the outage. Waiting in
// proportion keeps that work constant, so an outage of hours costs the
// healthy keys no more than one of minutes. The age, unlike the time since
// the lane was blocked, survives a change of leader. The jitter spreads the
// keys of a lane, so they do not all return in one pass.
func (g *Gate) wait(d outboxpg.Delivery) time.Duration {
	w := g.cfg.RetryAfter
	if !d.EnqueuedAt.IsZero() {
		w = max(w, time.Since(d.EnqueuedAt)/60)
	}
	return w + rand.N(w/2+1) //nolint:gosec // jitter, not a secret
}
