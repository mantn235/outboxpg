// Package publishertest checks that an outboxpg.Publisher keeps the parts of
// its contract that a test can observe: it accepts deliveries for different
// keys concurrently, it returns when its context ends, and it classifies
// failures so that an outage never dead-letters the backlog.
//
// Durability (contract point 1) and per-key routing (point 4) depend on the
// destination and are not checked here: test them against the real broker.
//
// Call Run from a test of the publisher's package:
//
//	func TestPublisherContract(t *testing.T) {
//		publishertest.Run(t, publishertest.Harness{
//			New:      func(t *testing.T) outboxpg.Publisher { return newPublisher(t) },
//			Rejected: func(t *testing.T) outboxpg.Delivery { return oversized() },
//		})
//	}
package publishertest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/mantn235/outboxpg"
)

// Harness tells Run how to build the publisher under test and, optionally,
// how to make its destination fail. Run calls New once per subtest, then the
// fault hook of that subtest, so a hook may act on what New built last.
type Harness struct {
	// New returns the publisher, connected to a destination that works.
	// Required.
	New func(t *testing.T) outboxpg.Publisher
	// Delivery returns the i-th delivery for key. Default: a small JSON
	// payload with a fresh ID.
	Delivery func(key string, i int) outboxpg.Delivery
	// Rejected returns a delivery the destination refuses on its own merits,
	// such as one over its size limit. Publish must return Permanent for it.
	Rejected func(t *testing.T) outboxpg.Delivery
	// Silence makes the destination take requests and never answer, until
	// restore is called. Publish must return soon after its context ends,
	// with an error that is not Permanent.
	Silence func(t *testing.T) (restore func())
	// Down makes the destination unreachable, or refuse every request, until
	// restore is called. Publish must not return Permanent: an outage marked
	// Permanent turns every message dead. Unavailable is best; a plain error
	// works but costs attempts until the relay's breaker opens.
	Down func(t *testing.T) (restore func())
	// Slack is how long after its context ends Publish may still run.
	// Default 1 s.
	Slack time.Duration
}

// Run runs the contract checks as subtests of t. A check whose hook is nil
// is skipped.
func Run(t *testing.T, h Harness) {
	t.Helper()
	if h.New == nil {
		t.Fatal("publishertest: Harness.New is required")
	}
	if h.Delivery == nil {
		h.Delivery = defaultDelivery
	}
	if h.Slack <= 0 {
		h.Slack = time.Second
	}
	t.Run("AcceptsKeysConcurrently", func(t *testing.T) { acceptsConcurrently(t, h) })
	t.Run("ReturnsOnCancelledContext", func(t *testing.T) { cancelled(t, h) })
	t.Run("RejectedIsPermanent", func(t *testing.T) {
		if h.Rejected == nil {
			t.Skip("Harness.Rejected not set")
		}
		p := h.New(t)
		err := p.Publish(t.Context(), h.Rejected(t))
		if c := outboxpg.ClassOf(err); c != outboxpg.FailurePermanent {
			t.Fatalf("Publish(rejected) = %v (class %v), want a Permanent error", err, c)
		}
	})
	t.Run("ReturnsWhenDestinationIsSilent", func(t *testing.T) {
		if h.Silence == nil {
			t.Skip("Harness.Silence not set")
		}
		p := h.New(t)
		warm(t, h, p)
		restore := h.Silence(t)
		defer restore()
		const deadline = 300 * time.Millisecond
		took, err := publishWithin(t, p, h.Delivery("silent", 0), deadline)
		if took > deadline+h.Slack {
			t.Fatalf("Publish took %v with a %v context, want at most %v more", took, deadline, h.Slack)
		}
		if err == nil {
			t.Fatal("Publish returned nil while the destination never answered")
		}
		notPermanent(t, err, "silent destination")
	})
	t.Run("OutageIsNotPermanent", func(t *testing.T) {
		if h.Down == nil {
			t.Skip("Harness.Down not set")
		}
		p := h.New(t)
		warm(t, h, p)
		restore := h.Down(t)
		defer restore()
		const deadline = 2 * time.Second
		took, err := publishWithin(t, p, h.Delivery("down", 0), deadline)
		if took > deadline+h.Slack {
			t.Fatalf("Publish took %v with a %v context, want at most %v more", took, deadline, h.Slack)
		}
		if err == nil {
			t.Fatal("Publish returned nil while the destination was down")
		}
		notPermanent(t, err, "destination down")
		if c := outboxpg.ClassOf(err); c != outboxpg.FailureUnavailable {
			t.Logf("outage returned %v (class %v): Unavailable would pause the relay without counting attempts", err, c)
		}
	})
}

func defaultDelivery(key string, i int) outboxpg.Delivery {
	return outboxpg.Delivery{
		ID:         uuid.NewV7(),
		Key:        key,
		Type:       "publishertest.event",
		Headers:    map[string]string{"publishertest": "1"},
		Payload:    fmt.Appendf(nil, `{"key":%q,"i":%d}`, key, i),
		Attempt:    1,
		EnqueuedAt: time.Now(),
	}
}

// acceptsConcurrently publishes to several keys at once, each key in order,
// as the relay does. Run it with -race.
func acceptsConcurrently(t *testing.T, h Harness) {
	p := h.New(t)
	const keys, per = 8, 5
	var wg sync.WaitGroup
	errs := make(chan error, keys*per)
	for k := range keys {
		wg.Go(func() {
			key := fmt.Sprintf("key-%d", k)
			for i := range per {
				if err := p.Publish(t.Context(), h.Delivery(key, i)); err != nil {
					errs <- fmt.Errorf("%s #%d: %w", key, i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// cancelled calls Publish with a context that has already ended. It may
// still succeed, but it must return promptly, and a failure is not the
// message's fault.
func cancelled(t *testing.T, h Harness) {
	p := h.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	err := p.Publish(ctx, h.Delivery("cancelled", 0))
	if took := time.Since(start); took > h.Slack {
		t.Fatalf("Publish took %v with a cancelled context, want at most %v", took, h.Slack)
	}
	notPermanent(t, err, "cancelled context")
}

// warm publishes one delivery, so connections and metadata exist before a
// fault hook breaks the destination.
func warm(t *testing.T, h Harness, p outboxpg.Publisher) {
	t.Helper()
	if err := p.Publish(t.Context(), h.Delivery("warm", 0)); err != nil {
		t.Fatalf("Publish before the fault: %v", err)
	}
}

// publishWithin publishes d with a context that ends after deadline, and
// returns how long Publish took.
func publishWithin(t *testing.T, p outboxpg.Publisher, d outboxpg.Delivery, deadline time.Duration) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	start := time.Now()
	err := p.Publish(ctx, d)
	return time.Since(start), err
}

func notPermanent(t *testing.T, err error, what string) {
	t.Helper()
	if c := outboxpg.ClassOf(err); c == outboxpg.FailurePermanent {
		t.Fatalf("%s: Publish returned a Permanent error (%v); only a fault of the message itself may be Permanent", what, err)
	}
}
