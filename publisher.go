package outboxpg

import (
	"context"
	"time"
)

// Delivery is a message handed to a Publisher.
type Delivery struct {
	Message
	// Attempt is 1 on the first try.
	Attempt int
	// EnqueuedAt is the database time of the producing transaction.
	EnqueuedAt time.Time
}

// Publisher sends one message to the destination.
//
// The contract:
//
//  1. Return nil only after the destination has durably accepted the message,
//     for example a Kafka produce with acks=all, or a JetStream ack.
//  2. Publish is called concurrently for different keys, and never
//     concurrently for the same key.
//  3. Honour ctx. The relay cancels it at RelayConfig.PublishTimeout, on
//     shutdown after RelayConfig.ShutdownGrace, and when it loses the lease.
//  4. Route by Delivery.Key so the destination keeps per-key order, for
//     example by using it as the Kafka record key.
//  5. Send Delivery.ID along, as a header, so consumers can deduplicate.
//
// Classify failures with Permanent, RetryAfter and Unavailable. Any other
// error is retried with backoff and counts as an attempt. A panic counts as a
// plain error.
//
// Permanent is for a fault of this one message, such as a payload the
// destination rejects. An error that every message would get, such as failed
// authentication or an unknown endpoint, is an outage of the destination:
// return Unavailable for it, or every message becomes dead and every key is
// held until an operator requeues them.
type Publisher interface {
	Publish(ctx context.Context, d Delivery) error
}

// PublisherFunc adapts a function to Publisher.
type PublisherFunc func(ctx context.Context, d Delivery) error

// Publish calls f.
func (f PublisherFunc) Publish(ctx context.Context, d Delivery) error { return f(ctx, d) }
