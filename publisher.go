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
type Publisher interface {
	Publish(ctx context.Context, d Delivery) error
}

// PublisherFunc adapts a function to Publisher.
type PublisherFunc func(ctx context.Context, d Delivery) error

// Publish calls f.
func (f PublisherFunc) Publish(ctx context.Context, d Delivery) error { return f(ctx, d) }

// ChainPublisher is an optional extension of Publisher. The relay passes it
// consecutive messages of one key, in order, in one call. It returns how many
// of them, from the start, were durably accepted, and the error that stopped
// the rest. Destinations that preserve the order of in-flight sends (Kafka
// with idempotence enabled) use it to lift the per-key rate above one message
// per round trip.
//
// The relay treats ds[:acked] as delivered, ds[acked] as failed with err (if
// err is not nil), and the remainder as not attempted.
type ChainPublisher interface {
	Publisher
	PublishChain(ctx context.Context, ds []Delivery) (acked int, err error)
}
