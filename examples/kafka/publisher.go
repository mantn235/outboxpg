// Package kafkaoutbox publishes outboxpg messages to Kafka with franz-go.
//
// It is an example, not a supported API: copy it and adapt the topic routing
// and the error classes to your cluster. It shows how to meet the
// outboxpg.Publisher contract with a real broker:
//
//   - durable acceptance: franz-go produces with acks=all and idempotence by
//     default; keep both;
//   - per-key order: Delivery.Key is the record key, so the default
//     partitioner sends a key to one partition;
//   - deduplication: Delivery.ID travels in the HeaderID header;
//   - ctx: Publish returns when ctx ends, even while the client still holds
//     the record (see Publish);
//   - error classes: see Classify.
package kafkaoutbox

import (
	"context"
	"errors"
	"net"
	"slices"
	"strconv"

	"github.com/mantn235/outboxpg"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Headers that Publish adds to every record.
const (
	HeaderID   = "outbox-id"   // Delivery.ID, for consumer deduplication
	HeaderType = "outbox-type" // Delivery.Type
	HeaderSeq  = "outbox-seq"  // Delivery.Seq, in decimal
)

// Publisher sends each delivery as one Kafka record.
type Publisher struct {
	client *kgo.Client
	topic  func(outboxpg.Delivery) string
}

// New returns a Publisher that produces every message to topic. The client
// must keep franz-go's defaults of acks=all and idempotent writes.
func New(client *kgo.Client, topic string) *Publisher {
	return NewRouted(client, func(outboxpg.Delivery) string { return topic })
}

// NewRouted returns a Publisher that picks the topic of each message, for
// example from its Type. Keep the choice stable per key, or the key's order
// splits across topics.
func NewRouted(client *kgo.Client, topic func(outboxpg.Delivery) string) *Publisher {
	return &Publisher{client: client, topic: topic}
}

// Publish produces d and waits for the broker to acknowledge it.
//
// It returns ctx.Err() as soon as ctx ends. The client may still hold the
// record then: with idempotent writes franz-go does not fail a record once a
// request carrying it was sent, because it cannot know whether the broker
// wrote it. Such a record can still be written later, so a timeout here can
// turn into a duplicate, never a loss. After a failover that late copy can
// land after newer messages of its key that the next leader published;
// consumers that drop IDs they have seen are not affected.
func (p *Publisher) Publish(ctx context.Context, d outboxpg.Delivery) error {
	rec := &kgo.Record{
		Topic:   p.topic(d),
		Value:   d.Payload,
		Headers: headers(d),
	}
	if d.Key != "" {
		rec.Key = []byte(d.Key)
	}
	done := make(chan error, 1)
	p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) { done <- err })
	select {
	case err := <-done:
		return Classify(err)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// headers returns the outbox headers, then the message's own in key order.
func headers(d outboxpg.Delivery) []kgo.RecordHeader {
	hs := make([]kgo.RecordHeader, 0, len(d.Headers)+3)
	hs = append(hs,
		kgo.RecordHeader{Key: HeaderID, Value: []byte(d.ID.String())},
		kgo.RecordHeader{Key: HeaderType, Value: []byte(d.Type)},
		kgo.RecordHeader{Key: HeaderSeq, Value: strconv.AppendInt(nil, d.Seq, 10)},
	)
	keys := make([]string, 0, len(d.Headers))
	for k := range d.Headers {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		hs = append(hs, kgo.RecordHeader{Key: k, Value: []byte(d.Headers[k])})
	}
	return hs
}

// permanent are the broker errors that only this record gets: retrying it
// cannot help, so the message goes dead and its key waits for an operator.
var permanent = []error{
	kerr.MessageTooLarge,
	kerr.RecordListTooLarge,
	kerr.InvalidRecord,
	kerr.InvalidTimestamp,
}

// outage are the errors every record would get: the cluster, the topic or
// the credentials are wrong or gone. They open the relay's breaker and count
// no attempt, so a misconfiguration does not dead-letter the backlog.
var outage = []error{
	kerr.TopicAuthorizationFailed,
	kerr.ClusterAuthorizationFailed,
	kerr.SaslAuthenticationFailed,
	kerr.UnknownTopicOrPartition,
	kerr.InvalidTopicException,
	kgo.ErrRecordTimeout,
	kgo.ErrRecordRetries,
	kgo.ErrClientClosed,
}

// Classify maps a produce error to the outboxpg error classes: Permanent for
// a record the broker rejects, Unavailable for an outage, and the error as is
// (retried with backoff, counting an attempt) for the rest, such as a
// leader election in progress. Context errors are returned as is: the relay
// knows why it cancelled.
func Classify(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	}
	for _, e := range permanent {
		if errors.Is(err, e) {
			return outboxpg.Permanent(err)
		}
	}
	for _, e := range outage {
		if errors.Is(err, e) {
			return outboxpg.Unavailable(err)
		}
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return outboxpg.Unavailable(err)
	}
	return err
}
