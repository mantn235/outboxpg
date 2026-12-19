package kafkaoutbox

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/mantn235/outboxpg"
	"github.com/mantn235/outboxpg/publishertest"
)

const testTopic = "events"

// cluster starts an in-process Kafka with one topic.
func cluster(t *testing.T) *kfake.Cluster {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, testTopic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func client(t *testing.T, c *kfake.Cluster, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.ListenAddrs()...)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func delivery(key string) outboxpg.Delivery {
	return outboxpg.Delivery{
		ID: uuid.NewV7(), Key: key, Type: "order.created",
		Headers: map[string]string{"z": "2", "a": "1"}, Payload: []byte(`{"total":1}`),
		Attempt: 1, Seq: 42,
	}
}

func TestPublishWritesKeyPayloadAndHeaders(t *testing.T) {
	c := cluster(t)
	p := New(client(t, c), testTopic)
	keyed, unkeyed := delivery("ord_1"), delivery("")
	for _, d := range []outboxpg.Delivery{keyed, unkeyed} {
		if err := p.Publish(t.Context(), d); err != nil {
			t.Fatal(err)
		}
	}

	cons := client(t, c, kgo.ConsumeTopics(testTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	got := map[string]*kgo.Record{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for len(got) < 2 && ctx.Err() == nil {
		cons.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			for _, h := range r.Headers {
				if h.Key == HeaderID {
					got[string(h.Value)] = r
				}
			}
		})
	}
	r := got[keyed.ID.String()]
	if r == nil || got[unkeyed.ID.String()] == nil {
		t.Fatalf("records by id: %v", got)
	}
	if string(r.Key) != "ord_1" || string(r.Value) != `{"total":1}` {
		t.Fatalf("record key %q value %q", r.Key, r.Value)
	}
	var names []string
	for _, h := range r.Headers {
		names = append(names, h.Key+"="+string(h.Value))
	}
	want := HeaderID + "=" + keyed.ID.String() + " " + HeaderType + "=order.created " + HeaderSeq + "=42 a=1 z=2"
	if g := strings.Join(names, " "); g != want {
		t.Fatalf("headers = %q, want %q", g, want)
	}
	if k := got[unkeyed.ID.String()].Key; k != nil {
		t.Fatalf("unkeyed record has key %q, want nil", k)
	}
}

// A record over the batch limit is a fault of this message only.
func TestPublishTooLargeIsPermanent(t *testing.T) {
	c := cluster(t)
	p := New(client(t, c, kgo.ProducerBatchMaxBytes(1024)), testTopic)
	d := delivery("ord_1")
	d.Payload = make([]byte, 4096)
	err := p.Publish(t.Context(), d)
	if !errors.Is(err, kerr.MessageTooLarge) || outboxpg.ClassOf(err) != outboxpg.FailurePermanent {
		t.Fatalf("err = %v (class %v), want MessageTooLarge, permanent", err, outboxpg.ClassOf(err))
	}
}

// A topic that does not exist fails every message: an outage, not a fault of
// the message, so the relay pauses instead of dead-lettering the backlog.
func TestPublishUnknownTopicIsUnavailable(t *testing.T) {
	c := cluster(t)
	p := New(client(t, c, kgo.UnknownTopicRetries(1)), "no-such-topic")
	err := p.Publish(t.Context(), delivery("ord_1"))
	if outboxpg.ClassOf(err) != outboxpg.FailureUnavailable {
		t.Fatalf("err = %v (class %v), want unavailable", err, outboxpg.ClassOf(err))
	}
}

// A broker that takes the produce request and never answers must not hold
// Publish past its context: franz-go keeps such a record, since with
// idempotent writes it cannot tell whether the broker wrote it.
func TestPublishReturnsWhenContextEndsWhileBrokerIsSilent(t *testing.T) {
	c := cluster(t)
	cl := client(t, c)
	p := New(cl, testTopic)
	if err := p.Publish(t.Context(), delivery("warm")); err != nil { // metadata and producer id
		t.Fatal(err)
	}
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		return nil, nil, true // no reply, ever, on this connection
	})

	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := p.Publish(ctx, delivery("ord_1"))
	if took := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || took > 2*time.Second {
		t.Fatalf("Publish returned %v after %v, want DeadlineExceeded soon after 300ms", err, took)
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		err  error
		want outboxpg.FailureClass
	}{
		{kerr.MessageTooLarge, outboxpg.FailurePermanent},
		{kerr.InvalidRecord, outboxpg.FailurePermanent},
		{kerr.TopicAuthorizationFailed, outboxpg.FailureUnavailable},
		{kerr.SaslAuthenticationFailed, outboxpg.FailureUnavailable},
		{kgo.ErrRecordTimeout, outboxpg.FailureUnavailable},
		{kerr.NotLeaderForPartition, outboxpg.FailureTransient},
		{errors.New("other"), outboxpg.FailureTransient},
		{context.DeadlineExceeded, outboxpg.FailureTransient},
	}
	for _, c := range cases {
		if g := outboxpg.ClassOf(Classify(c.err)); g != c.want {
			t.Errorf("Classify(%v) is %v, want %v", c.err, g, c.want)
		}
	}
	if Classify(nil) != nil {
		t.Error("Classify(nil) != nil")
	}
}

// TestPublisherContract runs the publishertest checks against an in-process
// Kafka: a 2 MiB record is over the default batch limit, a control function
// that never replies stands for a silent broker, and closing the cluster for
// an outage.
func TestPublisherContract(t *testing.T) {
	t.Run("plain", func(t *testing.T) { contract(t, func(p *Publisher) outboxpg.Publisher { return p }) })
	t.Run("gated", func(t *testing.T) {
		contract(t, func(p *Publisher) outboxpg.Publisher { return NewGate(p, ByPartition(3), GateConfig{}) })
	})
}

// contract runs the suite against a Publisher, as wrapped by wrap.
func contract(t *testing.T, wrap func(*Publisher) outboxpg.Publisher) {
	t.Helper()
	var c *kfake.Cluster
	var silent atomic.Bool
	publishertest.Run(t, publishertest.Harness{
		New: func(t *testing.T) outboxpg.Publisher {
			c = cluster(t)
			silent.Store(false)
			c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				return nil, nil, silent.Load()
			})
			return wrap(New(client(t, c), testTopic))
		},
		Rejected: func(*testing.T) outboxpg.Delivery {
			d := delivery("big")
			d.Payload = make([]byte, 2<<20)
			return d
		},
		Silence: func(*testing.T) func() { silent.Store(true); return func() {} },
		Down:    func(*testing.T) func() { c.Close(); return func() {} },
	})
}
