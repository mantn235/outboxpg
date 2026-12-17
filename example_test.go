package outboxpg_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mantn235/outboxpg"
)

// The order service changes its own table and appends the event in the same
// transaction: the event exists if and only if the order does. The key is the
// order id, so all events of one order are published in commit order.
func ExampleOutbox_Enqueue() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	ob, err := outboxpg.New(outboxpg.Config{})
	if err != nil {
		panic(err)
	}

	orderID := "ord_42"
	payload, _ := json.Marshal(map[string]any{"order_id": orderID, "total_cents": 1999})
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, txErr := tx.Exec(ctx, `INSERT INTO orders (id, total_cents) VALUES ($1, $2)`, orderID, 1999); txErr != nil {
			return txErr
		}
		return ob.Enqueue(ctx, tx, outboxpg.Message{
			Key:     orderID,
			Type:    "order.created",
			Payload: payload,
		})
	})
	if err != nil {
		panic(err)
	}
}

// broker stands for a real client, such as a Kafka producer.
type broker interface {
	Send(ctx context.Context, key, id string, headers map[string]string, payload []byte) error
}

var (
	errRejected = errors.New("broker rejected the record")
	errNoBroker = errors.New("no broker reachable")
)

// newPublisher classifies failures so the relay can tell a bad message from
// an outage. A rejected record is Permanent: it becomes dead and its key waits
// for an operator. An unreachable broker is Unavailable: delivery pauses and no
// attempt is counted. Any other error is retried with backoff.
func newPublisher(b broker) outboxpg.Publisher {
	return outboxpg.PublisherFunc(func(ctx context.Context, d outboxpg.Delivery) error {
		err := b.Send(ctx, d.Key, d.ID.String(), d.Headers, d.Payload)
		switch {
		case errors.Is(err, errRejected):
			return outboxpg.Permanent(err)
		case errors.Is(err, errNoBroker):
			return outboxpg.Unavailable(err)
		}
		return err
	})
}

// Every replica runs a relay; one leads at a time. Migrate runs here for
// brevity; teams with their own migration tool apply [outboxpg.Outbox.SchemaSQL]
// instead. Run returns nil when ctx is cancelled.
func ExampleRelay_Run() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	ob, _ := outboxpg.New(outboxpg.Config{})
	if err = ob.Migrate(ctx, pool); err != nil {
		panic(err)
	}
	var b broker
	logEvents := outboxpg.ObserverFunc(func(ctx context.Context, e outboxpg.Event) {
		switch e.Kind {
		case outboxpg.EventDead, outboxpg.EventBreakerOpened, outboxpg.EventLeaderAcquired, outboxpg.EventLeaderLost:
			slog.InfoContext(ctx, "outboxpg", "event", e.Kind, "key", e.Key, "message_id", e.MessageID, "term", e.Term, "err", e.Err)
		}
	})
	relay, err := ob.NewRelay(pool, newPublisher(b), outboxpg.RelayConfig{Observer: logEvents})
	if err != nil {
		panic(err)
	}
	if err = relay.Run(ctx); err != nil {
		panic(err)
	}
}

// An operator inspects dead messages, fixes the cause (a broker schema, a
// consumer bug), and then requeues them: each is delivered again ahead of the
// messages blocked behind it. A message that must never be delivered is
// dropped with [outboxpg.Outbox.Discard] instead, and its key flows again.
func ExampleOutbox_ListDead() {
	ctx := context.Background()
	pool, _ := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	defer pool.Close()
	ob, _ := outboxpg.New(outboxpg.Config{})

	dead, err := ob.ListDead(ctx, pool, 100)
	if err != nil {
		panic(err)
	}
	for _, d := range dead {
		slog.Info("dead message", "id", d.ID, "key", d.Key, "error", d.LastError, "blocked_behind_it", d.Followers)
		if err := ob.Requeue(ctx, pool, d.Key, d.ID); err != nil {
			panic(err)
		}
	}
}
