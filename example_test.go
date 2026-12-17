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
// transaction: the event exists if and only if the order does.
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
			Key:     orderID, // per-key order: all events of this order, in commit order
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

// A Publisher classifies failures so the relay can tell a bad message from an
// outage.
func newPublisher(b broker) outboxpg.Publisher {
	return outboxpg.PublisherFunc(func(ctx context.Context, d outboxpg.Delivery) error {
		err := b.Send(ctx, d.Key, d.ID.String(), d.Headers, d.Payload)
		switch {
		case errors.Is(err, errRejected):
			return outboxpg.Permanent(err) // dead now; the key waits for an operator
		case errors.Is(err, errNoBroker):
			return outboxpg.Unavailable(err) // pause delivery, count no attempt
		}
		return err // nil, or retried with backoff
	})
}

// Every replica runs a relay; one leads at a time.
func ExampleRelay_Run() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	defer pool.Close()

	ob, _ := outboxpg.New(outboxpg.Config{})
	if err = ob.Migrate(ctx, pool); err != nil { // or apply ob.SchemaSQL() with your migration tool
		panic(err)
	}
	var b broker // your broker client
	relay, err := ob.NewRelay(pool, newPublisher(b), outboxpg.RelayConfig{
		Logger: slog.Default(),
	})
	if err != nil {
		panic(err)
	}
	if err = relay.Run(ctx); err != nil { // returns nil on shutdown
		panic(err)
	}
}

// An operator inspects dead messages and decides per message.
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
		// After fixing the cause (a broker schema, a consumer bug):
		//   ob.Requeue(ctx, pool, d.Key, d.ID)  // deliver it again, in order
		// Or, if it must never be delivered:
		//   ob.Discard(ctx, pool, d.Key, d.ID)  // drop it; the key flows again
	}
}
