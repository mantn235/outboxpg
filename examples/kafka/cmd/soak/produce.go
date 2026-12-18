package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mantn235/outboxpg"
)

// produced is what produce leaves for verify: the last n of every key, and
// the messages whose commit returned an error, so may or may not exist.
type produced struct {
	Last      map[string]int64 `json:"last"`
	Ambiguous []keyN           `json:"ambiguous"`
	Poison    int              `json:"poison"`
}

type keyN struct {
	Key string `json:"k"`
	N   int64  `json:"n"`
}

// produce enqueues -rate messages a second over -keys keys, in transactions
// of rate/20 messages, plus one poison message every -poison-every. On exit
// it writes the per-key counters to -counters.
func produce(ctx context.Context, args []string) error {
	fs := commonFlags("produce")
	rate := fs.Int("rate", 500, "messages per second")
	keys := fs.Int("keys", 1000, "distinct keys")
	size := fs.Int("size", 256, "approximate payload bytes")
	poisonEvery := fs.Duration("poison-every", 10*time.Minute, "interval between poison messages (0 for none)")
	counters := fs.String("counters", "produced.json", "file for the final counters")
	_ = fs.Parse(args)

	ob, err := newOutbox()
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	out := produced{Last: make(map[string]int64, *keys)}
	defer func() {
		b, _ := json.Marshal(out)
		if werr := os.WriteFile(*counters, b, 0o600); werr != nil {
			fmt.Fprintln(os.Stderr, "soak produce: write counters:", werr)
		}
	}()

	const tick = 50 * time.Millisecond
	batch := max(*rate/int(time.Second/tick), 1)
	pad := strings.Repeat("x", max(*size-60, 0))
	t := time.NewTicker(tick)
	defer t.Stop()
	sample := time.NewTicker(every)
	defer sample.Stop()
	var poison <-chan time.Time
	if *poisonEvery > 0 {
		pt := time.NewTicker(*poisonEvery)
		defer pt.Stop()
		poison = pt.C
	}
	var sent, failed, ambiguous int64
	var lastErr string
	for {
		select {
		case <-ctx.Done():
			emit("produce", map[string]any{"sent": sent, "failed": failed, "ambiguous": ambiguous, "final": true})
			return nil
		case <-sample.C:
			emit("produce", map[string]any{"sent": sent, "failed": failed, "ambiguous": ambiguous, "last_error": lastErr})
			lastErr = ""
			continue
		case <-poison:
			out.Poison++
			m := outboxpg.Message{
				Key:     fmt.Sprintf("poison-%d", out.Poison),
				Type:    "soak.poison",
				Payload: []byte(`"` + strings.Repeat("p", 2<<20) + `"`),
			}
			if err := enqueueTx(ctx, pool, ob, []outboxpg.Message{m}); err != nil {
				lastErr = err.Error()
			}
			continue
		case <-t.C:
		}

		msgs := make([]outboxpg.Message, batch)
		ns := make([]keyN, batch)
		next := make(map[string]int64, batch)
		for i := range msgs {
			k := fmt.Sprintf("k%04d", rand.IntN(*keys)) //nolint:gosec // load generation, not security
			n, ok := next[k]
			if !ok {
				n = out.Last[k]
			}
			n++
			next[k] = n
			ns[i] = keyN{k, n}
			b, _ := json.Marshal(payload{Key: k, N: n, At: time.Now().UnixNano(), Pad: pad})
			msgs[i] = outboxpg.Message{Key: k, Type: "soak.event", Payload: b}
		}
		err := enqueueTx(ctx, pool, ob, msgs)
		var amb ambiguousError
		switch {
		case err == nil:
		case asAmbiguous(err, &amb):
			// The commit may have happened: keep the numbers, so a message
			// that exists is not numbered twice, and let verify forgive a
			// missing one.
			ambiguous += int64(len(ns))
			out.Ambiguous = append(out.Ambiguous, ns...)
			lastErr = err.Error()
		default:
			failed += int64(len(msgs))
			lastErr = err.Error()
			continue
		}
		maps.Copy(out.Last, next)
		sent += int64(len(msgs))
	}
}

// ambiguousError is a commit that returned an error: the transaction may or
// may not have committed.
type ambiguousError struct{ err error }

func (e ambiguousError) Error() string { return "commit: " + e.err.Error() }

func asAmbiguous(err error, target *ambiguousError) bool {
	return errors.As(err, target)
}

// enqueueTx enqueues msgs in one transaction. An error before the commit
// means nothing was written; an error from the commit is ambiguousError.
func enqueueTx(ctx context.Context, pool *pgxpool.Pool, ob *outboxpg.Outbox, msgs []outboxpg.Message) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	if err := ob.Enqueue(ctx, tx, msgs...); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return ambiguousError{err}
	}
	return nil
}
