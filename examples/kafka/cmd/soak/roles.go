package main

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mantn235/outboxpg"
	kafkaoutbox "github.com/mantn235/outboxpg/examples/kafka"
)

// setup migrates the outbox schema and creates the topic.
func setup(ctx context.Context, args []string) error {
	fs := commonFlags("setup")
	partitions := fs.Int("partitions", 12, "topic partitions")
	replicas := fs.Int("replicas", 1, "topic replicas; with 3 or more, min.insync.replicas is 2")
	_ = fs.Parse(args)
	if *partitions < 1 || *partitions > 1000 {
		return fmt.Errorf("partitions %d out of 1..1000", *partitions)
	}
	if *replicas < 1 || *replicas > 9 {
		return fmt.Errorf("replicas %d out of 1..9", *replicas)
	}

	ob, err := newOutbox()
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	if merr := ob.Migrate(ctx, pool); merr != nil {
		return merr
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err != nil {
		return err
	}
	defer cl.Close()
	var configs map[string]*string
	if *replicas >= 3 {
		configs = map[string]*string{"min.insync.replicas": new("2")}
	}
	res, err := kadm.NewClient(cl).CreateTopic(ctx, int32(*partitions), int16(*replicas), configs, topic) //nolint:gosec // checked above
	if err != nil {
		return err
	}
	if res.Err != nil && !errors.Is(res.Err, kerr.TopicAlreadyExists) {
		return res.Err
	}
	emit("setup", map[string]any{"topic": topic, "partitions": *partitions, "replicas": *replicas})
	return nil
}

// counter counts relay events by kind and failure class.
type counter struct {
	mu      sync.Mutex
	n       map[string]int64
	pubSum  time.Duration
	pubMax  time.Duration
	lastErr string
}

func (c *counter) Observe(_ context.Context, e outboxpg.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := e.Kind.String()
	if e.Kind == outboxpg.EventFailed || e.Kind == outboxpg.EventDead {
		name += "/" + e.Class.String()
	}
	c.n[name]++
	if e.Kind == outboxpg.EventPublished {
		c.pubSum += e.Duration
		c.pubMax = max(c.pubMax, e.Duration)
	}
	if e.Err != nil {
		c.lastErr = e.Err.Error()
	}
}

// take returns the counts since the last call and resets them.
func (c *counter) take() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]any{}
	for k, v := range c.n {
		out[k] = v
	}
	if p := c.n["published"]; p > 0 {
		out["publish_avg_ms"] = float64(c.pubSum.Microseconds()) / float64(p) / 1000
		out["publish_max_ms"] = float64(c.pubMax.Microseconds()) / 1000
	}
	if c.lastErr != "" {
		out["last_error"] = c.lastErr
	}
	c.n, c.pubSum, c.pubMax, c.lastErr = map[string]int64{}, 0, 0, ""
	return out
}

// relay runs one relay with the default RelayConfig, so the soak measures
// the defaults, and restarts it if Run returns an error. -max-in-flight-keys
// overrides one setting, for scripts/drain.sh.
func relay(ctx context.Context, args []string) error {
	fs := commonFlags("relay")
	holder := fs.String("holder", "", "lease holder name")
	inFlight := fs.Int("max-in-flight-keys", 0, "RelayConfig.MaxInFlightKeys (0 for the default)")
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
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err != nil {
		return err
	}
	defer cl.Close()

	c := &counter{n: map[string]int64{}}
	r, err := ob.NewRelay(pool, kafkaoutbox.New(cl, topic), outboxpg.RelayConfig{Holder: *holder, Observer: c, MaxInFlightKeys: *inFlight})
	if err != nil {
		return err
	}
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			runtime.ReadMemStats(&ms)
			st := r.Status()
			f := c.take()
			f["holder"], f["leader"], f["term"], f["breaker_open"] = *holder, st.Leader, st.Term, st.BreakerOpen
			f["heap_inuse"], f["sys"], f["goroutines"], f["num_gc"] = ms.HeapInuse, ms.Sys, runtime.NumGoroutine(), ms.NumGC
			emit("relay", f)
		}
	}()
	for ctx.Err() == nil {
		if err := r.Run(ctx); err != nil {
			emit("relay_error", map[string]any{"holder": *holder, "error": err.Error()})
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

// stats samples Stats and the size and vacuum state of the outbox tables,
// and discards dead poison messages so their keys do not stay held.
func stats(ctx context.Context, args []string) error {
	fs := commonFlags("stats")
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
	t := time.NewTicker(every)
	defer t.Stop()
	discarded := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		f := map[string]any{}
		st, err := ob.Stats(ctx, pool)
		if err != nil {
			emit("stats_error", map[string]any{"error": err.Error()})
			continue
		}
		f["pending"], f["dead"], f["held_keys"] = st.Pending, st.Dead, st.HeldKeys
		f["oldest_due_ms"], f["leader"], f["term"] = st.OldestDue.Milliseconds(), st.Leader, st.Term
		f["dead_tuples"], f["oldest_tx_ms"] = st.DeadTuples, st.OldestTransaction.Milliseconds()

		rows, err := pool.Query(ctx, `
SELECT c.relname, pg_total_relation_size(c.oid), coalesce(s.n_live_tup, 0), coalesce(s.n_dead_tup, 0),
       coalesce(s.autovacuum_count, 0), coalesce(s.autoanalyze_count, 0)
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
 WHERE n.nspname = $1 AND c.relkind = 'r' AND c.relname IN ('messages', 'holds', 'delays')`, ob.Schema())
		if err == nil {
			for rows.Next() {
				var name string
				var size, live, dead, vac, an int64
				if rows.Scan(&name, &size, &live, &dead, &vac, &an) == nil {
					f[name] = map[string]int64{"bytes": size, "live": live, "dead": dead, "autovacuum": vac, "autoanalyze": an}
				}
			}
			rows.Close()
		}

		if st.Dead > 0 {
			ds, err := ob.ListDead(ctx, pool, 100)
			if err == nil {
				for _, d := range ds {
					if !strings.HasPrefix(d.Key, "poison-") {
						continue
					}
					if derr := ob.Discard(ctx, pool, d.Key, d.ID); derr == nil {
						discarded++
					}
				}
			}
		}
		f["poison_discarded"] = discarded
		emit("stats", f)
	}
}

// keyState is what verify knows about one key.
type keyState struct {
	max  int64
	seen []uint64 // bit n is set when n was consumed
}

func (k *keyState) has(n int64) bool {
	i := n / 64
	return i < int64(len(k.seen)) && k.seen[i]&(1<<(n%64)) != 0
}

func (k *keyState) set(n int64) {
	i := n / 64
	for int64(len(k.seen)) <= i {
		k.seen = append(k.seen, 0)
	}
	k.seen[i] |= 1 << (n % 64)
}

// errNoCounters reports that verify found no file from produce.
var errNoCounters = fmt.Errorf("no counters from produce")
