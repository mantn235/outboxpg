// Command partial measures what a partial Kafka outage does to the keys whose
// partitions still work. One process enqueues at a steady rate, runs one
// relay, and reports every -every how old messages are when Kafka
// acknowledges them, apart for healthy partitions and for the partitions led
// by broker -victim. scripts/partial.sh kills and restarts that broker.
//
// At the end it stops enqueuing, waits for the backlog, reads the topic back
// and counts duplicates, reorders and losses.
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mantn235/outboxpg"
	kafkaoutbox "github.com/mantn235/outboxpg/examples/kafka"
)

const (
	partitions = 12
	keys       = 1000
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "partial:", err)
		os.Exit(1)
	}
}

type options struct {
	name, dsn, brokers, mode string
	victim, rate, backlog    int
	stall                    time.Duration
	timeout, every           time.Duration
	run, drain               time.Duration
}

func run() error {
	var o options
	flag.StringVar(&o.name, "name", "plain", "names the schema and the topic; one run per name")
	flag.StringVar(&o.dsn, "dsn", "postgres://soak:soak@localhost:55432/soak?sslmode=disable", "PostgreSQL DSN")
	flag.StringVar(&o.brokers, "brokers", "localhost:9092,localhost:9192,localhost:9292", "seed brokers")
	flag.StringVar(&o.mode, "mode", "plain", "publisher: plain, retryafter (a timeout counts no attempt), gate, strict (a gate with AckTimeout 1s) or slowprobe (a gate whose probes take 5s)")
	flag.IntVar(&o.victim, "victim", 2, "id of the broker that will be killed")
	flag.IntVar(&o.rate, "rate", 300, "messages enqueued per second")
	flag.DurationVar(&o.stall, "stall", 0, "delay every publish to the victim's partitions by this, without killing anything")
	flag.IntVar(&o.backlog, "backlog", 0, "messages enqueued first for every key of the victim, as a long outage leaves them")
	flag.DurationVar(&o.timeout, "publish-timeout", 0, "RelayConfig.PublishTimeout (0 for the default)")
	flag.DurationVar(&o.every, "every", 10*time.Second, "report interval")
	flag.DurationVar(&o.run, "run", time.Minute, "how long to enqueue")
	flag.DurationVar(&o.drain, "drain", time.Minute, "how long the backlog may take to drain")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, o.dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	ob, err := outboxpg.New(outboxpg.Config{Schema: "partial_" + o.name})
	if err != nil {
		return err
	}
	if merr := ob.Migrate(ctx, pool); merr != nil {
		return merr
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(o.brokers, ",")...))
	if err != nil {
		return err
	}
	defer cl.Close()
	topic := "partial-" + o.name
	bad, err := createTopic(ctx, cl, topic, int32(o.victim)) //nolint:gosec // a broker id
	if err != nil {
		return err
	}
	fmt.Printf("%s: partitions led by broker %d: %v\n", o.name, o.victim, bad)

	m := &meter{bad: bad, part: kgo.StickyKeyPartitioner(nil).ForTopic(topic)}
	pub, err := newPublisher(o.mode, m.stalled(kafkaoutbox.New(cl, topic), o.stall))
	if err != nil {
		return err
	}
	relay, err := ob.NewRelay(pool, m.wrap(pub), outboxpg.RelayConfig{PublishTimeout: o.timeout, Observer: m})
	if err != nil {
		return err
	}
	last := make([]uint64, keys)
	if berr := enqueueBacklog(ctx, ob, pool, m, last, o); berr != nil {
		return berr
	}
	rctx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	relayDone := make(chan error, 1)
	go func() { relayDone <- relay.Run(rctx) }()
	start := time.Now()
	report := func() error { return m.report(ctx, o, time.Since(start), ob, pool, relay) }
	tick, rep := time.NewTicker(100*time.Millisecond), time.NewTicker(o.every)
	defer tick.Stop()
	defer rep.Stop()
	sent := 0
	for time.Since(start) < o.run {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-rep.C:
			if rerr := report(); rerr != nil {
				return rerr
			}
		case <-tick.C:
			due := int(time.Since(start).Seconds() * float64(o.rate))
			if eerr := enqueue(ctx, ob, pool, last, sent, due); eerr != nil {
				return eerr
			}
			sent = due
		}
	}
	// Drain.
	for deadline := time.Now().Add(o.drain); time.Now().Before(deadline); time.Sleep(o.every / 2) {
		if rerr := report(); rerr != nil {
			return rerr
		}
		st, serr := ob.Stats(ctx, pool)
		if serr != nil {
			return serr
		}
		if st.Pending == 0 {
			break
		}
	}
	stopRelay()
	if rerr := <-relayDone; rerr != nil {
		return rerr
	}
	return verify(ctx, o, topic, last)
}

// createTopic creates topic with one replica per partition, so that losing a
// broker makes its partitions, and only those, unwritable. It returns them.
func createTopic(ctx context.Context, cl *kgo.Client, topic string, victim int32) ([]int32, error) {
	adm := kadm.NewClient(cl)
	// A broker that has not joined yet would get no partition.
	for {
		bs, err := adm.ListBrokers(ctx)
		if err != nil {
			return nil, err
		}
		if slices.Contains(bs.NodeIDs(), victim) && len(bs) >= 3 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	res, err := adm.CreateTopic(ctx, partitions, 1, nil, topic)
	if cerr := errors.Join(err, res.Err); cerr != nil {
		return nil, cerr
	}
	for range 300 {
		ts, err := adm.ListTopics(ctx, topic)
		if err != nil {
			return nil, err
		}
		var bad []int32
		led := 0
		for _, p := range ts[topic].Partitions.Sorted() {
			if p.Leader >= 0 {
				led++
			}
			if p.Leader == victim {
				bad = append(bad, p.Partition)
			}
		}
		if led == partitions && len(bad) > 0 {
			return bad, nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, errors.New("the topic has no partition led by the victim")
}

// enqueueBacklog commits o.backlog messages for every key of the victim, interleaved
// as they would have arrived.
func enqueueBacklog(ctx context.Context, ob *outboxpg.Outbox, pool *pgxpool.Pool, m *meter, last []uint64, o options) error {
	n := o.backlog
	for range n {
		var msgs []outboxpg.Message
		for k := range keys {
			if m.isBad("k" + strconv.Itoa(k)) {
				msgs = append(msgs, message(last, k))
			}
		}
		if err := commit(ctx, ob, pool, msgs); err != nil {
			return err
		}
	}
	if n == 0 {
		return nil
	}
	// Age the rows as if each round had arrived at the steady rate.
	table := "partial_" + o.name + ".messages" // a flag of this tool, not input
	_, err := pool.Exec(ctx, `UPDATE `+table+` m
		SET enqueued_at = now() - make_interval(secs => (b.hi - m.seq)::float8 * $1 / b.n)
		FROM (SELECT max(seq) AS hi, count(*) AS n FROM `+table+`) b`, float64(n)*keys/float64(o.rate))
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `VACUUM ANALYZE `+table)
	return err
}

// message returns the next message of key k.
func message(last []uint64, k int) outboxpg.Message {
	last[k]++
	body := make([]byte, 256)
	binary.BigEndian.PutUint64(body, last[k])
	return outboxpg.Message{Key: "k" + strconv.Itoa(k), Type: "partial", Payload: body}
}

// enqueue commits messages from+1 to to in one transaction. The payload is
// the message's number within its key.
func enqueue(ctx context.Context, ob *outboxpg.Outbox, pool *pgxpool.Pool, last []uint64, from, to int) error {
	if to <= from {
		return nil
	}
	msgs := make([]outboxpg.Message, 0, to-from)
	for i := from; i < to; i++ {
		msgs = append(msgs, message(last, i*7919%keys)) // 7919 is coprime with keys: every key in turn
	}
	return commit(ctx, ob, pool, msgs)
}

// commit enqueues msgs in one transaction.
func commit(ctx context.Context, ob *outboxpg.Outbox, pool *pgxpool.Pool, msgs []outboxpg.Message) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := ob.Enqueue(ctx, tx, msgs...); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// newPublisher returns the publisher under test, around p.
func newPublisher(mode string, p outboxpg.Publisher) (outboxpg.Publisher, error) {
	switch mode {
	case "plain":
		return p, nil
	case "retryafter":
		return publisherFunc(func(ctx context.Context, d outboxpg.Delivery) error {
			err := p.Publish(ctx, d)
			if errors.Is(err, context.DeadlineExceeded) {
				return outboxpg.RetryAfter(err, 5*time.Second)
			}
			return err
		}), nil
	case "gate":
		return kafkaoutbox.NewGate(p, kafkaoutbox.ByPartition(partitions), kafkaoutbox.GateConfig{}), nil
	case "strict":
		cfg := kafkaoutbox.GateConfig{AckTimeout: time.Second}
		return kafkaoutbox.NewGate(p, kafkaoutbox.ByPartition(partitions), cfg), nil
	case "slowprobe":
		cfg := kafkaoutbox.GateConfig{ProbeTimeout: 5 * time.Second}
		return kafkaoutbox.NewGate(p, kafkaoutbox.ByPartition(partitions), cfg), nil
	}
	return nil, fmt.Errorf("unknown mode %q", mode)
}

type publisherFunc func(context.Context, outboxpg.Delivery) error

func (f publisherFunc) Publish(ctx context.Context, d outboxpg.Delivery) error { return f(ctx, d) }

// meter collects ages and relay events between two reports.
type meter struct {
	bad  []int32
	part kgo.TopicPartitioner

	mu        sync.Mutex
	good, ill []time.Duration // enqueue to acknowledgement
	failed    int
	passMax   time.Duration
	passes    int
}

// stalled delays publishes to the victim's partitions by d.
func (m *meter) stalled(p outboxpg.Publisher, d time.Duration) outboxpg.Publisher {
	if d <= 0 {
		return p
	}
	return publisherFunc(func(ctx context.Context, dl outboxpg.Delivery) error {
		if m.isBad(dl.Key) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
			}
		}
		return p.Publish(ctx, dl)
	})
}

func (m *meter) wrap(p outboxpg.Publisher) outboxpg.Publisher {
	return publisherFunc(func(ctx context.Context, d outboxpg.Delivery) error {
		err := p.Publish(ctx, d)
		if err == nil {
			age := time.Since(d.EnqueuedAt)
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.isBad(d.Key) {
				m.ill = append(m.ill, age)
			} else {
				m.good = append(m.good, age)
			}
		}
		return err
	})
}

func (m *meter) Observe(_ context.Context, e outboxpg.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch e.Kind {
	case outboxpg.EventFailed:
		m.failed++
	case outboxpg.EventPass:
		m.passes++
		m.passMax = max(m.passMax, e.Duration)
	}
}

func (m *meter) report(ctx context.Context, o options, at time.Duration, ob *outboxpg.Outbox, pool *pgxpool.Pool, r *outboxpg.Relay) error {
	st, err := ob.Stats(ctx, pool)
	if err != nil {
		return err
	}
	window, err := m.window(ctx, o, pool)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Printf("%-10s t=%4.0fs healthy n=%5d p50=%7.1fs max=%6.1fs | victim n=%5d max=%6.1fs | window=%-9s pending=%6d dead=%4d failed=%5d passes=%3d longest=%5.1fs breaker=%v\n",
		o.name, at.Seconds(), len(m.good), quantile(m.good, 0.5), quantile(m.good, 1), len(m.ill), quantile(m.ill, 1),
		window, st.Pending, st.Dead, m.failed, m.passes, m.passMax.Seconds(), r.Status().BreakerOpen)
	m.good, m.ill, m.failed, m.passes, m.passMax = nil, nil, 0, 0, 0
	return nil
}

// window returns how many of the rows the relay would read now belong to
// healthy keys, as healthy/all. The filter is the relay's own (sqlRead).
func (m *meter) window(ctx context.Context, o options, pool *pgxpool.Pool) (string, error) {
	schema := "partial_" + o.name // a flag of this tool, not input
	rows, err := pool.Query(ctx, `SELECT m.key FROM `+schema+`.messages m
		WHERE m.dead_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM `+schema+`.delays d WHERE d.key = m.key AND d.until > now())
		ORDER BY m.seq LIMIT 1000`)
	if err != nil {
		return "", err
	}
	ks, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", err
	}
	healthy := 0
	for _, k := range ks {
		if !m.isBad(k) {
			healthy++
		}
	}
	return fmt.Sprintf("%d/%d", healthy, len(ks)), nil
}

// isBad reports whether key lives on a partition of the victim. Only records
// without a key make the partitioner keep state, so concurrent calls are safe.
func (m *meter) isBad(key string) bool {
	p := m.part.Partition(&kgo.Record{Key: []byte(key)}, partitions)
	return slices.Contains(m.bad, int32(p)) //nolint:gosec // below partitions
}

// quantile returns the q quantile of ds in seconds, 0 when there are none.
func quantile(ds []time.Duration, q float64) float64 {
	if len(ds) == 0 {
		return 0
	}
	slices.Sort(ds)
	return ds[int(q*float64(len(ds)-1))].Seconds()
}

// verify reads the topic back. A number seen again is a duplicate, a first
// sighting below the highest seen is a reorder, a number never seen is
// missing: lost, or still in the outbox as dead or held.
func verify(ctx context.Context, o options, topic string, last []uint64) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(o.brokers, ",")...),
		kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	var want, got int64
	ends.Each(func(e kadm.ListedOffset) { want += e.Offset })
	seen := map[string]map[uint64]bool{}
	high := map[string]uint64{}
	dups, reorders := 0, 0
	vctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for got < want && vctx.Err() == nil {
		cl.PollFetches(vctx).EachRecord(func(r *kgo.Record) {
			got++
			k, n := string(r.Key), binary.BigEndian.Uint64(r.Value)
			if seen[k] == nil {
				seen[k] = map[uint64]bool{}
			}
			switch {
			case seen[k][n]:
				dups++
			case n < high[k]:
				reorders++
			}
			seen[k][n], high[k] = true, max(high[k], n)
		})
	}
	missing, total := 0, uint64(0)
	for k, n := range last {
		total += n
		missing += int(n) - len(seen["k"+strconv.Itoa(k)]) //nolint:gosec // small counts
	}
	fmt.Printf("%-10s FINAL enqueued=%d read=%d of %d duplicates=%d reorders=%d missing=%d\n", o.name, total, got, want, dups, reorders, missing)
	return nil
}
