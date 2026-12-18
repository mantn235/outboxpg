// Command fence asks whether Kafka transactions could stop a paused
// ex-leader from publishing, and what they would cost. It is an experiment,
// not a publisher to copy; see README.md, "Fencing with transactions".
//
//	fence order      a paused leader wakes up after its successor published
//	fence throughput plain idempotent publishes against transactions
//
// It needs a Kafka broker at -brokers.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	fs := flag.NewFlagSet("fence", flag.ExitOnError)
	brokers := fs.String("brokers", "localhost:9092", "Kafka seed brokers, comma separated")
	n := fs.Int("n", 30000, "messages per throughput run")
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: fence order|throughput [flags]")
		os.Exit(2)
	}
	_ = fs.Parse(os.Args[2:])
	run := map[string]func(context.Context, env) error{"order": order, "throughput": throughput}[os.Args[1]]
	if run == nil {
		fmt.Fprintf(os.Stderr, "fence: unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
	if err := run(context.Background(), env{seeds: strings.Split(*brokers, ","), n: *n}); err != nil {
		fmt.Fprintln(os.Stderr, "fence:", err)
		os.Exit(1)
	}
}

type env struct {
	seeds []string
	n     int
}

func (e env) client(opts ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(e.seeds...)}, opts...)...)
}

// topic creates a fresh topic and returns its name.
func (e env) topic(ctx context.Context, name string, partitions int32) (string, error) {
	cl, err := e.client()
	if err != nil {
		return "", err
	}
	defer cl.Close()
	name = fmt.Sprintf("fence-%s-%d", name, time.Now().UnixNano())
	res, err := kadm.NewClient(cl).CreateTopic(ctx, partitions, 1, nil, name)
	if err == nil {
		err = res.Err
	}
	return name, err
}

// gate freezes a client's network writes, like a paused process: what the
// client wants to send leaves only when the gate opens again.
type gate struct {
	mu     sync.Mutex
	opened chan struct{}
}

func newGate() *gate {
	g := &gate{opened: make(chan struct{})}
	close(g.opened)
	return g
}

func (g *gate) shut() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.opened = make(chan struct{})
}

func (g *gate) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.opened)
}

type gatedConn struct {
	net.Conn
	g *gate
}

func (c gatedConn) Write(b []byte) (int, error) {
	c.g.mu.Lock()
	opened := c.g.opened
	c.g.mu.Unlock()
	<-opened
	return c.Conn.Write(b)
}

func (g *gate) dialer() kgo.Opt {
	return kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
		var d net.Dialer
		c, err := d.DialContext(ctx, network, host)
		if err != nil {
			return nil, err
		}
		return gatedConn{c, g}, nil
	})
}

// order runs each scenario and prints what a read_committed consumer sees.
// A is the old leader, B its successor; B publishes m1 again, because A
// never acknowledged it, then m2.
func order(ctx context.Context, e env) error {
	for _, s := range []struct {
		name string
		run  func(context.Context, env, string) (string, error)
	}{
		{"idempotent", idempotent},
		{"transactional", transactional},
		{"late-init", lateInit},
	} {
		topic, err := e.topic(ctx, s.name, 1)
		if err != nil {
			return err
		}
		sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		aErr, err := s.run(sctx, e, topic)
		if err != nil {
			cancel()
			return fmt.Errorf("%s: %w", s.name, err)
		}
		got, err := e.read(sctx, topic)
		cancel()
		if err != nil {
			return fmt.Errorf("%s: read: %w", s.name, err)
		}
		fmt.Printf("%-14s consumer sees %-12s A got: %s\n", s.name, got, aErr)
	}
	return nil
}

// idempotent is what the example publisher does today.
func idempotent(ctx context.Context, e env, topic string) (string, error) {
	g := newGate()
	a, err := e.client(kgo.DefaultProduceTopic(topic), g.dialer())
	if err != nil {
		return "", err
	}
	defer a.Close()
	b, err := e.client(kgo.DefaultProduceTopic(topic))
	if err != nil {
		return "", err
	}
	defer b.Close()
	if err := a.ProduceSync(ctx, kgo.StringRecord("m0")).FirstErr(); err != nil {
		return "", err
	}
	g.shut()
	late := make(chan error, 1)
	a.Produce(ctx, kgo.StringRecord("m1"), func(_ *kgo.Record, err error) { late <- err })
	for _, m := range []string{"m1", "m2"} {
		if err := b.ProduceSync(ctx, kgo.StringRecord(m)).FirstErr(); err != nil {
			return "", err
		}
	}
	g.open()
	return result(<-late), nil
}

// transactional gives both leaders one transactional id. B's first request
// for it fences A.
func transactional(ctx context.Context, e env, topic string) (string, error) {
	g := newGate()
	id := kgo.TransactionalID(topic)
	a, err := e.client(kgo.DefaultProduceTopic(topic), id, g.dialer())
	if err != nil {
		return "", err
	}
	defer a.Close()
	if cerr := commit(ctx, a, "m0"); cerr != nil {
		return "", cerr
	}
	if berr := a.BeginTransaction(); berr != nil {
		return "", berr
	}
	g.shut()
	late := make(chan error, 1)
	a.Produce(ctx, kgo.StringRecord("m1"), func(_ *kgo.Record, err error) { late <- err })

	b, err := e.client(kgo.DefaultProduceTopic(topic), id)
	if err != nil {
		return "", err
	}
	defer b.Close()
	for _, m := range []string{"m1", "m2"} {
		if err := commit(ctx, b, m); err != nil {
			return "", err
		}
	}
	g.open()
	return result(<-late), nil
}

// lateInit shows what the transactional id does not know: the lease. A is
// paused after it won the lease but before it claimed the transactional id,
// so its claim comes after B's and fences B, the rightful leader.
func lateInit(ctx context.Context, e env, topic string) (string, error) {
	id := kgo.TransactionalID(topic)
	b, err := e.client(kgo.DefaultProduceTopic(topic), id)
	if err != nil {
		return "", err
	}
	defer b.Close()
	for _, m := range []string{"m1", "m2"} {
		if cerr := commit(ctx, b, m); cerr != nil {
			return "", cerr
		}
	}
	a, err := e.client(kgo.DefaultProduceTopic(topic), id)
	if err != nil {
		return "", err
	}
	defer a.Close()
	aErr := commit(ctx, a, "m1")
	return result(aErr) + "; then B got: " + result(commit(ctx, b, "m3")), nil
}

func result(err error) string {
	if err == nil {
		return "accepted"
	}
	return err.Error()
}

// commit publishes values in one transaction. After an error it tries to
// abort, and returns the first error.
func commit(ctx context.Context, cl *kgo.Client, values ...string) error {
	rs := make([]*kgo.Record, len(values))
	for i, v := range values {
		rs[i] = kgo.StringRecord(v)
	}
	return commitRecords(ctx, cl, rs)
}

func commitRecords(ctx context.Context, cl *kgo.Client, rs []*kgo.Record) error {
	if err := cl.BeginTransaction(); err != nil {
		return err
	}
	if err := cl.ProduceSync(ctx, rs...).FirstErr(); err != nil {
		return errors.Join(err, cl.EndTransaction(ctx, kgo.TryAbort))
	}
	return cl.EndTransaction(ctx, kgo.TryCommit)
}

// read returns the values a read_committed consumer gets, up to the end of
// the topic's only partition at the time of the call.
func (e env) read(ctx context.Context, topic string) (string, error) {
	cl, err := e.client(kgo.ConsumeTopics(topic), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.KeepControlRecords())
	if err != nil {
		return "", err
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListCommittedOffsets(ctx, topic)
	if err != nil {
		return "", err
	}
	end, _ := ends.Lookup(topic, 0)
	var got []string
	for next := int64(0); next < end.Offset; {
		fs := cl.PollFetches(ctx)
		if err := fs.Err(); err != nil {
			return "", err
		}
		fs.EachRecord(func(r *kgo.Record) {
			next = r.Offset + 1
			if !r.Attrs.IsControl() {
				got = append(got, string(r.Value))
			}
		})
	}
	return strings.Join(got, " "), nil
}

// throughput publishes n messages from 64 and from 256 goroutines, as the
// relay does with that many keys in flight, each waiting for its own ack.
func throughput(ctx context.Context, e env) error {
	for range 3 {
		for _, workers := range []int{64, 256} {
			for _, mode := range []string{"idempotent", "transactional"} {
				topic, err := e.topic(ctx, mode, 12)
				if err != nil {
					return err
				}
				opts := []kgo.Opt{kgo.DefaultProduceTopic(topic)}
				if mode == "transactional" {
					opts = append(opts, kgo.TransactionalID(topic))
				}
				cl, err := e.client(opts...)
				if err != nil {
					return err
				}
				publish := func(r *kgo.Record) error { return cl.ProduceSync(ctx, r).FirstErr() }
				stop := func() int { return 0 }
				if mode == "transactional" {
					publish, stop = group(ctx, cl)
				}
				// The first request loads metadata and the producer id.
				if perr := publish(kgo.StringRecord("warm-up")); perr != nil {
					return perr
				}
				rate, err := drive(publish, e.n, workers)
				commits := stop()
				cl.Close()
				if err != nil {
					return fmt.Errorf("%s: %w", mode, err)
				}
				fmt.Printf("%-14s in flight %3d: %6.0f msg/s", mode, workers, rate)
				if commits > 0 {
					fmt.Printf(", %d messages per transaction", e.n/commits)
				}
				fmt.Println()
			}
		}
	}
	return nil
}

func drive(publish func(*kgo.Record) error, n, workers int) (float64, error) {
	value := []byte(strings.Repeat("x", 256))
	work := make(chan int)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	start := time.Now()
	for range workers {
		wg.Go(func() {
			var first error
			for i := range work {
				if first != nil {
					continue // drain, so the sender does not block
				}
				first = publish(&kgo.Record{Key: fmt.Appendf(nil, "k%d", i%1000), Value: value})
			}
			errs <- first
		})
	}
	for i := range n {
		work <- i
	}
	close(work)
	wg.Wait()
	rate := float64(n) / time.Since(start).Seconds()
	var err error
	for range workers {
		err = errors.Join(err, <-errs)
	}
	return rate, err
}

// group turns concurrent publishes into transactions: one transactional id
// allows one transaction at a time, so a transaction takes every message
// that arrived while the previous one committed. A message is acknowledged
// after the commit, because a read_committed consumer sees it only then.
func group(ctx context.Context, cl *kgo.Client) (publish func(*kgo.Record) error, stop func() int) {
	type req struct {
		r    *kgo.Record
		done chan error
	}
	reqs := make(chan req, 1024)
	finished := make(chan int)
	go func() {
		commits := 0
		for first := range reqs {
			batch := []req{first}
			for more := true; more; {
				select {
				case r, ok := <-reqs:
					if more = ok; ok {
						batch = append(batch, r)
					}
				default:
					more = false
				}
			}
			rs := make([]*kgo.Record, len(batch))
			for i, b := range batch {
				rs[i] = b.r
			}
			err := commitRecords(ctx, cl, rs)
			commits++
			for _, b := range batch {
				b.done <- err
			}
		}
		finished <- commits
	}()
	publish = func(r *kgo.Record) error {
		done := make(chan error, 1)
		reqs <- req{r, done}
		return <-done
	}
	stop = func() int {
		close(reqs)
		return <-finished
	}
	return publish, stop
}
