package outboxpg

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newRelay returns a relay of o on testPool, and fails the test on error.
func newRelay(t testing.TB, o *Outbox, p Publisher, cfg RelayConfig) *Relay {
	t.Helper()
	r, err := o.NewRelay(testPool, p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// perKeyPayloads groups recorded payloads by key, in delivery order.
func perKeyPayloads(ds []Delivery) map[string][]string {
	out := map[string][]string{}
	for _, d := range ds {
		out[d.Key] = append(out[d.Key], string(d.Payload))
	}
	return out
}

func TestRelayDeliversInOrderAndDeletes(t *testing.T) {
	o := newOutbox(t, Config{})
	const keys, perKey = 5, 40
	for i := range perKey {
		var ms []Message
		for k := range keys {
			ms = append(ms, msg("k"+strconv.Itoa(k), strconv.Itoa(i)))
		}
		ms = append(ms, msg("", "u"+strconv.Itoa(i)))
		enqueue(t, o, ms...)
	}
	rec := newRecorder(t, nil)
	ev := &events{}
	r := newRelay(t, o, rec, fastRelay(ev))
	runRelay(t, r)
	total := keys*perKey + perKey
	waitFor(t, 10*time.Second, "all deliveries", func() bool { return rec.n() >= total })
	waitFor(t, 15*time.Second, "outbox empty", func() bool { return count(t, o, "true") == 0 })

	for k, ps := range perKeyPayloads(rec.deliveries()) {
		if k == "" {
			continue
		}
		for i, p := range ps {
			if p != strconv.Itoa(i) {
				t.Fatalf("key %s: position %d has %s", k, i, p)
			}
		}
	}
	for _, d := range rec.deliveries() {
		if d.Attempt != 1 || d.ID.IsZero() || d.Type != "test.event" || d.EnqueuedAt.IsZero() {
			t.Fatalf("bad delivery %+v", d)
		}
	}
	if !ev.has(EventLeaderAcquired) || ev.count(EventPublished) != total {
		t.Fatalf("events: acquired=%v published=%d", ev.has(EventLeaderAcquired), ev.count(EventPublished))
	}
	if s := r.Status(); !s.Leader || s.Term < 1 || s.LastPass.IsZero() {
		t.Fatalf("status %+v", s)
	}
}

func TestRelayHeadersRoundTrip(t *testing.T) {
	o := newOutbox(t, Config{})
	m := msg("k", "p")
	m.Headers = map[string]string{"traceparent": "00-abc-def-01", "ü": "ß"}
	enqueue(t, o, m)
	rec := newRecorder(t, nil)
	runRelay(t, newRelay(t, o, rec, fastRelay(nil)))
	waitFor(t, 15*time.Second, "delivery", func() bool { return rec.n() == 1 })
	h := rec.deliveries()[0].Headers
	if len(h) != 2 || h["traceparent"] != "00-abc-def-01" || h["ü"] != "ß" {
		t.Fatalf("headers = %v", h)
	}
}

func TestRelayRetriesInOrder(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"), msg("a", "2"), msg("b", "1"))
	var fails atomic.Int32
	rec := newRecorder(t, func(_ context.Context, d Delivery) error {
		if d.Key == "a" && string(d.Payload) == "1" && fails.Add(1) <= 2 {
			return errors.New("flaky")
		}
		return nil
	})
	runRelay(t, newRelay(t, o, rec, fastRelay(nil)))
	waitFor(t, 15*time.Second, "deliveries", func() bool { return rec.n() == 3 })
	got := perKeyPayloads(rec.deliveries())
	if fmt.Sprint(got["a"]) != "[1 2]" {
		t.Fatalf("key a order = %v", got["a"])
	}
	for _, d := range rec.deliveries() {
		if d.Key == "a" && string(d.Payload) == "1" && d.Attempt != 3 {
			t.Fatalf("attempt = %d, want 3", d.Attempt)
		}
	}
}

func TestRelayRetryAfterCountsNoAttempt(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"), msg("a", "2"))
	var first atomic.Bool
	start := time.Now()
	rec := newRecorder(t, func(_ context.Context, d Delivery) error {
		if string(d.Payload) == "1" && first.CompareAndSwap(false, true) {
			return RetryAfter(errors.New("throttled"), 300*time.Millisecond)
		}
		return nil
	})
	runRelay(t, newRelay(t, o, rec, fastRelay(nil)))
	waitFor(t, 15*time.Second, "deliveries", func() bool { return rec.n() == 2 })
	ds := rec.deliveries()
	if string(ds[0].Payload) != "1" || ds[0].Attempt != 1 {
		t.Fatalf("first delivery %+v", ds[0])
	}
	if time.Since(start) < 300*time.Millisecond {
		t.Fatal("RetryAfter delay not honoured")
	}
}

func TestRelayDeadHoldsKeyOthersFlow(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"), msg("a", "2"), msg("a", "3"), msg("b", "1"), msg("", "u"))
	var broken atomic.Bool
	broken.Store(true)
	rec := newRecorder(t, func(_ context.Context, d Delivery) error {
		if d.Key == "a" && string(d.Payload) == "1" && broken.Load() {
			return Permanent(errors.New("schema rejected\x00 by broker"))
		}
		return nil
	})
	ev := &events{}
	runRelay(t, newRelay(t, o, rec, fastRelay(ev)))
	waitFor(t, 15*time.Second, "others delivered", func() bool { return rec.n() == 2 })
	waitFor(t, 15*time.Second, "dead event", func() bool { return ev.has(EventDead) })
	time.Sleep(20 * fastRelay(nil).PollInterval)
	if got := perKeyPayloads(rec.deliveries())["a"]; len(got) != 0 {
		t.Fatalf("held key published %v after several passes", got)
	}

	dead, err := o.ListDead(t.Context(), testPool, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 || dead[0].Key != "a" || dead[0].Followers != 2 || dead[0].Attempts != 1 ||
		dead[0].LastError != "schema rejected by broker" || dead[0].DeadAt.IsZero() {
		t.Fatalf("dead = %+v", dead)
	}
	st, err := o.Stats(t.Context(), testPool)
	if err != nil {
		t.Fatal(err)
	}
	if st.Dead != 1 || st.HeldKeys != 1 || st.Pending != 2 || st.Leader == "" || st.Term < 1 {
		t.Fatalf("stats = %+v", st)
	}

	if err := o.Requeue(t.Context(), testPool, "a", NewID()); !errors.Is(err, ErrNotDead) {
		t.Fatalf("requeue unknown id: %v", err)
	}
	if err := o.Requeue(t.Context(), testPool, "b", dead[0].ID); !errors.Is(err, ErrNotDead) {
		t.Fatalf("requeue wrong key: %v", err)
	}
	broken.Store(false)
	if err := o.Requeue(t.Context(), testPool, "a", dead[0].ID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "held key drained", func() bool { return rec.n() == 5 })
	if got := perKeyPayloads(rec.deliveries())["a"]; fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("key a after requeue = %v", got)
	}
	for _, d := range rec.deliveries() {
		if d.Key == "a" && string(d.Payload) == "1" && d.Attempt != 1 {
			t.Fatalf("requeue must reset attempts, got %d", d.Attempt)
		}
	}
}

func TestRelayMaxAttemptsThenDiscard(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"), msg("a", "2"), msg("", "u"))
	rec := newRecorder(t, func(_ context.Context, d Delivery) error {
		if string(d.Payload) == "1" || string(d.Payload) == "u" {
			return errors.New("always fails")
		}
		return nil
	})
	cfg := fastRelay(nil)
	cfg.MaxAttempts = 3
	runRelay(t, newRelay(t, o, rec, cfg))
	waitFor(t, 15*time.Second, "two dead", func() bool { return count(t, o, "dead_at IS NOT NULL") == 2 })
	dead, err := o.ListDead(t.Context(), testPool, 10)
	if err != nil || len(dead) != 2 {
		t.Fatalf("dead = %+v %v", dead, err)
	}
	for _, d := range dead {
		if d.Attempts != 3 {
			t.Fatalf("attempts = %d, want 3", d.Attempts)
		}
		if err := o.Discard(t.Context(), testPool, d.Key, d.ID); err != nil {
			t.Fatal(err)
		}
		if err := o.Discard(t.Context(), testPool, d.Key, d.ID); !errors.Is(err, ErrNotDead) {
			t.Fatalf("second discard: %v", err)
		}
	}
	waitFor(t, 15*time.Second, "follower delivered", func() bool { return rec.n() == 1 })
	if string(rec.deliveries()[0].Payload) != "2" {
		t.Fatalf("got %+v", rec.deliveries())
	}
	waitFor(t, 15*time.Second, "outbox empty", func() bool { return count(t, o, "true") == 0 })
	if n := count(t, o, "true"); n != 0 {
		t.Fatal(n)
	}
	var holds int
	_ = testPool.QueryRow(t.Context(), o.render("SELECT count(*) FROM __S__.holds")).Scan(&holds)
	if holds != 0 {
		t.Fatalf("holds = %d", holds)
	}
}

func TestRelayUnavailableOpensBreakerWithoutCountingAttempts(t *testing.T) {
	o := newOutbox(t, Config{})
	for i := range 10 {
		enqueue(t, o, msg("k"+strconv.Itoa(i), "1"))
	}
	var down atomic.Bool
	down.Store(true)
	var calls atomic.Int32
	rec := newRecorder(t, func(context.Context, Delivery) error {
		calls.Add(1)
		if down.Load() {
			return Unavailable(errors.New("broker down"))
		}
		return nil
	})
	ev := &events{}
	r := newRelay(t, o, rec, fastRelay(ev))
	runRelay(t, r)
	waitFor(t, 15*time.Second, "breaker open", func() bool { return ev.has(EventBreakerOpened) && r.Status().BreakerOpen })
	opened := calls.Load()
	time.Sleep(breakerMinDelay + breakerMinDelay/2)
	if c := calls.Load() - opened; c > 2 {
		t.Fatalf("breaker did not pause delivery: %d calls while open, want at most the probe after %v", c, breakerMinDelay)
	}
	down.Store(false)
	waitFor(t, 10*time.Second, "all delivered", func() bool { return rec.n() == 10 })
	if !ev.has(EventBreakerClosed) {
		t.Fatal("breaker did not close")
	}
	for _, d := range rec.deliveries() {
		if d.Attempt != 1 {
			t.Fatalf("outage consumed attempts: %+v", d)
		}
	}
}

func TestRelayPlainErrorsOnManyKeysAreAnOutage(t *testing.T) {
	o := newOutbox(t, Config{})
	for i := range 6 {
		enqueue(t, o, msg("k"+strconv.Itoa(i), "1"))
	}
	var down atomic.Bool
	down.Store(true)
	rec := newRecorder(t, func(context.Context, Delivery) error {
		if down.Load() {
			return errors.New("connection refused")
		}
		return nil
	})
	ev := &events{}
	cfg := fastRelay(ev)
	cfg.MaxAttempts = 2
	runRelay(t, newRelay(t, o, rec, cfg))
	waitFor(t, 15*time.Second, "breaker open", func() bool { return ev.has(EventBreakerOpened) })
	time.Sleep(2*breakerMinDelay + breakerMinDelay/2)
	if n := count(t, o, "dead_at IS NOT NULL"); n != 0 {
		t.Fatalf("outage dead-lettered %d messages after failed probes", n)
	}
	down.Store(false)
	waitFor(t, 10*time.Second, "all delivered", func() bool { return rec.n() == 6 })
}

func TestRelayPanickingPublisherIsAnError(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"))
	var n atomic.Int32
	rec := newRecorder(t, func(context.Context, Delivery) error {
		if n.Add(1) == 1 {
			panic("publisher bug")
		}
		return nil
	})
	runRelay(t, newRelay(t, o, rec, fastRelay(nil)))
	waitFor(t, 15*time.Second, "delivery", func() bool { return rec.n() == 1 })
	if a := rec.deliveries()[0].Attempt; a != 2 {
		t.Fatalf("attempt = %d", a)
	}
}

// chainRec is a ChainPublisher that records each chain's payloads, then
// publishes the chain one by one through the recorder. fail, if set, can end
// a chain at index i with an error.
type chainRec struct {
	*recorder
	mu     sync.Mutex
	chains [][]string
	fail   func(i int, d Delivery) error
}

// PublishChain records ds and returns how many of them were published.
func (c *chainRec) PublishChain(ctx context.Context, ds []Delivery) (int, error) {
	var ps []string
	for _, d := range ds {
		ps = append(ps, string(d.Payload))
	}
	c.mu.Lock()
	c.chains = append(c.chains, ps)
	c.mu.Unlock()
	for i, d := range ds {
		if c.fail != nil {
			if err := c.fail(i, d); err != nil {
				return i, err
			}
		}
		if err := c.Publish(ctx, d); err != nil {
			return i, err
		}
	}
	return len(ds), nil
}

func TestRelayChainPublisherPartialAck(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"), msg("a", "2"), msg("a", "3"), msg("a", "4"))
	var once atomic.Bool
	c := &chainRec{recorder: newRecorder(t, nil)}
	c.fail = func(_ int, d Delivery) error {
		if string(d.Payload) == "3" && once.CompareAndSwap(false, true) {
			return errors.New("broker hiccup")
		}
		return nil
	}
	runRelay(t, newRelay(t, o, c, fastRelay(nil)))
	waitFor(t, 15*time.Second, "deliveries", func() bool { return c.n() == 4 })
	if got := perKeyPayloads(c.deliveries())["a"]; fmt.Sprint(got) != "[1 2 3 4]" {
		t.Fatalf("order = %v", got)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if fmt.Sprint(c.chains[0]) != "[1 2 3 4]" || fmt.Sprint(c.chains[len(c.chains)-1]) != "[3 4]" {
		t.Fatalf("chains = %v", c.chains)
	}
}

// TestRelayByteWindowMakesProgress sets MaxWindowBytes below one payload, so
// each pass reads exactly one row: the first row is always read.
func TestRelayByteWindowMakesProgress(t *testing.T) {
	o := newOutbox(t, Config{})
	big := string(make([]byte, 64<<10))
	for range 5 {
		enqueue(t, o, msg("a", big))
	}
	var maxPass atomic.Int64
	ev := ObserverFunc(func(_ context.Context, e Event) {
		if e.Kind == EventPass && int64(e.Count) > maxPass.Load() {
			maxPass.Store(int64(e.Count))
		}
	})
	rec := newRecorder(t, nil)
	cfg := fastRelay(ev)
	cfg.MaxWindowBytes = len(big) / 64
	runRelay(t, newRelay(t, o, rec, cfg))
	waitFor(t, 15*time.Second, "deliveries", func() bool { return rec.n() == 5 })
	if m := maxPass.Load(); m != 1 {
		t.Fatalf("pass read %d rows, want 1", m)
	}
}

func TestRelayShutdownGraceLetsPublishFinish(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"))
	started := make(chan struct{})
	rec := newRecorder(t, func(ctx context.Context, _ Delivery) error {
		close(started)
		select {
		case <-time.After(300 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	stop := runRelay(t, newRelay(t, o, rec, fastRelay(nil)))
	<-started
	stop()
	if rec.n() != 1 {
		t.Fatal("in-flight publish did not finish within the grace period")
	}
	if n := count(t, o, "true"); n != 0 {
		t.Fatalf("acked message not deleted on shutdown: %d rows", n)
	}
}

func TestRelayShutdownGraceExpiredWritesNothing(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"))
	started := make(chan struct{})
	rec := newRecorder(t, func(ctx context.Context, _ Delivery) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	cfg := fastRelay(nil)
	cfg.ShutdownGrace = 100 * time.Millisecond
	stop := runRelay(t, newRelay(t, o, rec, cfg))
	<-started
	begin := time.Now()
	stop()
	if d := time.Since(begin); d > 3*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
	if n := count(t, o, "attempts = 0 AND dead_at IS NULL"); n != 1 {
		t.Fatal("an aborted publish must not count an attempt")
	}
}

func TestRelayRunErrors(t *testing.T) {
	pool := needDB(t)
	unmigrated, _ := New(Config{Schema: randomSchema()})
	r, err := unmigrated.NewRelay(pool, newRecorder(t, nil), fastRelay(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context()); !errors.Is(err, ErrNotMigrated) {
		t.Fatalf("Run on unmigrated schema: %v", err)
	}
	if _, err := unmigrated.NewRelay(nil, newRecorder(t, nil), RelayConfig{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil pool: %v", err)
	}
	if _, err := unmigrated.NewRelay(pool, nil, RelayConfig{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil publisher: %v", err)
	}

	o := newOutbox(t, Config{})
	r = newRelay(t, o, newRecorder(t, nil), fastRelay(nil))
	runRelay(t, r)
	waitFor(t, 15*time.Second, "leader", func() bool { return r.Status().Leader })
	if err := r.Run(t.Context()); !errors.Is(err, ErrRelayRunning) {
		t.Fatalf("second Run: %v", err)
	}
}

// TestRelayLeaderExclusivityAndFailover checks that a standby never leads
// beside the leader, and takes over after the leader stops and releases.
func TestRelayLeaderExclusivityAndFailover(t *testing.T) {
	o := newOutbox(t, Config{})
	rec := newRecorder(t, nil)
	ra := newRelay(t, o, rec, fastRelay(nil))
	rb := newRelay(t, o, rec, fastRelay(nil))
	stopA := runRelay(t, ra)
	waitFor(t, 15*time.Second, "a leads", func() bool { return ra.Status().Leader })
	runRelay(t, rb)
	time.Sleep(300 * time.Millisecond)
	if rb.Status().Leader {
		t.Fatal("two leaders")
	}
	enqueue(t, o, msg("k", "1"))
	waitFor(t, 15*time.Second, "delivery", func() bool { return rec.n() == 1 })

	termA := ra.Status().Term
	stopA()
	waitFor(t, 15*time.Second, "b leads", func() bool { return rb.Status().Leader })
	if tb := rb.Status().Term; tb <= termA {
		t.Fatalf("term did not increase: %d -> %d", termA, tb)
	}
	enqueue(t, o, msg("k", "2"))
	waitFor(t, 15*time.Second, "delivery by b", func() bool { return rec.n() == 2 })
}

func TestForceResignFencesTheLeader(t *testing.T) {
	o := newOutbox(t, Config{})
	ev := &events{}
	rec := newRecorder(t, nil)
	r := newRelay(t, o, rec, fastRelay(ev))
	runRelay(t, r)
	waitFor(t, 15*time.Second, "leader", func() bool { return r.Status().Leader })
	term := r.Status().Term
	if err := o.ForceResign(t.Context(), testPool); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "lease lost", func() bool { return ev.has(EventLeaderLost) })
	waitFor(t, 15*time.Second, "re-elected", func() bool { s := r.Status(); return s.Leader && s.Term > term })
	enqueue(t, o, msg("k", "1"))
	waitFor(t, 15*time.Second, "delivery", func() bool { return rec.n() == 1 })
}

// A relay holding a stale term cannot change rows: every failure-path write
// carries the lease guard.
func TestStaleTermWritesAreRejected(t *testing.T) {
	o := newOutbox(t, Config{})
	enqueue(t, o, msg("a", "1"))
	ctx := t.Context()
	var seq int64
	if err := testPool.QueryRow(ctx, o.render("SELECT seq FROM __S__.messages")).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	var term int64
	if err := testPool.QueryRow(ctx, o.q.acquire, "me", int64(time.Minute/time.Microsecond)).Scan(&term); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		holder string
		term   int64
	}{{"me", term + 1}, {"other", term}} {
		for name, q := range map[string]string{"retry": o.q.retry, "delay": o.q.delay} {
			tag, err := testPool.Exec(ctx, q, seq, int64(0), "e", c.holder, c.term)
			if err != nil || tag.RowsAffected() != 0 {
				t.Fatalf("%s with %v: %v rows, %v", name, c, tag.RowsAffected(), err)
			}
		}
		if _, err := testPool.Exec(ctx, o.q.dead, seq, "e", c.holder, c.term); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, o, "attempts = 0 AND dead_at IS NULL"); n != 1 {
		t.Fatal("a stale write changed the row")
	}
	if tag, _ := testPool.Exec(ctx, o.q.retry, seq, int64(0), "e", "me", term); tag.RowsAffected() != 1 {
		t.Fatal("the current leader's write was rejected")
	}
	if err := testPool.QueryRow(ctx, o.q.acquire, "other", int64(time.Minute/time.Microsecond)).Scan(&term); err == nil {
		t.Fatal("a second holder acquired a live lease")
	}
}

// TestRelayWakeAndNoGoroutineLeak polls too slowly for the delivery to come
// from a poll, so only Wake can make it fast; a second Wake must not block.
// After the relay stops, no goroutine of it may remain.
func TestRelayWakeAndNoGoroutineLeak(t *testing.T) {
	o := newOutbox(t, Config{})
	before := runtime.NumGoroutine()
	rec := newRecorder(t, nil)
	cfg := fastRelay(nil)
	cfg.PollInterval, cfg.IdleInterval = time.Second, 10*time.Second
	r := newRelay(t, o, rec, cfg)
	stop := runRelay(t, r)
	waitFor(t, 15*time.Second, "leader", func() bool { return r.Status().Leader })
	time.Sleep(50 * time.Millisecond)
	enqueue(t, o, msg("k", "1"))
	start := time.Now()
	r.Wake()
	r.Wake()
	waitFor(t, 15*time.Second, "delivery", func() bool { return rec.n() == 1 })
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("Wake did not start a pass: delivery took %v", d)
	}
	stop()
	waitFor(t, 15*time.Second, "goroutines to exit", func() bool { return runtime.NumGoroutine() <= before })
}

// A delayed key with a backlog larger than the read window must not starve
// other keys: its rows must not fill the window while it waits.
func TestRelayDelayedKeyDoesNotStarveOthers(t *testing.T) {
	o := newOutbox(t, Config{})
	var hot []Message
	for i := range 200 {
		hot = append(hot, msg("hot", strconv.Itoa(i)))
	}
	enqueue(t, o, hot...)
	enqueue(t, o, msg("cold", "1"))
	var throttled atomic.Bool
	var coldAt atomic.Int64
	start := time.Now()
	rec := newRecorder(t, func(_ context.Context, d Delivery) error {
		if d.Key == "hot" && string(d.Payload) == "0" && throttled.CompareAndSwap(false, true) {
			return RetryAfter(errors.New("throttled"), 3*time.Second)
		}
		if d.Key == "cold" {
			coldAt.Store(int64(time.Since(start)))
		}
		return nil
	})
	cfg := fastRelay(nil)
	cfg.ReadWindow = 50
	runRelay(t, newRelay(t, o, rec, cfg))
	waitFor(t, 30*time.Second, "all delivered", func() bool { return rec.n() == 201 })
	if at := time.Duration(coldAt.Load()); at >= 3*time.Second {
		t.Fatalf("cold key delivered after %v: it waited for the hot key's 3s delay", at)
	}
	if got := perKeyPayloads(rec.deliveries())["hot"]; got[0] != "0" || got[199] != "199" {
		t.Fatalf("hot order broken: first %s last %s", got[0], got[199])
	}
}
