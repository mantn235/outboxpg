package outboxpg

import (
	"context"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The ordering test is model-based. Each producer transaction bumps a
// per-key version counter in an application table and enqueues one message;
// a side table records which version each committed message carries. The
// version order is the commit order. The checker then requires, for every
// key, that the first delivery of each version comes in version order with no
// gap, and that every committed version is delivered. Duplicates of earlier
// versions are allowed (at-least-once).
//
// The producer enqueues before it bumps the counter and sleeps in between.
// Without the per-key lock, a later transaction can take a higher seq and a
// lower version; the negative control removes the lock and requires the
// checker to catch exactly that.

// orderModel is the model-based ordering test: producers bump a per-key
// version in agg and enqueue it, and truth records every committed version.
type orderModel struct {
	o    *Outbox
	keys []string
}

// newOrderModel creates the agg and truth tables for keys keys.
func newOrderModel(t *testing.T, keys int) *orderModel {
	o := newOutbox(t, Config{})
	m := &orderModel{o: o}
	for i := range keys {
		m.keys = append(m.keys, "agg-"+strconv.Itoa(i))
	}
	if _, err := testPool.Exec(t.Context(), o.render(`
CREATE TABLE __S__.agg (key text PRIMARY KEY, v int NOT NULL DEFAULT 0);
CREATE TABLE __S__.truth (id uuid PRIMARY KEY, key text NOT NULL, v int NOT NULL);`)); err != nil {
		t.Fatal(err)
	}
	return m
}

// rollbackOneIn makes one producer transaction in this many roll back, to
// check that rolled-back messages are never delivered.
const rollbackOneIn = 10

// produce runs one producer transaction. With noLock it calls the enqueue
// function without the per-key locks, which is the bug the control injects.
func (m *orderModel) produce(ctx context.Context, rng *mrand.Rand, noLock bool, iso pgx.TxIsoLevel) error {
	key := m.keys[rng.IntN(len(m.keys))]
	id := uuid.NewV7()
	tx, err := testPool.BeginTx(ctx, pgx.TxOptions{IsoLevel: iso})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	msg := Message{ID: id, Key: key, Type: "agg.changed", Payload: []byte("x")}
	if noLock {
		args, err := m.o.enqueueArgs([]Message{msg})
		if err != nil {
			return err
		}
		args[1] = []int32{}
		_, err = tx.Exec(ctx, m.o.q.enqueue, args...)
		if err != nil {
			return err
		}
	} else if err := m.o.Enqueue(ctx, tx, msg); err != nil {
		return err
	}
	time.Sleep(time.Duration(rng.IntN(1500)) * time.Microsecond)
	if _, err := tx.Exec(ctx, m.o.render(`
WITH u AS (
  INSERT INTO __S__.agg (key, v) VALUES ($1, 1)
  ON CONFLICT (key) DO UPDATE SET v = __S__.agg.v + 1
  RETURNING v)
INSERT INTO __S__.truth (id, key, v) SELECT $2::uuid, $1, v FROM u`), key, id.String()); err != nil {
		return err
	}
	if rng.IntN(rollbackOneIn) == 0 {
		return tx.Rollback(ctx)
	}
	return tx.Commit(ctx)
}

// truth returns the key and version of every committed message, by ID.
func (m *orderModel) truth(t *testing.T) map[uuid.UUID][2]any {
	rows, err := testPool.Query(t.Context(), m.o.render("SELECT id::text, key, v FROM __S__.truth"))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[uuid.UUID][2]any{}
	for rows.Next() {
		var s, k string
		var v int
		if err := rows.Scan(&s, &k, &v); err != nil {
			t.Fatal(err)
		}
		id, _ := uuid.Parse(s)
		out[id] = [2]any{k, v}
	}
	return out
}

// check returns the ordering violations in ds, the committed messages that
// were never delivered, and the deliveries of messages that never committed.
// A version at or below the highest seen for its key is a duplicate, which
// at-least-once delivery allows.
func check(truth map[uuid.UUID][2]any, ds []Delivery) (violations []string, missing int, phantom int) {
	maxSeen := map[string]int{}
	delivered := map[uuid.UUID]bool{}
	for _, d := range ds {
		tv, ok := truth[d.ID]
		if !ok {
			phantom++
			continue
		}
		key, v := tv[0].(string), tv[1].(int)
		delivered[d.ID] = true
		switch {
		case v <= maxSeen[key]:
		case v == maxSeen[key]+1:
			maxSeen[key] = v
		default:
			violations = append(violations, fmt.Sprintf("key %s: version %d delivered after %d", key, v, maxSeen[key]))
			maxSeen[key] = v
		}
	}
	for id := range truth {
		if !delivered[id] {
			missing++
		}
	}
	return violations, missing, phantom
}

// isRetryable reports the errors an application retries under REPEATABLE
// READ and SERIALIZABLE: the transaction rolled back, which the model allows.
func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// runProducers runs n producers for d and returns how many transactions they
// attempted. Serialization failures and deadlocks are retried, as an
// application would.
func runProducers(t *testing.T, m *orderModel, n int, d time.Duration, noLock bool, iso pgx.TxIsoLevel) int64 {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	var wg sync.WaitGroup
	var made atomic.Int64
	for i := range n {
		wg.Go(func() {
			rng := mrand.New(mrand.NewPCG(uint64(i), uint64(time.Now().UnixNano())))
			for ctx.Err() == nil {
				err := m.produce(ctx, rng, noLock, iso)
				if err != nil && ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) && !isRetryable(err) {
					t.Errorf("produce: %v", err)
					return
				}
				made.Add(1)
			}
		})
	}
	wg.Wait()
	return made.Load()
}

// orderDuration is how long the ordering test produces: OUTBOXPG_ORDER_SECONDS
// if set, else 1s with -short and 3s without.
func orderDuration() time.Duration {
	if s := os.Getenv("OUTBOXPG_ORDER_SECONDS"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			return time.Duration(n) * time.Second
		}
	}
	if testing.Short() {
		return time.Second
	}
	return 3 * time.Second
}

// Chaos publisher failure rates, per thousand publishes.
const (
	chaosTransientPermille = 100
	chaosThrottledPermille = 30
)

// settleTime lets a COMMIT that was already sent when a producer's context
// expired land on the server, before the truth table is read.
const settleTime = 500 * time.Millisecond

// TestOrderingUnderChaos runs producers against two relays whose shared
// publisher fails, throttles and slows down at random and has short outages,
// while the lease is revoked repeatedly. Per-key order and completeness must
// hold.
func TestOrderingUnderChaos(t *testing.T) {
	m := newOrderModel(t, 8)
	var mu sync.Mutex
	rng := mrand.New(mrand.NewPCG(1, uint64(time.Now().UnixNano())))
	var down atomic.Bool
	chaos := func(ctx context.Context, _ Delivery) error {
		mu.Lock()
		x, lat := rng.IntN(1000), time.Duration(rng.IntN(800))*time.Microsecond
		mu.Unlock()
		select {
		case <-time.After(lat):
		case <-ctx.Done():
			return ctx.Err()
		}
		switch {
		case down.Load():
			return Unavailable(errors.New("chaos: outage"))
		case x < chaosTransientPermille:
			return errors.New("chaos: transient")
		case x < chaosTransientPermille+chaosThrottledPermille:
			return RetryAfter(errors.New("chaos: throttled"), 5*time.Millisecond)
		}
		return nil
	}
	rec := newRecorder(t, chaos)
	cfg := fastRelay(nil)
	cfg.MaxAttempts = 1_000_000
	cfg.ReadWindow = 50
	cfg.MaxInFlightKeys = 4
	ra := newRelay(t, m.o, rec, cfg)
	rb := newRelay(t, m.o, rec, cfg)
	runRelay(t, ra)
	runRelay(t, rb)

	resignCtx, stopResign := context.WithCancel(t.Context())
	var resigns atomic.Int32
	go func() {
		for sleep(resignCtx, 2*time.Second) {
			down.Store(true)
			sleep(resignCtx, 300*time.Millisecond)
			down.Store(false)
		}
	}()
	go func() {
		for sleep(resignCtx, 1500*time.Millisecond) {
			if err := m.o.ForceResign(resignCtx, testPool); err == nil {
				resigns.Add(1)
			}
		}
	}()
	made := runProducers(t, m, 8, orderDuration(), false, pgx.ReadCommitted)
	stopResign()
	time.Sleep(settleTime)
	drainStart := time.Now()
	deadline := drainStart.Add(2 * time.Minute)
	for count(t, m.o, "true") > 0 {
		if time.Now().After(deadline) {
			st, _ := m.o.Stats(t.Context(), testPool)
			t.Fatalf("not drained: %+v; relay a %+v; relay b %+v", st, ra.Status(), rb.Status())
		}
		time.Sleep(20 * time.Millisecond)
	}
	truth := m.truth(t)
	violations, missing, phantom := check(truth, rec.deliveries())
	t.Logf("drained in %v after producers stopped", time.Since(drainStart).Round(time.Millisecond))
	t.Logf("transactions %d, committed %d, deliveries %d, lease revocations %d", made, len(truth), rec.n(), resigns.Load())
	if len(violations) > 0 {
		t.Fatalf("%d ordering violations, first: %s", len(violations), violations[0])
	}
	if missing > 0 || phantom > 0 {
		t.Fatalf("missing %d committed messages, %d phantom (rolled back) deliveries", missing, phantom)
	}
	if len(truth) < 100 {
		t.Fatalf("only %d committed messages: the test exercised too little", len(truth))
	}
}

// TestOrderingCheckerCatchesMissingLock is the negative control: the same
// workload without the per-key lock must produce violations the checker
// reports. If it did not, a green TestOrderingUnderChaos would prove nothing.
// The relay polls slowly, so most rows of a key are visible together, as in a
// backlog.
func TestOrderingCheckerCatchesMissingLock(t *testing.T) {
	m := newOrderModel(t, 2)
	rec := newRecorder(t, nil)
	cfg := fastRelay(nil)
	cfg.PollInterval, cfg.IdleInterval = 200*time.Millisecond, 200*time.Millisecond
	runRelay(t, newRelay(t, m.o, rec, cfg))
	runProducers(t, m, 16, orderDuration(), true, pgx.ReadCommitted)
	time.Sleep(settleTime)
	waitFor(t, 30*time.Second, "outbox drained", func() bool { return count(t, m.o, "true") == 0 })
	truth := m.truth(t)
	violations, _, _ := check(truth, rec.deliveries())
	t.Logf("committed %d, violations %d", len(truth), len(violations))
	if len(violations) == 0 {
		t.Fatal("the checker found no violation without the per-key lock")
	}
}

// TestOrderingIsolationLevels repeats the model under each isolation level,
// with one relay and a reliable publisher. Under REPEATABLE READ and
// SERIALIZABLE the snapshot predates the per-key lock wait, so a transaction
// that waited fails with 40001 when it updates the counter row; those count
// as rollbacks. 32 keys keep that rare enough to exercise commits.
func TestOrderingIsolationLevels(t *testing.T) {
	for _, iso := range []pgx.TxIsoLevel{pgx.ReadCommitted, pgx.RepeatableRead, pgx.Serializable} {
		t.Run(string(iso), func(t *testing.T) {
			m := newOrderModel(t, 32)
			rec := newRecorder(t, nil)
			runRelay(t, newRelay(t, m.o, rec, fastRelay(nil)))
			runProducers(t, m, 8, orderDuration()/2, false, iso)
			time.Sleep(settleTime)
			waitFor(t, 60*time.Second, "outbox drained", func() bool { return count(t, m.o, "true") == 0 })
			truth := m.truth(t)
			violations, missing, phantom := check(truth, rec.deliveries())
			t.Logf("committed %d", len(truth))
			if len(violations) > 0 || missing > 0 || phantom > 0 {
				t.Fatalf("violations %v, missing %d, phantom %d", violations, missing, phantom)
			}
			if len(truth) < 50 {
				t.Fatalf("only %d committed", len(truth))
			}
		})
	}
}

// TestCheckerUnit checks the checker itself on hand-built histories, so a
// passing ordering test cannot come from a checker that sees nothing.
func TestCheckerUnit(t *testing.T) {
	a, b, c := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	truth := map[uuid.UUID][2]any{a: {"k", 1}, b: {"k", 2}, c: {"k", 3}}
	d := func(id uuid.UUID) Delivery { return Delivery{ID: id, Key: "k"} }
	if v, miss, ph := check(truth, []Delivery{d(a), d(b), d(a), d(c)}); len(v) != 0 || miss != 0 || ph != 0 {
		t.Fatalf("duplicates must pass: %v %d %d", v, miss, ph)
	}
	if v, _, _ := check(truth, []Delivery{d(a), d(c), d(b)}); len(v) != 1 {
		t.Fatalf("reorder must fail: %v", v)
	}
	if _, miss, _ := check(truth, []Delivery{d(a), d(b)}); miss != 1 {
		t.Fatal("loss must be reported")
	}
	if _, _, ph := check(truth, []Delivery{d(uuid.NewV7())}); ph != 1 {
		t.Fatal("phantom must be reported")
	}
}
