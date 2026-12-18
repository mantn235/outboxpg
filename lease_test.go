package outboxpg

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// stallDialer gives a pool connections that can be frozen: once stalled,
// bytes in either direction are held and never delivered, as on a network
// path that drops packets. The relay sees statements time out, not errors.
type stallDialer struct {
	stalled atomic.Bool
	refuse  atomic.Bool
	mu      sync.Mutex
	conns   []net.Conn
}

// pool returns a pool on OUTBOXPG_TEST_DSN whose connections go through d.
func (d *stallDialer) pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("OUTBOXPG_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if d.refuse.Load() {
			return nil, errors.New("test: connection refused")
		}
		db, derr := dial(ctx, network, addr)
		if derr != nil {
			return nil, derr
		}
		app, end := net.Pipe()
		d.mu.Lock()
		d.conns = append(d.conns, db, end)
		d.mu.Unlock()
		go d.copy(end, db)
		go d.copy(db, end)
		return app, nil
	}
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// copy forwards src to dst, holding each chunk while d is stalled.
func (d *stallDialer) copy(dst io.Writer, src io.Reader) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		for d.stalled.Load() {
			time.Sleep(time.Millisecond)
		}
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// cut closes every connection and refuses new ones, so statements fail at
// once, as when the database restarts.
func (d *stallDialer) cut() {
	d.refuse.Store(true)
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		_ = c.Close()
	}
	d.stalled.Store(false)
}

// span is one publish call of a relay, by the monotonic clock.
type span struct{ start, end time.Time }

// spanLog records publish calls.
type spanLog struct {
	mu    sync.Mutex
	spans []span
}

// publisher returns a publisher that takes per for each message, returns
// early when its context ends, and records every call in l.
func (l *spanLog) publisher(per time.Duration) Publisher {
	return PublisherFunc(func(ctx context.Context, _ Delivery) error {
		s := span{start: time.Now()}
		t := time.NewTimer(per)
		defer t.Stop()
		var err error
		select {
		case <-t.C:
		case <-ctx.Done():
			err = ctx.Err()
		}
		s.end = time.Now()
		l.mu.Lock()
		l.spans = append(l.spans, s)
		l.mu.Unlock()
		return err
	})
}

func (l *spanLog) all() []span {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]span(nil), l.spans...)
}

// TestLeaderStopsPublishingWhenRenewStalls cuts the leader off from the
// database while it publishes a long chain that needs no database: once with
// connections that hang (renewals time out), once with connections that fail
// at once. The leader must stop publishing before its lease expires, and so
// before the standby, which reaches the database directly, publishes anything
// (docs/DESIGN.md §5, local expiry).
func TestLeaderStopsPublishingWhenRenewStalls(t *testing.T) {
	t.Run("stalled", func(t *testing.T) { testLeaderCutOff(t, func(d *stallDialer) { d.stalled.Store(true) }) })
	t.Run("refused", func(t *testing.T) { testLeaderCutOff(t, (*stallDialer).cut) })
}

// testLeaderCutOff runs one case of TestLeaderStopsPublishingWhenRenewStalls.
func testLeaderCutOff(t *testing.T, cutOff func(*stallDialer)) {
	o := newOutbox(t, Config{})
	ms := make([]Message, 400)
	for i := range ms {
		ms[i] = msg("a", "m")
	}
	enqueue(t, o, ms...)

	cfg := fastRelay(nil)
	// LeaseTTL − LeaseRenew is not a multiple of LeaseRenew, as with the
	// defaults (10 s and 3 s), so the local expiry falls between two renew
	// ticks and a check made only on ticks would miss it.
	cfg.LeaseTTL, cfg.LeaseRenew = 3*time.Second, 700*time.Millisecond
	const per = 20 * time.Millisecond // 400 messages take 8 s, longer than the lease

	var d stallDialer
	var oldLog, newLog spanLog
	oldCfg, newCfg := cfg, cfg
	oldCfg.Holder, newCfg.Holder = "old", "new"
	old, err := o.NewRelay(d.pool(t), oldLog.publisher(per), oldCfg)
	if err != nil {
		t.Fatal(err)
	}
	stopOld := runRelay(t, old)
	waitFor(t, 10*time.Second, "old leader publishing", func() bool { return len(oldLog.all()) >= 5 })

	standby := newRelay(t, o, newLog.publisher(per), newCfg)
	runRelay(t, standby)
	cutOff(&d)
	// The lease row now holds the last renewal that reached the database, so
	// expires_at is the earliest time the standby can take over. The old
	// leader treats the lease as lost one LeaseRenew before that, by its own
	// clock (docs/DESIGN.md §5). Both clocks are the host's.
	var expires time.Time
	if err := testPool.QueryRow(t.Context(), o.render(`SELECT expires_at FROM __S__.leader WHERE name = 'relay'`)).Scan(&expires); err != nil {
		t.Fatal(err)
	}
	localExpiry := expires.Add(-cfg.LeaseRenew)

	waitFor(t, 15*time.Second, "standby publishing", func() bool { return len(newLog.all()) > 0 })
	takeover := newLog.all()[0].start
	var last time.Time
	for _, s := range oldLog.all() {
		if s.end.After(last) {
			last = s.end
		}
	}
	stop := last.Round(0) // wall clock, to compare with expires_at
	t.Logf("old leader stopped %v after its local expiry, %v before the lease expired; standby started %v later",
		stop.Sub(localExpiry), expires.Sub(stop), takeover.Sub(last))
	// The relay's local expiry is at most localExpiry, since it starts the
	// clock before the database does. A timer ends the term there, so the
	// last publish ends within scheduling noise of it, however the renewals
	// fail.
	if late := stop.Sub(localExpiry); late > 100*time.Millisecond {
		t.Errorf("old leader published until %v after its local expiry", late)
	}
	if !stop.Before(expires) {
		t.Errorf("old leader published until %v after its lease expired", stop.Sub(expires))
	}
	if !last.Before(takeover) {
		t.Errorf("old leader published until %v after the standby started", last.Sub(takeover))
	}

	d.cut()
	stopOld()
	if st := old.Status(); st.Leader {
		t.Fatal("old relay still thinks it leads")
	}
}
