package outboxpg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RelayConfig configures a Relay. A zero field takes its default.
type RelayConfig struct {
	// PollInterval is the wait between passes while there is work. Default 250ms.
	PollInterval time.Duration
	// IdleInterval caps the wait when the outbox is empty; the wait doubles
	// from PollInterval up to it, so idle databases (and serverless compute)
	// are not polled hot. Wake resets it. Default 5s.
	IdleInterval time.Duration
	// ReadWindow is the most rows one pass reads. Default 1,000.
	ReadWindow int
	// MaxWindowBytes bounds the payload bytes one pass loads, so memory does
	// not scale with ReadWindow times the largest payload. The first row is
	// always read. Default 32 MiB.
	MaxWindowBytes int
	// MaxInFlightKeys bounds how many keys publish at once. Default 64.
	MaxInFlightKeys int
	// PublishTimeout bounds one Publish (or PublishChain) call. Default 30s.
	PublishTimeout time.Duration
	// MaxAttempts is the number of counted attempts after which a message
	// becomes dead. Default 20.
	MaxAttempts int
	// Backoff returns the delay before retry number attempt (1-based) of a
	// message that failed with a plain error. Default: exponential with jitter,
	// 100ms doubling up to 30s.
	Backoff func(attempt int) time.Duration
	// LeaseTTL is how long a leader holds the lease without renewing.
	// Default 10s.
	LeaseTTL time.Duration
	// LeaseRenew is how often the leader renews, and how often followers try
	// to take over. Must be less than LeaseTTL/2. Default 3s.
	LeaseRenew time.Duration
	// ShutdownGrace is how long in-flight publishes may finish after Run's
	// context is cancelled. Default 10s.
	ShutdownGrace time.Duration
	// WriteTimeout bounds each database statement of the relay. Default 5s.
	WriteTimeout time.Duration
	// ErrorText turns a publish error into the stored last_error, for example
	// to redact credentials. The result is truncated to 2 KiB. Default
	// err.Error().
	ErrorText func(error) string
	// Holder identifies this relay in the lease. Default
	// "hostname/pid/<96 random bits>". It must be unique per process.
	Holder string
	// Observer receives events. Optional.
	Observer Observer
	// Logger receives leadership, breaker and dead-message logs. Optional.
	Logger *slog.Logger
}

func (c RelayConfig) withDefaults() (RelayConfig, error) {
	dur := func(v *time.Duration, d time.Duration) {
		if *v == 0 {
			*v = d
		}
	}
	num := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	dur(&c.PollInterval, 250*time.Millisecond)
	dur(&c.IdleInterval, 5*time.Second)
	dur(&c.PublishTimeout, 30*time.Second)
	dur(&c.LeaseTTL, 10*time.Second)
	dur(&c.LeaseRenew, 3*time.Second)
	dur(&c.ShutdownGrace, 10*time.Second)
	dur(&c.WriteTimeout, 5*time.Second)
	num(&c.ReadWindow, 1_000)
	num(&c.MaxWindowBytes, 32<<20)
	num(&c.MaxInFlightKeys, 64)
	num(&c.MaxAttempts, 20)
	if c.Backoff == nil {
		c.Backoff = defaultBackoff
	}
	if c.Holder == "" {
		c.Holder = defaultHolder()
	}
	switch {
	case c.PollInterval < 0, c.IdleInterval < c.PollInterval, c.PublishTimeout < 0,
		c.ShutdownGrace < 0, c.WriteTimeout < 0:
		return c, fmt.Errorf("%w: durations must be positive and IdleInterval >= PollInterval", ErrInvalidConfig)
	case c.LeaseRenew <= 0 || c.LeaseRenew*2 >= c.LeaseTTL:
		return c, fmt.Errorf("%w: LeaseRenew must be positive and less than LeaseTTL/2", ErrInvalidConfig)
	case c.ReadWindow < 1 || c.MaxWindowBytes < 1 || c.MaxInFlightKeys < 1 || c.MaxAttempts < 1:
		return c, fmt.Errorf("%w: ReadWindow, MaxWindowBytes, MaxInFlightKeys and MaxAttempts must be positive", ErrInvalidConfig)
	case len(c.Holder) > 255 || !validText(c.Holder):
		return c, fmt.Errorf("%w: Holder must be valid UTF-8, without NUL, at most 255 bytes", ErrInvalidConfig)
	}
	return c, nil
}

func defaultHolder() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	if len(host) > 200 {
		host = host[:200]
	}
	var b [12]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error since Go 1.24.
	return fmt.Sprintf("%s/%d/%s", strings.ToValidUTF8(host, "?"), os.Getpid(), hex.EncodeToString(b[:]))
}

// defaultBackoff doubles from 100ms up to 30s and keeps a random half, so
// retries of many messages spread out.
func defaultBackoff(attempt int) time.Duration {
	const base, ceiling = 100 * time.Millisecond, 30 * time.Second
	d := ceiling
	if attempt < 20 {
		d = min(ceiling, base<<max(attempt-1, 0))
	}
	half := d / 2
	return half + mrand.N(half+1) // #nosec G404 -- jitter, not security.
}

// RelayStatus is a snapshot of a relay's state.
type RelayStatus struct {
	Leader      bool
	Term        int64
	BreakerOpen bool
	LastPass    time.Time
}

// Relay forwards committed messages to a Publisher. Run it in every replica
// of the service: a lease in the database elects one leader, and the others
// wait to take over.
type Relay struct {
	o      *Outbox
	db     *pgxpool.Pool
	pub    Publisher
	chain  ChainPublisher
	cfg    RelayConfig
	wake   chan struct{}
	runMu  atomic.Bool
	mu     sync.Mutex
	status RelayStatus
}

// NewRelay returns a relay that reads from db and publishes through p.
func (o *Outbox) NewRelay(db *pgxpool.Pool, p Publisher, cfg RelayConfig) (*Relay, error) {
	if db == nil || p == nil {
		return nil, fmt.Errorf("%w: db and publisher are required", ErrInvalidConfig)
	}
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	r := &Relay{o: o, db: db, pub: p, cfg: cfg, wake: make(chan struct{}, 1)}
	r.chain, _ = p.(ChainPublisher)
	return r, nil
}

// Wake asks a waiting relay to start a pass now, for example right after a
// transaction that enqueued messages has committed in this process. It never
// blocks.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Status returns a snapshot of the relay's state.
func (r *Relay) Status() RelayStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.status
}

func (r *Relay) setStatus(f func(*RelayStatus)) {
	r.mu.Lock()
	f(&r.status)
	r.mu.Unlock()
}

var errLeaseLost = errors.New("outboxpg: lease lost")

// Run elects a leader and relays until ctx is cancelled, then returns nil.
// Transient database and destination errors are observed, backed off and
// retried; they never end Run. Run returns an error only when retrying cannot
// help: the schema is not migrated, or has a version this build does not know.
func (r *Relay) Run(ctx context.Context) error {
	if !r.runMu.CompareAndSwap(false, true) {
		return ErrRelayRunning
	}
	defer r.runMu.Store(false)

	retry := newDelay(r.cfg.PollInterval, 30*time.Second)
	for {
		if ctx.Err() != nil {
			return nil
		}
		err := r.o.checkSchema(ctx, r.db)
		if err == nil {
			break
		}
		if errors.Is(err, ErrNotMigrated) || errors.Is(err, ErrSchemaVersion) {
			return err
		}
		r.emit(ctx, Event{Kind: EventError, Err: err})
		if !sleep(ctx, retry.next()) {
			return nil
		}
	}
	retry.reset()
	for ctx.Err() == nil {
		term, ok, err := r.acquire(ctx)
		switch {
		case err != nil:
			if ctx.Err() == nil {
				r.emit(ctx, Event{Kind: EventError, Err: err})
			}
			sleep(ctx, retry.next())
		case !ok:
			sleep(ctx, r.cfg.LeaseRenew)
		default:
			retry.reset()
			r.lead(ctx, term)
		}
	}
	return nil
}

func (r *Relay) acquire(ctx context.Context) (int64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.WriteTimeout)
	defer cancel()
	var term int64
	err := r.db.QueryRow(ctx, r.o.q.acquire, r.cfg.Holder, r.cfg.LeaseTTL.Microseconds()).Scan(&term)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("outboxpg: acquire lease: %w", err)
	}
	return term, true, nil
}

// lead runs passes while this relay holds the lease with term.
func (r *Relay) lead(ctx context.Context, term int64) {
	r.setStatus(func(s *RelayStatus) { s.Leader, s.Term = true, term })
	r.emit(ctx, Event{Kind: EventLeaderAcquired, Term: term})
	r.log(ctx, slog.LevelInfo, "outboxpg: leader acquired", "term", term, "holder", r.cfg.Holder)

	leaderCtx, lose := context.WithCancelCause(ctx)
	defer lose(nil)

	// Publishes outlive ctx by ShutdownGrace, but stop at once on lease loss.
	pubCtx, cancelPub := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelPub()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { r.renewLoop(leaderCtx, lose, term) })
	wg.Go(func() {
		select {
		case <-done:
			return
		case <-leaderCtx.Done():
		}
		if errors.Is(context.Cause(leaderCtx), errLeaseLost) {
			cancelPub()
			return
		}
		t := time.NewTimer(r.cfg.ShutdownGrace)
		defer t.Stop()
		select {
		case <-t.C:
		case <-done:
		}
		cancelPub()
	})

	b := breaker{}
	interval := r.cfg.PollInterval
	for leaderCtx.Err() == nil {
		res := r.pass(leaderCtx, pubCtx, term, &b)
		switch {
		case b.open:
			interval = b.delay
		case res.progress && res.full:
			continue
		case res.read == 0:
			interval = min(interval*2, r.cfg.IdleInterval)
		default:
			interval = r.cfg.PollInterval
		}
		select {
		case <-leaderCtx.Done():
		case <-r.wake:
			if !b.open {
				interval = r.cfg.PollInterval
			}
		case <-time.After(interval):
		}
	}
	close(done)

	lost := errors.Is(context.Cause(leaderCtx), errLeaseLost)
	if !lost {
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.WriteTimeout)
		if _, err := r.db.Exec(wctx, r.o.q.release, r.cfg.Holder, term); err != nil {
			r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: release lease: %w", err)})
		}
		cancel()
	}
	lose(nil)
	wg.Wait()
	r.setStatus(func(s *RelayStatus) { s.Leader, s.BreakerOpen = false, false })
	r.emit(ctx, Event{Kind: EventLeaderLost, Term: term})
	r.log(ctx, slog.LevelInfo, "outboxpg: leader stopped", "term", term, "lease_lost", lost)
}

// renewLoop renews the lease every LeaseRenew. The lease counts as lost when
// the database says so, or when no renewal has succeeded for LeaseTTL minus
// one renew interval (a margin for clock-rate differences).
func (r *Relay) renewLoop(ctx context.Context, lose context.CancelCauseFunc, term int64) {
	validUntil := time.Now().Add(r.cfg.LeaseTTL - r.cfg.LeaseRenew)
	t := time.NewTicker(r.cfg.LeaseRenew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		sent := time.Now()
		rctx, cancel := context.WithTimeout(ctx, r.cfg.LeaseRenew)
		tag, err := r.db.Exec(rctx, r.o.q.renew, r.cfg.Holder, term, r.cfg.LeaseTTL.Microseconds())
		cancel()
		switch {
		case err == nil && tag.RowsAffected() == 1:
			validUntil = sent.Add(r.cfg.LeaseTTL - r.cfg.LeaseRenew)
		case err == nil:
			lose(errLeaseLost)
			return
		default:
			if ctx.Err() != nil {
				return
			}
			r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: renew lease: %w", err)})
			if time.Now().After(validUntil) {
				lose(errLeaseLost)
				return
			}
		}
	}
}

type passResult struct {
	read     int
	full     bool
	progress bool
}

type failure struct {
	r     row
	class errClass
	after time.Duration
	err   error
}

type outcome struct {
	mu       sync.Mutex
	acked    []int64
	failures []failure
	stop     atomic.Bool
}

// pass reads once, publishes, and records the outcome.
func (r *Relay) pass(leaderCtx, pubCtx context.Context, term int64, b *breaker) passResult {
	start := time.Now()
	rows, bytes, err := r.read(leaderCtx)
	if err != nil {
		if leaderCtx.Err() == nil {
			r.emit(leaderCtx, Event{Kind: EventError, Err: err})
		}
		return passResult{}
	}
	res := passResult{read: len(rows), full: len(rows) == r.cfg.ReadWindow || bytes >= int64(r.cfg.MaxWindowBytes)}
	chains := plan(rows)
	probe := b.open
	if probe && len(chains) > 0 {
		chains = []chain{{key: chains[0].key, rows: chains[0].rows[:1]}}
	}

	out := &outcome{}
	r.publishAll(leaderCtx, pubCtx, chains, out)

	// Record what happened, even if ctx was cancelled meanwhile.
	wctx, cancel := context.WithTimeout(context.WithoutCancel(leaderCtx), r.cfg.WriteTimeout)
	defer cancel()
	if len(out.acked) > 0 {
		if _, err := r.db.Exec(wctx, r.o.q.deleteAcked, out.acked); err != nil {
			r.emit(leaderCtx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: delete delivered: %w", err)})
		}
		res.progress = true
	}

	tripped := r.updateBreaker(leaderCtx, b, probe, out)
	r.recordFailures(wctx, leaderCtx, term, out.failures, tripped)

	r.setStatus(func(s *RelayStatus) { s.LastPass, s.BreakerOpen = time.Now(), b.open })
	r.emit(leaderCtx, Event{Kind: EventPass, Count: len(rows), Term: term, Duration: time.Since(start)})
	return res
}

func (r *Relay) read(ctx context.Context) ([]row, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.WriteTimeout)
	defer cancel()
	rs, err := r.db.Query(ctx, r.o.q.read, r.cfg.ReadWindow, r.cfg.MaxWindowBytes)
	if err != nil {
		return nil, 0, fmt.Errorf("outboxpg: read: %w", err)
	}
	defer rs.Close()
	var out []row
	var total int64
	for rs.Next() {
		var x row
		var id, headers string
		if err = rs.Scan(&x.seq, &id, &x.msg.Key, &x.msg.Type, &headers, &x.msg.Payload,
			&x.attempts, &x.enqueued, &x.due); err != nil {
			return nil, 0, fmt.Errorf("outboxpg: read: %w", err)
		}
		if x.msg.ID, err = ParseID(id); err != nil {
			return nil, 0, fmt.Errorf("outboxpg: read: %w", err)
		}
		if headers != "{}" {
			if err = json.Unmarshal([]byte(headers), &x.msg.Headers); err != nil {
				return nil, 0, fmt.Errorf("outboxpg: read headers of seq %d: %w", x.seq, err)
			}
		}
		total += int64(len(x.msg.Payload))
		out = append(out, x)
	}
	if err = rs.Err(); err != nil {
		return nil, 0, fmt.Errorf("outboxpg: read: %w", err)
	}
	return out, total, nil
}

// publishAll runs chains with at most MaxInFlightKeys at once. It stops
// starting new work when the relay is stopping, loses its lease, or sees an
// Unavailable error.
func (r *Relay) publishAll(leaderCtx, pubCtx context.Context, chains []chain, out *outcome) {
	sem := make(chan struct{}, r.cfg.MaxInFlightKeys)
	var wg sync.WaitGroup
	for _, c := range chains {
		if out.stop.Load() || leaderCtx.Err() != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-leaderCtx.Done():
		}
		if leaderCtx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if r.chain != nil && len(c.rows) > 1 {
				r.publishChain(leaderCtx, pubCtx, c, out)
			} else {
				r.publishEach(leaderCtx, pubCtx, c, out)
			}
		})
	}
	wg.Wait()
}

func delivery(x row) Delivery {
	return Delivery{Message: x.msg, Attempt: x.attempts + 1, EnqueuedAt: x.enqueued}
}

func (r *Relay) publishEach(leaderCtx, pubCtx context.Context, c chain, out *outcome) {
	for _, x := range c.rows {
		if out.stop.Load() || leaderCtx.Err() != nil {
			return
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(pubCtx, r.cfg.PublishTimeout)
		err := safePublish(ctx, r.pub, delivery(x))
		cancel()
		if err == nil {
			r.ack(leaderCtx, out, x, time.Since(start))
			continue
		}
		r.fail(leaderCtx, pubCtx, out, x, err)
		return // the chain stops at its first failure (invariant I4)
	}
}

func (r *Relay) publishChain(leaderCtx, pubCtx context.Context, c chain, out *outcome) {
	ds := make([]Delivery, len(c.rows))
	for i, x := range c.rows {
		ds[i] = delivery(x)
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(pubCtx, r.cfg.PublishTimeout)
	acked, err := safeChain(ctx, r.chain, ds)
	cancel()
	acked = min(max(acked, 0), len(c.rows))
	for _, x := range c.rows[:acked] {
		r.ack(leaderCtx, out, x, time.Since(start))
	}
	if err != nil && acked < len(c.rows) {
		r.fail(leaderCtx, pubCtx, out, c.rows[acked], err)
	}
}

func (r *Relay) ack(ctx context.Context, out *outcome, x row, d time.Duration) {
	out.mu.Lock()
	out.acked = append(out.acked, x.seq)
	out.mu.Unlock()
	r.emit(ctx, Event{
		Kind: EventPublished, MessageID: x.msg.ID, Key: x.msg.Key, Type: x.msg.Type,
		Attempt: x.attempts + 1, Duration: d,
	})
}

func (r *Relay) fail(ctx, pubCtx context.Context, out *outcome, x row, err error) {
	class, after := classify(err)
	if pubCtx.Err() != nil {
		// We cancelled the publish ourselves (shutdown grace expired or lease
		// lost). Its outcome is unknown: write nothing and let the next leader
		// publish it again.
		class = classAborted
	}
	if class == classUnavailable {
		out.stop.Store(true)
	}
	out.mu.Lock()
	out.failures = append(out.failures, failure{r: x, class: class, after: after, err: err})
	out.mu.Unlock()
	r.emit(ctx, Event{
		Kind: EventFailed, MessageID: x.msg.ID, Key: x.msg.Key, Type: x.msg.Type,
		Attempt: x.attempts + 1, Err: err,
	})
}

func safePublish(ctx context.Context, p Publisher, d Delivery) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("outboxpg: publisher panicked: %v", v)
		}
	}()
	return p.Publish(ctx, d)
}

func safeChain(ctx context.Context, p ChainPublisher, ds []Delivery) (n int, err error) {
	defer func() {
		if v := recover(); v != nil {
			n, err = 0, fmt.Errorf("outboxpg: publisher panicked: %v", v)
		}
	}()
	return p.PublishChain(ctx, ds)
}

// recordFailures writes the outcome of failed publishes, each statement
// guarded by the lease term. When the breaker just opened, plain errors are
// treated as part of the outage and not counted.
func (r *Relay) recordFailures(wctx, ctx context.Context, term int64, fs []failure, outage bool) {
	if len(fs) == 0 || errors.Is(context.Cause(ctx), errLeaseLost) {
		return
	}
	batch := &pgx.Batch{}
	var deadRows []failure
	for _, f := range fs {
		text := r.errorText(f.err)
		attempt := f.r.attempts + 1
		switch {
		case f.class == classAborted, f.class == classUnavailable:
		case f.class == classTransient && outage:
		case f.class == classRetryAfter:
			batch.Queue(r.o.q.delay, f.r.seq, f.after.Microseconds(), text, r.cfg.Holder, term)
		case f.class == classPermanent || attempt >= r.cfg.MaxAttempts:
			batch.Queue(r.o.q.dead, f.r.seq, text, r.cfg.Holder, term)
			deadRows = append(deadRows, f)
		default:
			delay := r.backoff(attempt)
			batch.Queue(r.o.q.retry, f.r.seq, delay.Microseconds(), text, r.cfg.Holder, term)
		}
	}
	if batch.Len() == 0 {
		return
	}
	if err := r.db.SendBatch(wctx, batch).Close(); err != nil {
		r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: record failures: %w", err)})
		return
	}
	for _, f := range deadRows {
		r.emit(ctx, Event{
			Kind: EventDead, MessageID: f.r.msg.ID, Key: f.r.msg.Key, Type: f.r.msg.Type,
			Attempt: f.r.attempts + 1, Err: f.err,
		})
		r.log(ctx, slog.LevelWarn, "outboxpg: message is dead; its key is held until Requeue or Discard",
			"message_id", f.r.msg.ID.String(), "key", f.r.msg.Key, "type", f.r.msg.Type, "error", r.errorText(f.err))
	}
}

func (r *Relay) backoff(attempt int) (d time.Duration) {
	defer func() {
		if recover() != nil {
			d = defaultBackoff(attempt)
		}
	}()
	return max(r.cfg.Backoff(attempt), 0)
}

func (r *Relay) errorText(err error) (s string) {
	defer func() {
		if recover() != nil {
			s = "outboxpg: ErrorText panicked"
		}
	}()
	if r.cfg.ErrorText != nil {
		s = r.cfg.ErrorText(err)
	} else {
		s = err.Error()
	}
	return truncateText(s, maxLastErrorBytes)
}

// truncateText makes s storable as PostgreSQL text within limit bytes.
func truncateText(s string, limit int) string {
	s = strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "�")
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func (r *Relay) emit(ctx context.Context, e Event) {
	if r.cfg.Observer == nil {
		return
	}
	defer func() { _ = recover() }()
	r.cfg.Observer.Observe(ctx, e)
}

func (r *Relay) log(ctx context.Context, level slog.Level, msg string, args ...any) {
	if r.cfg.Logger != nil {
		r.cfg.Logger.Log(ctx, level, msg, args...)
	}
}

// sleep waits d or until ctx is done. It reports whether ctx is still live.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

type delay struct{ cur, base, ceiling time.Duration }

func newDelay(base, ceiling time.Duration) *delay { return &delay{base: base, ceiling: ceiling} }

func (d *delay) next() time.Duration {
	if d.cur == 0 {
		d.cur = d.base
	} else {
		d.cur = min(d.cur*2, d.ceiling)
	}
	return d.cur
}

func (d *delay) reset() { d.cur = 0 }
