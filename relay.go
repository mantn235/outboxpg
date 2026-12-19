package outboxpg

import (
	"context"
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RelayConfig configures a Relay. A zero field takes its default.
type RelayConfig struct {
	// PollInterval is the wait between passes while there is work. Default 250ms.
	PollInterval time.Duration
	// IdleInterval caps the wait when the outbox is empty; the wait doubles
	// from PollInterval up to it. It is the worst-case delivery latency after
	// an idle period when the leader runs in another process, where Wake does
	// not reach. An idle pass is one indexed read. A database that suspends
	// after some time without queries suspends only if IdleInterval is longer
	// than that time. Default 1s.
	IdleInterval time.Duration
	// ReadWindow is the most rows one pass reads. Default 1,000.
	ReadWindow int
	// MaxWindowBytes bounds the payload bytes one pass loads, so memory does
	// not scale with ReadWindow times the largest payload. The first row is
	// always read. Default 32 MiB.
	MaxWindowBytes int
	// MaxInFlightKeys bounds how many keys publish at once. Default 64.
	MaxInFlightKeys int
	// PublishTimeout bounds one Publish call. Default 30s.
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
	// "hostname/pid/<crypto/rand.Text()>". It must be unique per process.
	Holder string
	// Observer receives events. Optional.
	Observer Observer
}

// defaultReadWindow is the default RelayConfig.ReadWindow.
const defaultReadWindow = 1_000

// withDefaults fills zero fields with their defaults and validates c.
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
	dur(&c.IdleInterval, time.Second)
	dur(&c.PublishTimeout, 30*time.Second)
	dur(&c.LeaseTTL, 10*time.Second)
	dur(&c.LeaseRenew, 3*time.Second)
	dur(&c.ShutdownGrace, 10*time.Second)
	dur(&c.WriteTimeout, 5*time.Second)
	num(&c.ReadWindow, defaultReadWindow)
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

// defaultHolder returns host/pid/random. The random part keeps two relays in
// one process, or a restarted process with a reused pid, from sharing a holder.
func defaultHolder() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	if len(host) > 200 {
		host = host[:200]
	}
	return fmt.Sprintf("%s/%d/%s", strings.ToValidUTF8(host, "?"), os.Getpid(), crand.Text())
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
	return half + rand.N(half+1)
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
	return &Relay{o: o, db: db, pub: p, cfg: cfg, wake: make(chan struct{}, 1)}, nil
}

// Wake asks a waiting relay to start a pass now, for example right after a
// transaction that enqueued messages has committed in this process. It never
// blocks. Wake reaches only this relay: when another replica leads, that
// leader starts its next pass on its own schedule, within IdleInterval.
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

// setStatus applies f to the status under the lock that Status reads with.
func (r *Relay) setStatus(f func(*RelayStatus)) {
	r.mu.Lock()
	f(&r.status)
	r.mu.Unlock()
}

// errLeaseLost ends a leadership term when a renew matches no row, because
// another holder or a newer term owns the lease, or when renews keep failing
// past the time the last good renew made the lease valid.
var errLeaseLost = errors.New("outboxpg: lease lost")

// errSchemaChanged ends a leadership term, and Run, when the lease query finds
// the schema at a version this build cannot run on: a migration ran while the
// relay was running. It wraps the ErrNotMigrated or ErrSchemaVersion that
// compatible returned. In-flight publishes are cancelled at once, as on a lost
// lease, and the lease is released.
var errSchemaChanged = errors.New("outboxpg: schema changed while the relay was running")

// Run elects a leader and relays until ctx is cancelled, then returns nil.
// Transient database and destination errors are observed, backed off and
// retried; they never end Run. Run returns an error only when retrying cannot
// help: the schema is not migrated far enough for this build (ErrNotMigrated),
// it has a newer version this build cannot run on (ErrSchemaVersion), or the
// relay's role lacks a privilege (a *pgconn.PgError with code 42501). The
// leader re-checks the version on every lease renewal, so a migration to a
// version this build cannot run on also ends Run, within LeaseRenew.
//
// The relay's goroutines carry the pprof labels outboxpg=relay and
// outboxpg_schema=<Config.Schema>, so CPU and goroutine profiles can tell
// the relay apart from the rest of the program.
func (r *Relay) Run(ctx context.Context) error {
	if !r.runMu.CompareAndSwap(false, true) {
		return ErrRelayRunning
	}
	defer r.runMu.Store(false)
	var err error
	pprof.Do(ctx, pprof.Labels("outboxpg", "relay", "outboxpg_schema", r.o.schema), func(ctx context.Context) {
		err = r.run(ctx)
	})
	return err
}

// run is Run, inside the pprof labels.
func (r *Relay) run(ctx context.Context) error {
	retry := newDelay(r.cfg.PollInterval, 30*time.Second)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		err := r.o.checkSchema(ctx, r.db)
		if err == nil {
			break
		}
		if errors.Is(err, ErrNotMigrated) || errors.Is(err, ErrSchemaVersion) || isPermissionDenied(err) {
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
		case errors.Is(err, errSchemaChanged):
			return err
		case err != nil:
			if ctx.Err() == nil {
				r.emit(ctx, Event{Kind: EventError, Err: err})
			}
			sleep(ctx, retry.next())
		case !ok:
			sleep(ctx, r.cfg.LeaseRenew)
		default:
			retry.reset()
			if err := r.lead(ctx, term); err != nil {
				return err
			}
		}
	}
	return nil
}

// acquire tries to take the lease. It returns the new term and true, or false
// when another holder has a live lease. When the lease was taken on a schema
// this build cannot run on, it releases the lease again and returns the
// error, wrapped in errSchemaChanged.
func (r *Relay) acquire(ctx context.Context) (int64, bool, error) {
	actx, cancel := context.WithTimeout(ctx, r.cfg.WriteTimeout)
	defer cancel()
	var term int64
	var st schemaState
	err := r.db.QueryRow(actx, r.o.q.acquire, r.cfg.Holder, r.cfg.LeaseTTL.Microseconds()).Scan(&term, &st.version, &st.minReader)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("outboxpg: acquire lease: %w", err)
	}
	if err := compatible(st, schemaVersion); err != nil {
		wctx, wcancel := r.recordCtx(ctx)
		defer wcancel()
		if _, rerr := r.db.Exec(wctx, r.o.q.release, r.cfg.Holder, term); rerr != nil {
			r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: release lease: %w", rerr)})
		}
		return 0, false, fmt.Errorf("%w: %w", errSchemaChanged, err)
	}
	return term, true, nil
}

// lead runs passes while this relay holds the lease with term. It returns an
// error, wrapped in errSchemaChanged, only when a renewal found the schema
// changed to a version this build cannot run on; Run then returns it.
func (r *Relay) lead(ctx context.Context, term int64) error {
	r.setStatus(func(s *RelayStatus) { s.Leader, s.Term = true, term })
	r.emit(ctx, Event{Kind: EventLeaderAcquired, Term: term})

	leaderCtx, lose := context.WithCancelCause(ctx)
	defer lose(nil)

	pubCtx, cancelPub := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelPub()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { r.renewLoop(leaderCtx, lose, term) })
	wg.Go(func() { r.limitPublishes(leaderCtx, cancelPub, done) })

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

	cause := context.Cause(leaderCtx)
	lost := errors.Is(cause, errLeaseLost)
	if !lost {
		wctx, cancel := r.recordCtx(ctx)
		if _, err := r.db.Exec(wctx, r.o.q.release, r.cfg.Holder, term); err != nil {
			r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: release lease: %w", err)})
		}
		cancel()
	}
	lose(nil)
	wg.Wait()
	r.setStatus(func(s *RelayStatus) { s.Leader, s.BreakerOpen = false, false })
	r.emit(ctx, Event{Kind: EventLeaderLost, Term: term})
	if errors.Is(cause, errSchemaChanged) {
		return cause
	}
	return nil
}

// limitPublishes ends the publish context pubCtx, through cancelPub, when
// publishes must stop: at once when the lease is lost, or ShutdownGrace after
// leaderCtx ends for any other reason, so in-flight publishes can finish on
// shutdown. It returns early when done is closed, after the last pass.
func (r *Relay) limitPublishes(leaderCtx context.Context, cancelPub context.CancelFunc, done <-chan struct{}) {
	select {
	case <-done:
		return
	case <-leaderCtx.Done():
	}
	if cause := context.Cause(leaderCtx); errors.Is(cause, errLeaseLost) || errors.Is(cause, errSchemaChanged) {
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
}

// recordCtx returns the context for statements that record what already
// happened: delivered rows, failures, the lease release. It is bounded by
// WriteTimeout and survives the cancellation of ctx, because an outcome that
// is not recorded turns into a duplicate or a lost attempt count.
func (r *Relay) recordCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), r.cfg.WriteTimeout)
}

// renewLoop renews the lease every LeaseRenew. The lease counts as lost when
// the database says so, or when no renewal has succeeded for LeaseTTL minus
// one renew interval (a margin for clock-rate differences). A timer ends the
// term at that local expiry, and each renewal is cut off there too, so the
// margin holds whether renewals hang or fail at once. Each renewal also
// re-checks the schema version; a version this build cannot run on ends the
// term with errSchemaChanged.
func (r *Relay) renewLoop(ctx context.Context, lose context.CancelCauseFunc, term int64) {
	validUntil := time.Now().Add(r.cfg.LeaseTTL - r.cfg.LeaseRenew)
	expiry := time.NewTimer(time.Until(validUntil))
	defer expiry.Stop()
	t := time.NewTicker(r.cfg.LeaseRenew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-expiry.C:
			lose(errLeaseLost)
			return
		case <-t.C:
		}
		sent := time.Now()
		rctx, cancel := context.WithDeadline(ctx, earliest(sent.Add(r.cfg.LeaseRenew), validUntil))
		var st schemaState
		err := r.db.QueryRow(rctx, r.o.q.renew, r.cfg.Holder, term, r.cfg.LeaseTTL.Microseconds()).Scan(&st.version, &st.minReader)
		cancel()
		switch {
		case err == nil:
			validUntil = sent.Add(r.cfg.LeaseTTL - r.cfg.LeaseRenew)
			expiry.Reset(time.Until(validUntil))
			if cerr := compatible(st, schemaVersion); cerr != nil {
				lose(fmt.Errorf("%w: %w", errSchemaChanged, cerr))
				return
			}
		case errors.Is(err, pgx.ErrNoRows):
			lose(errLeaseLost)
			return
		default:
			if ctx.Err() != nil {
				return
			}
			r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: renew lease: %w", err)})
			if !time.Now().Before(validUntil) {
				lose(errLeaseLost)
				return
			}
		}
	}
}

// earliest returns the earlier of a and b.
func earliest(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// passResult tells the run loop how a pass went: how many rows it read,
// whether the read window was full, and whether the next read will see other
// rows, because acked rows were deleted or failed keys were delayed.
type passResult struct {
	read     int
	full     bool
	progress bool
}

// failure is one row whose publish failed, with the class of its error.
type failure struct {
	r     row
	class FailureClass
	after time.Duration
	err   error
}

// outcome collects acked seqs and failures from concurrent publishes of one
// pass. stop is set by an Unavailable error, so no new publish starts.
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
		chains = b.probe(chains)
	}

	out := &outcome{}
	r.publishAll(leaderCtx, pubCtx, chains, out)

	wctx, cancel := r.recordCtx(leaderCtx)
	defer cancel()
	if len(out.acked) > 0 {
		if _, err := r.db.Exec(wctx, r.o.q.deleteAcked, out.acked); err != nil {
			r.emit(leaderCtx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: delete delivered: %w", err)})
		}
		res.progress = true
	}

	tripped := r.updateBreaker(leaderCtx, b, probe, out)
	if r.recordFailures(wctx, leaderCtx, term, out.failures, tripped) {
		res.progress = true
	}

	r.setStatus(func(s *RelayStatus) { s.LastPass, s.BreakerOpen = time.Now(), b.open })
	r.emit(leaderCtx, Event{Kind: EventPass, Count: len(rows), Term: term, Duration: time.Since(start)})
	return res
}

// read runs the read window query in one statement, so the pass sees one
// snapshot (invariant I2). It returns the rows and their total payload bytes.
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
		if x.msg.ID, err = uuid.Parse(id); err != nil {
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
			r.publishEach(leaderCtx, pubCtx, c, out)
		})
	}
	wg.Wait()
}

// delivery builds what the publisher sees from a row. Attempt counts from 1.
func delivery(x row) Delivery {
	return Delivery{Message: x.msg, Attempt: x.attempts + 1, EnqueuedAt: x.enqueued, Seq: x.seq}
}

// publishEach publishes the rows of c one at a time, and stops at the first
// failure, so that no row overtakes an earlier row of its key (invariant I4).
// It also stops when the pass must stop starting publishes.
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
		r.fail(leaderCtx, pubCtx, out, x, err, time.Since(start))
		return
	}
}

// ack records x as delivered in out and emits EventPublished.
func (r *Relay) ack(ctx context.Context, out *outcome, x row, d time.Duration) {
	out.mu.Lock()
	out.acked = append(out.acked, x.seq)
	out.mu.Unlock()
	r.emit(ctx, Event{
		Kind: EventPublished, MessageID: x.msg.ID, Key: x.msg.Key, Type: x.msg.Type,
		Attempt: x.attempts + 1, Duration: d,
	})
}

// fail records the failed publish of x in out and emits EventFailed. An
// Unavailable error makes the pass stop starting publishes.
func (r *Relay) fail(ctx, pubCtx context.Context, out *outcome, x row, err error, d time.Duration) {
	class, after := failureClass(pubCtx, err)
	if class == FailureUnavailable {
		out.stop.Store(true)
	}
	out.mu.Lock()
	out.failures = append(out.failures, failure{r: x, class: class, after: after, err: err})
	out.mu.Unlock()
	r.emit(ctx, Event{
		Kind: EventFailed, MessageID: x.msg.ID, Key: x.msg.Key, Type: x.msg.Type,
		Attempt: x.attempts + 1, Duration: d, Class: class, Err: err,
	})
}

// failureClass classifies a publish error. If pubCtx is done, the relay
// cancelled the publish itself, because the shutdown grace expired or the
// lease was lost. Its outcome is then unknown, so it is FailureAborted: nothing
// is written, and the next leader publishes it again.
func failureClass(pubCtx context.Context, err error) (FailureClass, time.Duration) {
	if pubCtx.Err() != nil {
		return FailureAborted, 0
	}
	return classify(err)
}

// safePublish calls p.Publish and turns a panic into an error.
func safePublish(ctx context.Context, p Publisher, d Delivery) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("outboxpg: publisher panicked: %v", v)
		}
	}()
	return p.Publish(ctx, d)
}

// recordFailures writes the outcome of failed publishes, each statement
// guarded by the lease term. When the breaker just opened, plain errors are
// treated as part of the outage and not counted.
//
// It reports whether a key left the read window for at least PollInterval.
// Then a full window is worth reading again at once: keys that fail fast, such
// as those of an unreachable partition, can fill it many times over, and
// waiting between reads would let them return before the rows behind them are
// read. A shorter delay does not count, or the loop could spin.
func (r *Relay) recordFailures(wctx, ctx context.Context, term int64, fs []failure, outage bool) (moved bool) {
	if len(fs) == 0 || errors.Is(context.Cause(ctx), errLeaseLost) {
		return false
	}
	batch := &pgx.Batch{}
	var deadRows []failure
	for _, f := range fs {
		text := r.errorText(f.err)
		attempt := f.r.attempts + 1
		switch {
		case f.class == FailureAborted, f.class == FailureUnavailable:
		case f.class == FailureTransient && outage:
		case f.class == FailureRetryAfter:
			moved = moved || f.after >= r.cfg.PollInterval
			batch.Queue(r.o.q.delay, f.r.seq, f.after.Microseconds(), text, r.cfg.Holder, term)
		case f.class == FailurePermanent || attempt >= r.cfg.MaxAttempts:
			batch.Queue(r.o.q.dead, f.r.seq, text, r.cfg.Holder, term)
			deadRows = append(deadRows, f)
			moved = true
		default:
			delay := r.backoff(attempt)
			moved = moved || delay >= r.cfg.PollInterval
			batch.Queue(r.o.q.retry, f.r.seq, delay.Microseconds(), text, r.cfg.Holder, term)
		}
	}
	if batch.Len() == 0 {
		return false
	}
	if err := r.db.SendBatch(wctx, batch).Close(); err != nil {
		r.emit(ctx, Event{Kind: EventError, Err: fmt.Errorf("outboxpg: record failures: %w", err)})
		return false
	}
	for _, f := range deadRows {
		r.emit(ctx, Event{
			Kind: EventDead, MessageID: f.r.msg.ID, Key: f.r.msg.Key, Type: f.r.msg.Type,
			Attempt: f.r.attempts + 1, Class: f.class, Err: f.err,
		})
	}
	return moved
}

// backoff calls the configured Backoff, clamped at zero. A panic in it falls
// back to defaultBackoff, so a faulty hook cannot stop retries.
func (r *Relay) backoff(attempt int) (d time.Duration) {
	defer func() {
		if recover() != nil {
			d = defaultBackoff(attempt)
		}
	}()
	return max(r.cfg.Backoff(attempt), 0)
}

// errorText returns the text stored as last_error, through ErrorText when set,
// made storable as PostgreSQL text. A panic in ErrorText stores a fixed text.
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

// emit sends e to the Observer, if any, and recovers a panic in it.
func (r *Relay) emit(ctx context.Context, e Event) {
	if r.cfg.Observer == nil {
		return
	}
	defer func() { _ = recover() }()
	r.cfg.Observer.Observe(ctx, e)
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

// delay is a doubling delay from base up to ceiling. Run uses it between
// failed schema checks and failed lease acquisitions.
type delay struct{ cur, base, ceiling time.Duration }

// newDelay returns a delay whose first next is base.
func newDelay(base, ceiling time.Duration) *delay { return &delay{base: base, ceiling: ceiling} }

// next returns base on the first call and doubles up to ceiling after that.
func (d *delay) next() time.Duration {
	if d.cur == 0 {
		d.cur = d.base
	} else {
		d.cur = min(d.cur*2, d.ceiling)
	}
	return d.cur
}

// reset makes the next call to next return base.
func (d *delay) reset() { d.cur = 0 }
