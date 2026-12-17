package outboxpg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Integration tests need a PostgreSQL database. Point OUTBOXPG_TEST_DSN at
// one (scripts/testdb.sh starts a throwaway cluster). Each test creates its
// own schema and drops only that schema. Without the variable the tests skip,
// unless OUTBOXPG_TEST_REQUIRE_DB is set, as in CI.
var testPool *pgxpool.Pool

// TestMain connects testPool from OUTBOXPG_TEST_DSN. Without it, integration
// tests skip.
func TestMain(m *testing.M) {
	code := func() int {
		dsn := os.Getenv("OUTBOXPG_TEST_DSN")
		if dsn == "" {
			return m.Run()
		}
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			fmt.Fprintln(os.Stderr, "OUTBOXPG_TEST_DSN:", err)
			return 2
		}
		cfg.MaxConns = 64
		pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "connect:", err)
			return 2
		}
		defer pool.Close()
		testPool = pool
		return m.Run()
	}()
	os.Exit(code)
}

// needDB returns testPool, or skips the test without a database. With
// OUTBOXPG_TEST_REQUIRE_DB set, as in CI, it fails instead, so a broken DSN
// cannot pass as a run of skipped tests.
func needDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	if testPool == nil {
		if os.Getenv("OUTBOXPG_TEST_REQUIRE_DB") != "" {
			t.Fatal("OUTBOXPG_TEST_DSN is required")
		}
		t.Skip("set OUTBOXPG_TEST_DSN to run integration tests")
	}
	return testPool
}

// randomSchema returns a fresh schema name, so tests can run in parallel and
// against a shared database.
func randomSchema() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "obtest_" + hex.EncodeToString(b[:])
}

// newOutbox returns a migrated outbox in a fresh schema.
func newOutbox(t testing.TB, cfg Config) *Outbox {
	t.Helper()
	pool := needDB(t)
	if cfg.Schema == "" {
		cfg.Schema = randomSchema()
	}
	o, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA "+o.qschema+" CASCADE")
	})
	return o
}

// enqueue enqueues msgs in one committed transaction and fails the test on
// any error.
func enqueue(t testing.TB, o *Outbox, msgs ...Message) {
	t.Helper()
	ctx := t.Context()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := o.Enqueue(ctx, tx, msgs...); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// msg returns a message of key with payload.
func msg(key, payload string) Message {
	return Message{Key: key, Type: "test.event", Payload: []byte(payload)}
}

// count returns the number of rows in messages that match where.
func count(t testing.TB, o *Outbox, where string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(t.Context(), o.render("SELECT count(*) FROM __S__.messages WHERE "+where)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// fastRelay is a relay config with short intervals for tests.
func fastRelay(obs Observer) RelayConfig {
	return RelayConfig{
		PollInterval:   5 * time.Millisecond,
		IdleInterval:   20 * time.Millisecond,
		LeaseTTL:       time.Second,
		LeaseRenew:     100 * time.Millisecond,
		ShutdownGrace:  time.Second,
		PublishTimeout: 2 * time.Second,
		Backoff:        func(int) time.Duration { return time.Millisecond },
		Observer:       obs,
	}
}

// runRelay starts r and returns a function that stops it and waits.
func runRelay(t testing.TB, r *Relay) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run returned %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("Run did not return within 10s of cancel")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// waitFor polls cond every 5ms and fails the test if it is still false after d.
func waitFor(t testing.TB, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// recorder is a Publisher that records deliveries and asserts the contract
// that the same key is never published concurrently.
type recorder struct {
	t        testing.TB
	mu       sync.Mutex
	got      []Delivery
	inflight map[string]bool
	fn       func(ctx context.Context, d Delivery) error
}

// newRecorder returns a recorder that calls fn, if not nil, for each delivery.
// A delivery is recorded only when fn returns nil.
func newRecorder(t testing.TB, fn func(ctx context.Context, d Delivery) error) *recorder {
	return &recorder{t: t, inflight: map[string]bool{}, fn: fn}
}

// Publish records d and reports a concurrent publish of the same key.
func (r *recorder) Publish(ctx context.Context, d Delivery) error {
	if d.Key != "" {
		r.mu.Lock()
		if r.inflight[d.Key] {
			r.t.Errorf("key %q published concurrently", d.Key)
		}
		r.inflight[d.Key] = true
		r.mu.Unlock()
		defer func() {
			r.mu.Lock()
			delete(r.inflight, d.Key)
			r.mu.Unlock()
		}()
	}
	var err error
	if r.fn != nil {
		err = r.fn(ctx, d)
	}
	if err == nil {
		r.mu.Lock()
		r.got = append(r.got, d)
		r.mu.Unlock()
	}
	return err
}

// deliveries returns a copy of the recorded deliveries, in publish order.
func (r *recorder) deliveries() []Delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Delivery(nil), r.got...)
}

// n returns the number of recorded deliveries.
func (r *recorder) n() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got)
}

// events collects observer events.
type events struct {
	mu sync.Mutex
	es []Event
}

// Observe records ev.
func (e *events) Observe(_ context.Context, ev Event) {
	e.mu.Lock()
	e.es = append(e.es, ev)
	e.mu.Unlock()
}

// has reports whether an event of kind k was observed.
func (e *events) has(k EventKind) bool { return e.count(k) > 0 }

// count returns how many events of kind k were observed.
func (e *events) count(k EventKind) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, ev := range e.es {
		if ev.Kind == k {
			n++
		}
	}
	return n
}

// sqlCatalog lists every object of one schema, with what defines it: tables
// with their options, columns, constraints, indexes, sequences, functions
// with their body and settings, privileges, and the rows of schema_version
// without their timestamps. $1 is the schema name, which is replaced by "S"
// so two schemas compare equal.
const sqlCatalog = `
WITH objs AS (
  SELECT 'rel ' || c.relname || ' kind=' || c.relkind::text || ' persist=' || c.relpersistence::text ||
         ' opts=' || coalesce(array_to_string(c.reloptions, ','), '') ||
         ' acl=' || coalesce(array_to_string(c.relacl, ','), '') AS line
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
  UNION ALL
  SELECT 'col ' || c.relname || '.' || a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod) ||
         ' notnull=' || a.attnotnull || ' default=' || coalesce(pg_catalog.pg_get_expr(d.adbin, d.adrelid), '')
    FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
   WHERE n.nspname = $1 AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p', 'u')
  UNION ALL
  SELECT 'con ' || c.relname || '.' || k.conname || ' ' || pg_catalog.pg_get_constraintdef(k.oid)
    FROM pg_catalog.pg_constraint k
    JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
  UNION ALL
  SELECT 'idx ' || pg_catalog.pg_get_indexdef(i.indexrelid)
    FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
  UNION ALL
  SELECT 'seq ' || c.relname || ' type=' || s.seqtypid::regtype || ' cache=' || s.seqcache || ' cycle=' || s.seqcycle
    FROM pg_catalog.pg_sequence s
    JOIN pg_catalog.pg_class c ON c.oid = s.seqrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1
  UNION ALL
  SELECT 'fn ' || p.proname || '(' || pg_catalog.pg_get_function_identity_arguments(p.oid) || ')' ||
         ' definer=' || p.prosecdef || ' volatile=' || p.provolatile::text ||
         ' config=' || coalesce(array_to_string(p.proconfig, ','), '') ||
         ' acl=' || coalesce(array_to_string(p.proacl, ','), '') || ' body=' || p.prosrc
    FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
   WHERE n.nspname = $1
  UNION ALL
  SELECT 'schema acl=' || coalesce(array_to_string(n.nspacl, ','), '')
    FROM pg_catalog.pg_namespace n WHERE n.nspname = $1
)
SELECT replace(replace(line, '"' || $1 || '"', 'S'), $1, 'S') FROM objs ORDER BY 1`

// catalog returns the definition of every object in o's schema, and the
// versions recorded in it, as sorted lines.
func catalog(t testing.TB, o *Outbox) []string {
	t.Helper()
	rows, err := testPool.Query(t.Context(), sqlCatalog, o.schema)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	rows, err = testPool.Query(t.Context(), o.render(
		"SELECT 'version ' || (to_jsonb(s) - 'applied_at')::text FROM __S__.schema_version s ORDER BY s.version"))
	if err != nil {
		t.Fatal(err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return append(lines, versions...)
}
