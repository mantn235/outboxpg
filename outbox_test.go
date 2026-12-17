package outboxpg

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	pool := needDB(t)
	o, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA "+o.qschema+" CASCADE") })

	if err := o.checkSchema(t.Context(), pool); !errors.Is(err, ErrNotMigrated) {
		t.Fatalf("before Migrate: %v, want ErrNotMigrated", err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() { errs <- o.Migrate(t.Context(), pool) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate: %v", err)
		}
	}
	if err := o.Migrate(t.Context(), pool); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if err := o.checkSchema(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), o.render("INSERT INTO __S__.schema_version (version) VALUES (99)")); err != nil {
		t.Fatal(err)
	}
	if err := o.Migrate(t.Context(), pool); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("newer schema: %v, want ErrSchemaVersion", err)
	}
	if err := o.checkSchema(t.Context(), pool); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("checkSchema: %v, want ErrSchemaVersion", err)
	}
}

func TestSchemaSQLMatchesMigrate(t *testing.T) {
	pool := needDB(t)
	o, _ := New(Config{Schema: randomSchema()})
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA "+o.qschema+" CASCADE") })
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(t.Context(), o.SchemaSQL()); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := o.checkSchema(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	if err := o.Migrate(t.Context(), pool); err != nil {
		t.Fatalf("Migrate after SchemaSQL: %v", err)
	}
	enqueue(t, o, msg("k", "p"))
}

func TestEnqueueCommitRollbackAndOrder(t *testing.T) {
	o := newOutbox(t, Config{})
	ctx := t.Context()

	tx, _ := testPool.Begin(ctx)
	if err := o.Enqueue(ctx, tx, msg("a", "x")); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	if n := count(t, o, "true"); n != 0 {
		t.Fatalf("rolled back message visible: %d", n)
	}

	id := uuid.NewV7()
	m := msg("a", "1")
	m.ID = id
	m.Headers = map[string]string{"trace": "abc"}
	enqueue(t, o, m, msg("b", "2"), msg("a", "3"), msg("", "4"))
	rows, err := testPool.Query(ctx, o.render("SELECT key, convert_from(payload, 'UTF8'), headers->>'trace' FROM __S__.messages ORDER BY seq"))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var k, p string
		var h *string
		if err := rows.Scan(&k, &p, &h); err != nil {
			t.Fatal(err)
		}
		if h != nil {
			p += "+" + *h
		}
		got = append(got, k+p)
	}
	if want := []string{"a1+abc", "b2", "a3", "4"}; len(got) != 4 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("rows = %v, want %v", got, want)
	}
	if n := count(t, o, "message_id = '"+id.String()+"'"); n != 1 {
		t.Fatalf("caller id not stored: %d", n)
	}
	if err := o.Enqueue(ctx, nil, m); !errors.Is(err, ErrNilTx) {
		t.Fatalf("nil tx: %v", err)
	}
	if err := o.Enqueue(ctx, nil); !errors.Is(err, ErrNilTx) {
		t.Fatalf("nil tx, no messages: %v", err)
	}
}

func TestEnqueueInvalidWritesNothing(t *testing.T) {
	o := newOutbox(t, Config{})
	ctx := t.Context()
	tx, _ := testPool.Begin(ctx)
	defer func() { _ = tx.Rollback(ctx) }()
	err := o.Enqueue(ctx, tx, msg("a", "ok"), Message{Type: "t"})
	if !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("err = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("validation must not abort the caller's transaction: %v", err)
	}
	if n := count(t, o, "true"); n != 0 {
		t.Fatalf("%d rows written", n)
	}
}

func TestEnqueueIsolationLevels(t *testing.T) {
	o := newOutbox(t, Config{})
	for _, iso := range []pgx.TxIsoLevel{pgx.ReadCommitted, pgx.RepeatableRead, pgx.Serializable} {
		tx, err := testPool.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: iso})
		if err != nil {
			t.Fatal(err)
		}
		if err := o.Enqueue(t.Context(), tx, msg("k", string(iso))); err != nil {
			t.Fatalf("%s: %v", iso, err)
		}
		if err := tx.Commit(t.Context()); err != nil {
			t.Fatalf("%s: %v", iso, err)
		}
	}
	if n := count(t, o, "true"); n != 3 {
		t.Fatalf("rows = %d", n)
	}
}

func TestEnqueueSQLWithPgxStdlib(t *testing.T) {
	o := newOutbox(t, Config{})
	db := stdlib.OpenDBFromPool(testPool)
	defer db.Close()
	tx, err := db.BeginTx(t.Context(), &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.EnqueueSQL(t.Context(), tx, msg("k", "1"), msg("", "2")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n := count(t, o, "true"); n != 2 {
		t.Fatalf("rows = %d", n)
	}
	if err := o.EnqueueSQL(t.Context(), nil, msg("k", "1")); !errors.Is(err, ErrNilTx) {
		t.Fatalf("nil tx: %v", err)
	}
}

// Same-key transactions must commit one after the other; different keys must
// not wait for each other.
func TestEnqueueSerializesSameKey(t *testing.T) {
	o := newOutbox(t, Config{})
	ctx := t.Context()
	key := "serial-" + randomSchema()
	t1, _ := testPool.Begin(ctx)
	defer func() { _ = t1.Rollback(ctx) }()
	if err := o.Enqueue(ctx, t1, msg(key, "1")); err != nil {
		t.Fatal(err)
	}

	other := make(chan error, 1)
	go func() {
		tx, _ := testPool.Begin(ctx)
		defer func() { _ = tx.Rollback(ctx) }()
		if err := o.Enqueue(ctx, tx, msg(key+"-other", "x")); err != nil {
			other <- err
			return
		}
		other <- tx.Commit(ctx)
	}()
	select {
	case err := <-other:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a different key waited for the open transaction")
	}

	same := make(chan error, 1)
	go func() {
		tx, _ := testPool.Begin(ctx)
		defer func() { _ = tx.Rollback(ctx) }()
		if err := o.Enqueue(ctx, tx, msg(key, "2")); err != nil {
			same <- err
			return
		}
		same <- tx.Commit(ctx)
	}()
	select {
	case err := <-same:
		t.Fatalf("same key did not wait (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := t1.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-same; err != nil {
		t.Fatal(err)
	}
	var first string
	if err := testPool.QueryRow(ctx, o.render("SELECT convert_from(payload, 'UTF8') FROM __S__.messages WHERE key = $1 ORDER BY seq LIMIT 1"), key).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if first != "1" {
		t.Fatalf("first by seq = %s, want 1", first)
	}
}

// Two transactions locking overlapping key sets in different input orders must
// not deadlock: locks are taken in hash order.
func TestEnqueueNoDeadlockAcrossKeyOrders(t *testing.T) {
	o := newOutbox(t, Config{})
	ctx := t.Context()
	keys := []string{"k-alpha", "k-beta", "k-gamma", "k-delta", "k-epsilon"}
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for i := range 20 {
		wg.Go(func() {
			for j := range 10 {
				tx, err := testPool.Begin(ctx)
				if err != nil {
					errs <- err
					return
				}
				var ms []Message
				for k := range keys {
					ms = append(ms, msg(keys[(i+j+k)%len(keys)], "x"))
					if (i+k)%2 == 0 {
						ms[len(ms)-1].Key = keys[len(keys)-1-(i+j+k)%len(keys)]
					}
				}
				if err := o.Enqueue(ctx, tx, ms...); err != nil {
					errs <- err
					_ = tx.Rollback(ctx)
					return
				}
				time.Sleep(time.Millisecond)
				errs <- tx.Commit(ctx)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
}

func TestQuotedSchemaAndLockClass(t *testing.T) {
	o := newOutbox(t, Config{Schema: "obtest_" + randomSchema()[7:] + "_x", LockClass: 12345})
	enqueue(t, o, msg("k", "p"))
	if n := count(t, o, "key = 'k'"); n != 1 {
		t.Fatalf("rows = %d", n)
	}
}

// TestEnqueuePinsSearchPath checks that enqueue() carries its own
// search_path, and that Enqueue works when the caller's search_path puts
// another schema before pg_catalog.
func TestEnqueuePinsSearchPath(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	var config []string
	err := pool.QueryRow(t.Context(),
		"SELECT p.proconfig FROM pg_catalog.pg_proc p WHERE p.oid = $1::regprocedure",
		o.qschema+".enqueue(int4, int4[], text[], text[], text[], text[], bytea[])").Scan(&config)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"search_path=pg_catalog, pg_temp"}; !slices.Equal(config, want) {
		t.Fatalf("proconfig = %q, want %q", config, want)
	}
	err = pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, execErr := tx.Exec(t.Context(), "SET LOCAL search_path = "+o.qschema+", pg_catalog"); execErr != nil {
			return execErr
		}
		return o.Enqueue(t.Context(), tx, msg("k", "p"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, o, "key = 'k'"); n != 1 {
		t.Fatalf("rows = %d", n)
	}
}

// TestNotMigratedIsReported checks that the producer and operator functions
// wrap ErrNotMigrated when the schema is missing, and when the schema exists
// without its tables.
func TestNotMigratedIsReported(t *testing.T) {
	pool := needDB(t)
	missing, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	empty, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+empty.qschema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA "+empty.qschema) })
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()

	for name, o := range map[string]*Outbox{"schema missing": missing, "tables missing": empty} {
		calls := map[string]func() error{
			"Enqueue": func() error {
				return pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error { return o.Enqueue(t.Context(), tx, msg("k", "1")) })
			},
			"EnqueueSQL": func() error {
				tx, err := db.BeginTx(t.Context(), nil)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback() }()
				return o.EnqueueSQL(t.Context(), tx, msg("k", "1"))
			},
			"Stats":    func() error { _, err := o.Stats(t.Context(), pool); return err },
			"ListDead": func() error { _, err := o.ListDead(t.Context(), pool, 1); return err },
			"Requeue":  func() error { return o.Requeue(t.Context(), pool, "k", uuid.NewV7()) },
			"Discard":  func() error { return o.Discard(t.Context(), pool, "", uuid.NewV7()) },
		}
		for call, f := range calls {
			if err := f(); !errors.Is(err, ErrNotMigrated) {
				t.Errorf("%s, %s: err = %v, want ErrNotMigrated", name, call, err)
			}
		}
	}
}
