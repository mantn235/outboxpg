package outboxpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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
	if _, err := pool.Exec(t.Context(), o.render("INSERT INTO __S__.schema_version (version, min_reader) VALUES (99, 99)")); err != nil {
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

// TestMigrateAnalyzesRelayTables installs the schema as a migration tool
// would, with MigrationSQL, which leaves the tables without statistics, and
// checks that Migrate then analyzes them, as it would after a restore.
func TestMigrateAnalyzesRelayTables(t *testing.T) {
	pool := needDB(t)
	o, _ := New(Config{Schema: randomSchema()})
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA "+o.qschema+" CASCADE") })
	for v := 1; v <= schemaVersion; v++ {
		step, err := o.MigrationSQL(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), step); err != nil {
			t.Fatal(err)
		}
	}
	never := func() int {
		var n int
		if err := pool.QueryRow(t.Context(), sqlNeverAnalyzed, o.schema).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := never(); n != 3 {
		t.Fatalf("%d tables never analyzed after MigrationSQL, want 3: the test no longer starts from missing statistics", n)
	}
	if err := o.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	if n := never(); n != 0 {
		t.Fatalf("%d tables still never analyzed after Migrate", n)
	}
}

// TestReadWalksTheIndexWithABacklog checks the plan of the relay's read on a
// backlog of 20,000 messages once autovacuum has analyzed messages, the state
// a busy outbox is in. The read must walk the seq index and stop at the
// window, touching a few buffers. Before Migrate analyzed holds and delays,
// the planner assumed they held rows, sorted the whole backlog and touched
// about 40,000 buffers.
func TestReadWalksTheIndexWithABacklog(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	const perTx, txs, keys = 10000, 2, 100
	for range txs {
		msgs := make([]Message, perTx)
		for i := range msgs {
			msgs[i] = msg(fmt.Sprintf("k%d", i%keys), "p")
		}
		enqueue(t, o, msgs...)
	}
	if _, err := pool.Exec(t.Context(), o.render("ANALYZE __S__.messages")); err != nil {
		t.Fatal(err)
	}
	var plan string
	if err := pool.QueryRow(t.Context(), "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+o.q.read, 1000, 32<<20).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	var out []struct {
		Plan struct {
			Rows float64 `json:"Actual Rows"` // fractional since PostgreSQL 18
			Hit  int     `json:"Shared Hit Blocks"`
			Read int     `json:"Shared Read Blocks"`
		} `json:"Plan"`
	}
	if err := json.Unmarshal([]byte(plan), &out); err != nil || len(out) != 1 {
		t.Fatalf("plan %q: %v", plan, err)
	}
	p := out[0].Plan
	if p.Rows != 1000 {
		t.Fatalf("read returned %v rows, want 1000", p.Rows)
	}
	if b := p.Hit + p.Read; b > maxReadBuffers {
		t.Fatalf("read touched %d buffers for a window of 1000 rows, want at most %d: the plan scans the backlog\n%s", b, maxReadBuffers, plan)
	}
}

// maxReadBuffers bounds the buffers one read of 1,000 rows may touch: about
// 20 with an index walk, about 40,000 with a sort of 20,000 rows.
const maxReadBuffers = 2000

// TestInstallPathsMatch checks that the three ways to install the schema
// build the same catalog: Migrate, SchemaSQL, and MigrationSQL applied one
// version at a time, as a migration tool would.
func TestStatsCountsPreparedTransactions(t *testing.T) {
	var limit int
	if err := testPool.QueryRow(t.Context(), "SELECT current_setting('max_prepared_transactions')::int").Scan(&limit); err != nil {
		t.Fatal(err)
	}
	if limit == 0 {
		t.Skip("max_prepared_transactions = 0: two-phase commit is off on this server")
	}
	o := newOutbox(t, Config{})
	gid := "outboxpg-test-" + o.schema
	conn, err := testPool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	for _, q := range []string{"BEGIN", "SELECT pg_current_xact_id()", "PREPARE TRANSACTION '" + gid + "'"} {
		if _, err = conn.Exec(t.Context(), q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if _, rerr := testPool.Exec(context.Background(), "ROLLBACK PREPARED '"+gid+"'"); rerr != nil {
			t.Error(rerr)
		}
	})
	const age = 300 * time.Millisecond
	time.Sleep(age)
	st, err := o.Stats(t.Context(), testPool)
	if err != nil {
		t.Fatal(err)
	}
	if st.OldestTransaction < age {
		t.Fatalf("OldestTransaction = %v with a transaction prepared %v ago", st.OldestTransaction, age)
	}
}

// TestStatsReportsSlotXmin needs a replication slot that holds an xmin,
// which only a standby with hot_standby_feedback creates:
// bench/experiments/slot_xmin.sh sets one up and runs this test. Elsewhere
// it checks only that SlotXminAge is zero when no slot holds one.
func TestStatsReportsSlotXmin(t *testing.T) {
	o := newOutbox(t, Config{})
	var want int64
	if err := testPool.QueryRow(t.Context(), `SELECT coalesce(max(age(xmin)), 0) FROM pg_replication_slots WHERE xmin IS NOT NULL`).Scan(&want); err != nil {
		t.Fatal(err)
	}
	// Burn transaction ids so the age is clearly above zero.
	for range 5 {
		if _, err := testPool.Exec(t.Context(), "SELECT pg_current_xact_id()"); err != nil {
			t.Fatal(err)
		}
	}
	st, err := o.Stats(t.Context(), testPool)
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case want == 0 && st.SlotXminAge != 0:
		t.Fatalf("SlotXminAge = %d with no slot holding an xmin", st.SlotXminAge)
	case want == 0:
		t.Log("no replication slot holds an xmin; run bench/experiments/slot_xmin.sh to test one")
	case st.SlotXminAge < want:
		t.Fatalf("SlotXminAge = %d, want at least %d", st.SlotXminAge, want)
	default:
		t.Logf("SlotXminAge = %d", st.SlotXminAge)
	}
}

func TestInstallPathsMatch(t *testing.T) {
	pool := needDB(t)
	migrated := newOutbox(t, Config{})

	install := func(name string, apply func(o *Outbox, tx pgx.Tx) error) *Outbox {
		o, err := New(Config{Schema: randomSchema()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+o.qschema+" CASCADE") })
		if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error { return apply(o, tx) }); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := o.checkSchema(t.Context(), pool); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return o
	}
	full := install("SchemaSQL", func(o *Outbox, tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), o.SchemaSQL())
		return err
	})
	stepwise := install("MigrationSQL", func(o *Outbox, tx pgx.Tx) error {
		for v := 1; v <= schemaVersion; v++ {
			sql, err := o.MigrationSQL(v)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(t.Context(), sql); err != nil {
				return fmt.Errorf("version %d: %w", v, err)
			}
		}
		return nil
	})
	want := catalog(t, migrated)
	if len(want) < 20 {
		t.Fatalf("the catalog query saw only %d objects: %q", len(want), want)
	}
	for name, o := range map[string]*Outbox{"SchemaSQL": full, "MigrationSQL": stepwise} {
		if got := catalog(t, o); !slices.Equal(got, want) {
			t.Errorf("%s differs from Migrate:\n got %q\nwant %q", name, got, want)
		}
	}
	if _, err := migrated.MigrationSQL(schemaVersion + 1); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("MigrationSQL(unknown) = %v, want ErrSchemaVersion", err)
	}
}

// TestUpgradeFromV1 migrates a schema created at version 1, with messages
// already in it, to the latest version. The result must match a fresh
// install, keep the messages, and lock every key in the recorded class.
func TestUpgradeFromV1(t *testing.T) {
	pool := needDB(t)
	fresh := newOutbox(t, Config{})
	old, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+old.qschema+" CASCADE") })
	if err := old.migrateWith(t.Context(), pool, migrations[:1]); err != nil {
		t.Fatal(err)
	}
	if st, err := old.readSchemaState(t.Context(), pool); err != nil || st.version != 1 {
		t.Fatalf("before upgrade: %+v %v", st, err)
	}
	enqueue(t, old, msg("k", "before"))
	if err := old.Migrate(t.Context(), pool); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if got, want := catalog(t, old), catalog(t, fresh); !slices.Equal(got, want) {
		t.Fatalf("upgraded schema differs from a fresh install:\n got %q\nwant %q", got, want)
	}
	enqueue(t, old, msg("k", "after"))
	if n := count(t, old, "key = 'k'"); n != 2 {
		t.Fatalf("rows of k = %d, want 2", n)
	}
}

// TestSchemaCompatibility checks how a build that knows schemaVersion treats a
// newer database: it runs while min_reader allows it, and refuses otherwise,
// in Migrate, the relay's check and the operator functions alike.
func TestSchemaCompatibility(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), o.render(sql)); err != nil {
			t.Fatal(err)
		}
	}
	exec("ALTER TABLE __S__.schema_version ADD COLUMN IF NOT EXISTS min_reader integer NOT NULL DEFAULT 1")
	newer := schemaVersion + 1
	exec(fmt.Sprintf("INSERT INTO __S__.schema_version (version, min_reader) VALUES (%d, %d)", newer, schemaVersion))
	if err := o.Migrate(t.Context(), pool); err != nil {
		t.Fatalf("Migrate on a newer compatible schema: %v", err)
	}
	if err := o.checkSchema(t.Context(), pool); err != nil {
		t.Fatalf("checkSchema on a newer compatible schema: %v", err)
	}
	if _, err := o.Stats(t.Context(), pool); err != nil {
		t.Fatalf("Stats on a newer compatible schema: %v", err)
	}

	exec(fmt.Sprintf("INSERT INTO __S__.schema_version (version, min_reader) VALUES (%d, %d)", newer+1, newer+1))
	if err := o.Migrate(t.Context(), pool); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("Migrate on an incompatible schema: %v, want ErrSchemaVersion", err)
	}
	if err := o.checkSchema(t.Context(), pool); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("checkSchema on an incompatible schema: %v, want ErrSchemaVersion", err)
	}
	if _, err := o.Stats(t.Context(), pool); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("Stats on an incompatible schema: %v, want ErrSchemaVersion", err)
	}
	r, err := o.NewRelay(pool, newRecorder(t, nil), fastRelay(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context()); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("Run on an incompatible schema: %v, want ErrSchemaVersion", err)
	}
}

// TestMigrateInCallerTransaction checks that Migrate inside the caller's
// transaction leaves that transaction's lock_timeout as it was.
func TestMigrateInCallerTransaction(t *testing.T) {
	pool := needDB(t)
	o, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+o.qschema+" CASCADE") })
	err = pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, setErr := tx.Exec(t.Context(), "SET LOCAL lock_timeout = '7s'"); setErr != nil {
			return setErr
		}
		if migErr := o.Migrate(t.Context(), tx); migErr != nil {
			return migErr
		}
		var got string
		if readErr := tx.QueryRow(t.Context(), "SELECT current_setting('lock_timeout')").Scan(&got); readErr != nil {
			return readErr
		}
		if got != "7s" {
			return fmt.Errorf("lock_timeout after Migrate = %q, want 7s", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.checkSchema(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateLockTimeout runs a migration that alters messages while another
// transaction reads the table. The migration must give up its lock wait after
// migrateLockTimeout, so a producer queued behind it waits at most that long,
// and must succeed once the reader is gone.
func TestMigrateLockTimeout(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	ctx := t.Context()
	next := migration{version: schemaVersion + 1, minReader: schemaVersion, sql: fmt.Sprintf(`
ALTER TABLE __S__.messages ADD COLUMN lock_test integer;
ALTER TABLE __S__.schema_version ADD COLUMN IF NOT EXISTS min_reader integer NOT NULL DEFAULT 1;
INSERT INTO __S__.schema_version (version, min_reader) VALUES (%d, %d);
`, schemaVersion+1, schemaVersion)}

	reader, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(context.WithoutCancel(ctx)) }()
	if _, err = reader.Exec(ctx, o.render("SELECT count(*) FROM __S__.messages")); err != nil {
		t.Fatal(err)
	}

	migrated := make(chan error, 1)
	go func() { migrated <- o.migrateWith(ctx, pool, append(slices.Clone(migrations), next)) }()
	time.Sleep(300 * time.Millisecond)

	start := time.Now()
	enqueue(t, o, msg("k", "queued behind the migration"))
	waited := time.Since(start)
	const bound = 4 * time.Second // migrateLockTimeout is 2s
	if waited > bound {
		t.Fatalf("Enqueue waited %v behind the migration, want under %v", waited, bound)
	}
	select {
	case early := <-migrated:
		t.Fatalf("Migrate finished while a reader held the table: %v", early)
	default:
	}

	time.Sleep(time.Second)
	if err = reader.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case done := <-migrated:
		if done != nil {
			t.Fatalf("Migrate after the reader left: %v", done)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Migrate did not finish after the reader left")
	}
	st, err := o.readSchemaState(ctx, pool)
	if err != nil || st.version != schemaVersion+1 {
		t.Fatalf("state after migration: %+v, %v", st, err)
	}
	t.Logf("Enqueue waited %v behind the migration", waited)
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

// TestEnqueueSameKeyAcrossLockClasses checks that two Outbox values on the
// same schema serialise transactions for one key even when their LockClass
// differs, as two services with different configuration would. If the second
// transaction does not wait, it commits a higher seq while the lower one is
// still open, and the relay can publish the key out of commit order.
func TestEnqueueSameKeyAcrossLockClasses(t *testing.T) {
	ctx := t.Context()
	a := newOutbox(t, Config{})
	b, err := New(Config{Schema: a.schema, LockClass: a.lockClass + 1})
	if err != nil {
		t.Fatal(err)
	}
	key := "lockclass-" + randomSchema()

	t1, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = t1.Rollback(ctx) }()
	if err := a.Enqueue(ctx, t1, msg(key, "1")); err != nil {
		t.Fatal(err)
	}

	second := make(chan error, 1)
	go func() {
		tx, err := testPool.Begin(ctx)
		if err != nil {
			second <- err
			return
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := b.Enqueue(ctx, tx, msg(key, "2")); err != nil {
			second <- err
			return
		}
		second <- tx.Commit(ctx)
	}()
	select {
	case err := <-second:
		var visible []string
		rows, qerr := testPool.Query(ctx, a.render("SELECT convert_from(payload, 'UTF8') FROM __S__.messages WHERE key = $1 ORDER BY seq"), key)
		if qerr == nil {
			visible, qerr = pgx.CollectRows(rows, pgx.RowTo[string])
		}
		t.Fatalf("a transaction with another LockClass did not wait for the open one (err %v); "+
			"committed rows of the key by seq: %q (query err %v), while message 1 is still uncommitted", err, visible, qerr)
	case <-time.After(300 * time.Millisecond):
	}
	if err := t1.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}

// TestEnqueuePinsSearchPath checks that enqueue() carries its own
// search_path, and that Enqueue works when the caller's search_path puts
// another schema before pg_catalog.
func TestEnqueuePinsSearchPath(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	var config []string
	var definer bool
	err := pool.QueryRow(t.Context(),
		"SELECT p.proconfig, p.prosecdef FROM pg_catalog.pg_proc p WHERE p.oid = $1::regprocedure",
		o.qschema+".enqueue(int4, int4[], text[], text[], text[], text[], bytea[])").Scan(&config, &definer)
	if err != nil {
		t.Fatal(err)
	}
	if !definer {
		t.Fatal("enqueue() is not SECURITY DEFINER")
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
