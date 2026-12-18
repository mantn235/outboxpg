package outboxpg

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// poolAs returns a pool whose sessions run as role, the way a service that
// logs in as that role would. It needs a test user allowed to SET ROLE.
func poolAs(t *testing.T, role string) *pgxpool.Pool {
	t.Helper()
	cfg := testPool.Config().Copy()
	cfg.MaxConns = 8
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize())
		return err
	}
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// createRoles creates NOLOGIN roles that the test user may SET ROLE to, and
// drops them when the test ends. It skips the test when the test user cannot
// create roles.
//
// Through a pooler in transaction mode the tests skip: poolAs sets the role
// for the session, and the pooler hands that server session to other
// clients. A service that logs in as the role has no such problem.
func createRoles(t *testing.T, names ...string) {
	t.Helper()
	pool := needDB(t)
	if os.Getenv("OUTBOXPG_TEST_POOLER") == "transaction" {
		t.Skip("SET ROLE leaks across clients of a pooler in transaction mode")
	}
	for _, r := range names {
		if _, err := pool.Exec(t.Context(), "CREATE ROLE "+pgx.Identifier{r}.Sanitize()+" NOLOGIN"); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "42501" {
				t.Skip("the test user cannot create roles")
			}
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx := context.Background()
			_, _ = pool.Exec(ctx, "DROP OWNED BY "+pgx.Identifier{r}.Sanitize())
			_, _ = pool.Exec(ctx, "DROP ROLE "+pgx.Identifier{r}.Sanitize())
		})
		if _, err := pool.Exec(t.Context(), "GRANT "+pgx.Identifier{r}.Sanitize()+" TO CURRENT_USER"); err != nil {
			t.Fatal(err)
		}
	}
}

// TestLeastPrivilegeRoles runs everything under the roles GrantSQL prepares:
// the producer role can enqueue and nothing else; the relay role runs the
// whole relay, including its failure paths, and every operator call.
func TestLeastPrivilegeRoles(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	suffix := o.schema[len("obtest_"):]
	producer, relay, other := "obp_"+suffix, "obr_"+suffix, "obo_"+suffix
	createRoles(t, producer, relay, other)
	if _, err := pool.Exec(t.Context(), o.GrantSQL(producer, relay)); err != nil {
		t.Fatal(err)
	}

	prod, rel := poolAs(t, producer), poolAs(t, relay)
	ctx := t.Context()

	tx, err := prod.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = o.Enqueue(ctx, tx, msg("a", "1"), msg("a", "2"), msg("b", "x")); err != nil {
		t.Fatalf("producer enqueue: %v", err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = prod.Exec(ctx, o.render("DELETE FROM __S__.messages")); err == nil {
		t.Fatal("the producer role can delete messages")
	}
	if _, err = prod.Exec(ctx, o.render("INSERT INTO __S__.messages (message_id, type, payload) VALUES (gen_random_uuid(), 't', 'x')")); !isPermissionDenied(err) {
		t.Fatalf("the producer role inserted past enqueue(): %v", err)
	}

	// A role with USAGE on the schema but no grant of its own must not be able
	// to call the definer function: EXECUTE is not left to PUBLIC.
	if _, err = pool.Exec(ctx, o.render("GRANT USAGE ON SCHEMA __S__ TO "+pgx.Identifier{other}.Sanitize())); err != nil {
		t.Fatal(err)
	}
	stranger := poolAs(t, other)
	err = pgx.BeginFunc(ctx, stranger, func(tx pgx.Tx) error { return o.Enqueue(ctx, tx, msg("s", "1")) })
	if !isPermissionDenied(err) {
		t.Fatalf("a role without EXECUTE enqueued: %v", err)
	}

	// A relay run with the producer role lacks its privileges: Run must
	// return the permission error instead of retrying it forever.
	wrong, err := o.NewRelay(prod, newRecorder(t, nil), fastRelay(nil))
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithTimeout(ctx, 10*time.Second)
	err = wrong.Run(runCtx)
	cancelRun()
	if !isPermissionDenied(err) {
		t.Fatalf("Run with the producer role: %v, want a permission error", err)
	}

	var failed bool
	rec := newRecorder(t, func(_ context.Context, d Delivery) error {
		if d.Key == "b" && !failed {
			failed = true
			return errors.New("first attempt fails")
		}
		if d.Key == "a" && string(d.Payload) == "1" {
			return Permanent(errors.New("rejected"))
		}
		return nil
	})
	r, err := o.NewRelay(rel, rec, fastRelay(nil))
	if err != nil {
		t.Fatal(err)
	}
	runRelay(t, r)
	waitFor(t, 15*time.Second, "b delivered and a dead", func() bool {
		return rec.n() == 1 && count(t, o, "dead_at IS NOT NULL") == 1
	})

	dead, err := o.ListDead(ctx, rel, 10)
	if err != nil || len(dead) != 1 {
		t.Fatalf("ListDead as relay role: %v %v", dead, err)
	}
	if _, err := o.Stats(ctx, rel); err != nil {
		t.Fatalf("Stats as relay role: %v", err)
	}
	if err := o.Discard(ctx, rel, dead[0].Key, dead[0].ID); err != nil {
		t.Fatalf("Discard as relay role: %v", err)
	}
	waitFor(t, 15*time.Second, "a's follower delivered", func() bool { return rec.n() == 2 })
	if err := o.ForceResign(ctx, rel); err != nil {
		t.Fatalf("ForceResign as relay role: %v", err)
	}
}

// TestUpgradeRevokesDirectInsert upgrades a version 1 schema whose producer
// was granted INSERT on messages, as GrantSQL of v0.1 did. After the upgrade
// the producer must still enqueue, and must no longer insert directly.
func TestUpgradeRevokesDirectInsert(t *testing.T) {
	pool := needDB(t)
	o, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+o.qschema+" CASCADE") })
	if err = o.migrateWith(t.Context(), pool, migrations[:1]); err != nil {
		t.Fatal(err)
	}
	producer := "obp_" + o.schema[len("obtest_"):]
	createRoles(t, producer)
	p := pgx.Identifier{producer}.Sanitize()
	v1Grants := o.render("GRANT USAGE ON SCHEMA __S__ TO " + p + "; GRANT INSERT ON __S__.messages TO " + p +
		"; GRANT USAGE ON SEQUENCE __S__.seq TO " + p +
		"; GRANT EXECUTE ON FUNCTION __S__.enqueue(int4, int4[], text[], text[], text[], text[], bytea[]) TO " + p +
		"; GRANT INSERT ON __S__.messages TO PUBLIC")
	if _, err = pool.Exec(t.Context(), v1Grants); err != nil {
		t.Fatal(err)
	}
	if err = o.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	var inserters []string
	rows, err := pool.Query(t.Context(), `SELECT CASE a.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END
  FROM pg_class c, aclexplode(c.relacl) a
 WHERE c.oid = $1::regclass AND a.privilege_type = 'INSERT' AND a.grantee <> c.relowner`, o.qschema+".messages")
	if err == nil {
		inserters, err = pgx.CollectRows(rows, pgx.RowTo[string])
	}
	if err != nil {
		t.Fatal(err)
	}
	if len(inserters) != 0 {
		t.Fatalf("roles that may still insert into messages: %q", inserters)
	}
	prod := poolAs(t, producer)
	if err = pgx.BeginFunc(t.Context(), prod, func(tx pgx.Tx) error { return o.Enqueue(t.Context(), tx, msg("k", "1")) }); err != nil {
		t.Fatalf("producer enqueue after the upgrade: %v", err)
	}
}

// TestNonSuperuserOwner runs the setup the documentation asks for: a schema
// owned by a role that is not a superuser, which runs Migrate and GrantSQL,
// and a producer that enqueues through the definer function.
func TestNonSuperuserOwner(t *testing.T) {
	pool := needDB(t)
	o, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+o.qschema+" CASCADE") })
	suffix := o.schema[len("obtest_"):]
	owner, producer, relay := "obw_"+suffix, "obp_"+suffix, "obr_"+suffix
	createRoles(t, owner, producer, relay)
	if _, err = pool.Exec(t.Context(), "GRANT CREATE ON DATABASE "+pgx.Identifier{testPool.Config().ConnConfig.Database}.Sanitize()+" TO "+pgx.Identifier{owner}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "REVOKE CREATE ON DATABASE "+pgx.Identifier{testPool.Config().ConnConfig.Database}.Sanitize()+" FROM "+pgx.Identifier{owner}.Sanitize())
	})
	var super bool
	own := poolAs(t, owner)
	if err = own.QueryRow(t.Context(), "SELECT rolsuper FROM pg_roles WHERE rolname = current_user").Scan(&super); err != nil || super {
		t.Fatalf("owner is superuser=%v (%v)", super, err)
	}
	if err = o.Migrate(t.Context(), own); err != nil {
		t.Fatalf("Migrate as owner: %v", err)
	}
	if _, err = own.Exec(t.Context(), o.GrantSQL(producer, relay)); err != nil {
		t.Fatalf("GrantSQL as owner: %v", err)
	}
	prod := poolAs(t, producer)
	if err = pgx.BeginFunc(t.Context(), prod, func(tx pgx.Tx) error { return o.Enqueue(t.Context(), tx, msg("k", "1"), msg("k", "2")) }); err != nil {
		t.Fatalf("producer enqueue: %v", err)
	}
	rec := newRecorder(t, nil)
	r, err := o.NewRelay(poolAs(t, relay), rec, fastRelay(nil))
	if err != nil {
		t.Fatal(err)
	}
	runRelay(t, r)
	waitFor(t, 15*time.Second, "both delivered", func() bool { return rec.n() == 2 })
}

// TestCheckPrivileges sets up the outbox as SECURITY.md asks, with an owner
// that is not a superuser, then breaks each rule in turn: CheckPrivileges
// must pass the clean setup and name every broken rule.
func TestCheckPrivileges(t *testing.T) {
	pool := needDB(t)
	o, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+o.qschema+" CASCADE") })
	suffix := o.schema[len("obtest_"):]
	owner, producer, relay, other := "obw_"+suffix, "obp_"+suffix, "obr_"+suffix, "obo_"+suffix
	createRoles(t, owner, producer, relay, other)
	db := pgx.Identifier{testPool.Config().ConnConfig.Database}.Sanitize()
	if _, err = pool.Exec(t.Context(), "GRANT CREATE ON DATABASE "+db+" TO "+pgx.Identifier{owner}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "REVOKE CREATE ON DATABASE "+db+" FROM "+pgx.Identifier{owner}.Sanitize())
	})
	own := poolAs(t, owner)
	if err = o.Migrate(t.Context(), own); err != nil {
		t.Fatal(err)
	}
	if _, err = own.Exec(t.Context(), o.GrantSQL(producer, relay)); err != nil {
		t.Fatal(err)
	}
	if err = o.CheckPrivileges(t.Context(), poolAs(t, relay)); err != nil {
		t.Fatalf("clean setup: %v", err)
	}

	q := pgx.Identifier{other}.Sanitize()
	fn := "__S__.enqueue(int4, int4[], text[], text[], text[], text[], bytea[])"
	steps := []struct{ grant, revoke, want string }{
		{"GRANT INSERT (payload) ON __S__.messages TO " + q, "REVOKE INSERT (payload) ON __S__.messages FROM " + q, other + " holds INSERT on columns of messages"},
		{"GRANT INSERT ON __S__.messages TO " + q, "REVOKE INSERT ON __S__.messages FROM " + q, other + " holds INSERT on the table"},
		{"GRANT INSERT ON __S__.messages TO PUBLIC", "REVOKE INSERT ON __S__.messages FROM PUBLIC", "PUBLIC holds INSERT on the table"},
		{"GRANT EXECUTE ON FUNCTION " + fn + " TO PUBLIC", "REVOKE EXECUTE ON FUNCTION " + fn + " FROM PUBLIC", "PUBLIC may execute enqueue()"},
	}
	for _, s := range steps {
		if _, err = own.Exec(t.Context(), o.render(s.grant)); err != nil {
			t.Fatal(err)
		}
		err = o.CheckPrivileges(t.Context(), pool)
		if !errors.Is(err, ErrUnsafePrivileges) || !strings.Contains(err.Error(), s.want) {
			t.Errorf("after %q: %v, want a finding %q", s.grant, err, s.want)
		}
		if _, err = own.Exec(t.Context(), o.render(s.revoke)); err != nil {
			t.Fatal(err)
		}
	}

	if _, err = pool.Exec(t.Context(), "GRANT "+pgx.Identifier{owner}.Sanitize()+" TO "+q); err != nil {
		t.Fatal(err)
	}
	err = o.CheckPrivileges(t.Context(), pool)
	if want := "role " + other + " is a member of the owner " + owner; !errors.Is(err, ErrUnsafePrivileges) || !strings.Contains(err.Error(), want) {
		t.Errorf("member of the owner: %v, want a finding %q", err, want)
	}
	if _, err = pool.Exec(t.Context(), "REVOKE "+pgx.Identifier{owner}.Sanitize()+" FROM "+q); err != nil {
		t.Fatal(err)
	}
	if err = o.CheckPrivileges(t.Context(), pool); err != nil {
		t.Fatalf("after every revoke: %v", err)
	}
}

// TestCheckPrivilegesSuperuserOwner checks the finding for a schema that a
// superuser migrated, as the test user does.
func TestCheckPrivilegesSuperuserOwner(t *testing.T) {
	pool := needDB(t)
	var super bool
	if err := pool.QueryRow(t.Context(), "SELECT rolsuper FROM pg_roles WHERE rolname = current_user").Scan(&super); err != nil {
		t.Fatal(err)
	}
	if !super {
		t.Skip("the test user is not a superuser")
	}
	o := newOutbox(t, Config{})
	err := o.CheckPrivileges(t.Context(), pool)
	if !errors.Is(err, ErrUnsafePrivileges) || !strings.Contains(err.Error(), "a superuser") {
		t.Fatalf("CheckPrivileges = %v, want the superuser finding", err)
	}
	o2, err := New(Config{Schema: randomSchema()})
	if err != nil {
		t.Fatal(err)
	}
	if err := o2.CheckPrivileges(t.Context(), pool); !errors.Is(err, ErrNotMigrated) {
		t.Fatalf("unmigrated schema: %v, want ErrNotMigrated", err)
	}
}

// TestGrantSQLRoleNamesWithPlaceholders grants to roles whose names contain
// the SQL template placeholders. GrantSQL must keep them quoted identifiers,
// not render the schema or the lock class into them.
func TestGrantSQLRoleNamesWithPlaceholders(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	suffix := o.schema[len("obtest_"):]
	producer, relay := "obp__S__"+suffix, "obr__LOCKCLASS__"+suffix
	createRoles(t, producer, relay)
	if _, err := pool.Exec(t.Context(), o.GrantSQL(producer, relay)); err != nil {
		t.Fatalf("GrantSQL: %v", err)
	}
	var canEnqueue, canDelete bool
	err := pool.QueryRow(t.Context(), `SELECT
		has_function_privilege($1, $3 || '.enqueue(int4, int4[], text[], text[], text[], text[], bytea[])', 'EXECUTE'),
		has_table_privilege($2, $3 || '.messages', 'DELETE')`,
		producer, relay, o.qschema).Scan(&canEnqueue, &canDelete)
	if err != nil {
		t.Fatal(err)
	}
	if !canEnqueue || !canDelete {
		t.Fatalf("producer EXECUTE = %v, relay DELETE = %v; want both true", canEnqueue, canDelete)
	}
}
