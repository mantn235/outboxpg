package outboxpg

import (
	"context"
	"errors"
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

// TestLeastPrivilegeRoles runs everything under the roles GrantSQL prepares:
// the producer role can enqueue and nothing else; the relay role runs the
// whole relay, including its failure paths, and every operator call.
func TestLeastPrivilegeRoles(t *testing.T) {
	pool := needDB(t)
	o := newOutbox(t, Config{})
	suffix := o.schema[len("obtest_"):]
	producer, relay := "obp_"+suffix, "obr_"+suffix
	for _, r := range []string{producer, relay} {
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
