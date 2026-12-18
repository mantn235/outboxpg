package outboxpg

import (
	"context"
	"fmt"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// DeadMessage is a message that failed permanently or ran out of attempts.
// When Key is not empty, the key is held: none of its later messages
// (Followers) are published until the dead one is requeued or discarded.
type DeadMessage struct {
	ID         uuid.UUID
	Key        string
	Type       string
	Attempts   int
	LastError  string
	EnqueuedAt time.Time
	DeadAt     time.Time
	Followers  int
}

// ListDead returns up to limit dead messages, oldest first.
func (o *Outbox) ListDead(ctx context.Context, db DB, limit int) ([]DeadMessage, error) {
	if limit < 1 {
		return nil, fmt.Errorf("%w: limit must be positive", ErrInvalidConfig)
	}
	if err := o.checkSchema(ctx, db); err != nil {
		return nil, err
	}
	rows, err := db.Query(ctx, o.q.listDead, limit)
	if err != nil {
		return nil, dbError("list dead", err)
	}
	var out []DeadMessage
	var keys []string
	for rows.Next() {
		var d DeadMessage
		var seq int64
		var id string
		if err = rows.Scan(&seq, &id, &d.Key, &d.Type, &d.Attempts, &d.LastError, &d.EnqueuedAt, &d.DeadAt); err != nil {
			rows.Close()
			return nil, dbError("list dead", err)
		}
		if d.ID, err = uuid.Parse(id); err != nil {
			rows.Close()
			return nil, dbError("list dead", err)
		}
		if d.Key != "" {
			keys = append(keys, d.Key)
		}
		out = append(out, d)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, dbError("list dead", err)
	}
	if len(keys) == 0 {
		return out, nil
	}
	counts := make(map[string]int, len(keys))
	frows, err := db.Query(ctx, o.q.followers, keys)
	if err != nil {
		return nil, dbError("count followers", err)
	}
	for frows.Next() {
		var k string
		var n int
		if err := frows.Scan(&k, &n); err != nil {
			frows.Close()
			return nil, dbError("count followers", err)
		}
		counts[k] = n
	}
	frows.Close()
	if err := frows.Err(); err != nil {
		return nil, dbError("count followers", err)
	}
	for i := range out {
		out[i].Followers = counts[out[i].Key]
	}
	return out, nil
}

// Requeue makes the dead message id (of key) publishable again, with its
// attempts reset, and releases the key. Order is kept: the message is still
// ahead of its key's later messages. It returns ErrNotDead if no such dead
// message exists. Pass an empty key for an unkeyed message.
func (o *Outbox) Requeue(ctx context.Context, db DB, key string, id uuid.UUID) error {
	if err := o.checkSchema(ctx, db); err != nil {
		return err
	}
	var n int64
	var err error
	if key == "" {
		tag, e := db.Exec(ctx, o.q.requeueUnkeyed, id.String())
		n, err = tag.RowsAffected(), e
	} else {
		err = db.QueryRow(ctx, o.q.requeueKeyed, key, id.String()).Scan(&n)
	}
	if err != nil {
		return dbError("requeue", err)
	}
	if n == 0 {
		return ErrNotDead
	}
	return nil
}

// Discard deletes the dead message id (of key) for good and releases the key,
// so its later messages flow again. This is the only way a message leaves the
// outbox without being published. It returns ErrNotDead if no such dead
// message exists. Pass an empty key for an unkeyed message.
func (o *Outbox) Discard(ctx context.Context, db DB, key string, id uuid.UUID) error {
	if err := o.checkSchema(ctx, db); err != nil {
		return err
	}
	var n int64
	var err error
	if key == "" {
		tag, e := db.Exec(ctx, o.q.discardUnkeyed, id.String())
		n, err = tag.RowsAffected(), e
	} else {
		err = db.QueryRow(ctx, o.q.discardKeyed, key, id.String()).Scan(&n)
	}
	if err != nil {
		return dbError("discard", err)
	}
	if n == 0 {
		return ErrNotDead
	}
	return nil
}

// ForceResign revokes the current lease. Use it when a leader is stuck. The
// leader notices at its next renewal (within LeaseRenew) and stops; its
// pending writes are rejected at once. A relay, possibly the same one, takes
// over once the lease has run out, within LeaseTTL, so two leaders never
// publish at the same time.
func (o *Outbox) ForceResign(ctx context.Context, db DB) error {
	if err := o.checkSchema(ctx, db); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, o.q.forceResign); err != nil {
		return dbError("force resign", err)
	}
	return nil
}

// CheckPrivileges checks the rules that keep enqueue() the only way into the
// outbox (SECURITY.md): its owner is not a superuser, no other role holds
// INSERT on messages, table-level or on some columns, no role other than a
// superuser is a member of the owner, and PUBLIC may not execute enqueue().
// Migrate enforces none of them, since grants can change after it ran.
//
// It returns nil when all hold, and otherwise an error that wraps
// ErrUnsafePrivileges and lists every finding. Superusers can always insert
// and are not reported. Any role can run it: it reads only system catalogs.
// Call it after Migrate and GrantSQL, for example from a deployment check.
func (o *Outbox) CheckPrivileges(ctx context.Context, db DB) error {
	if err := o.checkSchema(ctx, db); err != nil {
		return err
	}
	rows, err := db.Query(ctx, sqlCheckPrivileges, o.schema)
	if err != nil {
		return dbError("check privileges", err)
	}
	findings, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return dbError("check privileges", err)
	}
	if len(findings) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrUnsafePrivileges, strings.Join(findings, "; "))
}

// Stats is a point-in-time view for monitoring.
type Stats struct {
	// Pending counts messages not yet published, including delayed ones.
	Pending int64
	// Dead counts dead messages.
	Dead int64
	// HeldKeys counts keys blocked by a dead message. Alert when above zero.
	HeldKeys int64
	// OldestDue is the age of the oldest message that is due and not held:
	// the delivery lag. Alert when above your SLO.
	OldestDue time.Duration
	// OldestHold is the age of the oldest held key.
	OldestHold time.Duration
	// Leader is the holder of an unexpired lease, or empty.
	Leader string
	// Term is the lease term, or zero if no relay ever led.
	Term int64
	// DeadTuples is n_dead_tup of the messages table.
	DeadTuples int64
	// OldestTransaction is the age of the oldest open transaction that holds
	// back vacuum, as far as this role can see in pg_stat_activity, or of the
	// oldest prepared transaction (two-phase commit), counted from PREPARE.
	// A prepared transaction has no session, and holds back vacuum until it is
	// committed or rolled back. Long ones make the relay's reads slower.
	OldestTransaction time.Duration
	// SlotXminAge is the age, in transactions, of the oldest xmin that a
	// replication slot holds, or zero. A physical slot of a standby with
	// hot_standby_feedback holds one, and keeps it when the standby is gone:
	// it holds back vacuum like an open transaction, with no session to see
	// in pg_stat_activity. Alert when it keeps growing.
	SlotXminAge int64
}

// Stats reads monitoring numbers. Its cost grows with the table, so call it
// from a metrics loop (every 15–60 s), not per request.
func (o *Outbox) Stats(ctx context.Context, db DB) (Stats, error) {
	var s Stats
	if err := o.checkSchema(ctx, db); err != nil {
		return s, err
	}
	var due, hold, xact float64
	var leader *string
	var term *int64
	if err := db.QueryRow(ctx, o.q.stats).Scan(&s.Pending, &s.Dead, &s.HeldKeys, &due, &hold,
		&leader, &term, &s.DeadTuples, &xact, &s.SlotXminAge); err != nil {
		return s, dbError("stats", err)
	}
	s.OldestDue = seconds(due)
	s.OldestHold = seconds(hold)
	s.OldestTransaction = seconds(xact)
	if leader != nil {
		s.Leader = *leader
	}
	if term != nil {
		s.Term = *term
	}
	return s, nil
}

// seconds converts a count of seconds, as PostgreSQL extract(epoch) returns it, to a Duration.
func seconds(f float64) time.Duration { return time.Duration(f * float64(time.Second)) }
