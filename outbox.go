package outboxpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"regexp"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// DefaultSchema is the schema used when Config.Schema is empty.
const DefaultSchema = "outboxpg"

// DefaultLockClass is the advisory lock namespace used when Config.LockClass
// is zero. Producers lock pg_advisory_xact_lock(class, hash(key)); the
// two-argument form never collides with the application's single-bigint locks.
const DefaultLockClass int32 = 0x6f627067 // "obpg" in ASCII

// schemaName matches the schema names that New accepts: an unquoted lowercase
// PostgreSQL identifier of at most 63 bytes, so it never needs quoting rules.
var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// Config configures an Outbox. The zero value is valid.
type Config struct {
	// Schema holds every table. Default DefaultSchema. Lowercase letters,
	// digits and underscores only.
	Schema string
	// LockClass namespaces the per-key advisory locks. Default DefaultLockClass.
	// Change it only if another component already uses this class.
	//
	// Migrate records the LockClass of the Outbox that runs it in the schema,
	// when it creates schema version 2; from then on every producer locks in
	// that class, and the LockClass of a producer's own Config is ignored.
	// Run that Migrate with the LockClass your producers used before. On a
	// schema still at version 1, every producer must use the same LockClass:
	// with different classes, transactions do not wait for each other, and a
	// key can be published out of order. Changing the class of a version 2
	// schema is not supported.
	LockClass int32
	// Limits bound one Enqueue call.
	Limits Limits
}

// Outbox appends messages and administers the outbox. It is safe for
// concurrent use.
type Outbox struct {
	schema    string
	qschema   string
	lockClass int32
	limits    Limits
	q         queries
}

// New validates cfg and returns an Outbox. It does not touch the database.
func New(cfg Config) (*Outbox, error) {
	if cfg.Schema == "" {
		cfg.Schema = DefaultSchema
	}
	if !schemaName.MatchString(cfg.Schema) {
		return nil, fmt.Errorf("%w: Schema %q must match %s", ErrInvalidConfig, cfg.Schema, schemaName)
	}
	if cfg.LockClass == 0 {
		cfg.LockClass = DefaultLockClass
	}
	limits, err := cfg.Limits.withDefaults()
	if err != nil {
		return nil, err
	}
	o := &Outbox{
		schema:    cfg.Schema,
		qschema:   pgx.Identifier{cfg.Schema}.Sanitize(),
		lockClass: cfg.LockClass,
		limits:    limits,
	}
	o.q = buildQueries(o.render)
	return o, nil
}

// Schema returns the schema name in use.
func (o *Outbox) Schema() string { return o.schema }

// Enqueue appends msgs inside tx, which the caller owns and commits. All
// messages are validated first: if one is invalid, nothing is written and the
// error wraps ErrInvalidMessage. The messages become visible to the relay when
// tx commits, and disappear if it rolls back.
//
// Enqueue takes a transaction-scoped advisory lock per distinct non-empty
// key, so transactions that enqueue for the same key commit one after the
// other. That is what makes per-key commit order hold. Use the aggregate id
// as the key; a coarser key (such as a tenant) serialises more work.
//
// Enqueue is correct under READ COMMITTED, REPEATABLE READ and SERIALIZABLE.
// It costs one round trip. Calling it with no messages does nothing.
func (o *Outbox) Enqueue(ctx context.Context, tx pgx.Tx, msgs ...Message) error {
	if tx == nil {
		return ErrNilTx
	}
	args, err := o.enqueueArgs(msgs)
	if err != nil || args == nil {
		return err
	}
	if _, err := tx.Exec(ctx, o.q.enqueue, args...); err != nil {
		return dbError("enqueue", err)
	}
	return nil
}

// EnqueueSQL is Enqueue for database/sql transactions. The connection must use
// the pgx stdlib driver (github.com/jackc/pgx/v5/stdlib), which accepts Go
// slices as array parameters; other drivers are untested.
func (o *Outbox) EnqueueSQL(ctx context.Context, tx *sql.Tx, msgs ...Message) error {
	if tx == nil {
		return ErrNilTx
	}
	args, err := o.enqueueArgs(msgs)
	if err != nil || args == nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, o.q.enqueue, args...); err != nil {
		return dbError("enqueue", err)
	}
	return nil
}

// enqueueArgs validates msgs and builds the arguments of enqueue(). It never
// modifies msgs. It returns nil args for an empty call.
func (o *Outbox) enqueueArgs(msgs []Message) ([]any, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	if err := o.limits.validate(msgs); err != nil {
		return nil, err
	}
	n := len(msgs)
	ids := make([]string, n)
	keys := make([]string, n)
	types := make([]string, n)
	headers := make([]string, n)
	payloads := make([][]byte, n)
	lockSet := make(map[int32]struct{})
	for i := range msgs {
		m := &msgs[i]
		id := m.ID
		if id == (uuid.UUID{}) {
			id = uuid.NewV7()
		}
		ids[i] = id.String()
		keys[i] = m.Key
		types[i] = m.Type
		payloads[i] = m.Payload
		if len(m.Headers) == 0 {
			headers[i] = "{}"
		} else {
			b, err := json.Marshal(m.Headers)
			if err != nil {
				return nil, invalid(i, "headers: %v", err)
			}
			headers[i] = string(b)
		}
		if m.Key != "" {
			lockSet[lockHash(m.Key)] = struct{}{}
		}
	}
	return []any{o.lockClass, sortedLocks(lockSet), ids, keys, types, headers, payloads}, nil
}

// sortedLocks returns the lock hashes in ascending order, the order enqueue()
// takes them in. Sorting by key name would not do: two keys can hash in the
// opposite order of their names, and two transactions that take the same
// locks in different orders deadlock.
func sortedLocks(set map[int32]struct{}) []int32 {
	locks := make([]int32, 0, len(set))
	for h := range set {
		locks = append(locks, h)
	}
	slices.Sort(locks)
	return locks
}

// lockHash is the 32-bit FNV-1a hash of key, computed in Go so the lock key
// does not depend on PostgreSQL's internal hash functions. A collision only
// serialises two unrelated keys; it never breaks ordering.
func lockHash(key string) int32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int32(h.Sum32())
}
