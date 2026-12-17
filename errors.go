package outboxpg

import (
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// ErrInvalidConfig reports an invalid Config or RelayConfig.
	ErrInvalidConfig = errors.New("outboxpg: invalid configuration")
	// ErrInvalidMessage reports a message that Enqueue refuses. Nothing was written.
	ErrInvalidMessage = errors.New("outboxpg: invalid message")
	// ErrNilTx reports a nil transaction passed to Enqueue.
	ErrNilTx = errors.New("outboxpg: transaction is nil")
	// ErrNotMigrated reports a schema that Migrate has not created yet, or
	// not upgraded to the version this build needs. Relay.Run and the
	// operator functions, which check the version first, return it; Enqueue,
	// which does not, wraps it when PostgreSQL reports the schema, a table or
	// the enqueue function missing.
	ErrNotMigrated = errors.New("outboxpg: schema is not migrated")
	// ErrSchemaVersion reports a schema version this build cannot run on: a
	// newer version that requires a newer build (docs/DESIGN.md §9.1).
	ErrSchemaVersion = errors.New("outboxpg: unsupported schema version")
	// ErrNotDead reports that Requeue or Discard found no matching dead message.
	ErrNotDead = errors.New("outboxpg: no such dead message")
	// ErrRelayRunning reports a second concurrent call to Relay.Run.
	ErrRelayRunning = errors.New("outboxpg: relay is already running")
)

// errClass is how the relay treats a publish error: whether it counts an
// attempt, delays the key, opens the breaker or writes nothing.
type errClass uint8

const (
	classTransient   errClass = iota // counts an attempt, backs off
	classPermanent                   // counts an attempt, dead now
	classRetryAfter                  // no attempt, delay
	classUnavailable                 // no attempt, opens the breaker
	classAborted                     // relay is stopping or lost the lease: write nothing
)

// classifiedError carries the class that Permanent, RetryAfter or Unavailable
// gave to an error, and keeps the error for errors.Is and errors.As.
type classifiedError struct {
	err   error
	class errClass
	after time.Duration
}

func (e *classifiedError) Error() string { return e.err.Error() }
func (e *classifiedError) Unwrap() error { return e.err }

// Permanent marks err as a fault of the message itself, such as a payload the
// broker rejects. The message becomes dead at once and blocks its key.
// Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &classifiedError{err: err, class: classPermanent}
}

// RetryAfter asks for the message to be retried no sooner than d, without
// counting an attempt, for example when the broker throttles. Its key waits.
// RetryAfter(nil, d) returns nil.
func RetryAfter(err error, d time.Duration) error {
	if err == nil {
		return nil
	}
	return &classifiedError{err: err, class: classRetryAfter, after: max(d, 0)}
}

// Unavailable marks err as an outage of the destination, not a fault of the
// message. It opens the relay's circuit breaker and counts no attempt.
// Unavailable(nil) returns nil.
func Unavailable(err error) error {
	if err == nil {
		return nil
	}
	return &classifiedError{err: err, class: classUnavailable}
}

// classify returns the class of err and, for RetryAfter, the delay. An error
// that no constructor marked is transient.
func classify(err error) (errClass, time.Duration) {
	if ce, ok := errors.AsType[*classifiedError](err); ok {
		return ce.class, ce.after
	}
	return classTransient, 0
}

// missingCodes are the SQLSTATEs invalid_schema_name, undefined_table and
// undefined_function: what PostgreSQL reports when the outbox schema, one of
// its tables, or its enqueue function does not exist. The statements are
// static and tested, so these codes do not come from a mistyped query.
var missingCodes = map[string]bool{"3F000": true, "42P01": true, "42883": true}

// isPermissionDenied reports whether err is PostgreSQL's
// insufficient_privilege. Relay.Run treats it as fatal: retrying cannot fix
// missing grants, and retrying forever would look like an outage.
func isPermissionDenied(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "42501"
}

// dbError wraps err, the failure of operation op. An error that says the
// schema or a table is missing also wraps ErrNotMigrated, so callers can test
// for it with errors.Is.
func dbError(op string, err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && missingCodes[pgErr.Code] {
		return fmt.Errorf("%w (%s: %w)", ErrNotMigrated, op, err)
	}
	return fmt.Errorf("outboxpg: %s: %w", op, err)
}
