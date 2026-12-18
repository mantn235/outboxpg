package outboxpg

import (
	"context"
	"time"
	"uuid"
)

// EventKind names what happened.
type EventKind uint8

// Event kinds. New kinds may be added in minor releases; observers must ignore
// kinds they do not know.
const (
	EventPublished      EventKind = iota + 1 // one message acknowledged
	EventFailed                              // one publish attempt failed; Err set
	EventDead                                // a message became dead; its key is held
	EventPass                                // one relay pass finished; Count = rows read
	EventLeaderAcquired                      // this relay became leader; Term set
	EventLeaderLost                          // this relay stopped being leader
	EventBreakerOpened                       // destination outage detected
	EventBreakerClosed                       // destination recovered
	EventError                               // the relay hit a database error and will retry; Err set
)

// String returns a stable, lowercase name, suitable as a metric label.
func (k EventKind) String() string {
	switch k {
	case EventPublished:
		return "published"
	case EventFailed:
		return "failed"
	case EventDead:
		return "dead"
	case EventPass:
		return "pass"
	case EventLeaderAcquired:
		return "leader_acquired"
	case EventLeaderLost:
		return "leader_lost"
	case EventBreakerOpened:
		return "breaker_opened"
	case EventBreakerClosed:
		return "breaker_closed"
	case EventError:
		return "error"
	}
	return "unknown"
}

// Event describes one observation. It never carries payloads or headers.
type Event struct {
	Kind EventKind
	// MessageID, Key, Type and Attempt describe the message of
	// EventPublished, EventFailed and EventDead.
	MessageID uuid.UUID
	Key       string
	Type      string
	Attempt   int
	// Count is the number of rows an EventPass read.
	Count int
	// Term is the lease term of EventPass, EventLeaderAcquired and
	// EventLeaderLost.
	Term int64
	// Duration is how long the publish of an EventPublished or EventFailed,
	// or the whole pass of an EventPass, took. For EventFailed it includes
	// the wait for PublishTimeout when the publisher timed out.
	Duration time.Duration
	// Class is how the relay treated the failure of an EventFailed, and for
	// EventDead the class of the failure that made the message dead:
	// FailurePermanent, or FailureTransient when MaxAttempts ran out. A
	// FailureTransient that came with an outage, when the same pass opened
	// the breaker or found it open, counted no attempt.
	Class FailureClass
	// Err is the error of EventFailed, EventDead and EventError. It is the
	// publisher's error as returned, not the redacted text of ErrorText.
	Err error
}

// Observer receives relay events, for metrics or tracing. Observe is called
// synchronously from relay goroutines, so it must be fast and safe for
// concurrent use. A panic in Observe is recovered and ignored.
type Observer interface {
	Observe(ctx context.Context, e Event)
}

// ObserverFunc adapts a function to Observer.
type ObserverFunc func(ctx context.Context, e Event)

// Observe calls f.
func (f ObserverFunc) Observe(ctx context.Context, e Event) { f(ctx, e) }
