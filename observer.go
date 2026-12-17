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
	Kind      EventKind
	MessageID uuid.UUID
	Key       string
	Type      string
	Attempt   int
	Count     int
	Term      int64
	Duration  time.Duration
	Err       error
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
