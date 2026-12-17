package outboxpg

import (
	"context"
	"log/slog"
	"time"
)

const (
	breakerMinDelay = time.Second
	breakerMaxDelay = 30 * time.Second
	// outageKeys is how many distinct keys must fail with plain errors, with no
	// success in the same pass, before the relay assumes an outage.
	outageKeys = 3
)

// breaker tells an outage of the destination apart from bad messages, so an
// outage pauses delivery instead of consuming attempts and dead-lettering the
// backlog. It is used only by the leader's pass loop.
type breaker struct {
	open  bool
	delay time.Duration
}

// failureKey is what a failure counts against when the breaker counts failed
// keys: its key, or for an unkeyed message the message itself, so that each
// unkeyed message counts on its own. The NUL prefix cannot occur in a key.
func failureKey(f failure) string {
	if f.r.msg.Key != "" {
		return f.r.msg.Key
	}
	return "\x00" + f.r.msg.ID.String()
}

// updateBreaker reports whether this pass's plain errors belong to an outage.
func (r *Relay) updateBreaker(ctx context.Context, b *breaker, probe bool, out *outcome) bool {
	unavailable := false
	failedKeys := make(map[string]struct{})
	for _, f := range out.failures {
		switch f.class {
		case classUnavailable:
			unavailable = true
		case classTransient:
			failedKeys[failureKey(f)] = struct{}{}
		}
	}
	outage := unavailable || (len(out.acked) == 0 && len(failedKeys) >= outageKeys)

	switch {
	case outage && !b.open:
		b.open, b.delay = true, breakerMinDelay
		r.emit(ctx, Event{Kind: EventBreakerOpened})
		r.log(ctx, slog.LevelWarn, "outboxpg: destination outage detected; pausing delivery")
	case outage || (probe && len(failedKeys) > 0):
		b.delay = min(b.delay*2, breakerMaxDelay)
		outage = true
	case b.open && len(out.acked) > 0:
		b.open, b.delay = false, 0
		r.emit(ctx, Event{Kind: EventBreakerClosed})
		r.log(ctx, slog.LevelInfo, "outboxpg: destination recovered; resuming delivery")
	}
	return outage
}
