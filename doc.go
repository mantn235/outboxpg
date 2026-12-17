// Package outboxpg is a transactional outbox for PostgreSQL with per-key
// commit-order delivery.
//
// A service appends messages with [Outbox.Enqueue] inside the same transaction
// that changes its own tables. A [Relay], embedded in the service, forwards
// committed messages to a broker through a [Publisher] and deletes them once
// the broker has acknowledged them.
//
// # Guarantees
//
//   - Atomic append: a message exists if and only if the caller's transaction
//     commits.
//   - At-least-once: every committed message is published at least once,
//     unless an operator discards it. Consumers must deduplicate by
//     [Message.ID].
//   - Per-key commit order: for messages with the same non-empty [Message.Key],
//     the first publication of each message follows the order in which the
//     producing transactions committed. Later duplicates of an earlier message
//     can still arrive after newer messages. Messages with an empty key, or
//     with different keys, have no relative order.
//   - No silent loss: a message leaves the outbox only after the publisher
//     acknowledges it, or through [Outbox.Discard].
//
// Use the aggregate identifier (an order id, an account id) as the key. The
// producer serialises transactions that enqueue for the same key until they
// commit, which costs nothing when those transactions already lock the
// aggregate's row.
//
// # Failure handling
//
// A [Publisher] classifies errors with [Permanent], [RetryAfter] and
// [Unavailable]. Any other error is retried with backoff and counts as an
// attempt. A message that fails permanently, or exhausts its attempts, becomes
// dead and blocks its key until an operator calls [Outbox.Requeue] or
// [Outbox.Discard]. Other keys keep flowing. A broker outage opens a circuit
// breaker instead of consuming attempts.
//
// The design and its evidence are in docs/DESIGN.md in the repository.
package outboxpg
