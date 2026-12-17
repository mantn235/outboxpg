package outboxpg

import "strings"

// queries holds every statement, rendered once for the configured schema.
type queries struct {
	enqueue string

	acquire     string
	renew       string
	release     string
	forceResign string

	read        string
	deleteAcked string
	retry       string
	delay       string
	dead        string

	listDead       string
	followers      string
	requeueKeyed   string
	requeueUnkeyed string
	discardKeyed   string
	discardUnkeyed string
	stats          string
}

// guard is true only while holder $H with term $T still owns an unexpired
// lease. Every relay write on the failure path carries it, so a paused
// ex-leader cannot change state after a new leader took over.
const guard = `EXISTS (SELECT 1 FROM __S__.leader l
   WHERE l.name = 'relay' AND l.holder = $H AND l.term = $T AND l.expires_at > now())`

func withGuard(sql, holder, term string) string {
	g := guard
	g = strings.ReplaceAll(g, "$H", holder)
	g = strings.ReplaceAll(g, "$T", term)
	return strings.ReplaceAll(sql, "__GUARD__", g)
}

func buildQueries(render func(string) string) queries {
	r := func(s string) string { return render(s) }
	return queries{
		enqueue: r(`SELECT __S__.enqueue($1, $2, $3, $4, $5, $6, $7)`),

		// Take the lease only when it is free or expired. A new holder always
		// gets a higher term. $2 is the TTL in microseconds.
		acquire: r(`INSERT INTO __S__.leader AS l (name, holder, term, expires_at)
VALUES ('relay', $1, 1, now() + $2::bigint * interval '1 microsecond')
ON CONFLICT (name) DO UPDATE
   SET holder = EXCLUDED.holder, term = l.term + 1, expires_at = EXCLUDED.expires_at
 WHERE l.expires_at <= now()
RETURNING term`),
		// Renewal never moves expiry backwards, even if a late duplicate arrives.
		renew: r(`UPDATE __S__.leader
   SET expires_at = GREATEST(expires_at, now() + $3::bigint * interval '1 microsecond')
 WHERE name = 'relay' AND holder = $1 AND term = $2 AND expires_at > now()`),
		release: r(`UPDATE __S__.leader SET expires_at = LEAST(expires_at, now())
 WHERE name = 'relay' AND holder = $1 AND term = $2`),
		// Bump the term instead of expiring the lease: the leader's next renewal
		// and every guarded write fail at once, while a successor still waits
		// for the lease to run out. Expiring it now would let a successor
		// publish before the old leader has noticed, and break per-key order.
		forceResign: r(`UPDATE __S__.leader SET term = term + 1 WHERE name = 'relay'`),

		// One statement, so one snapshot (invariant I2). Held and delayed keys
		// are excluded whole, so their backlog takes no room in the window. Any
		// other keyed row that is not yet due is returned, not filtered, so it
		// still blocks its key (I3); unkeyed rows block nothing and are filtered.
		// The byte budget cuts a seq prefix and always keeps the first row.
		read: r(`SELECT seq, message_id::text, key, type, headers::text, payload, attempts, enqueued_at, due
FROM (
  SELECT m.seq, m.message_id, m.key, m.type, m.headers, m.payload, m.attempts, m.enqueued_at,
         m.available_at <= now() AS due,
         sum(octet_length(m.payload)) OVER (ORDER BY m.seq) - octet_length(m.payload) AS before_bytes
    FROM __S__.messages m
   WHERE m.dead_at IS NULL
     AND (m.key <> '' OR m.available_at <= now())
     AND NOT EXISTS (SELECT 1 FROM __S__.holds h WHERE h.key = m.key)
     AND NOT EXISTS (SELECT 1 FROM __S__.delays d WHERE d.key = m.key AND d.until > now())
   ORDER BY m.seq
   LIMIT $1
) w
WHERE before_bytes < $2
ORDER BY seq`),
		// Deleting a published row, or an expired delay, is always correct, so
		// no guard.
		deleteAcked: r(`WITH x AS (DELETE FROM __S__.delays WHERE until <= now())
DELETE FROM __S__.messages WHERE seq = ANY($1::bigint[])`),
		// Retry and delay gate a keyed row's key in the same statement.
		retry: r(withGuard(`WITH u AS (
  UPDATE __S__.messages
     SET attempts = attempts + 1,
         available_at = now() + $2::bigint * interval '1 microsecond',
         last_error = $3
   WHERE seq = $1 AND dead_at IS NULL AND __GUARD__
  RETURNING key, available_at)
INSERT INTO __S__.delays (key, until)
SELECT key, available_at FROM u WHERE key <> ''
ON CONFLICT (key) DO UPDATE SET until = EXCLUDED.until`, "$4", "$5")),
		delay: r(withGuard(`WITH u AS (
  UPDATE __S__.messages
     SET available_at = now() + $2::bigint * interval '1 microsecond',
         last_error = $3
   WHERE seq = $1 AND dead_at IS NULL AND __GUARD__
  RETURNING key, available_at)
INSERT INTO __S__.delays (key, until)
SELECT key, available_at FROM u WHERE key <> ''
ON CONFLICT (key) DO UPDATE SET until = EXCLUDED.until`, "$4", "$5")),
		// Mark dead and hold the key in one statement, so a dead keyed row never
		// exists without its hold. The row must still exist: a paused ex-leader
		// cannot hold a key whose head the new leader already delivered.
		dead: r(withGuard(`WITH d AS (
  UPDATE __S__.messages
     SET attempts = attempts + 1, dead_at = now(), last_error = $2
   WHERE seq = $1 AND dead_at IS NULL AND __GUARD__
  RETURNING key, seq)
INSERT INTO __S__.holds (key, head_seq)
SELECT key, seq FROM d WHERE key <> ''
ON CONFLICT (key) DO NOTHING`, "$3", "$4")),

		listDead: r(`SELECT seq, message_id::text, key, type, attempts, last_error, enqueued_at, dead_at
  FROM __S__.messages WHERE dead_at IS NOT NULL ORDER BY dead_at, seq LIMIT $1`),
		followers: r(`SELECT key, count(*) - 1 FROM __S__.messages WHERE key = ANY($1::text[]) GROUP BY key`),
		requeueKeyed: r(`WITH h AS (
  DELETE FROM __S__.holds
   WHERE key = $1
     AND head_seq = (SELECT seq FROM __S__.messages
                      WHERE key = $1 AND message_id = $2::uuid AND dead_at IS NOT NULL)
  RETURNING head_seq),
u AS (
  UPDATE __S__.messages m
     SET dead_at = NULL, attempts = 0, available_at = now(), last_error = ''
    FROM h WHERE m.seq = h.head_seq
  RETURNING m.seq)
SELECT count(*) FROM u`),
		requeueUnkeyed: r(`UPDATE __S__.messages
   SET dead_at = NULL, attempts = 0, available_at = now(), last_error = ''
 WHERE key = '' AND message_id = $1::uuid AND dead_at IS NOT NULL`),
		discardKeyed: r(`WITH d AS (
  DELETE FROM __S__.messages
   WHERE key = $1 AND message_id = $2::uuid AND dead_at IS NOT NULL
     AND seq = (SELECT head_seq FROM __S__.holds WHERE key = $1)
  RETURNING seq),
h AS (DELETE FROM __S__.holds WHERE key = $1 AND head_seq IN (SELECT seq FROM d))
SELECT count(*) FROM d`),
		discardUnkeyed: r(`DELETE FROM __S__.messages
 WHERE key = '' AND message_id = $1::uuid AND dead_at IS NOT NULL`),

		stats: r(`SELECT
  (SELECT count(*) FROM __S__.messages WHERE dead_at IS NULL),
  (SELECT count(*) FROM __S__.messages WHERE dead_at IS NOT NULL),
  (SELECT count(*) FROM __S__.holds),
  (SELECT coalesce(extract(epoch FROM now() - min(enqueued_at))::float8, 0)
     FROM __S__.messages m
    WHERE m.dead_at IS NULL AND m.available_at <= now()
      AND NOT EXISTS (SELECT 1 FROM __S__.holds h WHERE h.key = m.key)
      AND NOT EXISTS (SELECT 1 FROM __S__.delays d WHERE d.key = m.key AND d.until > now())),
  (SELECT coalesce(extract(epoch FROM now() - min(held_at))::float8, 0) FROM __S__.holds),
  (SELECT holder FROM __S__.leader WHERE name = 'relay' AND expires_at > now()),
  (SELECT term FROM __S__.leader WHERE name = 'relay'),
  (SELECT coalesce(n_dead_tup, 0) FROM pg_catalog.pg_stat_user_tables
    WHERE relid = '__S__.messages'::regclass),
  (SELECT coalesce(extract(epoch FROM now() - min(xact_start))::float8, 0)
     FROM pg_catalog.pg_stat_activity
    WHERE backend_xmin IS NOT NULL AND pid <> pg_catalog.pg_backend_pid())`),
	}
}
