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

// withGuard puts guard, with the given holder and term parameters, in place
// of __GUARD__ in sql. It must run before rendering, because guard itself
// contains the schema placeholder.
func withGuard(sql, holder, term string) string {
	g := strings.ReplaceAll(guard, "$H", holder)
	g = strings.ReplaceAll(g, "$T", term)
	return strings.ReplaceAll(sql, "__GUARD__", g)
}

// sqlEnqueue calls the enqueue function that Migrate creates; see migrationV1.
const sqlEnqueue = `SELECT __S__.enqueue($1, $2, $3, $4, $5, $6, $7)`

// sqlLeaseSchemaState is appended to the RETURNING lists of sqlAcquire and
// sqlRenew: the newest schema version and its min_reader, read as
// sqlSchemaState does, so the leader re-checks the schema at no extra round
// trip (docs/DESIGN.md §9.1).
const sqlLeaseSchemaState = `(SELECT s.version FROM __S__.schema_version s ORDER BY s.version DESC LIMIT 1),
          (SELECT coalesce((to_jsonb(s) ->> 'min_reader')::int, s.version)
             FROM __S__.schema_version s ORDER BY s.version DESC LIMIT 1)`

// sqlAcquire takes the lease only when it is free or expired, and gives a new
// holder a higher term. $1 is the holder, $2 the TTL in microseconds. It
// returns the term and the schema state.
const sqlAcquire = `INSERT INTO __S__.leader AS l (name, holder, term, expires_at)
VALUES ('relay', $1, 1, now() + $2::bigint * interval '1 microsecond')
ON CONFLICT (name) DO UPDATE
   SET holder = EXCLUDED.holder, term = l.term + 1, expires_at = EXCLUDED.expires_at
 WHERE l.expires_at <= now()
RETURNING term, ` + sqlLeaseSchemaState

// sqlRenew extends the lease of holder $1 with term $2 by TTL $3 (in
// microseconds). GREATEST keeps a late duplicate from moving expiry back. It
// returns the schema state, and no row when the lease is lost.
const sqlRenew = `UPDATE __S__.leader
   SET expires_at = GREATEST(expires_at, now() + $3::bigint * interval '1 microsecond')
 WHERE name = 'relay' AND holder = $1 AND term = $2 AND expires_at > now()
RETURNING ` + sqlLeaseSchemaState

// sqlRelease ends the lease of holder $1 with term $2 at once, so a standby
// takes over at its next attempt.
const sqlRelease = `UPDATE __S__.leader SET expires_at = LEAST(expires_at, now())
 WHERE name = 'relay' AND holder = $1 AND term = $2`

// sqlForceResign bumps the term instead of expiring the lease. The leader's
// next renewal and every guarded write fail at once, while a successor still
// waits for the lease to run out. Expiring it at once would let a successor
// publish before the old leader noticed, and break per-key order.
const sqlForceResign = `UPDATE __S__.leader SET term = term + 1 WHERE name = 'relay'`

// sqlRead is one relay pass's read: one statement, so one snapshot
// (invariant I2). Held and delayed keys are excluded whole, so their backlog
// takes no room in the window. Any other keyed row that is not yet due is
// returned, so it still blocks its key (invariant I3); unkeyed rows block
// nothing, so those that are not due are filtered. $1 bounds the rows and $2
// the payload bytes; the byte bound cuts a seq prefix and keeps the first row.
const sqlRead = `SELECT seq, message_id::text, key, type, headers::text, payload, attempts, enqueued_at, due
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
ORDER BY seq`

// sqlDeleteAcked deletes the published rows $1 and the expired delays. Both
// are always correct to delete, so it carries no lease guard.
const sqlDeleteAcked = `WITH x AS (DELETE FROM __S__.delays WHERE until <= now())
DELETE FROM __S__.messages WHERE seq = ANY($1::bigint[])`

// sqlRetry counts an attempt for row $1, makes it due after $2 microseconds
// with last error $3, and delays its key in the same statement. It runs only
// for holder $4 with term $5.
const sqlRetry = `WITH u AS (
  UPDATE __S__.messages
     SET attempts = attempts + 1,
         available_at = now() + $2::bigint * interval '1 microsecond',
         last_error = $3
   WHERE seq = $1 AND dead_at IS NULL AND __GUARD__
  RETURNING key, available_at)
INSERT INTO __S__.delays (key, until)
SELECT key, available_at FROM u WHERE key <> ''
ON CONFLICT (key) DO UPDATE SET until = EXCLUDED.until`

// sqlDelay is sqlRetry without counting an attempt, for RetryAfter.
const sqlDelay = `WITH u AS (
  UPDATE __S__.messages
     SET available_at = now() + $2::bigint * interval '1 microsecond',
         last_error = $3
   WHERE seq = $1 AND dead_at IS NULL AND __GUARD__
  RETURNING key, available_at)
INSERT INTO __S__.delays (key, until)
SELECT key, available_at FROM u WHERE key <> ''
ON CONFLICT (key) DO UPDATE SET until = EXCLUDED.until`

// sqlDead marks row $1 dead with last error $2 and holds its key in the same
// statement, so a dead keyed row never exists without its hold. It runs only
// for holder $3 with term $4, and only while the row exists: a paused
// ex-leader cannot hold a key whose head the new leader already delivered.
const sqlDead = `WITH d AS (
  UPDATE __S__.messages
     SET attempts = attempts + 1, dead_at = now(), last_error = $2
   WHERE seq = $1 AND dead_at IS NULL AND __GUARD__
  RETURNING key, seq)
INSERT INTO __S__.holds (key, head_seq)
SELECT key, seq FROM d WHERE key <> ''
ON CONFLICT (key) DO NOTHING`

// sqlListDead lists up to $1 dead messages, oldest first.
const sqlListDead = `SELECT seq, message_id::text, key, type, attempts, last_error, enqueued_at, dead_at
  FROM __S__.messages WHERE dead_at IS NOT NULL ORDER BY dead_at, seq LIMIT $1`

// sqlFollowers counts, per key in $1, the messages behind its dead head.
const sqlFollowers = `SELECT key, count(*) - 1 FROM __S__.messages WHERE key = ANY($1::text[]) GROUP BY key`

// sqlRequeueKeyed releases the hold of key $1 and resets its dead head, which
// must be message $2, in one statement. It returns the rows changed.
const sqlRequeueKeyed = `WITH h AS (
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
SELECT count(*) FROM u`

// sqlRequeueUnkeyed resets the dead unkeyed message $1.
const sqlRequeueUnkeyed = `UPDATE __S__.messages
   SET dead_at = NULL, attempts = 0, available_at = now(), last_error = ''
 WHERE key = '' AND message_id = $1::uuid AND dead_at IS NOT NULL`

// sqlDiscardKeyed deletes the dead head $2 of key $1 and releases the hold
// in one statement. It returns the rows deleted.
const sqlDiscardKeyed = `WITH d AS (
  DELETE FROM __S__.messages
   WHERE key = $1 AND message_id = $2::uuid AND dead_at IS NOT NULL
     AND seq = (SELECT head_seq FROM __S__.holds WHERE key = $1)
  RETURNING seq),
h AS (DELETE FROM __S__.holds WHERE key = $1 AND head_seq IN (SELECT seq FROM d))
SELECT count(*) FROM d`

// sqlDiscardUnkeyed deletes the dead unkeyed message $1.
const sqlDiscardUnkeyed = `DELETE FROM __S__.messages
 WHERE key = '' AND message_id = $1::uuid AND dead_at IS NOT NULL`

// sqlStats reads every number of Stats in one round trip.
const sqlStats = `SELECT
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
  (SELECT coalesce(extract(epoch FROM now() - min(t))::float8, 0) FROM (
     SELECT xact_start FROM pg_catalog.pg_stat_activity
      WHERE backend_xmin IS NOT NULL AND pid <> pg_catalog.pg_backend_pid()
     UNION ALL
     SELECT prepared FROM pg_catalog.pg_prepared_xacts) AS x(t)),
  (SELECT coalesce(max(age(xmin)), 0)::int8 FROM pg_catalog.pg_replication_slots
    WHERE xmin IS NOT NULL)`

// buildQueries renders every statement for one schema.
func buildQueries(render func(string) string) queries {
	return queries{
		enqueue:        render(sqlEnqueue),
		acquire:        render(sqlAcquire),
		renew:          render(sqlRenew),
		release:        render(sqlRelease),
		forceResign:    render(sqlForceResign),
		read:           render(sqlRead),
		deleteAcked:    render(sqlDeleteAcked),
		retry:          render(withGuard(sqlRetry, "$4", "$5")),
		delay:          render(withGuard(sqlDelay, "$4", "$5")),
		dead:           render(withGuard(sqlDead, "$3", "$4")),
		listDead:       render(sqlListDead),
		followers:      render(sqlFollowers),
		requeueKeyed:   render(sqlRequeueKeyed),
		requeueUnkeyed: render(sqlRequeueUnkeyed),
		discardKeyed:   render(sqlDiscardKeyed),
		discardUnkeyed: render(sqlDiscardUnkeyed),
		stats:          render(sqlStats),
	}
}

// sqlCheckPrivileges lists what CheckPrivileges reports, one text per
// finding, for the schema in $1. It reads only catalogs that every role can
// read.
const sqlCheckPrivileges = `
WITH m AS (
  SELECT c.oid, c.relowner, c.relacl
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = $1 AND c.relname = 'messages'
), f AS (
  SELECT p.proowner, p.proacl
    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
   WHERE n.nspname = $1 AND p.proname = 'enqueue'
), grants AS (
  SELECT x.grantee, false AS columns FROM m, aclexplode(m.relacl) x
   WHERE x.privilege_type = 'INSERT' AND x.grantee <> m.relowner
  UNION
  SELECT x.grantee, true FROM m JOIN pg_attribute a ON a.attrelid = m.oid AND a.attacl IS NOT NULL, aclexplode(a.attacl) x
   WHERE x.privilege_type = 'INSERT' AND x.grantee <> m.relowner
)
SELECT finding FROM (
  SELECT 1 AS o, format('enqueue() runs as %I, a superuser: as SECURITY DEFINER it gives every caller superuser rights', r.rolname) AS finding
    FROM f JOIN pg_roles r ON r.oid = f.proowner WHERE r.rolsuper
  UNION ALL
  SELECT 2, format('%s holds INSERT on %s of messages, so it can insert without the per-key lock',
                   CASE g.grantee WHEN 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(g.grantee)) END,
                   CASE WHEN g.columns THEN 'columns' ELSE 'the table' END)
    FROM grants g
  UNION ALL
  SELECT 3, format('role %I is a member of the owner %I, so it can insert without the per-key lock', r.rolname, pg_get_userbyid(m.relowner))
    FROM m, pg_roles r
   WHERE r.oid <> m.relowner AND NOT r.rolsuper AND pg_has_role(r.oid, m.relowner, 'USAGE')
  UNION ALL
  SELECT 4, 'PUBLIC may execute enqueue()'
    FROM f WHERE f.proacl IS NULL
       OR EXISTS (SELECT 1 FROM aclexplode(f.proacl) x WHERE x.grantee = 0 AND x.privilege_type = 'EXECUTE')
) s ORDER BY o, finding`
