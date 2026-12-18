package outboxpg

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// schemaVersion is the schema this build reads and writes.
const schemaVersion = 2

// migrationV1 creates every object. __S__ is replaced by the quoted schema.
//
// Design notes (docs/DESIGN.md §3):
//   - One sequence with CACHE 1: cached values interleave across sessions.
//   - messages has only its primary key, so retry updates are HOT-eligible.
//   - Delivered rows are deleted, never marked.
//   - A dead keyed message gets a row in holds, written in the same statement,
//     and the relay skips the whole key while it exists.
//   - A keyed message waiting for a retry gets a row in delays, also written in
//     the same statement, so the key's backlog does not fill the read window
//     while it waits. Expired rows are removed by the relay.
//   - leader is UNLOGGED: a crash or failover empties it and forces an election.
//   - enqueue() takes the per-key locks in the order given and inserts in input
//     order, in one round trip for both pgx and database/sql.
//   - enqueue() pins search_path to pg_catalog, pg_temp, so a caller's
//     search_path cannot shadow the functions, casts and operators it uses.
const migrationV1 = `
CREATE SEQUENCE __S__.seq AS bigint CACHE 1;

CREATE TABLE __S__.messages (
  seq          bigint      PRIMARY KEY DEFAULT nextval('__S__.seq'),
  message_id   uuid        NOT NULL,
  key          text        NOT NULL DEFAULT '' CHECK (octet_length(key) <= 255),
  type         text        NOT NULL CHECK (octet_length(type) BETWEEN 1 AND 128),
  headers      jsonb       NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(headers) = 'object'),
  payload      bytea       NOT NULL CHECK (octet_length(payload) BETWEEN 1 AND 16777216),
  enqueued_at  timestamptz NOT NULL DEFAULT now(),
  available_at timestamptz NOT NULL DEFAULT now(),
  attempts     integer     NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 1000000),
  last_error   text        NOT NULL DEFAULT '' CHECK (octet_length(last_error) <= 2048),
  dead_at      timestamptz,
  CHECK (dead_at IS NULL OR attempts > 0)
) WITH (fillfactor = 90,
        autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
        autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 1000);

CREATE TABLE __S__.holds (
  key      text        PRIMARY KEY CHECK (key <> ''),
  head_seq bigint      NOT NULL,
  held_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE __S__.delays (
  key   text        PRIMARY KEY CHECK (key <> ''),
  until timestamptz NOT NULL
);

CREATE UNLOGGED TABLE __S__.leader (
  name       text        PRIMARY KEY,
  holder     text        NOT NULL,
  term       bigint      NOT NULL,
  expires_at timestamptz NOT NULL
);

CREATE FUNCTION __S__.enqueue(
  lock_class int4, lock_keys int4[],
  ids text[], keys text[], types text[], headers text[], payloads bytea[])
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  h int4;
BEGIN
  FOREACH h IN ARRAY lock_keys LOOP
    PERFORM pg_catalog.pg_advisory_xact_lock(lock_class, h);
  END LOOP;
  INSERT INTO __S__.messages (message_id, key, type, headers, payload)
  SELECT u.id::uuid, u.key, u.type, u.headers::jsonb, u.payload
  FROM unnest(ids, keys, types, headers, payloads)
       WITH ORDINALITY AS u(id, key, type, headers, payload, ord)
  ORDER BY u.ord;
END
$fn$;
`

// migrationV2 makes the schema own the producer's invariant I1
// (docs/DESIGN.md §3):
//   - enqueue() takes its key locks in the class recorded here, __LOCKCLASS__,
//     the LockClass of the Outbox that ran the migration. Its lock_class
//     argument stays in the signature, so builds of schema version 1 still
//     call it, and is ignored: producers configured with different classes
//     can no longer miss each other's locks.
//   - enqueue() runs as SECURITY DEFINER, as the schema owner, so a producer
//     needs no privilege on the tables. INSERT on messages is revoked from
//     every role but the owner, so enqueue() is the only way in, and its
//     locks cannot be skipped. EXECUTE is revoked from PUBLIC: PostgreSQL
//     grants it by default, and a definer function must not be callable by
//     every role. Its search_path is pinned, as the documentation of SECURITY
//     DEFINER requires, and it builds no dynamic SQL.
//   - schema_version records min_reader (docs/DESIGN.md §9.1). Builds of
//     schema version 1 run correctly on version 2: they call enqueue() the
//     same way and read the same tables, so min_reader stays 1.
const migrationV2 = `
ALTER TABLE __S__.schema_version
  ADD COLUMN min_reader integer NOT NULL DEFAULT 1 CHECK (min_reader >= 1);

CREATE OR REPLACE FUNCTION __S__.enqueue(
  lock_class int4, lock_keys int4[],
  ids text[], keys text[], types text[], headers text[], payloads bytea[])
RETURNS void LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
  h int4;
BEGIN
  FOREACH h IN ARRAY lock_keys LOOP
    PERFORM pg_catalog.pg_advisory_xact_lock((__LOCKCLASS__)::int4, h);
  END LOOP;
  INSERT INTO __S__.messages (message_id, key, type, headers, payload)
  SELECT u.id::uuid, u.key, u.type, u.headers::jsonb, u.payload
  FROM unnest(ids, keys, types, headers, payloads)
       WITH ORDINALITY AS u(id, key, type, headers, payload, ord)
  ORDER BY u.ord;
END
$fn$;

REVOKE EXECUTE ON FUNCTION __S__.enqueue(int4, int4[], text[], text[], text[], text[], bytea[]) FROM PUBLIC;

DO $do$
DECLARE
  role_name text;
BEGIN
  FOR role_name IN
    SELECT CASE a.grantee WHEN 0 THEN 'PUBLIC'
                          ELSE pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(a.grantee)) END
      FROM pg_catalog.pg_class c, pg_catalog.aclexplode(c.relacl) a
     WHERE c.oid = '__S__.messages'::pg_catalog.regclass
       AND a.privilege_type = 'INSERT' AND a.grantee <> c.relowner
  LOOP
    EXECUTE 'REVOKE INSERT ON __S__.messages FROM ' || role_name;
  END LOOP;
END
$do$;

INSERT INTO __S__.schema_version (version, min_reader) VALUES (2, 1);
`

// migration is one schema version. sql creates it from the previous version
// and records its row in schema_version; __S__ stands for the quoted schema.
// minReader is the lowest build schema version that still runs correctly on
// a database at this version (docs/DESIGN.md §9.1). The text of a released
// migration never changes.
type migration struct {
	version   int
	minReader int
	sql       string
}

// migrations lists every schema version in order. The last one is
// schemaVersion.
var migrations = []migration{
	{version: 1, minReader: 1, sql: migrationV1 + "INSERT INTO __S__.schema_version (version) VALUES (1);\n"},
	{version: 2, minReader: 1, sql: migrationV2},
}

// sqlBootstrap creates the schema and the version table, which every
// migration relies on. It is safe to run on a database at any version.
const sqlBootstrap = `CREATE SCHEMA IF NOT EXISTS __S__;
CREATE TABLE IF NOT EXISTS __S__.schema_version (
  version    integer PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);
`

// SchemaSQL returns the DDL that installs the latest schema version, for
// teams that apply migrations with their own tool (goose, atlas,
// golang-migrate). Run it once, inside one transaction, on a database without
// the outbox. It ends with an ANALYZE of the new tables, which the relay's
// read needs (see Migrate). To upgrade an existing outbox with such a tool,
// apply MigrationSQL for each newer version instead.
func (o *Outbox) SchemaSQL() string {
	var b strings.Builder
	b.WriteString(o.render(sqlBootstrap))
	for _, m := range migrations {
		b.WriteString(o.render(m.sql))
	}
	b.WriteString(o.render(sqlAnalyze))
	return b.String()
}

// MigrationSQL returns the DDL that takes the outbox from version-1 to
// version, and records version, for migration tools. MigrationSQL(1) creates
// the schema. Apply each version once, in order, inside one transaction.
// Migrate does the same steps itself.
func (o *Outbox) MigrationSQL(version int) (string, error) {
	for _, m := range migrations {
		if m.version != version {
			continue
		}
		if version == 1 {
			return o.render(sqlBootstrap + m.sql), nil
		}
		return o.render(m.sql), nil
	}
	return "", fmt.Errorf("%w: this build has no migration %d (it knows 1 to %d)", ErrSchemaVersion, version, schemaVersion)
}

// render puts the quoted schema in place of every __S__ in sql, and the lock
// class, as a decimal literal, in place of every __LOCKCLASS__.
func (o *Outbox) render(sql string) string {
	sql = strings.ReplaceAll(sql, "__LOCKCLASS__", strconv.Itoa(int(o.lockClass)))
	return strings.ReplaceAll(sql, "__S__", o.qschema)
}

// migrateLockClass is the advisory lock class of Migrate, "obpm" in ASCII.
// Migrate locks (migrateLockClass, hash of the schema name), so callers for
// one schema exclude each other whatever their Config.LockClass, and never
// wait for a producer's key lock.
const migrateLockClass int32 = 0x6f62706d

// migrateLockTimeout bounds each wait of a migration for a table lock. A
// statement that alters a table in use waits for every transaction on it, and
// while it waits, every new statement on that table queues behind it; a short
// timeout with retries keeps a migration from stalling producers.
const migrateLockTimeout = "2s"

// migrateAttempts bounds the attempts of Migrate.
const migrateAttempts = 10

// Migrate creates or upgrades the schema to the latest version this build
// knows. It is explicit and idempotent, and concurrent callers for one schema
// are serialised by an advisory lock, so it is safe to run from several
// replicas at once. It never runs implicitly. All pending versions are applied
// in one transaction. When a table lock is not granted within a short timeout,
// or another caller created the same objects first, it retries in a new
// transaction. On a database at a newer version that this build can still run
// on (docs/DESIGN.md §9.1), it changes no schema object; on one it cannot run
// on, it returns ErrSchemaVersion. In both upgrade and no-op runs it analyzes
// the relay's tables if one of them was never analyzed, as after a restore.
func (o *Outbox) Migrate(ctx context.Context, db DB) error {
	return o.migrateWith(ctx, db, migrations)
}

// migrateWith is Migrate with an explicit migration list, for tests.
func (o *Outbox) migrateWith(ctx context.Context, db DB, ms []migration) error {
	var err error
	for attempt := 1; attempt <= migrateAttempts; attempt++ {
		err = o.migrate(ctx, db, ms)
		switch {
		case err == nil:
			return nil
		case isDuplicate(err):
			continue
		case isLockWait(err):
			if !sleep(ctx, time.Duration(min(attempt, 5))*500*time.Millisecond) {
				return err
			}
		default:
			return err
		}
	}
	return err
}

// duplicateCodes are the SQLSTATEs unique_violation, duplicate_schema,
// duplicate_table, duplicate_object and duplicate_function.
var duplicateCodes = map[string]bool{"23505": true, "42P06": true, "42P07": true, "42710": true, "42723": true}

// isDuplicate reports whether err says an object already exists. Migrate
// retries such errors. The advisory lock serialises callers, but a caller
// that waited on it can still check IF NOT EXISTS against a catalog snapshot
// from before the winner committed. A new transaction sees the winner's work.
func isDuplicate(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && duplicateCodes[pgErr.Code]
}

// isLockWait reports whether err is a lock wait that Migrate gave up on
// (lock_not_available, from lock_timeout) or a deadlock with another session
// (deadlock_detected). Both are worth another attempt.
func isLockWait(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (pgErr.Code == "55P03" || pgErr.Code == "40P01")
}

// migrate runs one attempt of Migrate in one transaction.
func (o *Outbox) migrate(ctx context.Context, db DB, ms []migration) error {
	tx, err := beginner(db).Begin(ctx)
	if err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if _, err = tx.Exec(ctx, "SELECT pg_catalog.pg_advisory_xact_lock($1::int4, $2::int4)", migrateLockClass, lockHash(o.schema)); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	// SET LOCAL outlives a released savepoint, so when db is the caller's
	// transaction, the previous lock_timeout is put back before commit.
	var prevLockTimeout string
	if err = tx.QueryRow(ctx, "SELECT pg_catalog.current_setting('lock_timeout')").Scan(&prevLockTimeout); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	if _, err = tx.Exec(ctx, "SET LOCAL lock_timeout = '"+migrateLockTimeout+"'"); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	if _, err = tx.Exec(ctx, o.render(sqlBootstrap)); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	known := ms[len(ms)-1].version
	st, err := o.readSchemaState(ctx, tx)
	if err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	if st.version >= known {
		if cerr := compatible(st, known); cerr != nil {
			return cerr
		}
	}
	for _, m := range ms {
		if m.version <= st.version {
			continue
		}
		if _, err = tx.Exec(ctx, o.render(m.sql)); err != nil {
			return fmt.Errorf("outboxpg: migrate to v%d: %w", m.version, err)
		}
	}
	if err = o.analyzeIfNeverAnalyzed(ctx, tx); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	if _, err = tx.Exec(ctx, "SELECT pg_catalog.set_config('lock_timeout', $1, true)", prevLockTimeout); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("outboxpg: migrate commit: %w", err)
	}
	return nil
}

// sqlNeverAnalyzed counts the relay's tables that were never analyzed or
// vacuumed: PostgreSQL records reltuples = -1 for them.
const sqlNeverAnalyzed = `SELECT count(*) FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = $1 AND c.relkind = 'r' AND c.reltuples < 0
   AND c.relname IN ('messages', 'holds', 'delays')`

// sqlAnalyze gives the planner statistics for the relay's tables.
const sqlAnalyze = "ANALYZE __S__.messages, __S__.holds, __S__.delays;\n"

// analyzeIfNeverAnalyzed analyzes the relay's tables when one of them was
// never analyzed, as after a fresh install or a restore. holds and delays
// change only when publishes fail, so autovacuum may never analyze them, and
// without statistics the planner assumes they hold rows. It then estimates
// that the read's anti-joins exclude almost every message and sorts the
// whole backlog instead of walking the seq index to the window: about 100 ms
// instead of about 1 ms per pass with 200,000 rows waiting (docs/DESIGN.md §8).
func (o *Outbox) analyzeIfNeverAnalyzed(ctx context.Context, tx pgx.Tx) error {
	var n int
	if err := tx.QueryRow(ctx, sqlNeverAnalyzed, o.schema).Scan(&n); err != nil || n == 0 {
		return err
	}
	_, err := tx.Exec(ctx, o.render(sqlAnalyze))
	return err
}

// schemaState is the newest row of schema_version. version is 0 when the
// table is empty.
type schemaState struct {
	version   int
	minReader int
}

// sqlSchemaState reads the newest version and its min_reader. Version 1 has
// no min_reader column, so the row is read through to_jsonb, and a missing
// column counts as the version itself.
const sqlSchemaState = `SELECT s.version, coalesce((to_jsonb(s) ->> 'min_reader')::int, s.version)
  FROM __S__.schema_version s ORDER BY s.version DESC LIMIT 1`

// readSchemaState reads the schema state. A missing schema or version table
// is ErrNotMigrated.
func (o *Outbox) readSchemaState(ctx context.Context, db DB) (schemaState, error) {
	var st schemaState
	err := db.QueryRow(ctx, o.render(sqlSchemaState)).Scan(&st.version, &st.minReader)
	if errors.Is(err, pgx.ErrNoRows) {
		return schemaState{}, nil
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && (pgErr.Code == "42P01" || pgErr.Code == "3F000") {
		return schemaState{}, ErrNotMigrated
	}
	return st, err
}

// compatible decides whether a build that knows version known can run on a
// database in state st (docs/DESIGN.md §9.1).
func compatible(st schemaState, known int) error {
	switch {
	case st.version == 0:
		return ErrNotMigrated
	case st.version < known:
		return fmt.Errorf("%w: database has version %d, this build needs %d: run Migrate", ErrNotMigrated, st.version, known)
	case st.version == known, st.minReader <= known:
		return nil
	default:
		return fmt.Errorf("%w: database has version %d, which needs a build of version %d or newer; this build knows %d",
			ErrSchemaVersion, st.version, st.minReader, known)
	}
}

// checkSchema verifies that this build can run on the database: it is
// migrated at least to schemaVersion, and a newer version still accepts this
// build. The relay and the operator functions call it.
func (o *Outbox) checkSchema(ctx context.Context, db DB) error {
	st, err := o.readSchemaState(ctx, db)
	if err != nil {
		return err
	}
	return compatible(st, schemaVersion)
}

// DB is the subset of *pgxpool.Pool, *pgx.Conn and pgx.Tx that operator and
// migration functions need.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// txBeginner is the part of a DB that Migrate needs to run in its own
// transaction.
type txBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// beginner adapts a DB that can begin transactions. *pgxpool.Pool, *pgx.Conn
// and pgx.Tx (as a savepoint) all can.
func beginner(db DB) txBeginner {
	if b, ok := db.(txBeginner); ok {
		return b
	}
	return noBegin{}
}

// noBegin is the txBeginner of a DB that cannot begin transactions. Its Begin
// returns an error that says which types Migrate accepts.
type noBegin struct{}

func (noBegin) Begin(context.Context) (pgx.Tx, error) {
	return nil, fmt.Errorf("%w: Migrate needs a *pgxpool.Pool, *pgx.Conn or pgx.Tx", ErrInvalidConfig)
}

// GrantSQL returns the statements that give two existing roles the least
// privileges they need on the latest schema version: producer may call
// Enqueue and nothing else, and relay may run a Relay and the operator
// functions (ListDead, Requeue, Discard, ForceResign, Stats). Neither role
// needs to own the schema or to be a superuser. Run it as the schema owner
// after every Migrate that changes the version; it is idempotent. Role names
// are quoted, so pass them exactly as they are named in the database.
//
// The producer needs no privilege on the tables: enqueue() runs as the
// schema owner. The owner must not be a superuser, and no other role may hold
// INSERT on messages, table-level or on some columns; Migrate checks neither
// (SECURITY.md).
func (o *Outbox) GrantSQL(producer, relay string) string {
	p := pgx.Identifier{producer}.Sanitize()
	r := pgx.Identifier{relay}.Sanitize()
	// Render each statement before appending the quoted role names, so a role
	// name that contains a placeholder such as __S__ stays a quoted identifier.
	grant := func(sql string, roles ...string) string {
		return o.render(sql) + " TO " + strings.Join(roles, ", ") + ";\n"
	}
	return grant("GRANT USAGE ON SCHEMA __S__", p, r) +
		grant("GRANT EXECUTE ON FUNCTION __S__.enqueue(int4, int4[], text[], text[], text[], text[], bytea[])", p) +
		grant("GRANT SELECT, UPDATE, DELETE ON __S__.messages", r) +
		grant("GRANT SELECT, INSERT, DELETE ON __S__.holds, __S__.delays", r) +
		grant("GRANT SELECT, INSERT, UPDATE ON __S__.leader", r) +
		grant("GRANT SELECT ON __S__.schema_version", r)
}
