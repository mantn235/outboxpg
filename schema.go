package outboxpg

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// schemaVersion is the schema this build reads and writes.
const schemaVersion = 1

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

// SchemaSQL returns the DDL for the configured schema, for teams that apply
// migrations with their own tool (goose, atlas, golang-migrate). It creates
// the schema and records version 1. Run it once, inside one transaction.
func (o *Outbox) SchemaSQL() string {
	return "CREATE SCHEMA IF NOT EXISTS " + o.qschema + ";\n" +
		o.render(`CREATE TABLE IF NOT EXISTS __S__.schema_version (
  version    integer PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);`) + "\n" + o.render(migrationV1) +
		o.render("INSERT INTO __S__.schema_version (version) VALUES (1);\n")
}

// render puts the quoted schema in place of every __S__ in sql.
func (o *Outbox) render(sql string) string { return strings.ReplaceAll(sql, "__S__", o.qschema) }

// Migrate creates or upgrades the schema. It is explicit and idempotent, and
// concurrent callers are serialised by an advisory lock, so it is safe to run
// from several replicas at once. It never runs implicitly.
func (o *Outbox) Migrate(ctx context.Context, db DB) error {
	var err error
	for range 5 {
		if err = o.migrate(ctx, db); !isDuplicate(err) {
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

// migrate runs one attempt of Migrate in one transaction.
func (o *Outbox) migrate(ctx context.Context, db DB) error {
	tx, err := beginner(db).Begin(ctx)
	if err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	steps := []string{
		"SELECT pg_catalog.pg_advisory_xact_lock($1::int4, 0)",
		"CREATE SCHEMA IF NOT EXISTS " + o.qschema,
		o.render(`CREATE TABLE IF NOT EXISTS __S__.schema_version (
  version    integer PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now())`),
	}
	for i, s := range steps {
		var args []any
		if i == 0 {
			args = []any{o.lockClass}
		}
		if _, err := tx.Exec(ctx, s, args...); err != nil {
			return fmt.Errorf("outboxpg: migrate: %w", err)
		}
	}
	var current int
	if err := tx.QueryRow(ctx, o.render("SELECT coalesce(max(version), 0) FROM __S__.schema_version")).Scan(&current); err != nil {
		return fmt.Errorf("outboxpg: migrate: %w", err)
	}
	switch {
	case current == schemaVersion:
		return nil
	case current > schemaVersion:
		return fmt.Errorf("%w: database has %d, this build knows %d", ErrSchemaVersion, current, schemaVersion)
	}
	if _, err := tx.Exec(ctx, o.render(migrationV1)); err != nil {
		return fmt.Errorf("outboxpg: migrate to v1: %w", err)
	}
	if _, err := tx.Exec(ctx, o.render("INSERT INTO __S__.schema_version (version) VALUES (1)")); err != nil {
		return fmt.Errorf("outboxpg: migrate to v1: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("outboxpg: migrate commit: %w", err)
	}
	return nil
}

// checkSchema verifies that the database has exactly the version this build
// uses. Unknown versions are fatal for the relay.
func (o *Outbox) checkSchema(ctx context.Context, db DB) error {
	var v *int
	err := db.QueryRow(ctx, o.render("SELECT max(version) FROM __S__.schema_version")).Scan(&v)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "3F000") {
		return ErrNotMigrated
	}
	if err != nil {
		return err
	}
	if v == nil {
		return ErrNotMigrated
	}
	if *v != schemaVersion {
		return fmt.Errorf("%w: database has %d, this build knows %d", ErrSchemaVersion, *v, schemaVersion)
	}
	return nil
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
// privileges they need: producer may call Enqueue, and relay may run a Relay
// and the operator functions (ListDead, Requeue, Discard, ForceResign, Stats).
// Neither role needs to own the schema or to be a superuser. Run it as the
// schema owner after Migrate. Role names are quoted, so pass them exactly as
// they are named in the database.
func (o *Outbox) GrantSQL(producer, relay string) string {
	p := pgx.Identifier{producer}.Sanitize()
	r := pgx.Identifier{relay}.Sanitize()
	return o.render(strings.Join([]string{
		"GRANT USAGE ON SCHEMA __S__ TO " + p + ", " + r,
		"GRANT INSERT ON __S__.messages TO " + p,
		"GRANT USAGE ON SEQUENCE __S__.seq TO " + p,
		"GRANT EXECUTE ON FUNCTION __S__.enqueue(int4, int4[], text[], text[], text[], text[], bytea[]) TO " + p,
		"GRANT SELECT, UPDATE, DELETE ON __S__.messages TO " + r,
		"GRANT SELECT, INSERT, DELETE ON __S__.holds, __S__.delays TO " + r,
		"GRANT SELECT, INSERT, UPDATE ON __S__.leader TO " + r,
		"GRANT SELECT ON __S__.schema_version TO " + r,
	}, ";\n") + ";\n")
}
