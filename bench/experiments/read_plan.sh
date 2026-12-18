#!/usr/bin/env bash
# How missing planner statistics on holds and delays slow the relay's read.
#
# holds and delays change only when publishes fail, so autovacuum may never
# analyze them. A table that was never analyzed is assumed to hold rows, and
# the planner then sorts the whole backlog instead of walking the seq index to
# the window. This script builds the three tables as schema version 2 does,
# fills messages with BACKLOG rows over 1,000 keys, analyzes messages (as
# autovacuum would on a busy outbox), and times the relay's read (sqlRead in
# queries.go, window 1,000 rows) before and after ANALYZE of holds and delays.
#
# Uses PGHOST, PGPORT, PGUSER, PGDATABASE. Creates and drops schema bench_plan.
#   BACKLOG=200000 ./read_plan.sh
set -euo pipefail
PSQL=${PSQL:-psql}
BACKLOG=${BACKLOG:-200000}
export PGOPTIONS="${PGOPTIONS:-} -c client_min_messages=warning"
q() { "$PSQL" -X -q -v ON_ERROR_STOP=1 "$@"; }

q -c "DROP SCHEMA IF EXISTS bench_plan CASCADE" -c "CREATE SCHEMA bench_plan" \
  -c "CREATE TABLE bench_plan.messages (
        seq bigserial PRIMARY KEY, message_id uuid NOT NULL, key text NOT NULL DEFAULT '',
        type text NOT NULL, headers jsonb NOT NULL DEFAULT '{}', payload bytea NOT NULL,
        enqueued_at timestamptz NOT NULL DEFAULT now(), available_at timestamptz NOT NULL DEFAULT now(),
        attempts integer NOT NULL DEFAULT 0, last_error text NOT NULL DEFAULT '', dead_at timestamptz)
      WITH (fillfactor = 90)" \
  -c "CREATE TABLE bench_plan.holds (key text PRIMARY KEY, head_seq bigint NOT NULL, held_at timestamptz NOT NULL DEFAULT now())" \
  -c "CREATE TABLE bench_plan.delays (key text PRIMARY KEY, until timestamptz NOT NULL)" \
  -c "INSERT INTO bench_plan.messages (message_id, key, type, payload)
      SELECT gen_random_uuid(), 'k' || (i % 1000), 't', '\\x0102030405060708' FROM generate_series(1, $BACKLOG) i" \
  -c "ANALYZE bench_plan.messages"

read_sql="SELECT seq, message_id::text, key, type, headers::text, payload, attempts, enqueued_at, due
FROM (
  SELECT m.seq, m.message_id, m.key, m.type, m.headers, m.payload, m.attempts, m.enqueued_at,
         m.available_at <= now() AS due,
         sum(octet_length(m.payload)) OVER (ORDER BY m.seq) - octet_length(m.payload) AS before_bytes
    FROM bench_plan.messages m
   WHERE m.dead_at IS NULL
     AND (m.key <> '' OR m.available_at <= now())
     AND NOT EXISTS (SELECT 1 FROM bench_plan.holds h WHERE h.key = m.key)
     AND NOT EXISTS (SELECT 1 FROM bench_plan.delays d WHERE d.key = m.key AND d.until > now())
   ORDER BY m.seq
   LIMIT 1000
) w
WHERE before_bytes < 33554432
ORDER BY seq"

measure() {
  "$PSQL" -X -Atc "SELECT 'holds.reltuples=' || reltuples FROM pg_class WHERE oid = 'bench_plan.holds'::regclass"
  for i in 1 2 3; do
    "$PSQL" -X -Atc "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON) $read_sql" |
      awk '/Buffers/ && !b { b=1; printf "%s ", $0 } /Execution Time/ { print }'
  done
}

echo "holds and delays never analyzed:"
measure
q -c "ANALYZE bench_plan.holds, bench_plan.delays"
echo "after ANALYZE of holds and delays:"
measure
q -c "DROP SCHEMA bench_plan CASCADE"
