#!/usr/bin/env bash
# How a long-running transaction slows the relay's head read.
#
# Deleted rows cannot be vacuumed while an older snapshot is open. The relay
# reads from the head of the primary key, so it has to step over them. This
# script opens a REPEATABLE READ transaction in the background (as a long
# report or a stuck session would), inserts and deletes DEAD rows, and then
# times the head read with EXPLAIN (ANALYZE, BUFFERS).
#
# Uses PGHOST, PGPORT, PGUSER, PGDATABASE. Creates and drops bench_head.
#   DEAD=200000 ./head_scan.sh
set -euo pipefail
PSQL=${PSQL:-psql}
DEAD=${DEAD:-200000}
q() { "$PSQL" -X -q -v ON_ERROR_STOP=1 "$@"; }

q -c "DROP TABLE IF EXISTS bench_head" \
  -c "CREATE TABLE bench_head (seq bigserial PRIMARY KEY, key text NOT NULL, payload bytea NOT NULL)"

# Hold a snapshot for the duration of the experiment.
PGAPPNAME=outboxpg_head_scan_holder "$PSQL" -X -q -c "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM bench_head; SELECT pg_sleep(600); COMMIT;" >/dev/null 2>&1 &
holder=$!
release() {
  "$PSQL" -X -Atq -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
    WHERE application_name = 'outboxpg_head_scan_holder'" >/dev/null
  wait "$holder" 2>/dev/null || true
}
trap release EXIT
sleep 1

q -c "INSERT INTO bench_head (key, payload) SELECT (i % 1000)::text, '\\x00' FROM generate_series(1, $DEAD) i" \
  -c "INSERT INTO bench_head (key, payload) SELECT 'live', '\\x00' FROM generate_series(1, 1000)" \
  -c "DELETE FROM bench_head WHERE key <> 'live'" \
  -c "VACUUM bench_head" -c "ANALYZE bench_head"

"$PSQL" -X -Atc "SELECT 'n_dead_tup=' || n_dead_tup FROM pg_stat_user_tables WHERE relname = 'bench_head'"
for i in 1 2 3; do
  "$PSQL" -X -Atc "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON)
    SELECT seq FROM bench_head ORDER BY seq LIMIT 100" | awk '/Buffers/ && !b { b=1; printf "%s ", $0 } /Execution Time/ { print }'
done
release
trap - EXIT
q -c "VACUUM bench_head"
echo "after the snapshot is released and VACUUM ran:"
"$PSQL" -X -Atc "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY ON)
  SELECT seq FROM bench_head ORDER BY seq LIMIT 100" | awk '/Buffers/ && !b { b=1; printf "%s ", $0 } /Execution Time/ { print }'
q -c "DROP TABLE bench_head"
