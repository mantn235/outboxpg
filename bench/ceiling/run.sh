#!/usr/bin/env bash
# Ceiling model: producer commit rate at several client counts, then how fast
# one session drains a backlog, then both at once.
#
# Uses the standard libpq variables (PGHOST, PGPORT, PGUSER, PGDATABASE).
# It creates and drops the table bench_ob in that database; use a scratch one.
#
#   CLIENTS="1 8 32" SECONDS_PER_RUN=10 BACKLOG=1000000 ./run.sh
set -euo pipefail
cd "$(dirname "$0")"

PSQL=${PSQL:-psql}
PGBENCH=${PGBENCH:-pgbench}
CLIENTS=${CLIENTS:-"1 8 32"}
SECONDS_PER_RUN=${SECONDS_PER_RUN:-10}
BACKLOG=${BACKLOG:-1000000}

psql_q() { "$PSQL" -X -q -v ON_ERROR_STOP=1 "$@"; }

echo "# $(date -u +%Y-%m-%dT%H:%MZ)  $("$PSQL" -X -Atc 'SELECT version()')"
"$PSQL" -X -Atc "SELECT name || '=' || setting FROM pg_settings
  WHERE name IN ('fsync','synchronous_commit','wal_sync_method','shared_buffers','max_wal_size')"

psql_q -f schema.sql
echo "## producer (one message per transaction)"
for c in $CLIENTS; do
  psql_q -c "TRUNCATE bench_ob" -c "CHECKPOINT"
  tps=$("$PGBENCH" -n -M prepared -f producer.sql -c "$c" -j "$c" -T "$SECONDS_PER_RUN" | awk '/^tps/ {print int($3)}')
  echo "clients=$c tps=$tps"
done

echo "## drain a backlog of $BACKLOG rows, one session"
psql_q -c "TRUNCATE bench_ob" -c "INSERT INTO bench_ob (key, payload)
  SELECT (i % 10000)::text, decode(repeat('ab', 256), 'hex') FROM generate_series(1, $BACKLOG) i" -c "VACUUM ANALYZE bench_ob"
now() { "$PSQL" -X -Atc "SELECT extract(epoch FROM clock_timestamp())"; }
start=$(now)
while [ "$("$PSQL" -X -Atc 'SELECT EXISTS (SELECT 1 FROM bench_ob)')" = t ]; do
  "$PGBENCH" -n -f drain.sql -c 1 -t 100 >/dev/null
done
end=$(now)
awk -v s="$start" -v e="$end" -v n="$BACKLOG" 'BEGIN { printf "drained %d rows in %.1fs (%.0f rows/s)\n", n, e-s, n/(e-s) }'

echo "## producers (8 clients) and one drain session together"
psql_q -c "TRUNCATE bench_ob"
"$PGBENCH" -n -M prepared -f producer.sql -c 8 -j 8 -T "$SECONDS_PER_RUN" | awk '/^tps/ {print "producer tps=" int($3)}' &
prod=$!
"$PGBENCH" -n -f drain.sql -c 1 -T "$SECONDS_PER_RUN" >/dev/null
wait "$prod"
"$PSQL" -X -Atc "SELECT 'rows left=' || count(*) FROM bench_ob"
"$PSQL" -X -Atc "SELECT 'n_dead_tup=' || n_dead_tup FROM pg_stat_user_tables WHERE relname = 'bench_ob'"
psql_q -c "DROP TABLE bench_ob"
