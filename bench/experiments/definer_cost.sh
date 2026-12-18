#!/usr/bin/env bash
# What SECURITY DEFINER costs enqueue().
#
# Schema version 2 made enqueue() SECURITY DEFINER with a pinned search_path,
# and Enqueue with one client got about 3–17% slower than on version 1. A
# definer function, and any function with a SET clause, runs through
# fmgr_security_definer, which switches the user and saves and restores the
# GUCs on every call. This script builds four copies of the version 2 body and
# times one-message calls of each with pgbench, interleaved, so background
# load hits all four alike:
#
#   definer_set     SECURITY DEFINER, SET search_path   (version 2)
#   definer         SECURITY DEFINER, no SET            (unsafe: for attribution only)
#   invoker_set     SECURITY INVOKER, SET search_path
#   invoker         SECURITY INVOKER, no SET            (as version 1)
#
# Uses PGHOST, PGPORT, PGUSER, PGDATABASE. Creates and drops schema
# bench_definer.
#   ROUNDS=5 SECONDS_PER_RUN=10 CLIENTS=1 bench/experiments/definer_cost.sh
set -euo pipefail
PSQL=${PSQL:-psql}
PGBENCH=${PGBENCH:-pgbench}
ROUNDS=${ROUNDS:-5}
SECONDS_PER_RUN=${SECONDS_PER_RUN:-10}
CLIENTS=${CLIENTS:-1}
export PGOPTIONS="${PGOPTIONS:-} -c client_min_messages=warning"
q() { "$PSQL" -X -q -v ON_ERROR_STOP=1 "$@"; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"; q -c "DROP SCHEMA IF EXISTS bench_definer CASCADE" >/dev/null' EXIT

body='
DECLARE
  h int4;
BEGIN
  FOREACH h IN ARRAY lock_keys LOOP
    PERFORM pg_catalog.pg_advisory_xact_lock(1, h);
  END LOOP;
  INSERT INTO bench_definer.messages (message_id, key, type, headers, payload)
  SELECT u.id::uuid, u.key, u.type, u.headers::jsonb, u.payload
  FROM unnest(ids, keys, types, headers, payloads)
       WITH ORDINALITY AS u(id, key, type, headers, payload, ord)
  ORDER BY u.ord;
END'
fn() { # name, security, set clause
  echo "CREATE FUNCTION bench_definer.$1(lock_class int4, lock_keys int4[], ids text[], keys text[], types text[], headers text[], payloads bytea[])
RETURNS void LANGUAGE plpgsql $2 $3 AS \$fn\$$body\$fn\$;"
}
{
  echo "DROP SCHEMA IF EXISTS bench_definer CASCADE; CREATE SCHEMA bench_definer;"
  echo "CREATE TABLE bench_definer.messages (seq bigserial PRIMARY KEY, message_id uuid NOT NULL, key text NOT NULL DEFAULT '',
        type text NOT NULL, headers jsonb NOT NULL DEFAULT '{}', payload bytea NOT NULL,
        enqueued_at timestamptz NOT NULL DEFAULT now(), available_at timestamptz NOT NULL DEFAULT now(),
        attempts integer NOT NULL DEFAULT 0, last_error text NOT NULL DEFAULT '', dead_at timestamptz);"
  fn definer_set "SECURITY DEFINER" "SET search_path = pg_catalog, pg_temp"
  fn definer "SECURITY DEFINER" ""
  fn invoker_set "SECURITY INVOKER" "SET search_path = pg_catalog, pg_temp"
  fn invoker "SECURITY INVOKER" ""
} | q

variants="definer_set definer invoker_set invoker"
for v in $variants; do
  cat >"$tmp/$v.sql" <<EOF
\set k random(1, 1000)
SELECT bench_definer.$v(0, ARRAY[:k]::int4[], ARRAY[gen_random_uuid()::text], ARRAY['k' || :k], ARRAY['t'], ARRAY['{}'], ARRAY[decode(repeat('ab', 256), 'hex')]);
EOF
done

echo "variant round tps"
for r in $(seq 1 "$ROUNDS"); do
  for v in $variants; do
    q -c "TRUNCATE bench_definer.messages" -c "CHECKPOINT" >/dev/null
    tps=$("$PGBENCH" -n -c "$CLIENTS" -j "$CLIENTS" -T "$SECONDS_PER_RUN" -f "$tmp/$v.sql" 2>/dev/null |
      awk '/^tps/ {print int($3)}')
    echo "$v $r $tps"
  done
done | tee "$tmp/out"
echo
echo "variant median_tps vs_invoker"
for v in $variants; do
  sort -n <(awk -v v="$v" '$1 == v {print $3}' "$tmp/out") | awk -v v="$v" '{a[NR]=$1} END {print v, a[int((NR+1)/2)]}'
done | awk '{m[$1]=$2; o[NR]=$1} END {for (i=1;i<=NR;i++) printf "%s %d %+.1f%%\n", o[i], m[o[i]], (m[o[i]]/m["invoker"]-1)*100}'
