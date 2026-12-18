#!/usr/bin/env bash
# A replication slot that holds an xmin after its standby is gone.
#
# A standby with hot_standby_feedback sends its oldest xmin to the primary,
# which stores it in the standby's physical slot. When the standby stops, the
# slot keeps that xmin: vacuum on the primary cannot remove rows deleted
# after it, and no session shows in pg_stat_activity. This script attaches a
# standby to the test cluster of scripts/testdb.sh through a slot, stops it,
# burns transaction ids, and runs TestStatsReportsSlotXmin, which compares
# Stats.SlotXminAge with pg_replication_slots. Then it drops the slot.
#
#   eval "$(scripts/testdb.sh start)"
#   bench/experiments/slot_xmin.sh
#
# Needs pg_basebackup, pg_ctl and psql of the cluster's version on PATH (or
# PG_BIN pointing at their directory).
set -euo pipefail
bin=${PG_BIN:+$PG_BIN/}
dir=${OUTBOXPG_TESTDB_DIR:?run eval "\$(scripts/testdb.sh start)" first}
sock=$dir/sock
standby=$dir/standby
slot=obx_experiment
q() { "${bin}psql" -X -q -At -v ON_ERROR_STOP=1 -h "$sock" -U outboxpg -d outboxpg_test "$@"; }

cleanup() {
  "${bin}pg_ctl" -D "$standby" -m immediate stop >/dev/null 2>&1 || true
  rm -rf "$standby" "$dir/sock2"
  q -c "SELECT pg_drop_replication_slot('$slot') FROM pg_replication_slots WHERE slot_name = '$slot'" >/dev/null || true
}
trap cleanup EXIT

q -c "SELECT pg_create_physical_replication_slot('$slot', true)" >/dev/null
"${bin}pg_basebackup" -h "$sock" -U outboxpg -D "$standby" -S "$slot" -R -X stream >/dev/null
mkdir -p "$dir/sock2"
# A hot standby needs these at least as high as on the primary, and
# testdb.sh sets them on the command line, which pg_basebackup does not copy.
conns=$(q -c "SHOW max_connections")
prepared=$(q -c "SHOW max_prepared_transactions")
"${bin}pg_ctl" -D "$standby" -l "$standby/log" -w \
  -o "-k $dir/sock2 -c listen_addresses='' -c max_connections=$conns -c max_prepared_transactions=$prepared -c hot_standby_feedback=on -c wal_receiver_status_interval=1s" start >/dev/null

# Wait for the first feedback to set the slot's xmin.
for _ in $(seq 1 30); do
  x=$(q -c "SELECT xmin FROM pg_replication_slots WHERE slot_name = '$slot'")
  [ -n "$x" ] && break
  sleep 1
done
echo "slot xmin with the standby running: ${x:-none}"
"${bin}pg_ctl" -D "$standby" -m fast stop >/dev/null
for _ in $(seq 1 1000); do q -c "SELECT pg_current_xact_id()" >/dev/null; done
q -c "SELECT 'slot xmin after the standby stopped and 1000 transactions: ' || xmin || ', age ' || age(xmin)
        FROM pg_replication_slots WHERE slot_name = '$slot'"

cd "$(dirname "$0")/../.."
OUTBOXPG_TEST_DSN="host=$sock user=outboxpg dbname=outboxpg_test" \
  go test -count=1 -run '^TestStatsReportsSlotXmin$' -v . | grep -E 'SlotXminAge|PASS|FAIL|ok'
