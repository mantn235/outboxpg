#!/usr/bin/env bash
# Can the outbox sequence go back after a crash or a failover?
#
# Delivery.Seq is safe to deduplicate by only if a message enqueued later
# never gets a Seq at or below one a consumer has already seen. A relay
# publishes what it can see, so this script commits rows, records the highest
# seq visible to another session (a consumer may have it), breaks the
# primary, and compares the next value of the survivor:
#
#   crash            immediate shutdown and recovery, synchronous_commit=on
#   crash_async      the same with synchronous_commit=off and the WAL not flushed yet
#   promote          a standby that had caught up is promoted
#   promote_behind   asynchronous standby cut off before the last commits, promoted
#   promote_sync     the same with synchronous replication: the commits must not
#                    become visible, so nothing can be published
#   promote_setval   promote_behind, then setval() moves the sequence forward
#
# Each case runs on its own throwaway cluster, on a Unix socket. Needs
# initdb, pg_ctl, pg_basebackup and psql on PATH (or PG_BIN).
#
#   bench/experiments/seq_failover.sh [case...]
set -euo pipefail
bin=${PG_BIN:+$PG_BIN/}
root=$(mktemp -d "${TMPDIR:-/tmp}/obxseq.XXXXXX")
trap 'for d in "$root"/*/[ps]; do "${bin}pg_ctl" -D "$d" -m immediate stop >/dev/null 2>&1 || true; done; rm -rf "$root"' EXIT

start() { # dir: p or s
  mkdir -p "$w/sock-$1"
  "${bin}pg_ctl" -D "$w/$1" -l "$w/$1.log" -w -o "-k $w/sock-$1 -c listen_addresses='' -c wal_writer_delay=10s -c max_connections=50" start >/dev/null
}
q() { # dir, sql
  "${bin}psql" -X -q -At -v ON_ERROR_STOP=1 -h "$w/sock-$1" -U outboxpg -d postgres -c "$2"
}
rows() { # n: one committed transaction per row, as separate enqueues
  for _ in $(seq 1 "$1"); do echo "INSERT INTO m DEFAULT VALUES;"; done
}
insert() { # n, synchronous_commit
  { echo "SET synchronous_commit = $2;"; rows "$1"; } | "${bin}psql" -X -q -v ON_ERROR_STOP=1 -h "$w/sock-p" -U outboxpg -d postgres
}
caught_up() {
  for _ in $(seq 1 100); do
    [ "$(q p "SELECT count(*) FROM pg_stat_replication WHERE replay_lsn >= pg_current_wal_lsn()")" = 1 ] && return
    sleep 0.1
  done
  echo "standby did not catch up" >&2; return 1
}

run() {
  local c=$1 alive=p seen next
  w=$root/$c
  mkdir -p "$w"
  "${bin}initdb" -D "$w/p" -U outboxpg -A trust --no-locale -E UTF8 >/dev/null
  start p
  # The outbox's sequence definition (schema.go).
  q p "CREATE SEQUENCE seq AS bigint CACHE 1; CREATE TABLE m (seq bigint PRIMARY KEY DEFAULT nextval('seq'))"
  if [[ $c == promote* ]]; then
    "${bin}pg_basebackup" -h "$w/sock-p" -U outboxpg -D "$w/s" -R -X stream -c fast
    start s
    alive=s
  fi
  insert 40 on
  [[ $c == promote* ]] && caught_up
  case $c in
  promote_sync)
    q p "ALTER SYSTEM SET synchronous_standby_names = '*'"
    q p "SELECT pg_reload_conf()" >/dev/null
    sleep 0.5
    ;;
  esac
  case $c in
  promote_behind | promote_sync | promote_setval)
    q s "ALTER SYSTEM SET primary_conninfo = ''"
    q s "SELECT pg_reload_conf()" >/dev/null
    for _ in $(seq 1 50); do [ "$(q p "SELECT count(*) FROM pg_stat_replication")" = 0 ] && break; sleep 0.1; done
    ;;
  esac
  case $c in
  crash_async) insert 100 off ;;
  promote_sync) insert 100 on >/dev/null 2>&1 & sleep 2 ;;
  *) insert 100 on ;;
  esac
  [ "$c" = promote ] && caught_up
  seen=$(q p "SELECT max(seq) FROM m")
  "${bin}pg_ctl" -D "$w/p" -m immediate stop >/dev/null
  if [ "$alive" = s ]; then "${bin}pg_ctl" -D "$w/s" -w promote >/dev/null; else start p; fi
  [ "$c" = promote_setval ] && q "$alive" "SELECT setval('seq', last_value + 1000000) FROM seq" >/dev/null
  local left
  left=$(q "$alive" "SELECT coalesce(max(seq), 0) FROM m")
  next=$(q "$alive" "SELECT nextval('seq')")
  printf '%-15s %6s %10s %8s  %s\n' "$c" "$seen" "$left" "$next" "$([ "$next" -gt "$seen" ] && echo forward || echo "BACK: $((seen - next + 1)) new messages at or below $seen")"
}

printf '%-15s %6s %10s %8s\n' case seen survived next
for c in "${@:-crash crash_async promote promote_behind promote_sync promote_setval}"; do
  for x in $c; do run "$x"; done
done
