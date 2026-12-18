#!/usr/bin/env bash
# Start a throwaway PostgreSQL cluster for the integration tests and print the
# DSN to export. It listens only on a Unix socket in a temporary directory.
#
#   eval "$(scripts/testdb.sh start)"   # sets OUTBOXPG_TEST_DSN and OUTBOXPG_TESTDB_DIR
#   go test -race ./...
#   scripts/testdb.sh stop
#
# Needs initdb and pg_ctl on PATH (or PG_BIN pointing at their directory).
set -euo pipefail
bin=${PG_BIN:+$PG_BIN/}
case "${1:-}" in
start)
  dir=$(mktemp -d "${TMPDIR:-/tmp}/outboxpg-test.XXXXXX")
  "${bin}initdb" -D "$dir/data" -U outboxpg -A trust -E UTF8 --no-locale >/dev/null
  mkdir -p "$dir/sock"
  "${bin}pg_ctl" -D "$dir/data" -l "$dir/log" -w -o "-k $dir/sock -c listen_addresses='' -c max_connections=200 -c max_prepared_transactions=8 -c fsync=off" start >/dev/null
  "${bin}createdb" -h "$dir/sock" -U outboxpg outboxpg_test
  echo "export OUTBOXPG_TESTDB_DIR='$dir'"
  echo "export OUTBOXPG_TEST_DSN='host=$dir/sock user=outboxpg dbname=outboxpg_test'"
  ;;
stop)
  dir=${OUTBOXPG_TESTDB_DIR:?run eval "\$(scripts/testdb.sh start)" first}
  "${bin}pg_ctl" -D "$dir/data" -m fast stop >/dev/null
  rm -rf "$dir"
  ;;
*)
  echo "usage: $0 start|stop" >&2
  exit 2
  ;;
esac
