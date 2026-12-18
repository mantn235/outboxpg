#!/usr/bin/env bash
# How fast one leader drains a backlog into a real Kafka.
#
#   scripts/drain.sh /path/to/out
#
# For each MaxInFlightKeys in IN_FLIGHT (default "64 256"): start PostgreSQL
# 18 and Kafka 4.4 in Docker, enqueue BACKLOG messages (default 200000) over
# KEYS keys (default 1000) with no relay running, then start one relay and
# time it from start to an empty outbox. No faults; the result is the ceiling
# of one leader on this machine, not a production number.
set -euo pipefail

out=${1:?output directory}
mkdir -p "$out"
here=$(cd "$(dirname "$0")/.." && pwd)
pg_image=postgres:18-alpine@sha256:5a7b763f3942d5a6fb42d1d966db8b86de69dfb6ebe7a95670231bc110622a9d
kafka_image=apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
pg=obx-drain-pg
kafka=obx-drain-kafka
backlog=${BACKLOG:-200000}
keys=${KEYS:-1000}

(cd "$here" && go build -o "$out/soak" ./cmd/soak)
bin=$out/soak
cleanup() { docker rm -f "$pg" "$kafka" >/dev/null 2>&1 || true; }
trap cleanup EXIT

pending() { # last pending count in stats.jsonl
  tail -n 1 "$1" 2>/dev/null | python3 -c 'import json,sys; print(json.loads(sys.stdin.read() or "{}").get("pending",-1))'
}

for n in ${IN_FLIGHT:-64 256}; do
  run=$out/inflight-$n
  mkdir -p "$run"
  cleanup
  docker run -d --name "$pg" -p 127.0.0.1:55432:5432 \
    -e POSTGRES_USER=soak -e POSTGRES_PASSWORD=soak -e POSTGRES_DB=soak "$pg_image" >/dev/null
  docker run -d --init --name "$kafka" -p 127.0.0.1:9092:9092 "$kafka_image" >/dev/null
  until docker exec "$pg" pg_isready -U soak >/dev/null 2>&1; do sleep 1; done
  until "$bin" setup >>"$run/setup.jsonl" 2>>"$run/setup.err"; do sleep 2; done

  "$bin" stats -every 1s >>"$run/stats.jsonl" 2>>"$run/stats.err" &
  stats=$!
  "$bin" produce -rate 20000 -keys "$keys" -poison-every 0 -every 1s \
    -counters "$run/produced.json" >>"$run/produce.jsonl" 2>>"$run/produce.err" &
  prod=$!
  until [ "$(pending "$run/stats.jsonl")" -ge "$backlog" ]; do sleep 1; done
  kill -TERM "$prod"
  wait "$prod" || true
  sleep 2
  start_pending=$(pending "$run/stats.jsonl")

  t0=$(python3 -c 'import time; print(time.time())')
  "$bin" relay -holder drain -max-in-flight-keys "$n" -every 1s >>"$run/relay.jsonl" 2>>"$run/relay.err" &
  relay=$!
  until [ "$(pending "$run/stats.jsonl")" = 0 ]; do sleep 0.5; done
  t1=$(python3 -c 'import time; print(time.time())')
  kill -TERM "$relay" "$stats"
  wait "$relay" "$stats" || true
  python3 - "$n" "$start_pending" "$t0" "$t1" <<'PY' | tee -a "$out/drain.jsonl"
import json, sys
n, m, t0, t1 = int(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])
s = t1 - t0
print(json.dumps({"max_in_flight_keys": n, "messages": m, "seconds": round(s, 1), "msg_per_s": round(m / s)}))
PY
done
