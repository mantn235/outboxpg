#!/usr/bin/env bash
# Soak outboxpg against PostgreSQL 18 and Kafka 4.4 in Docker, with faults:
#
#   every 20 min  Kafka restarts (graceful and killed, alternately)
#   every 30 min  the leading relay is killed with SIGKILL, restarted 5 s later
#   every 2 h     PostgreSQL is killed and started again (a crash)
#
#   scripts/soak.sh 8h /path/to/out      # duration: Nh or Nm
#
# KAFKA_EVERY, RELAY_EVERY and PG_EVERY change the intervals, in minutes; the
# relay and PostgreSQL faults run half an interval out of phase. RATE sets
# messages per second (default 300).
#
# BROKERS=3 runs a replicated Kafka instead: three brokers, three replicas,
# min.insync.replicas=2. Its Kafka faults kill one broker at a time for 20 s,
# in turn, and every fourth fault kills two for 45 s, which leaves too few
# replicas to acknowledge anything.
#
# Each role writes JSON lines to OUT/<role>.jsonl; faults go to OUT/faults.log.
# At the end the producer stops, the relays drain the backlog, and verify
# reports duplicates, reorders and lost messages. Needs docker, go and python3.
set -euo pipefail

dur=${1:?duration, e.g. 8h or 30m}
out=${2:?output directory}
case $dur in
*h) secs=$((${dur%h} * 3600)) ;;
*m) secs=$((${dur%m} * 60)) ;;
*) echo "duration must end in h or m" >&2; exit 2 ;;
esac
mkdir -p "$out"
out=$(cd "$out" && pwd)
here=$(cd "$(dirname "$0")/.." && pwd)

pg_image=postgres:18-alpine@sha256:5a7b763f3942d5a6fb42d1d966db8b86de69dfb6ebe7a95670231bc110622a9d
kafka_image=apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
pg=obx-soak-pg
kafka=obx-soak-kafka
net=obx-soak
n_brokers=${BROKERS:-1}
case $n_brokers in
1) kafkas=$kafka; seeds=localhost:9092 ;;
3) kafkas="$kafka-1 $kafka-2 $kafka-3"; seeds=localhost:9092,localhost:9192,localhost:9292 ;;
*) echo "BROKERS must be 1 or 3" >&2; exit 2 ;;
esac

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" | tee -a "$out/faults.log"; }

# shellcheck disable=SC2086 # kafkas is a list of names
remove() { docker rm -f "$pg" $kafkas >/dev/null 2>&1 || true; docker network rm "$net" >/dev/null 2>&1 || true; }
remove
docker run -d --name "$pg" -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=soak -e POSTGRES_PASSWORD=soak -e POSTGRES_DB=soak "$pg_image" >/dev/null
# --init reaps the broker's processes: without it a restart can leave PID 1 a
# zombie that docker cannot stop ("is zombie and can not be killed").
if [ "$n_brokers" = 1 ]; then
  docker run -d --init --name "$kafka" -p 127.0.0.1:9092:9092 "$kafka_image" >/dev/null
else
  docker network create "$net" >/dev/null
  for i in 1 2 3; do
    port=9$((i - 1))92 # 9092, 9192, 9292
    docker run -d --init --name "$kafka-$i" --network "$net" -p "127.0.0.1:$port:$port" \
      -e KAFKA_NODE_ID="$i" -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS="HOST://:$port,INTERNAL://:19092,CONTROLLER://:19093" \
      -e KAFKA_ADVERTISED_LISTENERS="HOST://localhost:$port,INTERNAL://$kafka-$i:19092" \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=HOST:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT \
      -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@$kafka-1:19093,2@$kafka-2:19093,3@$kafka-3:19093" \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
      -e KAFKA_HEAP_OPTS="-Xms256m -Xmx384m" "$kafka_image" >/dev/null
  done
fi
until docker exec "$pg" pg_isready -U soak >/dev/null 2>&1; do sleep 1; done

(cd "$here" && go build -o "$out/soak" ./cmd/soak)
bin=$out/soak
until "$bin" setup -brokers "$seeds" -replicas "$n_brokers" >>"$out/setup.jsonl" 2>>"$out/setup.err"; do sleep 2; done
log "setup done"

# Process ids live in OUT/pid.<role>; macOS ships bash 3.2, without maps.
start_role() { # name, then the role and its flags
  local name=$1
  shift
  "$bin" "$@" >>"$out/$name.jsonl" 2>>"$out/$name.err" &
  echo $! >"$out/pid.$name"
}
pid() { cat "$out/pid.$1" 2>/dev/null || true; }

# A fault that fails must not end the run with the roles still running: log
# it, then make sure the container is up again.
fault() { # container, then the docker command and its arguments
  local c=$1
  shift
  if ! docker "$@" >/dev/null 2>>"$out/faults.err"; then
    log "fault failed: docker $*; starting $c"
  fi
  until docker start "$c" >/dev/null 2>>"$out/faults.err"; do
    log "docker start $c failed; retrying"
    sleep 5
  done
}
stop_roles() {
  for r in produce verify relay-a relay-b stats; do kill -TERM "$(pid $r)" 2>/dev/null || true; done
}
trap 'log "exiting early; stopping roles"; stop_roles' ERR INT TERM
start_role verify verify -brokers "$seeds" -counters "$out/produced.json"
start_role stats stats
start_role relay-a relay -brokers "$seeds" -holder relay-a
start_role relay-b relay -brokers "$seeds" -holder relay-b
start_role produce produce -rate "${RATE:-300}" -counters "$out/produced.json"
log "started: verify stats relay-a relay-b produce"

leader() { tail -n 1 "$out/stats.jsonl" 2>/dev/null | python3 -c 'import json,sys; print(json.loads(sys.stdin.read() or "{}").get("leader",""))' || true; }

kafka_every=${KAFKA_EVERY:-20}
relay_every=${RELAY_EVERY:-30}
pg_every=${PG_EVERY:-120}
begin=$(date +%s)
kafka_n=0
while :; do
  sleep 60
  el=$(($(date +%s) - begin))
  [ "$el" -ge "$secs" ] && break
  m=$((el / 60))
  if ((m % kafka_every == 0)); then
    kafka_n=$((kafka_n + 1))
    if [ "$n_brokers" = 3 ]; then
      a=$kafka-$((kafka_n % 3 + 1))
      if ((kafka_n % 4)); then
        log "kafka: kill $a for 20 s"
        docker kill "$a" >/dev/null 2>>"$out/faults.err" || log "fault failed: docker kill $a"
        sleep 20
      else
        b=$kafka-$(((kafka_n + 1) % 3 + 1))
        log "kafka: kill $a and $b for 45 s"
        docker kill "$a" "$b" >/dev/null 2>>"$out/faults.err" || log "fault failed: docker kill $a $b"
        sleep 45
        fault "$b" start "$b"
      fi
      fault "$a" start "$a"
      log "kafka: started again"
    elif ((kafka_n % 2)); then
      log "kafka: graceful restart"
      fault "$kafka" restart -t 30 "$kafka"
    else
      log "kafka: kill and start"
      fault "$kafka" kill "$kafka"
    fi
  fi
  if ((m % relay_every == relay_every / 2)); then
    l=$(leader)
    if [ -n "$l" ] && [ -n "$(pid "$l")" ]; then
      log "relay: SIGKILL leader $l (pid $(pid "$l"))"
      kill -9 "$(pid "$l")" 2>/dev/null || true
      sleep 5
      start_role "$l" relay -brokers "$seeds" -holder "$l"
      log "relay: restarted $l (pid $(pid "$l"))"
    else
      log "relay: no leader to kill (stats said '$l')"
    fi
  fi
  if ((m % pg_every == pg_every / 2)); then
    log "postgres: kill and start"
    fault "$pg" kill "$pg"
  fi
done

log "stopping producer"
kill -TERM "$(pid produce)"
while kill -0 "$(pid produce)" 2>/dev/null; do sleep 1; done
log "draining"
for _ in $(seq 1 120); do
  p=$(tail -n 1 "$out/stats.jsonl" | python3 -c 'import json,sys; print(json.loads(sys.stdin.read()).get("pending",-1))') || true
  [ "$p" = 0 ] && break
  sleep 10
done
log "pending after drain: $p"
sleep 30
kill -TERM "$(pid verify)"
while kill -0 "$(pid verify)" 2>/dev/null; do sleep 1; done
for r in relay-a relay-b stats; do kill -TERM "$(pid $r)" 2>/dev/null || true; done
wait || true
trap - ERR INT TERM
log "done"
remove
