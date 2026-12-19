#!/usr/bin/env bash
# partial.sh OUT RUN... - what a partial Kafka outage does to healthy keys.
#
# Starts PostgreSQL and three Kafka brokers in Docker, then one cmd/partial
# per RUN, all at once, so every run sees the same fault. A RUN is
# name:mode:publish-timeout, for example gate:gate:30s. Each has its own
# schema and a topic with one replica per partition; 20 s in, broker 2 is
# killed, which makes a third of the partitions unwritable, and OUTAGE
# seconds later (default 180) it is started again.
#
# OUTAGE=0 kills nothing. A RUN can then take two more fields,
# name:mode:publish-timeout:stall:backlog: stall delays each publish to broker
# 2's partitions, and backlog first enqueues that many messages for each of
# their keys, to start where a long outage would have led. RUN sets how many
# seconds to enqueue (default OUTAGE + 60): keep it well above the delay of
# blocked keys, a minute per hour of backlog, or their return is not measured.
#
# Output goes to OUT/<name>.log. Needs docker and go; uses the ports of
# soak.sh, so do not run both.
set -euo pipefail

out=${1:?usage: partial.sh OUT RUN...}
shift
outage=${OUTAGE:-180}
here=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)
pg_image=postgres:18-alpine@sha256:5a7b763f3942d5a6fb42d1d966db8b86de69dfb6ebe7a
kafka_image=apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
pg_image=postgres:18-alpine@sha256:5a7b763f3942d5a6fb42d1d966db8b86de69dfb6ebe7a95670231bc110622a9d
kafka_image=apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
pg=obx-part-pg
kafka=obx-part-kafka
net=obx-part
seeds=localhost:9092,localhost:9192,localhost:9292

remove() {
  docker rm -f "$pg" "$kafka-1" "$kafka-2" "$kafka-3" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
remove
pids=
trap 'kill $pids 2>/dev/null || true; remove' EXIT

docker run -d --name "$pg" -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=soak -e POSTGRES_PASSWORD=soak -e POSTGRES_DB=soak "$pg_image" >/dev/null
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
(cd "$here" && go build -o "$out/partial" ./cmd/partial)
until docker exec "$pg" pg_isready -U soak >/dev/null 2>&1; do sleep 1; done
# All three brokers are up when each one's port answers an API request.
for port in 9092 9192 9292; do
  until docker exec "$kafka-1" /opt/kafka/bin/kafka-broker-api-versions.sh \
    --bootstrap-server "$kafka-$(((port - 9092) / 100 + 1)):19092" >/dev/null 2>&1; do sleep 1; done
done

for r in "$@"; do
  IFS=: read -r name mode timeout stall backlog <<<"$r"
  "$out/partial" -name "$name" -mode "$mode" -publish-timeout "$timeout" -stall "${stall:-0s}" -backlog "${backlog:-0}" -brokers "$seeds" \
    -victim 2 -run "${RUN:-$((outage + 60))}s" -drain "${DRAIN:-180s}" >"$out/$name.log" 2>&1 &
  pids="$pids $!"
done
# Break nothing before every run has its topic and is past the start-up.
for r in "$@"; do
  until grep -q "partitions led by" "$out/${r%%:*}.log"; do
    grep -q "^partial:" "$out/${r%%:*}.log" && { cat "$out/${r%%:*}.log"; exit 1; }
    sleep 1
  done
done
if [ "$outage" -gt 0 ]; then
  sleep 20
  echo "$(date -u +%T) kill broker 2"
  docker kill "$kafka-2" >/dev/null
  sleep "$outage"
  echo "$(date -u +%T) start broker 2"
  docker start "$kafka-2" >/dev/null
fi
for p in $pids; do wait "$p" || echo "a run failed; see its log"; done
pids=
tail -qn 1 "$out"/*.log
