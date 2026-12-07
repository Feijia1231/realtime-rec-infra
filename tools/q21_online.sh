#!/usr/bin/env bash
# Q21 online measurements of the generative consumer (GPU otherwise idle):
# freshness of gen:{session_id} at 90 and 900 events/s for each beam, and a restart drill.
set -uo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python
CK=data/models/gen/step_036700.pt
while pgrep -f "tools/q21_offline.sh" >/dev/null; do sleep 30; done
kt() { docker exec rri-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@" >/dev/null 2>&1; }
run() {  # topic rate sample beam
  kt --delete --if-exists --topic "$1"; sleep 2; kt --create --topic "$1" --partitions 8
  docker exec rri-redis redis-cli -n 6 flushdb >/dev/null
  $PY serving/genrec/consumer.py --ckpt $CK --topic "$1" --group "$1" --redis-db 6 --beam "$4" \
      --stats-out "eval/results/genconsumer_$1.jsonl" > "data/genconsumer_$1.log" 2>&1 &
  local pid=$!
  sleep 15  # model load and first kernels
  $PY tools/freshness.py --topic "$1" --redis-db 6 --rate "$2" --seconds 120 --warmup 30 --sample "$3" \
      --key-prefix gen: --out "eval/results/freshness_$1.json" | grep -E '"p50"|"p99"|"max"|lost|probes'
  kill -INT $pid; wait $pid
  tail -3 "data/genconsumer_$1.log"
}
rm -f eval/results/genconsumer_*.jsonl
for B in 128 64 32; do
  echo "== beam $B, 90/s  $(date)"; run gen90b$B 90 100 $B
  echo "== beam $B, 900/s  $(date)"; run gen900b$B 900 1000 $B
done

echo "== restart drill: 90/s, consumer killed at ~60 s, restarted 5 s later  $(date)"
T=genrestart; kt --delete --if-exists --topic $T; sleep 2; kt --create --topic $T --partitions 8
docker exec rri-redis redis-cli -n 6 flushdb >/dev/null
$PY serving/genrec/consumer.py --ckpt $CK --topic $T --group $T --redis-db 6 > data/genconsumer_${T}_1.log 2>&1 &
P1=$!; sleep 15
$PY tools/freshness.py --topic $T --redis-db 6 --rate 90 --seconds 120 --warmup 30 --sample 100 --key-prefix gen: \
    --out eval/results/freshness_$T.json > data/freshness_$T.log 2>&1 &
F=$!
sleep 60; kill -9 $P1; sleep 5
$PY serving/genrec/consumer.py --ckpt $CK --topic $T --group $T --redis-db 6 --stats-every 5 > data/genconsumer_${T}_2.log 2>&1 &
P2=$!
wait $F; kill -INT $P2; wait $P2
grep -E '"p50"|"p99"|"max"|lost|probes' data/freshness_$T.log
grep history_from_redis data/genconsumer_${T}_2.log | tail -2
docker exec rri-redis redis-cli -n 6 flushdb >/dev/null
echo "== done  $(date)"
