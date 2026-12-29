#!/usr/bin/env bash
# Run on a CLEAN stack: docker compose down -v && docker compose up -d --build
set -euo pipefail
cd "$(dirname "$0")/.."
wait_for() { # description, command, expected
  for _ in $(seq 1 60); do
    [ "$(eval "$2" 2>/dev/null || true)" = "$3" ] && { echo "OK  $1 = $3"; return; }
    sleep 1
  done
  echo "FAIL $1: expected $3, got $(eval "$2" 2>&1)"; exit 1
}
count() { curl -sf "localhost:$1/api/$2" | python3 -c 'import json,sys;print(len(json.load(sys.stdin)))'; }
# with exactly-once, each commit also takes an offset, so count records by reading them
dlq() { ${KAFKA_CONSUME_CMD:-docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092} \
  --topic payments.dlq --from-beginning --isolation-level read_committed --timeout-ms 4000 2>/dev/null | grep -c reason || true; }

for port in 8081 8082 8083 8084 8085; do
  wait_for "health $port" "curl -s -o /dev/null -w '%{http_code}' localhost:$port/actuator/health" 200
done
post() { curl -sf -X POST localhost:8081/api/ingest -H 'Content-Type: application/json' -d @sample-data/transactions.json; }
check_all() {
  wait_for payments "count 8082 payments" 2
  wait_for cases "count 8083 cases" 1
  wait_for notifications "count 8084 notifications" 3
  wait_for dlq dlq 3
}
for run in 1 2; do
  echo "--- post $run"
  result=$(post); echo "$result"
  [ "$result" = '{"accepted":7,"rejected":1}' ] || { echo FAIL ingest; exit 1; }
  [ "$run" = 2 ] && sleep 10   # give duplicates time to show up
  check_all
done
echo "E2E PASSED"
