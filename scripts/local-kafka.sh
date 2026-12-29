#!/usr/bin/env bash
# Dedicated loopback KRaft broker for the integration suite. KAFKA_HOME points to Apache Kafka 3.9.
set -euo pipefail
: "${KAFKA_HOME:?Set KAFKA_HOME to a Kafka 3.9 distribution}"
work=$(mktemp -d)
export LOG_DIR="$work/logs"
export KAFKA_HEAP_OPTS="-Xms128m -Xmx384m"
broker_pid=
cleanup() {
  if [[ -n "$broker_pid" ]]; then
    kill "$broker_pid" 2>/dev/null || true
    wait "$broker_pid" || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
read -r port control < <(node --input-type=module <<'JS'
import {createServer} from 'node:net'
import {once} from 'node:events'
const listeners = [createServer(),createServer()]
await Promise.all(listeners.map(s => once(s.listen(0,'127.0.0.1'),'listening')))
console.log(...listeners.map(s => s.address().port))
for (const s of listeners) s.close()
JS
)
cat > "$work/broker.properties" <<CONFIG
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$control
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$control
advertised.listeners=PLAINTEXT://127.0.0.1:$port
controller.listener.names=CONTROLLER
log.dirs=$work/data
offsets.topic.replication.factor=1
offsets.topic.num.partitions=2
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
CONFIG
"$KAFKA_HOME/bin/kafka-storage.sh" format -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$work/broker.properties"
"$KAFKA_HOME/bin/kafka-server-start.sh" "$work/broker.properties" > "$work/server.log" 2>&1 &
broker_pid=$!
for i in {1..120}; do
  if grep -q 'Kafka Server started' "$work/server.log"; then
    KAFKA_BROKERS="127.0.0.1:$port" npm run test:kafka
    exit
  fi
  if ! kill -0 "$broker_pid" 2>/dev/null; then break; fi
  sleep 0.25
done
tail -80 "$work/server.log"
exit 1
