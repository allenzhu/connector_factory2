#!/usr/bin/env bash
set -euo pipefail

attempt="/Users/jiezhu/github/connector_factory2/work-items/confluent-replicator-source-connector-e66814da9ebb/stages/05-e2e/attempts/e2e-0002"
scenarios="$attempt/evidence/scenarios"

expect_record_count() {
  local file="$1"
  local expected="$2"
  local actual
  actual="$(awk '/^Partition:/ {count++} END {print count + 0}' "$file")"
  test "$actual" = "$expected"
}

expect_key_once() {
  local file="$1"
  local field="$2"
  local key="$3"
  local actual
  actual="$(awk -F '\t' -v field="$field" -v key="$key" '$1 ~ /^Partition:/ && $field == key {count++} END {print count + 0}' "$file")"
  test "$actual" = "1"
}

byte_log="$scenarios/replicator-byte-mapping/consume.log"
expect_record_count "$byte_log" 2
expect_key_once "$byte_log" 4 order-1
expect_key_once "$byte_log" 4 order-2
grep -F 'trace:trace-1' "$byte_log" | grep -F $'\torder-1\t{"id":1}' >/dev/null
grep -F 'trace:trace-2' "$byte_log" | grep -F $'\torder-2\t{"id":2}' >/dev/null
grep -E '__replicator_id:source\.orders,[01],[0-9]+' "$byte_log" >/dev/null
echo 'PASS replicator-byte-mapping'

task_configs="$scenarios/replicator-task-assignment/task-configs.json"
jq -e '
  length == 2 and
  ([.[].config."assigned.partitions" | split(",")[]] as $partitions |
    ($partitions | map(select(. == "source.orders:0")) | length) == 1 and
    ($partitions | map(select(. == "source.orders:1")) | length) == 1)
' "$task_configs" >/dev/null
test "$(grep -c 'Partition: ' "$scenarios/replicator-task-assignment/destination-topic.txt")" = "2"
grep -F 'topic=source.orders partition=1 offset=0' "$scenarios/replicator-task-assignment/partition-one-produce.log" >/dev/null
echo 'PASS replicator-task-assignment'

offset_log="$scenarios/replicator-offset-recovery/after-restart-consume.log"
expect_record_count "$offset_log" 4
for key in order-1 order-2 order-3 order-4; do
  expect_key_once "$offset_log" 4 "$key"
done
awk -F ':' '{sum += $3} END {exit !(sum == 4)}' "$scenarios/replicator-offset-recovery/destination-end-offsets.txt"
jq -e '.connector.state == "RUNNING" and (.tasks | length == 2) and ([.tasks[].state] | all(. == "RUNNING"))' \
  "$scenarios/replicator-offset-recovery/status-after-restart.json" >/dev/null
echo 'PASS replicator-offset-recovery'

ordering_log="$scenarios/replicator-partition-ordering/consume.log"
expect_record_count "$ordering_log" 5
test "$(awk -F '\t' '/^Partition:/ {print $3}' "$ordering_log" | paste -sd, -)" = 'seq-1,seq-2,seq-3,seq-4,seq-5'
grep -Fx 'replica.source.ordered:0:5' "$scenarios/replicator-partition-ordering/destination-end-offsets.txt" >/dev/null
echo 'PASS replicator-partition-ordering'

batch_log="$scenarios/replicator-batch-twenty/consume.log"
expect_record_count "$batch_log" 20
for number in $(seq 1 20); do
  expect_key_once "$batch_log" 3 "batch-$number"
done
grep -Fx 'replica.source.batch:0:20' "$scenarios/replicator-batch-twenty/destination-end-offsets.txt" >/dev/null
jq -e '.connector.state == "RUNNING" and (.tasks | length == 2) and ([.tasks[].state] | all(. == "RUNNING"))' \
  "$scenarios/replicator-batch-twenty/status.json" >/dev/null
echo 'PASS replicator-batch-twenty'

jq -e 'any(.[]; .class == "io.automq.connect.replicator.ReplicatorSourceConnector" and .type == "source" and .version == "8.3.2")' \
  "$scenarios/replicator-status-and-logs/connector-plugins.json" >/dev/null
jq -e '.connector.state == "RUNNING" and (.tasks | length == 2) and ([.tasks[].state] | all(. == "RUNNING"))' \
  "$scenarios/replicator-status-and-logs/status.json" >/dev/null
grep -F 'Started replication task 0 with 2 assignments' "$scenarios/replicator-status-and-logs/key-log-events.txt" >/dev/null
grep -F 'Started replication task 1 with 2 assignments' "$scenarios/replicator-status-and-logs/key-log-events.txt" >/dev/null
echo 'PASS replicator-status-and-logs'

worker_log="$scenarios/replicator-worker-restart/consume-after.log"
expect_record_count "$worker_log" 6
test "$(awk -F '\t' '/^Partition:/ {print $3}' "$worker_log" | paste -sd, -)" = 'seq-1,seq-2,seq-3,seq-4,seq-5,seq-6'
grep -Fx 'replica.source.ordered:0:5' "$scenarios/replicator-worker-restart/end-offsets-before-seq6.txt" >/dev/null
grep -Fx 'replica.source.ordered:0:6' "$scenarios/replicator-worker-restart/end-offsets-after.txt" >/dev/null
jq -e '.connector.state == "RUNNING" and (.tasks | length == 2) and ([.tasks[].state] | all(. == "RUNNING"))' \
  "$scenarios/replicator-worker-restart/status-after.json" >/dev/null
echo 'PASS replicator-worker-restart'

kafka_log="$scenarios/replicator-kafka-restart/consume-after.log"
expect_record_count "$kafka_log" 7
test "$(awk -F '\t' '/^Partition:/ {print $3}' "$kafka_log" | paste -sd, -)" = 'seq-1,seq-2,seq-3,seq-4,seq-5,seq-6,seq-7'
grep -Fx 'replica.source.ordered:0:6' "$scenarios/replicator-kafka-restart/end-offsets-before-seq7.txt" >/dev/null
grep -Fx 'replica.source.ordered:0:7' "$scenarios/replicator-kafka-restart/end-offsets-after.txt" >/dev/null
jq -e '.connector.state == "RUNNING" and (.tasks | length == 2) and ([.tasks[].state] | all(. == "RUNNING"))' \
  "$scenarios/replicator-kafka-restart/final-status.json" >/dev/null
echo 'PASS replicator-kafka-restart'

actual_sha="$(LC_ALL=C shasum -a 256 "$attempt/outputs/tested-artifact.zip" | awk '{print $1}')"
expected_sha="$(tr -d '\n' < "$attempt/outputs/tested-artifact.zip.sha256")"
test "$actual_sha" = "$expected_sha"
echo "PASS tested-artifact $actual_sha"
