# Evaluate 报告：s3-sink-connector

## 目标

在原始 `confluentinc-kafka-connect-s3-12.1.13.zip` 上建立可复用的 Kafka Connect S3 Sink 行为基线，并生成后续改写 E2E 测试工程。

## 执行概要

- 工作项：`s3-sink-connector-315c0ab43524`
- Attempt：`evaluate-0001`
- 源 ZIP SHA-256：`315c0ab43524d75a078cb33780adbad90cc6c8aa648fd38712e848d14efea485`
- 包来源：Confluent（manifest owner/support/license 和官方来源证据一致）
- 原始运行时：`confluentinc/cp-kafka-connect:7.9.6`，Kafka `3.9.1`
- 外部系统夹具：`minio/minio:RELEASE.2025-05-24T17-08-30Z`
- 测试命令退出码：`0`；JUnit 执行 11 个场景且测试工程无框架级失败。
- 结果：`SUCCEEDED`；10 个 `BASELINE_PASSED`，1 个 `ORIGINAL_FAILED`，0 个 `BLOCKED`。

## 关键发现

1. `/connector-plugins` 发现 `io.confluent.connect.s3.S3SinkConnector`，Connector 和至少一个 Task 均进入 RUNNING。
2. ByteArray、JSON 格式、DefaultPartitioner、flush 阈值、offset/worker/Kafka/MinIO 恢复均在原包上得到动态证据。
3. 配置 `behavior.on.null.values=FAIL`、`errors.tolerance=all` 和 DLQ 的候选场景实际使 Task FAILED，REST trace 明确报告 null valued records not writeable；该差异保留为 `ORIGINAL_FAILED`，没有纳入基线。
4. 测试工程保留 `original` 与 `rewritten` profile，ZIP 仅通过 `connector.plugin.zip` 从运行时路径注入。

## 11 个行为维度

| 维度 | 场景 | 结论 |
| --- | --- | --- |
| data_mapping | s3-basic-write | 通过，三条记录和分区路径一致 |
| task_assignment | s3-task-assignment | 通过，两个 Task 分区隔离 |
| offset_recovery | s3-offset-recovery | 通过，重启后无重复 |
| delivery_ordering | s3-delivery-ordering | 通过，分区内顺序保持 |
| error_retry_dlq | s3-error-retry-dlq | 原始失败，Task 因 null FAIL 退出 |
| batching_backpressure | s3-batching-backpressure | 通过，flush.size 阈值生效 |
| schema_evolution | s3-schema-evolution | 通过，新增字段保留 |
| observability_operations | s3-observability-operations | 通过，REST/日志/对象可观测 |
| external_system_recovery | s3-external-system-recovery | 通过，MinIO 恢复后重试成功 |
| connect_worker_recovery | s3-connect-worker-recovery | 通过，worker 重启后继续写入 |
| kafka_recovery | s3-kafka-recovery | 通过，Kafka 恢复后继续消费 |

## 输出与证据索引

- 静态分析：`outputs/analysis/`
- 行为目录和基线：`outputs/scenario-catalog.yaml`、`outputs/behavior-baseline.yaml`
- 可执行工程：`outputs/e2e-tests/pom.xml`、`outputs/e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/S3SinkE2ETest.java`
- 原始运行摘要：`outputs/original-test-summary.yaml`
- 环境和清理：`evidence/environment/runtime.json`、`evidence/environment/connect-worker.log`、`evidence/environment/cleanup.json`
- 各场景 REST、对象内容和失败栈：`evidence/scenarios/`

## 下一步建议

Magic/Optimize 应优先保持 10 个已通过场景的对象命名、分区、flush、顺序、恢复和 JSON schema 行为，并明确决定是否兼容 null/DLQ 场景的原始失败语义。真实 AWS、Avro/Parquet、SSE 和 IAM 凭据链仍需后续专项验证。
