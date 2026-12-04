# Evaluate 报告：s3-sink-connector

## 目标

在本次 Init 冻结的原始 `confluentinc-kafka-connect-s3-12.1.13.zip` 上重新建立可复用的 Kafka Connect S3 Sink 行为基线，并生成后续改写使用的 E2E 测试工程。

## 执行概要

- 工作项：`s3-sink-connector-315c0ab43524`
- Attempt：`evaluate-0002`
- 上游：`init-0002`
- 源 ZIP SHA-256：`315c0ab43524d75a078cb33780adbad90cc6c8aa648fd38712e848d14efea485`
- 包来源：Confluent；manifest 的 owner、support、license、组件类型与官方下载 URI 一致。
- 原始运行时：`confluentinc/cp-kafka-connect:7.9.6`；Connect REST 报告 `7.9.6-ccs`；Kafka 使用 `3.9.1`。
- 外部系统夹具：`minio/minio:RELEASE.2025-05-24T17-08-30Z`。
- 候选模式：11 个场景全部执行，10 个通过，`s3-error-retry-dlq` 失败，命令退出码 `1`。
- 默认基线门禁：10 个基线场景通过，1 个 `ORIGINAL_FAILED` 场景显式跳过，命令退出码 `0`。
- 结果：`SUCCEEDED`；10 个 `BASELINE_PASSED`，1 个 `ORIGINAL_FAILED`，0 个 `BLOCKED`。

## 关键发现

1. `/connector-plugins` 发现 `io.confluent.connect.s3.S3SinkConnector` 版本 `12.1.13`，Connector 和 Task 均在匹配包来源的运行时中成功启动。
2. ByteArray、JSON、DefaultPartitioner、flush 阈值、任务分配、offset、投递顺序、MinIO/Connect/Kafka 恢复均由本次动态运行验证。
3. `behavior.on.null.values=FAIL`、`errors.tolerance=all` 和 DLQ 同时配置时，null 记录仍使 Task 进入 FAILED，后续有效记录未写入 S3。完整 Connect trace 已保留，该场景分类为 `ORIGINAL_FAILED`，不进入行为基线。
4. 最终测试工程默认只执行基线场景，断言失败会传播为 Maven 失败；可用 `connector.include.original-failures=true` 显式复现原包失败候选。
5. 源 ZIP 不包含 Kafka clients、Connect API 或 runtime JAR；这些 API 由 worker 提供。主 Connector 由 plugin path 类扫描发现，依赖包仍含 AWS、Jackson、Hadoop 和 Schema Registry SPI。

## 11 个行为维度

| 维度 | 场景 | 结论 |
| --- | --- | --- |
| data_mapping | s3-basic-write | 通过，三条记录和分区路径一致 |
| task_assignment | s3-task-assignment | 通过，两个 Task 分区隔离 |
| offset_recovery | s3-offset-recovery | 通过，Task 重启后无重复 |
| delivery_ordering | s3-delivery-ordering | 通过，分区内顺序保持 |
| error_retry_dlq | s3-error-retry-dlq | 原始失败，Task 因 null FAIL 退出 |
| batching_backpressure | s3-batching-backpressure | 通过，flush.size 阈值生效 |
| schema_evolution | s3-schema-evolution | 通过，新增字段保留 |
| observability_operations | s3-observability-operations | 通过，REST、日志和对象可观测 |
| external_system_recovery | s3-external-system-recovery | 通过，MinIO 恢复后重试成功 |
| connect_worker_recovery | s3-connect-worker-recovery | 通过，worker 重启后继续写入 |
| kafka_recovery | s3-kafka-recovery | 通过，Kafka 恢复后继续消费 |

## 证据索引

- 静态分析：`outputs/analysis/` 与 `evidence/static/`
- 行为目录和基线：`outputs/scenario-catalog.yaml`、`outputs/behavior-baseline.yaml`
- 可执行工程：`outputs/e2e-tests/`
- 原始运行摘要：`outputs/original-test-summary.yaml`
- 环境、版本、命令和清理：`evidence/environment/`
- REST 状态、对象内容、故障时间线和完整失败栈：`evidence/scenarios/`

## 未覆盖范围与下一步

本次基线没有把真实 AWS、Avro/Parquet、SSE 或 IAM 角色链视为已验证行为。Magic/Optimize 应保持 10 个通过场景的对象命名、分区、flush、顺序、恢复和 JSON schema 行为，并把 null/DLQ 场景的原始失败作为明确的非基线观测。
