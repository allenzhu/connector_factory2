# RabbitMQ Source Connector Evaluate 报告

## 目标

评估 `io.confluent.connect.rabbitmq.RabbitMQSourceConnector` 1.8.11 原始发行 ZIP，
建立可复用的动态行为基线、E2E 测试工程和静态分析证据。

## 执行概要

- 工作项：`rabbitmq-source-connector-5521f7d05624`
- Evaluate attempt：`evaluate-0001`
- 源 ZIP SHA-256：`5521f7d056245c9e8b0a3adeee92ecc044d68b12f06349f78f523dbe87e2e855`
- 包来源：Confluent Commercial Connector；依据见 `evidence/static/package-origin.txt`。
- 原始运行时：`confluentinc/cp-kafka-connect:7.9.6`、Kafka 3.9.1、
  `rabbitmq:4.1.8-management-alpine`。
- 动态测试：Maven/JUnit 5，9 tests，0 failures，0 errors，退出码 0。
- 清理：Testcontainers 容器、网络和临时插件解包均已清理；见
  `evidence/environment/cleanup.json`。

## 行为维度验收

| 维度 | 结论 | 场景 |
| --- | --- | --- |
| `data_mapping` | `BASELINE_PASSED`：messageId key、bytes value、标准和自定义 headers 均已验证。 | `rabbitmq-source-data-mapping` |
| `task_assignment` | `BASELINE_PASSED`：两个 dedicated task 按队列映射到对应 topic。 | `rabbitmq-source-task-assignment` |
| `offset_recovery` | `BASELINE_PASSED`：task 重启后继续投递，重复数已记录。 | `rabbitmq-source-offset-recovery` |
| `delivery_ordering` | `BASELINE_PASSED`：单队列 first/second/third 顺序保持。 | `rabbitmq-source-delivery-ordering` |
| `error_retry_dlq` | `NOT_APPLICABLE`：连接器没有自有 DLQ/error routing 配置。 | `rabbitmq-source-error-retry-dlq` |
| `batching_backpressure` | `BASELINE_PASSED`：batch/prefetch 限制下五条消息完整交付。 | `rabbitmq-source-batching-backpressure` |
| `schema_evolution` | `NOT_APPLICABLE`：原生 value schema 固定为 bytes，不生成业务 schema。 | `rabbitmq-source-schema-evolution` |
| `observability_operations` | `BASELINE_PASSED`：REST connector/task 状态和 worker 日志可观测。 | `rabbitmq-source-observability-operations` |
| `external_system_recovery` | `BASELINE_PASSED`：RabbitMQ 暂停恢复后继续消费。 | `rabbitmq-source-external-system-recovery` |
| `connect_worker_recovery` | `BASELINE_PASSED`：Connect worker 重启后 connector/task 恢复并消费。 | `rabbitmq-source-connect-worker-recovery` |
| `kafka_recovery` | `BASELINE_PASSED`：Kafka 暂停恢复后未提交消息继续投递。 | `rabbitmq-source-kafka-recovery` |

## 关键发现

连接器使用 RabbitMQ `messageId` 作为 STRING key，消息体作为 BYTES value，并将 AMQP
属性、Envelope 和自定义 headers 映射到 `rabbitmq.*`/`rabbitmq.headers.*`。源 offset
包含队列集合和 channel-local delivery tag；恢复时 delivery tag 可能重新从 1 开始，
因此基线记录重复数而不把 tag 当作跨 channel 的全局序列。

连接器使用手工 ack、prefetch、批量队列和 RabbitMQ client 自动恢复；Confluent license
运行时类由 worker 提供，这是后续改写时需要保留的运行时边界。

## 输出与证据索引

- 静态分析：`outputs/analysis/connectors.yaml`、`configuration.yaml`、`dependencies.yaml`、
  `dynamic-loading.yaml`、`behavior-analysis.md`。
- 场景与基线：`outputs/scenario-catalog.yaml`、`dimension-assessment.yaml`、
  `behavior-baseline.yaml`、`normalization-rules.yaml`、`original-test-summary.yaml`。
- 可执行测试：`outputs/e2e-tests/pom.xml`、`test-contract.yaml` 及
  `outputs/e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/RabbitMQSourceE2ETest.java`。
- 环境证据：`evidence/environment/runtime.yaml`、`plugin-discovery.json`、
  `connect-worker.log`、`kafka.log`、`rabbitmq.log`、`cleanup.json`。
- 每个场景的原始 REST 状态、Kafka 记录和时间线位于
  `evidence/scenarios/<scenario-id>/`。

## 下一步建议

将 `outputs/behavior-baseline.yaml` 作为 Magic/后续 E2E 的验收基线；改写工程应继续使用
Kafka Connect 3.9.1 的 `rewritten` runtime profile，并重点复核 channel-local offset、
RabbitMQ 自动恢复和 Confluent worker license API 的替代方案。
