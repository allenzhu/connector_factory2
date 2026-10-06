# Evaluate：RabbitMQ Sink Connector 1.8.11

## 目标

在原始 ZIP 上识别 Connector、配置和依赖，并生成可由后续改写产物复用的 Maven/JUnit 5/
Testcontainers 行为基线。

## 执行概要

- 原包 SHA-256：`efa2a5e1d89fc5920bf14cd0f2a104e09cd302f79476202dfc6ebc64d31d6d23`
- 包来源：Confluent
- Connector：`io.confluent.connect.rabbitmq.sink.RabbitMQSinkConnector`
- Task：`io.confluent.connect.rabbitmq.sink.RabbitMQSinkTask`
- 原始 runtime：`confluentinc/cp-kafka-connect:7.9.6`
- Kafka：3.9.1；RabbitMQ：3.13.7-management
- 最终测试：11 tests，0 failures，0 errors，0 skipped；环境 cleanup 0 failures

## 11 个维度

| 维度 | 场景 | 结果 |
|---|---|---|
| data_mapping | rabbitmq-data-mapping | BASELINE_PASSED |
| task_assignment | rabbitmq-task-assignment | BASELINE_PASSED |
| offset_recovery | rabbitmq-offset-recovery | BASELINE_PASSED |
| delivery_ordering | rabbitmq-delivery-ordering | BASELINE_PASSED |
| error_retry_dlq | rabbitmq-error-retry-dlq | BASELINE_PASSED |
| batching_backpressure | rabbitmq-batching-backpressure | BASELINE_PASSED |
| schema_evolution | rabbitmq-schema-evolution | BASELINE_PASSED |
| observability_operations | rabbitmq-observability-operations | BASELINE_PASSED |
| external_system_recovery | rabbitmq-external-system-recovery | BASELINE_PASSED |
| connect_worker_recovery | rabbitmq-connect-worker-recovery | BASELINE_PASSED |
| kafka_recovery | rabbitmq-kafka-recovery | BASELINE_PASSED |

## 关键发现

插件仅接受 byte[] value，使用 publisher confirms；Kafka key 写入 correlationId，metadata 使用固定
大写 header，用户 header 使用 `kafka-` 前缀。小批量、Task 重启、RabbitMQ 短暂中断、Connect
worker 重启和 Kafka 中断均已实际通过。静态分析还识别出 batch size 0、未路由 confirm、整批重试
重复以及 SSL 内部反射风险；这些风险没有被扩大为未经执行的行为保证。

## 输出与证据

- 分析：`outputs/analysis/`
- 场景与维度：`outputs/scenario-catalog.yaml`、`outputs/dimension-assessment.yaml`
- 可复用基线：`outputs/behavior-baseline.yaml`
- 测试工程：`outputs/e2e-tests/`
- 动态证据：`evidence/environment/`、`evidence/scenarios/`
- 静态证据：`evidence/static/`

## 下一步

Magic 阶段可使用本基线恢复工程；后续 E2E 必须以 rewritten profile 在 Kafka Connect 3.9.1 上重跑
全部 11 个基线场景。
