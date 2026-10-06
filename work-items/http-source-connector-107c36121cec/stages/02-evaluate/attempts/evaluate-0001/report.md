# Evaluate：Confluent HTTP Source 1.0.5

## 目标

对工作项 `http-source-connector-107c36121cec` 的原始 ZIP 建立可复用行为基线。本 attempt 只执行 Evaluate，引用上游 `init-0001`，未触发 Magic 或任何下游阶段。

## 执行概要

- 发行来源：Confluent 商业发行包。
- 原始运行时：`confluentinc/cp-kafka-connect:7.9.6`。
- Kafka：`apache/kafka:3.9.1`。
- 外部系统：隔离的 `python:3.13-alpine` HTTP/1.1 fixture。
- 原 ZIP SHA-256：`107c36121cec7e445722c5a3e1817f8fc2e2e36e89d189404cbd6dcc56e66ff8`。
- 结果：11 个 JUnit 场景全部通过，0 failure、0 error、0 skipped；清理 failure_count=0。

实际 Connector 为 `io.confluent.connect.http.HttpSourceConnector`，Task 为 `io.confluent.connect.http.HttpSourceTask`。发行包 quickstart 使用了不存在的旧类名，测试工程已使用运行时验证过的实际 FQCN。

## 11 个维度

| 维度 | 场景 | 结果 |
| --- | --- | --- |
| data_mapping | http-data-mapping | BASELINE_PASSED |
| task_assignment | http-task-assignment | BASELINE_PASSED |
| offset_recovery | http-offset-recovery | BASELINE_PASSED |
| delivery_ordering | http-delivery-ordering | BASELINE_PASSED |
| error_retry_dlq | http-error-retry-dlq | BASELINE_PASSED |
| batching_backpressure | http-batching-backpressure | BASELINE_PASSED |
| schema_evolution | http-schema-evolution | BASELINE_PASSED |
| observability_operations | http-observability-operations | BASELINE_PASSED |
| external_system_recovery | http-external-system-recovery | BASELINE_PASSED |
| connect_worker_recovery | http-connect-worker-recovery | BASELINE_PASSED |
| kafka_recovery | http-kafka-recovery | BASELINE_PASSED |

## 关键发现

原插件支持 simple incrementing、chaining 和 cursor pagination offset。动态基线验证了 JSON 映射、entity 到 Task/topic 的分配、CH​​AINING offset 恢复、单响应顺序、带 JSON body 的 HTTP 500 重试、跨 poll batch 排空、schema evolution、REST/日志可观测性以及 HTTP/Connect/Kafka 故障恢复。

静态分析发现两个尚未纳入通过基线的负向风险：无 response entity 的非 2xx 响应可能绕过状态检查；未检查的 JSON/offset 解析异常可能保留 in-flight slot。后续 E2E 应专门验证。包内 license 文档还与多个实际 JAR 版本不一致，依赖恢复应以实际 JAR 元数据为准。

## 输出与证据

- 机器契约：`outputs/scenario-catalog.yaml`、`dimension-assessment.yaml`、`behavior-baseline.yaml`、`original-test-summary.yaml`。
- 可复用测试：`outputs/e2e-tests/`，通过 `connector.plugin.zip` 和 `connector.runtime.profile` 选择待测 ZIP 与运行时。
- 静态证据：`evidence/static/`。
- 动态证据：`evidence/environment/` 与 `evidence/scenarios/`，包含命令、退出码、运行时版本、worker/Kafka/fixture 日志、REST 状态、请求、records 和时间线。

## 下一步

Evaluate 已成功，可由 Orchestrator 启动独立 Magic attempt。建议后续 E2E 增加空 entity 错误响应、无效 JSON/offset、cursor 空页和特殊模板 replacement 的负向场景。
