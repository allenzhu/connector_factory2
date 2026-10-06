# 评估尝试（Evaluate）：evaluate-0001

## 目标

在与发行来源匹配的 Confluent Kafka Connect runtime 中，对原始
`confluentinc-kafka-connect-http-1.7.14.zip` 完成静态分析和可复用行为基线评估。

## 执行概要

- 结果：`SUCCEEDED`
- 源 ZIP SHA-256：`9e31841a34a0ce7264db295599aa01bda4c7498ab10ba9ecb02001beb142711a`
- 原始 runtime：`confluentinc/cp-kafka-connect:7.9.6` + Kafka `3.9.1`
- 外部系统：同一 Testcontainers 网络内的 `python:3.12-alpine` HTTP 模拟器
- Maven/JUnit/Testcontainers：11 个测试执行，进程退出码 0
- 场景：8 个 `BASELINE_PASSED`、3 个 `ORIGINAL_FAILED`、0 个 `BLOCKED`

插件通过 Connect REST `/connector-plugins` 被发现，`HttpSinkConnector` 和至少一个
`HttpSinkTask` 进入 `RUNNING`。由于原始包的 Task 依赖 Log4j Core，而 Confluent worker
隔离类路径未暴露该类，测试在临时解包目录补入匹配的 worker runtime jars；临时目录和
容器均在测试后清理，未改变源 ZIP 指纹，未把二进制写入 attempt 输出。

## 关键发现

- 字符串 body 映射、两任务分区分配、Task/worker/Kafka 恢复、HTTP 500 重试、JSON schema
  演进和 REST/日志观测在原始 ZIP 上通过。
- `batch.max.size`/顺序候选的预设聚合断言未通过：首个可见请求只含一条记录，证据保留为
  `ORIGINAL_FAILED`，没有把未验证语义纳入基线。
- HTTP 外部服务持续 500 后恢复场景在观察窗口内没有 200，保留为 `ORIGINAL_FAILED`。
- 未执行需要真实 OAuth、代理、TLS 私钥、DLQ reporter 或公网服务凭据的变体；这些配置
  风险已在静态动态加载分析中记录，未虚构成功。

## 11 个行为维度

| 维度 | 场景 | 结论 |
| --- | --- | --- |
| data_mapping | http-basic-mapping | BASELINE_PASSED |
| task_assignment | http-task-assignment | BASELINE_PASSED |
| offset_recovery | http-offset-recovery | BASELINE_PASSED |
| delivery_ordering | http-delivery-ordering | ORIGINAL_FAILED |
| error_retry_dlq | http-error-retry | BASELINE_PASSED（未覆盖 DLQ） |
| batching_backpressure | http-batching | ORIGINAL_FAILED |
| schema_evolution | http-schema-evolution | BASELINE_PASSED |
| observability_operations | http-observability | BASELINE_PASSED |
| external_system_recovery | http-external-recovery | ORIGINAL_FAILED |
| connect_worker_recovery | http-worker-recovery | BASELINE_PASSED |
| kafka_recovery | http-kafka-recovery | BASELINE_PASSED |

## 输出与证据

- 静态分析：`outputs/analysis/`
- 机器可读维度与场景：`outputs/dimension-assessment.yaml`、`outputs/scenario-catalog.yaml`
- 行为基线：`outputs/behavior-baseline.yaml`
- 可执行测试工程：`outputs/e2e-tests/`
- 原始运行摘要：`outputs/original-test-summary.yaml`
- 环境、插件发现、worker 日志、清理记录：`evidence/environment/`
- 场景请求体、状态和失败栈：`evidence/scenarios/`

## 下一步建议

Magic 阶段应迁移 8 个 `BASELINE_PASSED` 场景及其断言；保留 3 个 `ORIGINAL_FAILED` 场景
作为差异记录，不得在 rewritten runtime 中默认宣称通过。重点复核批键/批刷新语义和外部
HTTP 长时故障后的重试窗口。
