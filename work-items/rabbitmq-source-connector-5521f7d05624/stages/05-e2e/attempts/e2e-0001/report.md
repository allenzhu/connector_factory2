# RabbitMQ Source Connector E2E 报告

本次 `e2e-0001` 使用 Optimize `optimize-0001` 产出的项目，在 `rewritten` profile 下以 Apache Kafka/Connect 3.9.1、RabbitMQ 4.1.8 Testcontainers 执行 Evaluate 行为基线中的全部 9 个 `BASELINE_PASSED` 场景。

## 结果

- 构建：`mvn -B clean verify -DskipTests`，退出码 0。
- 测试：`mvn -B -pl e2e-tests verify`，9 tests、0 failures、0 errors、0 skipped。
- 插件发现：`io.automq.connect.rabbitmq.RabbitMQSourceConnector` 已发现，版本 1.8.11。
- Connector 与 Task：所有场景启动并达到 `RUNNING`。
- 产物：`outputs/tested-artifact.zip`，SHA-256 为 `c5222fefdbc7849df59de3022f714d4c1b28ef52314d46e8e07a1576354dc6e2`。

## 场景

数据映射、任务分配、offset 恢复、投递顺序、批处理/背压、可观测性、RabbitMQ 外部系统恢复、Connect worker 恢复和 Kafka 恢复均通过；每个场景的输入、状态和输出位于 `evidence/scenarios/`。

## 清理与完整性

Testcontainers 的 Kafka、Connect、RabbitMQ、网络和临时插件目录均已清理，清理失败数为 0。提交前会删除 project 下所有 Maven `target/`，并核对项目指纹仍为 `e470191b7013dd6aa46bbf39a4066b25f3b4acbe5cd39a6dac9b2f5ece5f505a`。
