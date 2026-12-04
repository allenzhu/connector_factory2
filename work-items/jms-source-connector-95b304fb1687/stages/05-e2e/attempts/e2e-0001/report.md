# JMS Source Connector E2E 报告

本次 `e2e-0001` 使用 `optimize-0001` 后的工程与 rewritten runtime，在 Apache Kafka 和 Kafka Connect 3.9.1、ActiveMQ Classic 5.18.7 上执行 Evaluate 的全部 10 个 `BASELINE_PASSED` 场景。

## 结果

- 状态：`SUCCEEDED`
- Maven E2E：10 tests，0 failures，0 errors，0 skipped
- 插件：成功发现 `io.automq.connect.jms.JmsSourceConnector` 13.0.12
- 启动门禁：Connector 和至少一个 Task 均成功进入 `RUNNING`
- 实际测试 ZIP：`outputs/tested-artifact.zip`
- ZIP SHA-256：`2780b634028495839c9c282fe03f9af3c9b4d5ed4b23b534d2c3de9140838a5f`
- 工程指纹：`4c55bb7eff3230611bbcd30038ed4e3bd831c440eb7dedb0a87b7ebb372655b6`

覆盖了数据映射、双 Task 分配、Task offset 恢复、顺序交付、批次/背压、稳定 schema、运行可观测性、ActiveMQ 恢复、Connect worker 恢复和 Kafka 恢复。Evaluate 中唯一的 `NOT_APPLICABLE` 场景 `jms-source-error-retry-dlq` 不属于本次门禁，未纳入测试集合。

## 构建与产物

`mvn -B clean verify` 成功生成 distribution ZIP，随后将同一文件固定为 `outputs/tested-artifact.zip` 并用于完整 E2E；测试结束后没有重新构建替代产物。ZIP 完整性、内容清单、依赖树和构建日志位于 `evidence/build/`。

## 运行时与清理

测试使用 `apache/kafka:3.9.1` 同时提供 Kafka 与 Apache Connect runtime，并使用 `apache/activemq-classic:5.18.7`。Connect、ActiveMQ、Kafka 容器、测试网络和临时插件解压目录全部停止并移除，`failure_count=0`。Maven `target/` 及 project 内的 JAR、class 和临时 ZIP 已清除。

## 问题与人工动作

未发现行为差异，`outputs/issues.yaml` 为空；无需人工动作。
