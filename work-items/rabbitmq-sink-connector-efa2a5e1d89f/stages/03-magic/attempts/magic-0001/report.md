# Magic 阶段报告

本次 `magic-0001` 基于固定的 Evaluate `evaluate-0001` 成功链恢复并构建 RabbitMQ Sink Connector 1.8.11。原始 ZIP 指纹为 `efa2a5e1d89fc5920bf14cd0f2a104e09cd302f79476202dfc6ebc64d31d6d23`。

源码恢复覆盖两个插件自有 JAR。`kafka-connect-rabbitmq-common` 恢复公共连接配置、协议和验证实现，`kafka-connect-rabbitmq-sink` 恢复 Connector、Task、sink 配置和验证实现；两个原 JAR 分别对应独立源码模块。Connector 与 Task 入口迁移为 `io.automq.connect.rabbitmq.sink.RabbitMQSinkConnector` 和 `io.automq.connect.rabbitmq.sink.RabbitMQSinkTask`。

原 Task 仍实际依赖 `connect-utils-0.3.2` 的即时重试路径，但该坐标在 Maven Central 和 Confluent Public 均返回 404。因此本次只按实际使用范围恢复 `RetryPolicy`、`RetryCondition`、`RetryPolicyException` 和 `RetryCountExceeded`，迁移到 `io.automq.connect.utils.retry` 并编入 sink 模块；未宣称完整替代整个私有 JAR。重试次数、异常判定、无退避和耗尽后的异常类型均保留。License manager 与 License 配置已删除，`connect-licensing-extensions` 归类为 License；`common-utils` 和 `connect-ak-non-public` 无保留引用，未进入最终工程或分发包。

Evaluate 的十一个 `BASELINE_PASSED` 场景全部迁入 E2E 工程，场景、夹具、输入、操作、观察窗口和断言保持不变。重写测试只运行 Apache Kafka 与 Kafka Connect 3.9.1；`cp-kafka-connect` 只保留在 `test-contract.yaml` 的原始运行时审计元数据中，不存在可执行分支。

全 reactor 使用 OpenRewrite 6.46.1 的 `RemoveUnusedImports` 和 `AutoFormat` 完成源码归一化，退出码为 0、解析失败数为 0；最终源码通过四空格、120 列、无制表符和旧包名门禁。随后干净 Maven 构建成功，两个源码模块 JAR 均进入 distribution，迁移后的四个 retry class 位于 sink JAR，原 `connect-utils-0.3.2.jar` 不在 ZIP 中。保存实际清单后已删除所有 `target/`、二进制产物和一次性 Rewrite 配置。

项目指纹为 `72cdffd7e3c42d88707d43db4ccce653886fcef2938a3f19770a41f2cd89ae2a`。

状态：`SUCCEEDED`。Magic 只证明源码恢复、依赖收敛、包迁移、基线迁移和构建契约通过；完整行为仍由后续 E2E 阶段验证。本 attempt 未触发 Optimize、E2E 或 Publish。
