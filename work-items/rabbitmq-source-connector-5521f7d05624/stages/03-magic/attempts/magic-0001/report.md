# RabbitMQ Source Connector Magic 报告

## 结论

Magic `magic-0001` 已完成 RabbitMQ Source Connector 1.8.11 的源码恢复、依赖收敛、包迁移、Evaluate 基线迁移和干净构建。本阶段不执行改写后的 E2E，因此成功状态不代表后续 E2E 已通过。

## 源码恢复与依赖

原始插件的两个自有 JAR 分别恢复为 `kafka-connect-rabbitmq` 和 `kafka-connect-rabbitmq-common` source module。CFR 0.152 恢复了 Connector、Task、消息转换、Header 转换和 common 配置实现；私有队列缓冲和时钟调用改写为本地 `RecordBuffer` 与 JDK 时间 API。Confluent License 专用 API、辅助 JAR 和调用路径已移除，最终 ZIP 不含这些二进制。

公开 RabbitMQ、Jackson 和 Netty 依赖由 Maven 解析，Kafka Connect API、Kafka clients 和 SLF4J API 按 worker/runtime 提供依赖处理。源码和运行时资源中的插件自有 `io.confluent.*` 实现已迁移到对应的 `io.automq.*` 包。

## 兼容性与 E2E

Evaluate 识别的 `RabbitMQSourceConnector` 和 `RabbitMQSourceTask` 均映射到迁移后的实现。Connector class lookup、`connector.class` 和 `transforms.*.type` 三组动态引用已同步。11 个行为基线场景（含两个 `NOT_APPLICABLE` 场景）全部登记在迁移契约中，测试源码位于 `e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/RabbitMQSourceE2ETest.java`，原始 Confluent runtime 仅保留在 `test-contract.yaml` 的审计元数据中。

## 构建与归一化

OpenRewrite `6.46.1` 以固定 `RemoveUnusedImports`、`AutoFormat` recipe 和四空格/120 列 style 对全 reactor 源码执行，日志显示解析失败数为 0。随后 `mvn -B clean package -DskipTests` 成功，distribution ZIP 包含两个 source module 产物及运行依赖。提交前已删除 Maven `target/` 和生成 ZIP；实际清单与日志保留在 attempt evidence。

## 后续阶段

后续应由 Optimize 进行初始工程收敛，再由 E2E 在 Kafka Connect 3.9.1 上执行全部行为基线场景。
