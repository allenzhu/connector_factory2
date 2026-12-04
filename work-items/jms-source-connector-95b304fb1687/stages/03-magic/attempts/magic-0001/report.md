# JMS Source Connector Magic 报告

## 结论

Magic `magic-0001` 已完成 JMS Source Connector 13.0.12 的源码恢复、依赖收敛、包迁移、Evaluate 基线迁移与干净构建。本阶段未执行改写后 E2E，因此成功状态不代表后续行为验证已经通过。

## 源码恢复

原始 `kafka-connect-jms-source-base-13.0.12.jar` 与 `kafka-connect-jms-13.0.12.jar` 分别恢复为 `kafka-connect-jms-source-base` 和 `kafka-connect-jms` 源码模块。CFR 0.152 恢复了 Connector、Task、JMS 会话、消息转换和状态管理实现；对 CFR 无法可靠重建的 `JmsConnection.close()` 异常控制流进行了人工恢复，并修正了反编译产生的 JMS 类型和泛型编译问题。

插件自有实现已从 `io.confluent.connect.jms.*` 迁移到 `io.automq.connect.jms.*`。License 管理类、License 配置与服务注册已删除，最终源码和运行时资源不再引用旧实现包或 License API。

## 依赖处置

`io.confluent:connect-utils:0.3.1` 在 Maven Central 与 Confluent Public 均返回 404，而保留逻辑仍使用字符串、校验、推荐器与重试 API，因此仅将实际需要的八个类恢复到 `kafka-connect-jms-source-base`，不保留原二进制。

运行依赖收敛为 ActiveMQ Client 5.19.4、Jakarta JMS API 2.0.3、Hawtbuf 1.11 与 Proton-J 0.33.8。Kafka Connect、Kafka clients 与 SLF4J API 由 worker 提供。最终 ZIP 不含 SLF4J 绑定、重复 JMS API、Confluent License/serializer JAR 或其他无引用的 protobuf、Gson、jose4j、reload4j、XML binding 与 annotation 依赖。

## 兼容性与 E2E 迁移

Evaluate 识别的 `JmsSourceConnector` 与 `JmsSourceTask` 均映射到迁移后的入口。JNDI 工厂与 ActiveMQ transport ServiceLoader 仍指向公共 broker 类，无需包迁移；原 LicenseValidator provider 已移除。

10 个 `BASELINE_PASSED` 场景全部迁入 `e2e-tests`，覆盖数据映射、task 分配、offset 恢复、顺序、背压、schema、可观测性以及三类故障恢复。`jms-source-error-retry-dlq` 在 Evaluate 中为 `NOT_APPLICABLE`，未伪装为行为基线。原 Confluent runtime 仅保留在 `test-contract.yaml` 的审计元数据中，迁移后的 Java/POM 固定使用 Apache Kafka 3.9.1。

## 构建与源码归一化

OpenRewrite 6.46.1 按顺序执行 `RemoveUnusedImports` 和 `AutoFormat`，使用四空格、120 列固定 style；全 reactor 解析成功、解析失败数为 0，二次运行无新增改动。随后 `mvn -B clean package -DskipTests` 成功。实际 distribution 包含两个源码模块产物及四个必要公共依赖，清单已保存到 attempt evidence；提交前生成的 `target/` 和 ZIP 会全部删除。

## 后续阶段

下一步应由 Optimize 检查初始工程问题，再由 E2E 在 Kafka Connect 3.9.1 上执行全部迁移基线。Magic 成功仅表示源码恢复、工程构建与基线迁移已满足契约。
