# Confluent Replicator 8.3.2 行为分析

## 静态发现

发行包由 Confluent, Inc. 发布，主入口是
`io.confluent.connect.replicator.ReplicatorSourceConnector`，任务实现是
`io.confluent.connect.replicator.ReplicatorSourceTask`。Connector 没有专用的
ServiceLoader 描述符，由 Connect 的反射扫描发现。REST ConfigDef 共返回 182 个配置项，
其中 Replicator 特有配置覆盖源/目标 Kafka、topic 筛选和重命名、offset 翻译、provenance
header、Schema Registry 与许可证。证据见 `evidence/static/` 和
`evidence/environment/config-validation.json`。

ZIP 同时携带 8.3.2 Kafka/Connect 组件。在契约指定的
`confluentinc/cp-kafka-connect:7.9.6` worker 中扫描 bundled
`connect-transforms-8.3.2-ce.jar` 时，多种 SMT 因缺少
`ConfigDef.ValidList.anyNonDuplicateValues(boolean, boolean)` 抛出完整
`NoSuchMethodError`。这是可复现的原包兼容失败，不是凭据或环境阻塞；核心 Replicator
Connector/Task 后续仍被发现并成功运行。完整栈在
`evidence/environment/connect-worker.log`。

## 动态验证策略

原 ZIP 只在 Evaluate 临时 runtime 解包，并以只读插件目录挂载到 Confluent 7.9.6
Connect 容器。使用一个 KRaft Kafka 容器同时提供不同 topic 命名空间作为源与目标，
避免外部凭据；配置 `topic.rename.format=replica.${topic}` 防止回环。该配置下完成：

- 原始 ZIP 的发现、Connector 与 Task 启动；
- key/value/header 和 provenance header 映射；
- 两分区到两个 task 的稳定分配；
- Connector restart 后 offset 恢复且没有重复；
- 单分区顺序、20 条批量、Connect worker restart 和 Kafka broker restart；
- REST status 与 worker/broker 日志可观测性。

原始人工探测证据位于 `evidence/scenarios/`。同一行为被编码到
`outputs/e2e-tests/` 的 Maven、JUnit 5、Testcontainers 工程，并通过
`connector.plugin.zip` 和 `connector.runtime.profile` 参数复用。

## 未纳入基线的范围

本基线使用 ByteArrayConverter，不启用 Schema Registry，因此 schema evolution 标为
`NOT_APPLICABLE`；Replicator 的唯一外部系统就是 Kafka，非 Kafka 外部系统恢复同样标为
`NOT_APPLICABLE`。Connector-specific DLQ 不存在，通用 Connect error/DLQ 行为不作为
Replicator 特有基线。bundled SMT 二进制不兼容标为 `ORIGINAL_FAILED`，不会在改写产物
门禁中要求复制这个失败。

## 结论

核心复制路径满足 Evaluate 成功门槛：原包已发现，Connector 和两个 Task 均启动，8 个
可复用场景在原包上通过，11 个维度全部完成分类且无 `BLOCKED`。兼容失败作为原始行为
证据保留，不进入 `behavior-baseline.yaml`。
