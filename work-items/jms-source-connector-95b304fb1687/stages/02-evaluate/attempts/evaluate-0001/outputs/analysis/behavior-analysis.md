# JMS Source 静态与动态行为分析

## 包身份与入口

发行包的 `manifest.json` 明确给出 Confluent 所有权、商业支持和评估许可证，Maven
坐标为 `io.confluent:kafka-connect-jms:13.0.12`。Connect 7.9.6 的插件扫描实际发现
`io.confluent.connect.jms.JmsSourceConnector`，类型为 source、版本为 13.0.12；其
Task 为 `io.confluent.connect.jms.JmsSourceTask`。证据见
`evidence/static/package-origin.txt`、`evidence/static/service-loader.txt` 和
`evidence/environment/plugin-discovery.json`。

## 配置与加载

`JmsSourceConnectorConfig.main` 在 Confluent 7.9.6 classpath 上输出了完整 ConfigDef。
JNDI factory、provider URL、destination、Kafka topic 和许可 topic bootstrap servers
为主要必填输入；凭据和许可证字段均按敏感值处理。JNDI 通过
`java.naming.factory.initial` 动态加载 broker provider，ActiveMQ transport 又依赖其
`META-INF/services` 资源，因此改写后必须保留资源发现和插件类加载边界。完整输出见
`evidence/static/configdef.txt` 与 `evidence/static/dynamic-loading.txt`。

## 记录模型

字节码表明 `RecordConverter` 使用固定的 `io.confluent.connect.jms.Key` 和
`io.confluent.connect.jms.Value` schema。key 取 JMS message ID；value 保存 message ID、
message type、timestamp、delivery mode、correlation ID、reply-to、destination、
redelivered、type、expiration、priority、typed properties，并按 Text/Bytes/Map/Stream/
Object message 填充对应字段。原包动态测试进一步验证 TextMessage 的 text、correlation ID、
JMSType 和 string property 映射，并验证 TextMessage 与 BytesMessage 共用完全相同的 schema。
证据见 `evidence/static/bytecode-observations.txt`、
`evidence/scenarios/jms-source-data-mapping/result.json` 和
`evidence/scenarios/jms-source-schema-evolution/result.json`。

## 投递、确认与恢复

每个 task 都创建独立 JMS consumer；queue 模式下两个 task 作为竞争消费者运行。消息在
Kafka commit 后确认，`max.pending.messages` 限制未确认窗口，`batch.size` 和
`max.poll.duration` 控制批次关闭。原包在 task restart 后继续投递且本次观察无重复；
ActiveMQ、Connect worker 和 Kafka 各暂停或重启一次后均恢复。相关原始记录、offset、
REST 状态和时间线位于 `evidence/scenarios/`，worker、broker 和 Kafka 日志位于
`evidence/environment/`。

## 错误与未知项

Connector 提供 `behavior.on.error=IGNORE|FAIL` 与 `max.retry.time`，但没有 connector 自有
DLQ 路由、DLQ topic 或错误记录 schema；Connect worker 的通用 errors/DLQ 配置不属于该
插件自身行为。因此本次将 `error_retry_dlq` 判为 `NOT_APPLICABLE`，同时由外部系统恢复场景
覆盖可重试连接故障。未测试 topic durable/shared subscription、MapMessage、StreamMessage、
ObjectMessage 以及具体厂商（IBM MQ、TIBCO EMS、Solace）的 provider 差异；这些不阻塞已建立的
ActiveMQ queue 行为基线，但后续扩展兼容面时需新增独立场景。
