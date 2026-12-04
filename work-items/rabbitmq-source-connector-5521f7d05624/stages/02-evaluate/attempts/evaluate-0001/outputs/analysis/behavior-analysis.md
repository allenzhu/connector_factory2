# RabbitMQ Source 行为分析

## 静态发现

归档被判定为 Confluent Commercial Connector，主入口是
`io.confluent.connect.rabbitmq.RabbitMQSourceConnector`，任务类是
`io.confluent.connect.rabbitmq.RabbitMQSourceTask`。入口、配置和依赖依据见
`evidence/static/package-origin.txt`、`evidence/static/configdef.txt` 和
`evidence/static/dependencies.txt`。ZIP 没有 Connector ServiceLoader 描述文件，
由 Kafka Connect plugin classpath 扫描和 `connector.class` 配置发现。

`SourceRecordBuilder` 使用 RabbitMQ `messageId` 作为 STRING key，消息体作为
BYTES value，并以队列列表和 AMQP delivery tag 构造 source partition/offset。
消息属性、Envelope 和自定义 headers 全部映射到 `rabbitmq.*` 或
`rabbitmq.headers.*`。任务使用手工 ack、prefetch、批量队列和 RabbitMQ Java
client 的自动恢复；详细字节码观察见 `evidence/static/bytecode-observations.txt`。

## 动态策略与结果

原始 ZIP 在 `confluentinc/cp-kafka-connect:7.9.6`、Kafka 3.9.1 和
`rabbitmq:4.1.8-management-alpine` 中运行。测试工程通过临时 plugin.path 解压
ZIP，使用 Connect REST 创建独立连接器，RabbitMQ Java client 注入消息，并以 Kafka
consumer 捕获 key/value/header/offset。实际环境和插件发现结果见
`evidence/environment/runtime.yaml`、`evidence/environment/plugin-discovery.json`；
完整 worker 日志见 `evidence/environment/connect-worker.log`。

9 个候选场景均在原始包上通过：数据映射、任务分配、重启后的投递、队列顺序、批量、
可观测性、RabbitMQ 暂停恢复、Connect worker 重启恢复和 Kafka 暂停恢复。错误重试/DLQ
和 schema evolution 对该 source connector 不适用：插件只产生原始 bytes，不实现 DLQ
路由或 schema 生成；判断依据保存在对应场景 evidence。所有容器、网络和临时解包在
测试结束时清理，清理记录见 `evidence/environment/cleanup.json`。
