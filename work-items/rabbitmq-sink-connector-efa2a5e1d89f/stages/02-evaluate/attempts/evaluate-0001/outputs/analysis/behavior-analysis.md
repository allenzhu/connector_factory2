# RabbitMQ Sink 行为分析

## 静态发现

该发行包包含 `RabbitMQSinkConnector` 和 `RabbitMQSinkTask`，依赖 Kafka Connect 的
`plugin.path` 类扫描发现，不提供 Connector ServiceLoader 文件。Task 为每个实例建立一个
RabbitMQ connection/channel，启用 publisher confirms，按配置批量逐条发布，并在 `put()`
返回前等待整批确认。字节码证据见 `evidence/static/connector-bytecode.txt`。

Kafka record value 必须是 `byte[]`。Kafka key 可写入 AMQP `correlationId`；topic、partition、
offset 可写入固定大写 headers；用户 header 会以 `kafka-` 为前缀。动态场景验证了这些映射和
PERSISTENT delivery mode，见 `evidence/scenarios/rabbitmq-data-mapping/result.json`。

## 动态验证策略

原 ZIP 在 `confluentinc/cp-kafka-connect:7.9.6` 中运行，Broker 固定为 Kafka 3.9.1，
外部系统使用 `rabbitmq:3.13.7-management`。测试预先声明 exchange、queue 与 binding，通过
Connect REST 创建 Connector，再由 Kafka producer 输入固定记录、RabbitMQ client 读取最终
消息。环境、镜像和插件发现证据位于 `evidence/environment/`。

11 个维度均执行了候选场景。RabbitMQ 暂停、Connect worker 重启和 Kafka 暂停均在容器层注入，
恢复后再次检查 Connector/Task 状态与最终消息。默认门禁执行 11 个测试且全部通过。

## 风险与未知项

- `rabbitmq.publish.max.batch.size=0` 的静态路径可能无限循环；为避免测试进程失控，本次没有执行
  该危险输入，基线仅冻结正值 `2`。
- 未绑定 routing key 可能被 broker confirm 但静默丢弃；本次基线只冻结预先存在的有效 binding。
- publisher confirm 不确定时整批重试，可能形成重复；本次短暂暂停 RabbitMQ 的观测没有出现
  重复，但基线不承诺 exactly-once。
- SSL/EXTERNAL 需要证书夹具且使用 Kafka 内部反射；本次 PLAINTEXT 基线不扩张为 TLS 兼容性声明。

这些未冻结风险不阻塞已执行的本地 RabbitMQ 基线，但后续改写实现必须保持当前通过场景，并在
需要扩大支持面时新增独立测试。
