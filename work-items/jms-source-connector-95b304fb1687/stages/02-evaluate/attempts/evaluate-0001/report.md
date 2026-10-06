# Evaluate 尝试：evaluate-0001

## 目标

对 SHA-256 为 `95b304fb1687b9aceacafede14d2ee7e369b944cdebc819ac25e541adf5829ae`
的 Confluent JMS Source Connector 13.0.12 原始 ZIP 建立可复用行为基线与双 runtime E2E 工程。

## 执行概要

- 包来源：`confluent`。包内描述明确声明 Confluent 所有权、商业支持与评估许可证。
- 原始 runtime：`confluentinc/cp-kafka-connect:7.9.6`；Kafka：`apache/kafka:3.9.1`。
- 外部系统：`apache/activemq-classic:5.18.7`，通过 JMS/JNDI 与 failover transport 连接。
- 插件发现：`io.confluent.connect.jms.JmsSourceConnector`，source，版本 `13.0.12`。
- 动态结果：10 个 JUnit/Testcontainers 场景全部通过，0 failure、0 error、0 skipped。
- 清理结果：Connect、ActiveMQ、Kafka、Docker network 与临时插件解包均已删除，失败数为 0。

## 关键发现

Connector 使用 `JmsSourceConnectorConfig` 和 `JmsSourceTask`，通过配置的 JNDI
`InitialContextFactory` 获得 broker `ConnectionFactory`。记录 key 为 JMS message ID；value
采用固定 `io.confluent.connect.jms.Value` schema，覆盖 metadata、typed properties 和多种
JMS message subtype。`batch.size` 与 `max.pending.messages` 共同限制未确认窗口，消息在 Kafka
commit 后完成 JMS 确认。

## 11 个维度

1. `data_mapping`：TextMessage body、message ID、correlation ID、JMSType、destination 和 property 均正确映射。
2. `task_assignment`：两个 task 均 RUNNING，六条 queue 消息完整投递。
3. `offset_recovery`：task restart 后继续投递，本次观察重复数为 0。
4. `delivery_ordering`：单 queue/单 task 的三条消息按 offset 0/1/2 保序。
5. `error_retry_dlq`：Connector 没有自有 DLQ 语义，判为 `NOT_APPLICABLE`；JMS retry 由恢复场景覆盖。
6. `batching_backpressure`：batch/pending 均为 2 时五条消息无丢失。
7. `schema_evolution`：TextMessage 与 BytesMessage 使用完全相同 schema，并填充各自分支。
8. `observability_operations`：REST 与 worker 日志均可定位 Connector/Task 状态。
9. `external_system_recovery`：ActiveMQ 暂停 5 秒后恢复投递。
10. `connect_worker_recovery`：Connect worker 重启后恢复 Connector/Task 与消费。
11. `kafka_recovery`：Kafka 暂停 5 秒后 pending JMS 消息完成写入。

## 范围与限制

本基线使用 ActiveMQ queue；未将 IBM MQ、TIBCO EMS、Solace、JMS topic durable/shared
subscription、MapMessage、StreamMessage 或 ObjectMessage 标记为已验证。它们需要各自的 provider
依赖、配置和独立场景。当前基线不存在 `BLOCKED` 或 `ORIGINAL_FAILED`。

## 输出与证据

- 静态分析：`outputs/analysis/` 与 `evidence/static/`
- 行为目录：`outputs/scenario-catalog.yaml`
- 可复用基线：`outputs/behavior-baseline.yaml`
- 测试工程：`outputs/e2e-tests/`
- 环境与完整日志：`evidence/environment/`
- 每场景 REST、Kafka 记录与时间线：`evidence/scenarios/`

## 下一步

本 Evaluate attempt 可供 Magic 阶段冻结引用。后续改写产物必须在 `rewritten` profile、Kafka
Connect 3.9.1 上重跑全部 `BASELINE_PASSED` 场景；不得把未覆盖的 provider/topic 行为推断为兼容。
