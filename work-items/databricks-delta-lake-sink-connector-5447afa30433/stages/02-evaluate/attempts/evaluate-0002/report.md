# Databricks Delta Lake Sink 1.1.0 原始插件评估

## 执行结果

未修改原始 ZIP 在本地 HTTPS Thrift、S3 和真实 Delta 表上通过 11 个行为场景。

Kafka 使用 3.9.1，原发行包使用 Confluent Kafka Connect 7.9.6。Connect 中的原驱动以 HTTPS Thrift 打开两个会话，两个 Task 各获得一个 Kafka 分区。LocalStack 处理 S3 请求，端点用 PyArrow 读取实际暂存 Parquet，用 delta-rs 执行真实本地 Delta 事务，测试通过 Kafka Admin 实际读取消费组 offset。

## 行为场景

| 行为维度 | 实测结果 | 证据 |
| --- | --- | --- |
| `data_mapping` | 目标 Delta 实际 3 行，id、message 与 partition 全部匹配。 | [`delta-initial-write`](evidence/scenarios/delta-initial-write.json) |
| `task_assignment` | Task 0 和 Task 1 为 RUNNING，两个消费成员分别持有分区 0 和 1。 | [`delta-task-assignment`](evidence/scenarios/delta-task-assignment.json) |
| `offset_recovery` | 目标 Delta 为 4 行。重启前 分区 0 为 2、分区 1 为 1，重启后 分区 0 为 3、分区 1 为 1。 | [`delta-offset-recovery`](evidence/scenarios/delta-offset-recovery.json) |
| `delivery_ordering` | 实际暂存文件中，分区 0 的读出顺序为 101、102，分区 1 为 201。 | [`delta-delivery-ordering`](evidence/scenarios/delta-delivery-ordering.json) |
| `error_retry_dlq` | 观测到提交前错误及重试后的真实 Delta 事务，目标表 5 行，分区 0 为 4、分区 1 为 1。 | [`delta-error-retry`](evidence/scenarios/delta-error-retry.json) |
| `batching_backpressure` | 延迟期间 分区 0 为 5、分区 1 为 1，排空后 分区 0 为 8、分区 1 为 1，Delta 目标行数由 6 增至 9。 | [`delta-batching-backpressure`](evidence/scenarios/delta-batching-backpressure.json) |
| `schema_evolution` | 观测到 COPY SQL 沿用无 mergeSchema 的原版形式，端点拒绝 extra，受影响 Task 变为 FAILED。真实 Delta 表保持原 schema 和 11 行。 | [`delta-schema-evolution`](evidence/scenarios/delta-schema-evolution.json) |
| `observability_operations` | 配置校验返回 HTTP 200，两个预期配置键均含错误。监控依据另见指标分析。 | [`delta-invalid-address`](evidence/scenarios/delta-invalid-address.json) |
| `external_system_recovery` | 观察到 COPY 提交后错误及至少一次已加载文件跳过。目标表 6 行，分区 0 为 5、分区 1 为 1。 | [`delta-external-recovery`](evidence/scenarios/delta-external-recovery.json) |
| `connect_worker_recovery` | 新容器接管并生成 Delta 第 10 行。替换前 分区 0 为 8、分区 1 为 1，替换后 分区 0 为 8、分区 1 为 2。 | [`delta-worker-recovery`](evidence/scenarios/delta-worker-recovery.json) |
| `kafka_recovery` | 目标表增加到 11 行。暂停前 分区 0 为 8、分区 1 为 2，恢复后 分区 0 为 8、分区 1 为 3。 | [`delta-kafka-recovery`](evidence/scenarios/delta-kafka-recovery.json) |

## 原版未通过的额外检查

固定 schema 拒绝含新增字段的 COPY 后，受影响 Task 进入 FAILED，Delta 表无 id=204。Kafka 在失败前 分区 0 为 8、分区 1 为 3，失败后 分区 0 为 8、分区 1 为 4。该场景登记为 ORIGINAL_FAILED，并排除在成功行为基线之外。现场由本地夹具触发，结果描述实际原版客户端行为。
[固定 schema 拒绝和 Kafka offsets](evidence/scenarios/delta-schema-evolution.json)

## 可重复执行与覆盖范围

本地端点实现原插件使用的 SQL 和 Thrift 子集。提交后错误由测试端点生成，已加载文件路径由同一次 Delta 事务持久记录。验证覆盖 connector 的客户端重试、写入、已加载文件重放和消费恢复。生产 Databricks 的服务调度、认证、访问控制和性能各自需要真实环境验证。Kafka 恢复场景覆盖单 broker 暂停和恢复，错误场景覆盖可重试 SQL 错误。

[Maven 命令](evidence/environment/maven-original-command.txt) · [实际输出](evidence/environment/maven-original.log) · [测试工程](outputs/e2e-tests/fixture/README.md) · [监控分析](outputs/analysis/metrics-analysis.md) · [资源清理](evidence/environment/post-run-resources.txt)
