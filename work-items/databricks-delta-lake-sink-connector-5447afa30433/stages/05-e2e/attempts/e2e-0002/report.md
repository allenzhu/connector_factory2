# Databricks Delta Lake Sink Connector 端到端复验

改写分发包在 Apache Kafka 和 Kafka Connect 3.9.1 上通过全部 11 个冻结行为场景。 Maven 实际退出 0，两个 JUnit 测试均通过。

使用修复后的分发 ZIP，Connect REST 发现插件，Connector 和两个 Task 进入 RUNNING。外部条件由 LocalStack S3、本地 HTTPS Thrift 和实际 Delta 表实现。

| 场景 | 实测结果 |
| --- | --- |
| [`delta-batching-backpressure`](evidence/scenarios/delta-batching-backpressure.json) | COPY 延迟期间维持 6 行且 Kafka offset 为 5、1，排空后达到 9 行且 offset 为 8、1。 |
| [`delta-delivery-ordering`](evidence/scenarios/delta-delivery-ordering.json) | 从实际暂存 Parquet 读取的分区 0 顺序为 101、102，分区 1 为 201。 |
| [`delta-error-retry`](evidence/scenarios/delta-error-retry.json) | 捕获提交前的 ProtocolChangedException，重试落表且 id=104 仅出现一次。Delta 共 5 行，Kafka offset 为 4、1。 |
| [`delta-external-recovery`](evidence/scenarios/delta-external-recovery.json) | 捕获真实 Delta 持久提交后的注入错误，随后的 COPY 跳过同一文件，id=105 仅有一行。Delta 共 6 行，Kafka offset 为 5、1。 |
| [`delta-initial-write`](evidence/scenarios/delta-initial-write.json) | 实际 Delta 返回 3 行，ID、消息和分区均匹配。两个分区的 Parquet 均存在，Kafka offset 为 2、1。 |
| [`delta-invalid-address`](evidence/scenarios/delta-invalid-address.json) | 实际 HTTP 200 验证响应在 delta.lake.host.name 与 delta.lake.http.path 分别返回配置错误。 |
| [`delta-kafka-recovery`](evidence/scenarios/delta-kafka-recovery.json) | broker 解冻后写入 id=203，旧数据保持唯一。Delta 共 11 行，Kafka offset 为 8、3。 |
| [`delta-offset-recovery`](evidence/scenarios/delta-offset-recovery.json) | 重启 Task 后保留三行且新增 id=103，Kafka offset 由 2、1 变为 3、1。 |
| [`delta-schema-evolution`](evidence/scenarios/delta-schema-evolution.json) | 实际 COPY 请求未指定 mergeSchema，夹具拒绝新增字段并使受影响 Task FAILED，Delta 保持原 schema 与完整的 11 行。 |
| [`delta-task-assignment`](evidence/scenarios/delta-task-assignment.json) | Connector 与两个 Task 均进入 RUNNING。Kafka 消费组实测两个成员分别分配分区 0、1。 |
| [`delta-worker-recovery`](evidence/scenarios/delta-worker-recovery.json) | 替换容器的 ID 不同，两个 Task 恢复并写入 id=202。Delta 共 10 行，Kafka offset 为 8、2。 |

schema 场景中的预期 Task 失败来自固定 schema 拒绝，历史 Evaluate 的 offset 安全场景属于 `ORIGINAL_FAILED`。本次另外记录到被拒绝的 id=204 未落表，而分区 1 的 offset 从 3 前进到 4。本次为本地服务的端到端结果。

## 构建与受测文件

- 工程指纹为 `c73b9430df16ec324e7f479ea7978cb741a7af29dc2f8398b7f6a0ceab3cd841`。
- [实际受测 ZIP](outputs/tested-artifact.zip) 的 SHA-256 为 `1e089d4781d73b296de8012f4260715a2266be93303f74b04a48addd398f27d5`。
- [Maven 构建和分发清单](evidence/build/maven.log)、[JUnit 结果](evidence/runtime/junit-results.json)、[运行资源清理](evidence/cleanup/verified.txt)。
