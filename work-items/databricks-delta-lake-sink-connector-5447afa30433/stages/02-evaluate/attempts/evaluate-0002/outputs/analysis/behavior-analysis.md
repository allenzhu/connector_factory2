# Databricks Delta Lake Sink 1.1.0 行为分析

原包包含一组 Kafka Connect Sink Connector 和 Task。任务数由 worker 配置决定。两个 Task 在 Confluent Connect 7.9.6 中打开本地 HTTPS Thrift 会话，Kafka 消费组报告每个 Task 分配到一个分区。会话由原包内 Databricks JDBC 3.4.5 发起，测试端点返回相同家族的协议版本。

[evidence/static/service-loader.txt](../../evidence/static/service-loader.txt) · [Task 与 RPC 状态](../../evidence/scenarios/delta-task-start.json) · [Kafka 消费组分配](../../evidence/scenarios/delta-task-assignment.json)

Task 将结构化记录写为 Parquet 并上传 S3，随后按主题、分区和文件路径生成 `COPY INTO`。Auto-create 将输入字段映射为 Delta SQL 列并增加整型分区列。实测 LocalStack 接收暂存对象，测试端点读取其原始 Parquet 数据并写入 Delta 事务。断言从 Delta 表直接读取行、字段类型和提交版本，从 Kafka Admin 读取已提交的消费组 offset。

[原包 SQL 字节码](../../evidence/static/behavior-bytecode.txt) · [初次写入](../../evidence/scenarios/delta-initial-write.json) · [分区内暂存顺序](../../evidence/scenarios/delta-delivery-ordering.json) · [Databricks COPY INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-copy-into)

重启 Task 后重发的 COPY 会跳过已加载的对象。模拟真实 Delta 写入后的响应失败时，重试仍仅保留一条新记录。夹具将已加载源文件路径和数据写在同一次 Delta 事务中。生产 Databricks 的权限、调度和网络可用性需要另行验证。

[Task 重启](../../evidence/scenarios/delta-offset-recovery.json) · [提交后重试](../../evidence/scenarios/delta-external-recovery.json) · [夹具范围](../e2e-tests/fixture/README.md)

固定 schema 拒绝新字段后，Task 失败且 Delta 表保持 11 行。Kafka 分区 offset 仍发生推进。失败前 分区 0 为 8、分区 1 为 3，失败后 分区 0 为 8、分区 1 为 4。这项原插件行为由 Kafka Admin 实测，具体失败由本地兼容夹具注入。

[永久 SQL 失败证据](../../evidence/scenarios/delta-schema-evolution.json)
