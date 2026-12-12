# Databricks Delta Lake Sink 1.1.0 行为分析

原包包含一个 Kafka Connect Sink Connector 及对应 Task。Connector 按 worker 请求的任务数生成配置。Task 启动时先初始化 S3 客户端并检查暂存桶，再打开 Databricks JDBC 会话。Java 11+ 路径加载随包分发的 Databricks JDBC 驱动，以 HTTPS 443 上的 Thrift 连接。Connect 插件扫描、配置验证、Connector 状态和 Task 状态由本次动态测试各自记录。
[evidence/static/service-loader.txt](../../evidence/static/service-loader.txt) · [evidence/static/dynamic-loading.txt](../../evidence/static/dynamic-loading.txt) · [Confluent 原包说明](https://docs.confluent.io/kafka-connectors/databricks-delta-lake-sink/current/overview.html)

Task 将记录交给重定位的 S3 Task 写为 Parquet，随后按主题、分区和文件路径构造 Databricks `COPY INTO` 语句。原包支持主题表名模板、显式主题表映射以及基于输入 schema 的自动建表选项。暂存文件和对象 tag 参与读取、清理和 `preCommit`，后者从暂存文件结束 offset 推导提交候选。上述路径来自字节码，涉及外部状态的断言仍需在真实兼容夹具中执行。
[evidence/static/behavior-bytecode.txt](../../evidence/static/behavior-bytecode.txt) · [Databricks COPY INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-copy-into)

Evaluate 使用原版 Confluent Connect worker 及本地 Kafka。LocalStack 提供 S3 桶访问夹具，Databricks 主机在隔离 worker 内指向 loopback 以测试 JDBC 拒绝边界。成功的 JDBC 会话、Parquet 导入、Delta 表行、分区顺序、offset 恢复和故障恢复需要支持 Databricks JDBC 与 `COPY INTO` 的测试端点。Databricks 文档对 `COPY INTO` 描述的是单文件重复导入语义，连接器端到端交付保证还取决于暂存、提交与恢复的完整链路。
[evidence/static/config-semantics.txt](../../evidence/static/config-semantics.txt) · [原包配置参考](https://docs.confluent.io/kafka-connectors/databricks-delta-lake-sink/current/databricks-delta-lake-sink-configs.html)
