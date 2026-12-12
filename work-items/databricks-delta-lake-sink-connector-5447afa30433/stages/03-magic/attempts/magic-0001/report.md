# Databricks Delta Lake Sink Connector 源码改写

基于 Evaluate 的 `evaluate-0002`，恢复 Delta Sink 的配置、Connector、Task、JDBC 调用和 S3 暂存。原包的入口实现现位于 `io.automq.connect.databricks.deltalake`，并已加入 SinkConnector ServiceLoader。

- 源模块复原内嵌的 36 个 S3 暂存顶层类。
- 存储模块恢复了 29 个配置、分区和 schema 处理类。另恢复两个 Avro 转换相关类，字节级输入对照覆盖 direct ByteBuffer 和 FIXED Decimal。
- 公开 Maven 依赖提供原版 Databricks JDBC 3.4.5。改写工程使用 Kafka 和 Kafka Connect 3.9.1。
- 已迁移 11 个原包通过的本地行为场景，保留 HTTPS Thrift、S3 Parquet、Delta 事务和 Kafka offset 断言。

Maven 干净构建生成分发 ZIP，分发清单和 SHA-256 已记录。该 ZIP 为阶段构建产物，后续 E2E 会重新构建并保存实际接受测试的同一份 ZIP。

[构建日志](evidence/build/maven.log) · [分发内容](evidence/build/distribution-contents.txt) · [测试迁移](outputs/e2e-migration.yaml)
