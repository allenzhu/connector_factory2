# JDBC 10.9.9 行为分析

## 静态发现

发行包的 `manifest.json` 将所有者和支持方标为 Confluent，并声明 `sink` 与 `source`。
主插件 JAR 通过两个 Kafka Connect ServiceLoader 资源暴露
`JdbcSinkConnector`/`JdbcSourceConnector`，任务分别是 `JdbcSinkTask` 与
`JdbcSourceTask`。SQLite、PostgreSQL、SQL Server、Oracle 等驱动和多种 dialect provider
随插件目录提供。证据见 `evidence/static/package-origin.json`、
`evidence/static/service-loader.txt` 和 `evidence/static/dependencies.txt`。

## 动态策略与结果

在 Confluent `cp-kafka-connect:7.9.6`、Kafka 3.9.1 KRaft 单节点中将原 ZIP 挂载为插件
路径。REST 插件枚举发现两个 JDBC connector，两个 Connector 和各自 Task 都进入
`RUNNING`。SQLite 夹具验证了 source 增量读取、带 schema 的 record、sink 自动建表、
自动演进、offset 恢复、Connect worker 重启和 Kafka broker 重启。

动态结果保存在 `evidence/environment/` 和各场景目录。跨 Kafka 分区消费时记录顺序不是
全局单调，且只读 SQLite 目录场景在重试耗尽后失败；这些差异以 `ORIGINAL_FAILED` 保留，
没有被纳入行为基线。外部系统恢复维度标记为 `NOT_APPLICABLE`，因为本地 SQLite 不具备
可重复的网络故障注入语义。

## 未知项和影响

Oracle、SQL Server 等厂商驱动仅进行了归档和 classpath 静态确认，没有在本地运行时建立
对应数据库基线。改写阶段应优先保持每个驱动的隔离、dialect ServiceLoader 和 source
offset 协议；发布前还需补充真实外部数据库的兼容性测试。
