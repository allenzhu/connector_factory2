# 行为分析

## 静态发现

原始 ZIP 是 Confluent 发布的 `kafka-connect-gcs` 11.0.20。主入口为
`io.confluent.connect.gcs.GcsSinkConnector`，Task 为 `GcsSinkTask`。Connector 通过
`plugin.path` 类扫描发现，Task 根据 `storage.class`、`format.class`、
`partitioner.class` 和 `gcs.credentials.provider.class` 动态构造实现。完整依据见
`evidence/static/package-origin.txt`、`connector-bytecode.txt`、`configdef.txt` 与
`dynamic-loading.txt`。

发行包内含 235 个 JAR。连接器组件使用 `io.confluent` 坐标；GCS 客户端为
`com.google.cloud:google-cloud-storage:1.112.0`，同时包含 Avro、Parquet、Hadoop、
Jackson 与认证依赖。Kafka Connect API 与 Kafka clients 由 worker 提供，详见
`evidence/static/dependencies.txt`。

## 动态验证策略

原包固定在 `confluentinc/cp-kafka-connect:7.9.6` 中执行，Kafka 为 3.9.1，外部对象
存储使用 `fsouza/fake-gcs-server:1.52.3`。原始 GCS 客户端未提供可配置 emulator host；
测试因此在临时插件解包目录动态编译一个 `GcsStorage` 子类，仅覆盖客户端 endpoint 并使用
`NoCredentials`。该 adapter 不改变 Connector、Task、格式、分区、批处理、offset 或恢复
逻辑，不持久化到 Evaluate 输出，并在每轮运行结束时删除。环境与清理证据见
`evidence/environment/runtime.json` 和 `cleanup.json`。

候选命令执行全部 11 个场景。基础映射、双 Task 分配、Task offset 恢复、顺序、批处理、
schema 演进、可观测性、外部系统恢复、Connect worker 恢复和 Kafka 恢复均通过。将 tombstone
配置为 `FAIL` 并启用 worker DLQ 后，Task 仍以 `DataException` 失败，且后续有效记录未写入；
该场景按 `ORIGINAL_FAILED` 保存，不进入默认基线。随后默认门禁重新运行 10 个基线场景，
结果为 0 failure、0 error、1 skipped。

## 未知项与影响

测试未连接真实 GCP 账户，因此不评价 IAM、区域性、配额、计费与 Google 托管服务 SLA；
这些不是当前本地行为基线的阻塞项。模拟器覆盖 JSON API、对象写入、列举、读取与故障注入，
足以验证本次记录映射、分区、批处理和恢复语义。凭据值从未写入 evidence。

`gcs-error-retry-dlq` 的失败是原插件在已成功启动的匹配 runtime 中可重复观测到的行为，
不是环境阻塞，因此记录为 `ORIGINAL_FAILED` 而不是 `BLOCKED`。其余 10 个动态通过场景构成
后续改写产物必须复用的行为基线。
