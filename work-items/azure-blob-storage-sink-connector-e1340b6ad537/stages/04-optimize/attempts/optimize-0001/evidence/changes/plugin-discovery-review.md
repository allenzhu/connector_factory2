# 插件发现与动态入口审查

工程没有新增 ServiceLoader descriptor。Kafka Connect 3.9.1 `WorkerConfig` 的默认 `plugin.discovery` 为 `HYBRID_WARN`，会同时进行反射扫描与 ServiceLoader 扫描；Magic 迁移的 E2E worker 未覆盖该默认值，因此当前 distribution 仍可通过反射扫描发现 Connector。

ZIP-only JShell 验证覆盖以下内容：

- Connector 与 Task 可加载、可无参实例化，且 `taskClass()` 指向迁移后的 Task。
- Avro、ByteArray、JSON、Parquet 四个 Format 可加载且保留期望构造签名。
- 两个 credentials provider 可加载、可无参实例化并实现所需接口。
- 八个旧的私有 `io.confluent.*` 入口均不可加载。

若部署方显式把 `plugin.discovery` 改为 `service_load`，需要另行提供 ServiceLoader metadata；该模式不属于 Evaluate 固定基线或本次 Optimize 输入。
