# Dynamic loading verification

从本次实际构建的 distribution ZIP 解压插件 JAR，配合 Kafka Connect 3.9.1 runtime
classpath，通过 Java 17 JShell 验证：

- `io.automq.connect.replicator.ReplicatorSourceConnector` 可加载；
- `io.automq.connect.replicator.ReplicatorSourceTask` 可加载；
- Connector `version()` 返回 `8.3.2`；
- `taskClass()` 返回迁移后的 `io.automq.connect.replicator.ReplicatorSourceTask`；
- 原 `io.confluent.connect.replicator.ReplicatorSourceConnector` 不可加载。

完整会话见 `evidence/compatibility/dynamic-loading.log`，依赖 classpath 见
`evidence/compatibility/dependency-classpath.txt`。
