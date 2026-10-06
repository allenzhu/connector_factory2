# 动态加载验证

从本次构建的 distribution ZIP 解压得到的插件 JAR，配合 Kafka Connect 3.9.1 worker 依赖
classpath，通过 Java 17 JShell 执行 `Class.forName` 和 Connector 实例化。结果：

- `io.automq.connect.replicator.ReplicatorSourceConnector` 可加载。
- `io.automq.connect.replicator.ReplicatorSourceTask` 可加载。
- `version()` 返回 `8.3.2`。
- `taskClass()` 返回迁移后的 `io.automq.connect.replicator.ReplicatorSourceTask`。
- 原始 `io.confluent.connect.replicator.ReplicatorSourceConnector` 不可加载。

完整会话和退出码见 `dynamic-loading.log`，依赖 classpath 记录在
`dependency-classpath.txt`。
