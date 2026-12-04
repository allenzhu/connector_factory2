# Static analysis review

- `maven-pmd-plugin:3.25.0:check` 使用 `minimumPriority=2` 对两个生产源码模块执行失败型 gate，结果为零 priority 1-2 violation。
- 最终 OpenRewrite `dryRunNoFork` 使用 Magic 相同 recipe/style，结果为 `Applying recipes would make no changes`。
- Java 17 编译成功；异步基类对 Kafka 旧 API 的 deprecation warning 保留，以避免未经行为证据的 API 迁移。
- 异常日志复核未发现 catch 中仅记录 `getMessage()` 而丢失 Throwable 的情况；本次新增的 JNDI close 日志将 Throwable 作为最后参数。
- 旧 `io.confluent.connect.jms.JmsSourceConnector` 未重新引入，实际 distribution 通过 ServiceLoader 加载 `io.automq.connect.jms.JmsSourceConnector`。
