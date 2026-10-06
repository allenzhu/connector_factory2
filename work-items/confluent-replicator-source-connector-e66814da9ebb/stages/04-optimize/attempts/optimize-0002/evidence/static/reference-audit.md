# Static source audit

审计排除 Maven `target/` 并覆盖整个 Magic 项目。结果：

- 没有 `io.confluent` 或 `com.confluent` 旧包引用；
- 没有仅记录 `Throwable.getMessage()` 的 warn/error 调用；
- 所有新增异常传播均保留原异常作为 cause；
- 现有三个异常日志调用均把 `Throwable` 作为 logger 最后参数；
- Connector、Task 和 ByteArrayConverter 动态入口仍为 `io.automq` 包；
- 本次没有修改凭据、令牌或敏感请求 payload 的日志行为。

SpotBugs 4.9.8.3 Max/High 对四个生产模块报告 0 BugInstance、0 Error，完整结果见
`evidence/static/spotbugs-high.log`。
