# E2E-JDBC-OFFSET-001 修复证据

## 原始复现

`e2e-0002` 的 `offset-recovery` 在 task restart 后没有收到新增 `id=4`。原始 worker 日志显示，旧 task 在 `JdbcSourceTask.stop()` 中先停止并等待 RecordQueue executor，随后才调用 `TableQuerierProcessor.shutdown()`；新 task 紧接着开始列校验，并在 SQLite 元数据查询中抛出 `SQLITE_CANTOPEN`。原始证据：

- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/scenarios/offset-recovery/failure.json`
- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/environment/connect-worker.log`

这说明重启窗口内旧 source querier 的 ResultSet/事务可能仍占用数据库连接，导致新 task 无法完成启动；offset 读取本身已记录为 `{incrementing=2}`。

## 最小修改

修改 `project/jdbc-connector/kafka-connect-jdbc/src/main/java/io/automq/connect/jdbc/source/JdbcSourceTask.java` 的 `stop()`：在 `engine.stop()` 发出停止信号后，立即调用 `TableQuerierProcessor.shutdown()`，再等待 executor 终止；无 executor 时保留原有 shutdown 兜底。这样会先关闭当前 querier 的 ResultSet、PreparedStatement 并提交/释放连接，再允许 Connect 启动替代 task。

未修改 offset 计算、分区键、提交策略、E2E 测试断言或基线场景。

## 修复后观测

定向命令：

`mvn -B -pl e2e-tests -am verify -Dconnector.integration=true -Dconnector.plugin.zip=<distribution ZIP> -Dconnector.runtime.profile=rewritten -Dconnector.evidence.dir=<attempt>/evidence/tests/offset-recovery -Dtest=JdbcConnectorE2ETest#offsetRecovery -Dsurefire.failIfNoSpecifiedTests=false`

退出码为 `0`，Surefire 为 `Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`。修复后结果：

- 重启前消费 `[1, 2, 3]`；
- task 重启后 connector/task 均为 `RUNNING`；
- 重启后只消费新增 `[4]`；
- 环境清理 `failure_count=0`。

证据：

- `evidence/tests/maven-offset-recovery.log`
- `evidence/tests/offset-recovery/scenarios/offset-recovery/result.json`
- `evidence/tests/offset-recovery/scenarios/offset-recovery-source/connect-status.json`
- `evidence/tests/offset-recovery/environment/cleanup.json`
