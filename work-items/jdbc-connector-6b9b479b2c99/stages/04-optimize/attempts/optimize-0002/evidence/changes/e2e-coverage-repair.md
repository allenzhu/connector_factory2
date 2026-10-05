# E2E 覆盖修复

本次 repair 只修改 rewritten E2E 测试夹具及其测试依赖：

- `e2e-tests/pom.xml` 增加 Kafka、Testcontainers、Jackson 和 SQLite 测试依赖。
- `e2e-tests/src/test/java/io/automq/connect/jdbc/e2e/JdbcConnectorE2ETest.java` 新增并执行
  Evaluate 基线的九个场景，覆盖 source/sink task assignment、offset/task/worker/Kafka recovery、
  batching、schema evolution、auto-create 和 observability。
- sink auto-create 的两条输入使用相同 Connect schema（首条 `note=null`），保持精确两行断言；
  worker recovery 在启动前明确删除 id=3，保持精确 `[1,2]` 基线并在重启后只验证新增 id=4。

修复后的完整运行命令和退出码见 `evidence/tests/e2e-repair-command.txt`；九个场景的真实结果见
`evidence/tests/repair1/scenarios/*/result.json`，总计 9/9 通过且 cleanup failure_count=0。
