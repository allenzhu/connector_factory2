# JDBC Connector E2E 报告

## 结论

`e2e-0002` 在 rewritten Apache Kafka/Kafka Connect 3.9.1 runtime 中完成干净构建，并实际执行了
Evaluate 行为基线的全部 9 个场景及 2 个 contract tests。8 个行为场景通过，
`offset-recovery` 失败：source task 重启后在 100 秒消费窗口内没有产生新增 id=4 记录，故 attempt
状态为 `FAILED`。没有删除场景、跳过断言或扩大容差。

## 执行结果

- 构建：`mvn -B clean package -DskipTests`，退出码 0。
- 测试：`mvn -B -pl e2e-tests -am verify`，行为测试 9 个，失败 1 个；contract tests 2 个且全部通过。
- Runtime：Apache Kafka/Kafka Connect 3.9.1，profile 为 `rewritten`。
- 插件发现：`io.automq.connect.jdbc.JdbcSourceConnector` 与 `JdbcSinkConnector` 均发现。
- 启动门禁：source/sink Connector 与至少一个 Task 均成功进入 `RUNNING`；offset 场景在重启后未产生预期增量记录。
- 实际测试 ZIP：`outputs/tested-artifact.zip`。
- ZIP SHA-256：`10006f2ec85d72c489d6d4aa4a8108932a5ee3fbe44950e8b354f81d4119183c`。
- 项目指纹：`2dc7a1a961c5bbc7167de9a9d530a7bd4774e82d09ba3aaed140d7ccd0be8a84`，清理后应保持不变。

## 场景证据

每个场景的输入、状态和结果位于 `evidence/runtime/scenarios/`。关键结果包括：source-basic-record
输出 id=1/2；sink-auto-create 自动创建五列并写入两行；batching-backpressure 写入 5 行；schema-evolution
新增 category；Connect worker recovery 写入 id=4；Kafka recovery 写入 id=5。offset-recovery 的完整异常栈、
Connector 状态和 Surefire 报告位于 `evidence/runtime/scenarios/offset-recovery/` 与
`evidence/runtime/surefire/`。

## 清理

Testcontainers 的 Connect、Kafka、网络、插件解压目录和 SQLite 临时目录均由测试 teardown 清理，
`evidence/runtime/environment/cleanup.json` 报告 `failure_count=0`。提交前还需删除 project 下 Maven
`target/`、JAR、class 和临时 ZIP，并记录清理后的指纹。

## 后续动作

Optimize 应消费 `outputs/issues.yaml` 中的 `E2E-JDBC-OFFSET-001`，检查 rewritten source task 的
offset flush、重启重分配和新增行轮询时序。
