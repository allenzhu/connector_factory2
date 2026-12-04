# JDBC Connector E2E 报告

## 结论

`e2e-0003` 在 rewritten Apache Kafka/Kafka Connect 3.9.1 runtime 中完成干净构建，并实际执行了
Evaluate 行为基线的全部九个场景及两个 contract tests。九个行为场景全部通过，attempt 状态为
`SUCCEEDED`；没有删除场景、跳过断言或扩大容差。

## 执行结果

- 构建：`mvn -B clean package -DskipTests`，退出码 0。
- 测试：`mvn -B -pl e2e-tests -am verify`，行为测试 9 个、contract tests 2 个，全部通过。
- Runtime：Apache Kafka/Kafka Connect 3.9.1，profile 为 `rewritten`。
- 插件发现：`io.automq.connect.jdbc.JdbcSourceConnector` 与 `JdbcSinkConnector` 均发现。
- 启动门禁：source/sink Connector 与至少一个 Task 均成功进入 `RUNNING`。
- 实际测试 ZIP：`outputs/tested-artifact.zip`。
- ZIP SHA-256：`572f70f93165fbec967be7235619c0d3592cb0c213dff00da0d4c2b7bd13db09`。
- 项目指纹：`f1583baafec75dce045b2295b52032a76bea3a41c2facc8e9f6d7df7ccb4ec9c`，清理后保持不变。

## 场景证据

每个场景的输入、输出、状态和时间线位于 `evidence/runtime/scenarios/`。关键结果包括：source-basic-record
输出 id=1/2；sink-auto-create 自动创建五列并写入两行；batching-backpressure 写入五行；schema-evolution
新增 category；offset-recovery 和 Connect worker recovery 均在重启后只输出新增 id=4；Kafka recovery 写入
id=5；task-assignment 与 observability-operations 均确认插件发现和 RUNNING 状态。

## 清理

Testcontainers 的 Connect、Kafka、网络、插件解压目录和 SQLite 临时目录均由测试 teardown 清理，
`evidence/runtime/environment/cleanup.json` 报告 `failure_count=0`。随后 Maven clean 删除了 project 下
所有 `target/`、JAR、class 和 ZIP；清理后的扫描均为 0，project 指纹未变化。

## 后续动作

本 attempt 无需 Optimize 修复；可进入 Publish 阶段。外部 GitHub 写入仍需人工授权。
