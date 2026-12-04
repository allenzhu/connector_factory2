# Replicator Source Connector E2E 报告

本次 `e2e-0001` 使用实际构建并保存的 `outputs/tested-artifact.zip`，在
`rewritten` profile 下启动 Apache Kafka 3.9.1 和 Apache Kafka Connect 3.9.1。
未启动或依赖原始 `cp-kafka-connect` 镜像。

## 结果

- 干净构建成功，distribution ZIP 完整性检查通过。
- Maven rewritten 测试运行 2 个迁移 smoke tests，均通过；随后使用独立 Apache
  Kafka/Connect runtime 执行 task 冻结的全部 8 个行为场景。
- 插件 `io.automq.connect.replicator.ReplicatorSourceConnector` 8.3.2 被发现，Connector
  与两个 Task 成功启动并达到 `RUNNING`。
- 场景结果：3 个 `PASSED`，5 个 `FAILED`，无跳过或放宽断言。

## 关键差异

目标 topic 没有按源 topic 的 partition 数建立，导致源 partition 1 的记录不能交付；
Task 重启、Connect worker 重启和 Kafka broker 重启时未从 Connect source offset 恢复，
会从 earliest 重放历史记录；与不可投递 partition 共用同一 Task 的 batch partition 也未推进。
结构化修复项位于 `outputs/issues.yaml`。

## 清理与完整性

本次创建的 Kafka、Connect 容器和专属网络均已停止并删除，临时插件解包目录已清理。
工程下 Maven `target/`、JAR、class 和临时 ZIP 均已删除；回算项目指纹仍为
`48aa801f6bf9850aed39b369a0a0f47cc370b21e90b2caf24dafc72aa6aa4395`。
本 attempt 未触发 Optimize repair 或 Publish。
