# S3 Source Connector E2E 报告

## 结果

状态：`SUCCEEDED`

在 rewritten profile 下使用 Apache Kafka 3.9.1、Apache Kafka Connect 3.9.1 和 MinIO 执行了 Evaluate 冻结的全部 11 个 `BASELINE_PASSED` 场景。Surefire 结果为 11 tests、0 failures、0 errors、0 skipped；插件可发现，Connector 和至少一个 Task 均成功进入 `RUNNING`。

## 构建与产物

- 干净构建：`mvn -B clean verify -DskipTests`，退出码 0。
- 实际测试 ZIP：`outputs/tested-artifact.zip`。
- ZIP 大小：89,653,013 bytes；内容条目 168；完整性检查通过。
- SHA-256：`21e4df32abbe3c5ae5c6060a52f64cae6946811d6f2db115fa59df0909eb8770`。
- 测试源 ZIP 与保存 ZIP 已用逐字节比较确认一致。

## 场景

数据映射、双 Task 分配、offset 恢复、对象内顺序、错误主题、批处理背压、schema 演进、可观测性、MinIO 恢复、Connect worker 恢复和 Kafka 恢复全部通过。各场景的输入、状态、记录、offset、header 和时间线位于 `evidence/scenarios/`。

## 清理

测试创建的 Connect、MinIO、Kafka 容器、Docker 网络和临时插件解压目录均已清理，失败计数为 0。Maven `target/` 在提交前删除；清理后项目指纹再次核对为 prepare 冻结值。

## 人工动作

无。
