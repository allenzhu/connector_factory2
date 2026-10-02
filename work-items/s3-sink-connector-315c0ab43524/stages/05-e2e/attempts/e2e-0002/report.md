# S3 Sink Connector E2E 报告

## 结论

`e2e-0002` 在 Apache Kafka 3.9.1 和 Apache Kafka Connect 3.9.1 上通过全部十个 Evaluate 行为基线场景。插件被 Connect 正确发现，Connector 和至少一个 Task 均成功启动；双分区场景实际启动两个 Task。

## 输入链

- Evaluate：`evaluate-0002`
- Magic：`magic-0002`
- Optimize：`optimize-0002`
- 工程指纹：`40bc12ab7da071347051b1a8d4b882e1444847881a25d03a38b002dbea7e8437`
- Runtime profile：`rewritten`

## 构建与产物

干净构建成功并生成 distribution ZIP。测试直接引用归档后的同一文件 `outputs/tested-artifact.zip`，测试完成后没有重新构建替代产物。

- SHA-256：`d651d469e6e70c6574356ac6119ae2b3662dd275d3b8a256f12e89aafca1a5f0`
- ZIP 条目数：174
- ZIP 完整性：通过
- 构建日志：`evidence/build/maven.log`
- E2E 日志：`evidence/runtime/maven-e2e.log`

## 场景结果

十个基线场景全部 `PASSED`：基础写入、任务分配、offset 恢复、分区内顺序、批处理背压、schema 演进、可观测性、MinIO 恢复、Connect worker 恢复和 Kafka 恢复。Surefire 汇总为 10 次测试、0 failures、0 errors、0 skipped。

## 清理与安全

Connect、Kafka、MinIO 容器、Testcontainers 网络及临时插件解压目录均已删除，运行时清理失败数为 0。Maven `target/` 已全部清理，工程中未保留 JAR、class 或临时 ZIP；清理后工程指纹与准备阶段一致。测试凭据和日志中的敏感字段已脱敏。

## Issue

本轮没有 E2E issue，不需要人工动作。
