# E2E-REPLICATOR-OFFSET-RECOVERY-001

`e2e-0001` 证明 Connector、Worker 或 Broker 重启后，Task 只依赖未提交 offset 的独立
KafkaConsumer group，因此从 `earliest` 重放已成功交付的记录。

本次修复在 `offset.start=connect` 时读取 `SourceTaskContext.offsetStorageReader()`。每个固定
assignment 使用与 `SourceRecord.sourcePartition` 完全相同的 `topic`/`partition` key 查找
Kafka Connect 已提交 offset，并在第一次 poll 前 seek 到 `offset + 1`。缺失 offset 仍按既有
reset 策略启动；无效持久化 offset 会显式失败，避免静默重复。

`ReplicatorRepairRegressionTest.resumesAfterTheLastOffsetCommittedByKafkaConnect` 使用 Kafka
`MockConsumer` 验证已提交 offset 17 会恢复到 18。完整单测见
`evidence/tests/unit-tests.log`；静态分析和动态加载见 `evidence/static/spotbugs-high.log` 与
`evidence/compatibility/dynamic-loading.log`。
