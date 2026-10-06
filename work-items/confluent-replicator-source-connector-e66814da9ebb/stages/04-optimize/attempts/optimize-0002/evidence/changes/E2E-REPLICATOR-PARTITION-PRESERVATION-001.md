# E2E-REPLICATOR-PARTITION-PRESERVATION-001

`e2e-0001` 证明源 `source.orders` 有两个分区，但目标
`replica.source.orders` 被 broker 自动创建为单分区，源 partition 1 无法投递。

本次修复在 Connector 完成源 metadata 发现后、生成 Task 配置前，使用目标集群 Admin API：

- 按重命名后的目标 topic 聚合源分区数；
- `topic.auto.create=true` 时显式创建缺失 topic；
- `topic.preserve.partitions=true` 时扩展分区不足的既有 topic；
- 操作后重新读取 metadata 并验证目标分区数；
- 不保留分区时向 Connect 返回 `null` 目标分区，由 producer 正常分区。

`ReplicatorRepairRegressionTest.plansDestinationTopicsWithEverySourcePartition` 固定验证两分区
`source.orders` 会要求两分区目标，同时保留另一 topic 的独立分区规划。完整单测见
`evidence/tests/unit-tests.log`，构建与 distribution 验证分别见
`evidence/build/maven-clean-verify.log` 和 `evidence/distribution/distribution-validation.log`。
