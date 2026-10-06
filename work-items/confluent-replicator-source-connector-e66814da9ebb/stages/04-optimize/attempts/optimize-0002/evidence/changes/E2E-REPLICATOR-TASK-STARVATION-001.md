# E2E-REPLICATOR-TASK-STARVATION-001

`e2e-0001` 中 Task 1 同时负责 `source.orders-1` 与 `source.batch-0`。前者被投递到不存在的
目标 partition 1，Connect producer 长时间等待 metadata，导致同一 Task 中可投递的 batch
分区也无法推进。

该问题是目标分区缺失的下游效应。本次在 Task 启动前同步并验证全部目标 topic 分区，避免
产生发往不存在分区的 `SourceRecord`，从根因上消除 producer metadata 阻塞。分区规划回归
由 `ReplicatorRepairRegressionTest.plansDestinationTopicsWithEverySourcePartition` 覆盖；四项
单测均通过，见 `evidence/tests/unit-tests.log`。目标 topic 创建、扩容和最终分区验证均在
Connector 返回 task 配置前同步完成。
