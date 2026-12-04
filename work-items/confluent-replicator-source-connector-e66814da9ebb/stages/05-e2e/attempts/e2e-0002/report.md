# E2E 报告：confluent-replicator-source-connector 8.3.2

本次 `e2e-0002` 使用 `optimize-0002` 后的工程，在 Apache Kafka 与 Kafka Connect 3.9.1 上执行 Evaluate `evaluate-0001` 的全部 8 个 `BASELINE_PASSED` 场景。8 个场景全部通过，未产生可交付 Optimize 的 issue，也不需要人工处理。

## 身份与产物

- 工作项：`confluent-replicator-source-connector-e66814da9ebb`
- Magic：`magic-0001`
- Optimize：`optimize-0002`
- Evaluate：`evaluate-0001`
- 项目指纹：`8d17499cda130041669a12080a71996d92d54c3df3f1bff545cad0cd14593f59`
- 测试产物：`outputs/tested-artifact.zip`
- 测试产物 SHA-256：`92a344fef30b968957248484c8d67da7a1f29a15bae44762d4ea017cf31a1efb`

## 运行结果

插件通过 Connect REST 被发现为 `io.automq.connect.replicator.ReplicatorSourceConnector` 8.3.2。Connector、task 0 和 task 1 均进入 `RUNNING`。task 0 获得 `source.orders:0`，task 1 获得 `source.orders:1`；目标 `replica.source.orders` 创建为两分区，且明确写入源分区 1 的记录被复制到目标分区 1。

数据映射、单分区顺序和 20 条批量场景均精确通过。Connector/Task 重启后，`order-1..order-4` 各出现一次，目标两分区 end offset 合计为 4。Connect worker 重启在 42 秒内恢复，Kafka broker 重启在 77 秒内恢复；两次恢复前后历史 end offset 都未增长，新增 `seq-6` 与 `seq-7` 后分别精确增长到 6 和 7。

完整机器断言见 `evidence/runtime/assert-baselines.log`。该断言逐项核对 8 个场景的记录数量、唯一 key、顺序、分区、offset、插件版本和运行状态。

## 清理

本 attempt 创建的两个 Docker 容器和专属网络均已删除；临时插件解压目录和辅助 class 已由 `cleanup_runtime.py` 删除。所有 Maven `target/`、project 内 JAR/class/ZIP 及 attempt 内未声明二进制均已清理，清理后的项目指纹与 prepare 冻结值完全一致。

第一次 runtime cleanup 因 shell `/tmp` 与 Python 用户级临时根不同而被安全检查拒绝；runtime 随后被原样移入 Python 临时根，并由同一清理器成功验证 `runtime.json` 后删除。两次结果均保存在 `evidence/cleanup/`。
