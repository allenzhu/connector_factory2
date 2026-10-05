# Google Cloud Storage Sink Connector E2E 报告

- 工作项：`google-cloud-storage-sink-connector-4463cf3a6e3a`
- Attempt：`e2e-0001`
- 状态：`SUCCEEDED`
- 项目指纹：`7f7886053df9216f46a66d14c7e0e928b3617ae45aa06c5cf12ef83481b92d92`
- 实测产物 SHA-256：`2b8b14809cf59f299d1109b6edf5445e64706ed0799fb5bc4dbe7fdcbba272c8`

## 结论

干净构建成功，迁移后的 E2E 模块在 Apache Kafka 和 Apache Kafka Connect 3.9.1 上完成全部 10 个 Evaluate `BASELINE_PASSED` 场景。Surefire 结果为 10 次执行、0 失败、0 错误、0 跳过。Evaluate 标记为 `ORIGINAL_FAILED` 的 `gcs-error-retry-dlq` 未进入本次门禁，也未添加任何新场景。

## 启动门禁

`io.automq.connect.gcs.GcsSinkConnector` 以 sink 插件被发现，版本为 11.0.20。每个场景的 Connector 均进入 `RUNNING`，至少一个 Task 启动；`gcs-task-assignment` 启动两个 `RUNNING` Task。Connect REST 根端点报告版本 3.9.1。

## 场景结果

| 场景 | 结果 | 核心观测 |
| --- | --- | --- |
| `gcs-basic-write` | PASSED | 单一 offset 0 对象按序包含 alpha、beta、gamma。 |
| `gcs-batching-backpressure` | PASSED | flush.size 前无对象，第三条后一次提交三条记录。 |
| `gcs-connect-worker-recovery` | PASSED | worker 重启后恢复 RUNNING，offset 0/1 连续且无重复。 |
| `gcs-delivery-ordering` | PASSED | first、second、third 顺序保持不变。 |
| `gcs-external-system-recovery` | PASSED | fake GCS 恢复后重试成功且内容不变。 |
| `gcs-kafka-recovery` | PASSED | Kafka 恢复后继续消费并写入对象。 |
| `gcs-observability-operations` | PASSED | REST 状态、日志名称和对象内容均符合基线。 |
| `gcs-offset-recovery` | PASSED | Task 重启后从 offset 1 继续，无重复。 |
| `gcs-schema-evolution` | PASSED | v1/v2 字段和值完整保留。 |
| `gcs-task-assignment` | PASSED | 两个 RUNNING Task 分别处理 partition 0 和 1。 |

## 产物与证据

实际传给测试命令的 ZIP 原样保存为 `outputs/tested-artifact.zip`，复制前后字节比较一致，ZIP 完整性和 SHA-256 均已复核。构建、运行时、Connect worker、Kafka、fake GCS、每场景配置/状态/结果/时间线以及 Surefire 报告均保存在 `evidence/`。

## 清理

Testcontainers 报告三个容器、网络和临时插件目录均已删除，`failure_count=0`。Maven `target/` 已在证据采集和 ZIP 保存后清理，项目中无构建二进制残留；清理后项目指纹与 prepare 时一致。

## 问题与人工动作

未发现行为差异，结构化 issue 集合为空；不需要人工动作。
