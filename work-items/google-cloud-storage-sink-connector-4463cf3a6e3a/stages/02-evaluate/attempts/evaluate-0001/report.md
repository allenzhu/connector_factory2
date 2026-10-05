# Google Cloud Storage Sink Connector 11.0.20 Evaluate 报告

## 目标

对工作项 `google-cloud-storage-sink-connector-4463cf3a6e3a` 的原始 Confluent ZIP
执行一次可审计 Evaluate，识别插件结构、配置、依赖与动态加载行为，并只将原包在匹配
runtime 中真实通过的场景纳入后续改写 E2E 基线。

## 执行概要

- 原始 ZIP SHA-256：`4463cf3a6e3aa12ae0e7a5466ee2e43b0a0384f8db85966002ab6a464b8199e8`
- 包来源：Confluent 发行包
- Connector：`io.confluent.connect.gcs.GcsSinkConnector`
- Task：`io.confluent.connect.gcs.GcsSinkTask`
- 原始 runtime：`confluentinc/cp-kafka-connect:7.9.6`
- Kafka：3.9.1
- 外部系统：`fsouza/fake-gcs-server:1.52.3`
- 候选运行：11 个场景，10 通过、1 失败
- 默认基线门禁：11 tests、0 failures、0 errors、1 skipped
- Evaluate 终态：`SUCCEEDED`

原始插件通过 Connect REST 动态发现，版本为 11.0.20。多个场景分别证明 Connector 与至少
一个 Task 进入 RUNNING；双分区场景证明两个 Task 同时运行。测试使用 runtime 临时生成的
`GcsStorage` adapter 将客户端指向本地 emulator，并使用 `NoCredentials`。adapter、解包文件、
容器、网络和 Maven 构建产物不属于基线产物，均按清理步骤删除。

## 关键发现

发行来源由 Confluent Hub URI、归档 manifest 的 owner/support/license、
`io.confluent:kafka-connect-gcs:11.0.20` Maven 坐标和 Confluent runtime discovery 共同确认。
主 Connector 没有 ServiceLoader 描述，依赖 Kafka Connect 对 `plugin.path` 的类扫描。

Task 动态构造 `storage.class`、`format.class` 和 `partitioner.class`；配置层还动态构造
`gcs.credentials.provider.class`。发行包携带 235 个 JAR，包括 storage framework 12.0.12、
Google Cloud Storage client 1.112.0、Avro、Parquet、Hadoop、Jackson 和认证组件。后续改写
需要注意插件隔离类加载器与多版本依赖冲突风险。

候选 `gcs-error-retry-dlq` 将 `behavior.on.null.values=FAIL`、`errors.tolerance=all` 并配置
DLQ。原 Task 仍因 `DataException: Null valued records are not writeable` 进入 FAILED，后续
有效记录在 70 秒内未写入对象。该结果是原插件行为，不是环境阻塞，故记录为
`ORIGINAL_FAILED` 并从默认基线排除。

## 11 个行为维度

| 维度 | 场景 | 分类 | 结论 |
| --- | --- | --- | --- |
| data_mapping | gcs-basic-write | BASELINE_PASSED | 三条 ByteArray 记录按顺序写入含 topic/partition/offset 的对象路径。 |
| task_assignment | gcs-task-assignment | BASELINE_PASSED | 两分区启动两个 RUNNING Task，并分别生成 partition 0/1 对象。 |
| offset_recovery | gcs-offset-recovery | BASELINE_PASSED | Task 重启后从下一 offset 继续，无重复。 |
| delivery_ordering | gcs-delivery-ordering | BASELINE_PASSED | 同一分区记录在对象中保持顺序。 |
| error_retry_dlq | gcs-error-retry-dlq | ORIGINAL_FAILED | tombstone FAIL 未进入可继续处理的 DLQ 路径，Task 失败。 |
| batching_backpressure | gcs-batching-backpressure | BASELINE_PASSED | flush.size 前无对象，达到阈值后一次提交。 |
| schema_evolution | gcs-schema-evolution | BASELINE_PASSED | schema v1/v2 分别写入，新增可选字段保留。 |
| observability_operations | gcs-observability-operations | BASELINE_PASSED | REST 状态、worker 日志与对象状态一致。 |
| external_system_recovery | gcs-external-system-recovery | BASELINE_PASSED | GCS emulator 暂停恢复后最终写入成功。 |
| connect_worker_recovery | gcs-connect-worker-recovery | BASELINE_PASSED | Connect worker 重启后状态恢复并继续写入。 |
| kafka_recovery | gcs-kafka-recovery | BASELINE_PASSED | Kafka 暂停恢复后继续消费并写入。 |

## 输出与证据索引

- 静态分析：`outputs/analysis/`
- 11 维度：`outputs/dimension-assessment.yaml`
- 场景目录：`outputs/scenario-catalog.yaml`
- 行为基线：`outputs/behavior-baseline.yaml`
- 可复用测试：`outputs/e2e-tests/`
- 原始测试摘要：`outputs/original-test-summary.yaml`
- 包来源与字节码：`evidence/static/`
- runtime、完整 Maven/worker/Kafka/emulator 日志与清理记录：`evidence/environment/`
- 场景输入、REST 状态、结果与时间线：`evidence/scenarios/`

## 失败或不支持原因

不存在 `BLOCKED` 或 `UNSUPPORTED` 场景。`gcs-error-retry-dlq` 是已执行且可定位的原插件失败，
详细 Task 堆栈位于 `evidence/scenarios/gcs-error-retry-dlq/failure.json`，候选命令完整日志位于
`evidence/environment/candidate-maven.log`。

## 下一步建议

Magic 阶段应保留 10 个 `BASELINE_PASSED` 场景的可执行接口与语义，并在 rewritten profile
固定使用 Kafka Connect 3.9.1。不要把 `gcs-error-retry-dlq` 当作成功门禁；它应作为原始失败
元数据保留，避免改写验证误报。真实 GCP IAM、配额、区域性和计费不在本地行为基线范围内。
