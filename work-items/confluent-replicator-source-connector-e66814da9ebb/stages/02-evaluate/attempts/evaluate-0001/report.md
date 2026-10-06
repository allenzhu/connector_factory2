# Confluent Replicator Source Connector Evaluate 报告

## 目标

本次 Evaluate 针对 Confluent Kafka Replicator 8.3.2 原始发行 ZIP，建立可复用的
Kafka Connect 行为基线，并为后续改写产物保留 `original` 与 `rewritten` 两套测试
runtime。源 ZIP 指纹为
`e66814da9ebbc50ba455d9c34868f9a601fbadc01a6e933c6414ad4822d9536e`。

## 执行概要

- 包来源判定为 `confluent`：发行 manifest、Confluent 下载 URI、owner/license 证据
  均一致，见 `evidence/static/package-manifest.json` 和
  `evidence/source-verification.yaml`。
- 原始 runtime 固定为 `confluentinc/cp-kafka-connect:7.9.6`，单节点
  `confluentinc/cp-kafka:7.9.6` 使用 Kafka 3.9.1 协议环境。
- `io.confluent.connect.replicator.ReplicatorSourceConnector` 被发现并启动，
  `ReplicatorSourceTask` 的两个实例均进入 `RUNNING`。
- 独立原始 runtime 动态验证得到 8 个 `BASELINE_PASSED`、3 个
  `NOT_APPLICABLE`、1 个 `ORIGINAL_FAILED`，没有 `BLOCKED`。
- Maven/Testcontainers harness 已按契约执行；运行到 Connect 容器重启后的
  `awaitRunning` 时超时（退出码 1），完整命令、栈和初始状态保存在
  `evidence/test-run/maven.log`、`evidence/test-run/exit-code.txt` 和
  `evidence/test-run/initial-status.json`。该超时是 harness 的恢复轮询问题，不能
  覆盖独立原始 runtime 已保存的恢复证据；后续 E2E 应优先修正并重新验证该 harness。

## 关键发现

1. 数据复制保留 byte key/value 和用户 header，目标 topic 按
   `replica.${topic}` 重命名，并添加 `__replicator_id` provenance header。
2. `tasks.max=2` 时两个源分区被分别分配给两个 Task；Connector/Task restart
   不重复已提交记录，offset 可继续推进。
3. 单分区顺序和 20 条连续批量输入均保持完整；Connect worker 与 Kafka broker
   重启后均能恢复并继续复制。
4. ZIP 中 bundled Connect 8.3.2 SMT（DropHeaders、MaskField、ReplaceField、
   ValueToKey 等）在固定 7.9.6 worker 扫描时触发
   `NoSuchMethodError: ConfigDef$ValidList.anyNonDuplicateValues(boolean, boolean)`。
   这是已执行并保留完整栈的原始兼容性失败，记录为 `ORIGINAL_FAILED`，不进入行为基线。
5. 本次固定 byte passthrough 配置没有启用 Schema Registry，也没有连接器自有 DLQ
   或非 Kafka 外部系统，因此相应维度按连接器语义标记为不适用。

## 11 个行为维度

| 维度 | 场景 | 结论 |
| --- | --- | --- |
| `data_mapping` | `replicator-byte-mapping`、`bundled-smt-discovery` | byte 映射通过；bundled SMT 与固定 worker 的 API 不兼容，保留原始失败 |
| `task_assignment` | `replicator-task-assignment` | 两分区稳定分配到两个 Task |
| `offset_recovery` | `replicator-offset-recovery` | Connector/Task restart 后无重复并继续复制 |
| `delivery_ordering` | `replicator-partition-ordering` | 单分区顺序保持 |
| `error_retry_dlq` | `replicator-dlq-not-applicable` | 固定 byte 配置不适用，通用 Connect DLQ 不作为插件自有语义 |
| `batching_backpressure` | `replicator-batch-twenty` | 20 条记录全部到达，Task 保持运行 |
| `schema_evolution` | `replicator-schema-not-applicable` | 未启用 schema registry/schema translation |
| `observability_operations` | `replicator-status-and-logs` | REST 状态、插件发现和 worker 日志可观测 |
| `external_system_recovery` | `replicator-non-kafka-system-not-applicable` | 源和目标均为 Kafka，无非 Kafka 外部系统 |
| `connect_worker_recovery` | `replicator-worker-restart` | worker 重启后恢复并继续复制 |
| `kafka_recovery` | `replicator-kafka-restart` | broker 重启后恢复并继续复制 |

详细场景状态和证据映射见 `outputs/scenario-catalog.yaml`；可复用基线见
`outputs/behavior-baseline.yaml`。

## 输出与证据索引

- 静态分析：`outputs/analysis/`，对应归档 manifest、类列表、依赖、配置和动态加载检查。
- 场景目录与维度评估：`outputs/scenario-catalog.yaml`、
  `outputs/dimension-assessment.yaml`。
- 规范化规则：`outputs/normalization-rules.yaml`。
- 测试工程：`outputs/e2e-tests/pom.xml`、`outputs/e2e-tests/test-contract.yaml` 和
  `outputs/e2e-tests/src/test/java/io/confluent/replicator/baseline/ReplicatorBaselineTest.java`。
- 运行环境与完整日志：`evidence/environment/`、`evidence/test-run/`。
- 各行为场景的输入、状态、输出和故障时间线：`evidence/scenarios/`。

## 下一步建议

后续 Magic 阶段应保留 Replicator 的 topic rename、provenance header、offset 和
故障恢复语义，并针对 bundled SMT 的 Kafka Connect API 版本差异作出明确取舍。进入
E2E 前应修复可复用 harness 的 worker-restart readiness/状态轮询，再用改写产物的
`rewritten` profile 重跑同一组场景；不要把 `ORIGINAL_FAILED` 的 bundled SMT
兼容性错误误当作 Replicator 核心复制成功。
