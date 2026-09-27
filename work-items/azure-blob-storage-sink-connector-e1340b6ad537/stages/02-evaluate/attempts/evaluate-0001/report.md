# Azure Blob Storage Sink Connector 原包 Evaluate 报告

## 目标与结论

本次评估对象是 Confluent Hub 发行的 Kafka Connect Azure Blob Storage Sink Connector 2.2.10 原始 ZIP，SHA-256 为 `e1340b6ad5375fa1eb8057b8feedfb9e2bc05892869f7b4d96fdf905bbe2c467`。归档描述明确标注 Confluent Commercial Connector，因此原包使用 `confluentinc/cp-kafka-connect:7.9.6`；Kafka 使用 `apache/kafka:3.9.1`，外部存储夹具使用 Azurite 3.35.0。来源与哈希见 `evidence/source-verification.yaml`、`evidence/static/package-origin.txt`；实际镜像见 `evidence/environment/runtime.json`。

结果为 **SUCCEEDED**：worker 发现了 `io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector`，Connector 和至少一个 Task 成功运行。原 ZIP 的最终 Maven/JUnit 运行退出码为 0，11 个测试全部通过，失败、错误和跳过均为 0。各场景均列为 `BASELINE_PASSED`，没有 `ORIGINAL_FAILED` 或 `BLOCKED`。见 `evidence/environment/plugin-discovery.json`、`evidence/environment/original-command-exit.txt`、`evidence/environment/original-surefire.txt` 和 `outputs/scenario-catalog.yaml`。

## 11 个行为维度

| 维度 | 场景 | 原包实测结果 |
| --- | --- | --- |
| data_mapping | `azure-basic-write` | ByteArray 值按顺序写入单个 Blob，内容为三行 `alpha`、`beta`、`gamma`。 |
| task_assignment | `azure-task-assignment` | `tasks.max=2` 且两个 Kafka 分区时，两个 Task 为 RUNNING，各分区生成一个 Blob。 |
| offset_recovery | `azure-offset-recovery` | Task 重启前后的两条记录分别写入，无观察到的重复。 |
| delivery_ordering | `azure-delivery-ordering` | 同分区三条记录在 Blob 中保持 `first`、`second`、`third` 顺序。 |
| error_retry_dlq | `azure-error-retry-dlq` | 无效 JSON 进入 DLQ，有效 JSON 写入 Blob。 |
| batching_backpressure | `azure-batching-backpressure` | `flush.size=3` 时前两条暂未生成 Blob，第三条到达后生成包含三条记录的 Blob。 |
| schema_evolution | `azure-schema-evolution` | 两个版本的 JSON schema 产生两个 Blob，第二版保留新增 `label` 字段。 |
| observability_operations | `azure-observability-operations` | Connect REST 报告 Connector/Task 为 RUNNING，日志与 Blob 输出可观察。 |
| external_system_recovery | `azure-external-system-recovery` | Azurite 暂停后恢复，待写记录最终进入 Blob。 |
| connect_worker_recovery | `azure-connect-worker-recovery` | 重启 Connect worker 后运行状态恢复，前后两条记录各写入一次。 |
| kafka_recovery | `azure-kafka-recovery` | Kafka 暂停后恢复，新记录最终写入 Blob。 |

每行的输入、状态、输出及故障时间线位于对应 `evidence/scenarios/<场景 ID>/`；`outputs/dimension-assessment.yaml`、`outputs/scenario-catalog.yaml` 和 `outputs/behavior-baseline.yaml` 给出机器可读的维度结论与基线。只有本次原 ZIP 实际通过的场景进入基线。

## 兼容处理与候选运行

Confluent 商业许可初始化需要运行时提供的类及公钥资源。测试启动脚本仅在 Confluent Connect 容器的临时目录从镜像自带 `acl-7.9.6.jar` 提取 `io/confluent/license`、`io/confluent/serializers`、`io/confluent/command` 和 `secrets/public_key.der`，并设置容器 `CLASSPATH`。旧 Azure SDK 在该 Java 运行时还需要 `--add-opens=java.base/java.util=ALL-UNNAMED` 与 `--add-opens=java.base/java.lang=ALL-UNNAMED`。原始 ZIP、其 JAR 和 class 均未修改，也未复制到 Evaluate 输出；提取目录在测试结束时已移除。实现见 `outputs/e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/AzureBlobStorageSinkE2ETest.java`，清理见 `evidence/environment/cleanup.json`。

早期候选运行暴露了许可类、公钥、ProtoSerde、许可命令/Protobuf 的类路径问题，以及 Java 模块反射限制；对应日志保存在 `evidence/candidates/license-classpath-failure/`、`license-public-key-missing/`、`license-proto-serde-missing/`、`license-command-protobuf-mismatch/` 和 `java17-java-lang-access/`。另有 ACL 类路径启动超时、反射冲突的候选证据。worker 重启后的 REST 映射端口刷新属于测试夹具问题；修正后 11 个最终场景全部通过。这些候选失败不作为原包最终行为基线，完整退出码和错误栈保留在各候选目录。

## 证据与限制

最终执行命令、退出码和 JUnit 摘要分别见 `evidence/environment/original-command-exit.txt`、`original-surefire.txt`；最终 Maven 执行摘要见 `final-11-scenario-maven.log`。运行镜像、插件哈希、插件发现及容器清理见同目录的 `runtime.json`、`plugin-discovery.json`、`cleanup.json`。静态分析位于 `outputs/analysis/`，来源、配置、依赖和动态加载的可复现命令位于 `evidence/static/`。测试工程保留 `original` 与 `rewritten` 两套运行时 profile，供后续改写产物复用。

本次使用本地 Azurite，未验证真实 Azure 的身份体系、网络或服务端限制。ByteArray 场景未覆盖 Kafka key/header 的持久化；DLQ 场景验证 JSON 解析错误，不等同于 Azure 写入重试；重启场景只验证固定输入及观察窗口，不足以概括所有故障窗口的 exactly-once 语义。后续应在改写工程 E2E 中复用这 11 个基线场景，并将实际适用的其他云端、长时间压力和凭据轮换行为另列测试目标。
