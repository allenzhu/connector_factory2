# S3 Sink 行为分析

## 静态发现

原始 ZIP 的 `manifest.json` 将组件声明为 Confluent, Inc. 的 sink，版本为 12.1.13，主 Connector 为 `io.confluent.connect.s3.S3SinkConnector`，Task 为 `io.confluent.connect.s3.S3SinkTask`。实现通过 Kafka Connect plugin path 扫描发现，没有在插件归档中发现 Connector ServiceLoader 描述文件。配置的 storage、format、partitioner 和 credentials provider 由类名反射创建，相关风险记录在 `outputs/analysis/dynamic-loading.yaml`。证据见 `evidence/static/package-origin.txt`、`evidence/static/connector-bytecode.txt` 和 `evidence/static/dynamic-loading.txt`。

## 动态策略和结果

原始评估使用 `confluentinc/cp-kafka-connect:7.9.6`，Kafka 使用 3.9.1，外部 S3 语义由同一 Testcontainers 网络中的 MinIO 代替，并通过 `store.url` 和 path-style 配置指向本地 endpoint。测试工程通过 `connector.plugin.zip` 解压到临时 plugin path，不把归档嵌入源码。实际命令、退出码、容器版本、Connect REST 状态、worker 日志和对象内容分别保存在 `evidence/environment/` 与 `evidence/scenarios/`。

十个场景在原始包上通过，覆盖批量写入、分区任务分配、任务重启后的 offset、分区内顺序、schema 演进、外部系统恢复、worker/Kafka 恢复和运维观测。null 值错误/DLQ 候选场景实际执行后 Task 进入 FAILED，未产生 S3 对象；该场景标记为 `ORIGINAL_FAILED`，不是基线。完整的 11 个维度分类见 `outputs/dimension-assessment.yaml`。

## 未知项和影响

本次基线使用 ByteArray、JSON 两种格式和 DefaultPartitioner；Avro、Parquet、SSE、IAM 角色链及真实 AWS endpoint 未作为通过基线。它们的静态配置和依赖已记录，但后续改写阶段不能将其视为已验证行为。原始 Connect worker 的 `connect-distributed --version` 辅助探针不接受该参数（命令退出 0 但日志含 NoSuchFileException），运行时版本仍由固定镜像和 REST plugin discovery 证据确定。
