# Pinecone Sink Connector 原始行为评估

Kafka 3.9.1 与 Confluent Connect 7.9.6 完成原始 ZIP 验证。11 个维度完成分类，13 个场景纳入行为基线，0 个场景阻塞。

工作项版本为 1.1.1，归档 descriptor 为 1.1.1-preview。本次在 Kafka 3.9.1、Confluent Connect 7.9.6 和本地 Pinecone TLS gRPC、Azure OpenAI HTTPS 夹具上测试原始 ZIP。重新运行了仓库中同一源 SHA-256 对应的 JUnit 场景，所有观测来自当前运行。

候选运行中，Docker overlay 出现磁盘空间不足，Kafka 和 Connect 同时退出。最终测试保持同一原始 ZIP 和镜像，在 Kafka 容器专属的 2 GiB tmpfs 中存放 broker 日志与数据，复测后按最终 JUnit 结果分类。该隔离同时保留在供改写工程复用的测试中。 [候选运行 Kafka 日志](evidence/environment/preflight-kafka.log) [容器文件系统](evidence/environment/docker-filesystems.txt)

## 场景结果

| 维度 | 场景 | 结果 | 观测 |
| --- | --- | --- | --- |
| data_mapping | map-json-vector | BASELINE_PASSED | gRPC 认证通过，vector-a 的坐标为 [0.25, -0.5]，category 为 sample。 |
| data_mapping | azure-embeddings | BASELINE_PASSED | HTTPS 夹具确认请求认证，Pinecone 收到返回向量 [0.125, -0.25]。 |
| data_mapping | azure-struct-embeddings | BASELINE_PASSED | Azure 输入包含 key, offset, partition, timestamp, topic, value，Pinecone 收到 embedded-struct 及向量 [0.125, -0.25]。 |
| task_assignment | assign-two-tasks | BASELINE_PASSED | 两个 Task 的状态均为 RUNNING，两分区向量 p0, p1 均已写入。 |
| offset_recovery | resume-committed-offset | BASELINE_PASSED | 恢复后写入顺序为 before, after，位点依次为 [1, 2]。 |
| delivery_ordering | ordered-overwrite | BASELINE_PASSED | 同分区写入顺序为 [1.0, 2.0]，最终值为 2.0。 |
| error_retry_dlq | unavailable-fail | BASELINE_PASSED | 夹具收到 1 次 UNAVAILABLE，Task 为 FAILED，写入向量数为 0。 |
| batching_backpressure | slow-upsert-backpressure | BASELINE_PASSED | 批次大小为 [1, 2, 2, 1]，最短响应延迟 2605 毫秒，延迟期间采样位点为 -1（-1 表示尚未提交），最终位点为 6。 |
| schema_evolution | struct-schema-versions | BASELINE_PASSED | 输入 schema 版本为 [1, 2]，两条向量坐标相同。 |
| observability_operations | worker-observability | BASELINE_PASSED | 写入 3 条向量后 Task 为 RUNNING，已保存空闲和吞吐的 JMX 快照。 |
| external_system_recovery | endpoint-recovery | BASELINE_PASSED | 同一记录先后返回 UNAVAILABLE, OK，重启后 Task 为 RUNNING。 |
| connect_worker_recovery | connect-worker-restart | BASELINE_PASSED | worker 重启后的最终位点为 2，只收到 before-worker, after-worker。 |
| kafka_recovery | kafka-broker-recovery | BASELINE_PASSED | Kafka 恢复后的最终位点为 2，只收到 before-kafka, after-kafka。 |

## 产物和证据

- [行为基线](outputs/behavior-baseline.yaml) 和 [场景目录](outputs/scenario-catalog.yaml) 保留固定配置、注入步骤和当前观测。
- [JUnit 证据](evidence/environment/original-junit.xml) 和 [Maven 日志](evidence/environment/original-maven.log) 记录本次原包执行。完整 Kafka 输入、Connect 状态、位点及外部向量状态按场景存放在 evidence/scenarios。
- [静态与动态行为分析](outputs/analysis/behavior-analysis.md) 及 [JMX 监控分析](outputs/analysis/metrics-analysis.md) 记录适用范围。使用本地夹具验证协议与记录语义，实际云端索引、配额及 SLA 未验证。
- [资源清理](evidence/environment/verified-docker-cleanup.json) 记录实际容器、网络的事后检查。

## 后续

按本次行为基线验证改写工程，并核对插件依赖替代。
