# Pinecone Sink Connector 端到端验证

Apache Kafka 和 Kafka Connect 3.9.1 上的 13 个行为基线场景全部通过。

改写版插件由 REST 发现为 `io.automq.connect.pinecone.PineconeSinkConnector`，版本为 `1.1.1`。全部场景均完成 Connector 与 Task 启动。JUnit 运行 13 项，失败、错误和跳过各为 0。

Pinecone 向量写入和 Azure embeddings 由本地 TLS 夹具验证，使用测试合成输入及凭据。

| 场景 | 观测结果 |
| --- | --- |
| [`map-json-vector`](evidence/scenarios/map-json-vector/result.json) | Pinecone 收到已认证的 TLS gRPC 写入，vector-a 的坐标为 [0.25,-0.5]，metadata.category 为 sample。 |
| [`azure-embeddings`](evidence/scenarios/azure-embeddings/result.json) | Azure 夹具收到已认证的单次 JSON 请求，embedded-a 保留 ID、文本和 category，向量坐标为 [0.125,-0.25]。 |
| [`azure-struct-embeddings`](evidence/scenarios/azure-struct-embeddings/result.json) | Azure 夹具收到带 key、value、topic、partition、offset 和 timestamp 的记录。embedded-struct 使用 [0.125,-0.25]。 |
| [`assign-two-tasks`](evidence/scenarios/assign-two-tasks/result.json) | 状态接口返回两个 RUNNING Task，外部索引收到分区 0 和 1 的 p0 与 p1。 |
| [`resume-committed-offset`](evidence/scenarios/resume-committed-offset/result.json) | 暂停期间未写入新增记录。恢复后恰有 before、after 两次写入，位点从 1 到 2。 |
| [`ordered-overwrite`](evidence/scenarios/ordered-overwrite/result.json) | same-id 依次收到值 1.0 和 2.0，最终值为 2.0。 |
| [`unavailable-fail`](evidence/scenarios/unavailable-fail/result.json) | 只记录一次 UNAVAILABLE，无向量写入。Task 为 FAILED，失败栈保留 gRPC 根因。 |
| [`slow-upsert-backpressure`](evidence/scenarios/slow-upsert-backpressure/result.json) | 观测批大小为 [1, 2, 2, 1]，最短写入用时 2.602 秒。位点从响应前的 -1 推进至 6，六条向量均写入。 |
| [`struct-schema-versions`](evidence/scenarios/struct-schema-versions/result.json) | schema v1 和附加可选字段的 v2 均写入 [0.25,-0.5]。 |
| [`worker-observability`](evidence/scenarios/worker-observability/result.json) | 三条向量写入后 Task 为 RUNNING，启动前、空闲和处理后的 JMX 探针均成功。 |
| [`endpoint-recovery`](evidence/scenarios/endpoint-recovery/result.json) | 同一记录的 gRPC 状态依次为 UNAVAILABLE、OK。手动重启失败 Task 后恢复 RUNNING。 |
| [`connect-worker-restart`](evidence/scenarios/connect-worker-restart/result.json) | 同一个 worker 重启后 Task 恢复 RUNNING，向量只收到 before-worker 和 after-worker，位点到 2。 |
| [`kafka-broker-recovery`](evidence/scenarios/kafka-broker-recovery/result.json) | Kafka 容器暂停三秒并恢复后 Task 继续消费，只写入 before-kafka 和 after-kafka，位点到 2。 |

受测 ZIP 为 [tested-artifact.zip](outputs/tested-artifact.zip)，SHA-256 为 `49fcd1ab6128d493f84db7eb47c2b0f3404249f27b060462ff113042ebbf206a`。

[运行时版本](evidence/runtime/verified-versions.json) · [JUnit 结果](evidence/runtime/junit-summary.json) · [资源清理](evidence/cleanup/verified.json)
