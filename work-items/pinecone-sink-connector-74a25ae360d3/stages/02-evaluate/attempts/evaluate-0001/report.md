# Pinecone Sink Connector 原始行为评估

由 Confluent Connect 7.9.6 运行原始 ZIP，11 个维度完成分类，13 个场景纳入行为基线、0 个原版未通过、0 个阻塞。

## 运行范围

工作项版本为 1.1.1，原始归档 descriptor 为 1.1.1-preview。测试使用 Kafka 3.9.1、Confluent Connect 7.9.6 和本地 TLS 服务。所有输入值及访问凭据均为测试合成数据。原始分发包通过官方包自带的许可证流程启动。

## 维度结果

| 维度 | 场景 | 结果 | 观测 |
| --- | --- | --- | --- |
| data_mapping | map-json-vector | BASELINE_PASSED | TLS gRPC 请求认证通过，vector-a 的 values 为 [0.25,-0.5]，metadata.category 为 sample。 |
| data_mapping | azure-embeddings | BASELINE_PASSED | Azure fixture 收到输入和合成 API key，Pinecone 收到 Azure 返回的 [0.125,-0.25]。 |
| data_mapping | azure-struct-embeddings | BASELINE_PASSED | Azure 夹具收到完整记录 JSON，Pinecone 保留 Struct 提供的向量 ID 与 Azure 响应坐标。 |
| task_assignment | assign-two-tasks | BASELINE_PASSED | 状态接口返回两个 RUNNING Task。分区 0 和 1 发送的 p0、p1 均在外部向量索引出现。 |
| offset_recovery | resume-committed-offset | BASELINE_PASSED | 恢复后恰有 before、after 写入，消费组位点从 1 增至 2。 |
| delivery_ordering | ordered-overwrite | BASELINE_PASSED | 捕获的写入次序为 1.0 后 2.0，最终 same-id 的第一个值为 2.0。 |
| error_retry_dlq | unavailable-fail | BASELINE_PASSED | 观测到一次 UNAVAILABLE 和 FAILED 状态，外部向量为空，状态 trace 与 worker 日志保留根因。 |
| batching_backpressure | slow-upsert-backpressure | BASELINE_PASSED | 六个向量均写入，至少一批有两条且每批最多两条。调用实际延迟至少 2.4 秒，延迟中位点小于 6。 |
| schema_evolution | struct-schema-versions | BASELINE_PASSED | 两个 schema 版本的记录均写入，坐标一致。 |
| observability_operations | worker-observability | BASELINE_PASSED | 三条记录写入后 Task RUNNING，JMX 原始样本见 evidence/metrics。 |
| external_system_recovery | endpoint-recovery | BASELINE_PASSED | 同条记录对应一条 UNAVAILABLE 和一条 OK，重启后 Task RUNNING。 |
| connect_worker_recovery | connect-worker-restart | BASELINE_PASSED | worker 重启后原 Task 再次 RUNNING，外部只收到 before-worker、after-worker，位点达到 2。 |
| kafka_recovery | kafka-broker-recovery | BASELINE_PASSED | Kafka 容器恢复后向量继续写入。只观察到 before-kafka、after-kafka，位点达到 2。 |

## 产物与证据

- 静态配置、依赖和加载机制位于 outputs/analysis/，其中 metrics-analysis.md 记录 JMX 与日志的归属。
- 场景目录和可复用基线分别位于 outputs/scenario-catalog.yaml 和 outputs/behavior-baseline.yaml。
- Maven/JUnit Testcontainers 工程位于 outputs/e2e-tests/。启动配置、JUnit 输出和 worker 日志见 evidence/environment/。
- Kafka 输入、REST 状态、位点、gRPC 请求与最终向量状态见 evidence/scenarios/。
- 测试验证本地外部 API 的记录语义。真实云平台的服务端索引算法、配额与生产 SLA 未覆盖。

## 后续

用当前行为基线验证重写工程，并逐项检查对原始插件私有依赖的替代。
