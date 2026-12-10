# Pinecone Sink Connector 1.1.1 E2E

Kafka 和 Kafka Connect 3.9.1 验证通过，改写后的 ZIP 通过全部 13 个基线场景。

Apache Connect REST 发现了版本为 1.1.1 的 `io.automq.connect.pinecone.PineconeSinkConnector`。
各场景的 Connector 与期望 Task 均完成启动，随后执行原版基线中的输入、故障注入和断言。
原版基线使用 Confluent Connect，改写后测试使用 Apache Connect 3.9.1，并保留本地 Pinecone TLS gRPC 与 Azure OpenAI HTTPS 夹具。
[运行时证据](evidence/runtime/versions.json) [插件发现](evidence/environment/plugin-discovery.json) [JUnit 结果](evidence/runtime/surefire-reports/TEST-io.automq.connectorfactory.e2e.PineconeSinkTest.xml)

## 场景结果

| 场景 | 结果 | 观测 |
| --- | --- | --- |
| map-json-vector | PASSED | gRPC 已认证，vector-a 坐标为 [0.25, -0.5]，category 为 sample。 [证据](evidence/scenarios/map-json-vector/result.json) |
| azure-embeddings | PASSED | Azure HTTPS 夹具认证通过，Pinecone 收到 embedded-a 及向量 [0.125, -0.25]。 [证据](evidence/scenarios/azure-embeddings/result.json) |
| azure-struct-embeddings | PASSED | Azure 输入包含 key, offset, partition, timestamp, topic, value，Pinecone 收到 embedded-struct 及向量 [0.125, -0.25]。 [证据](evidence/scenarios/azure-struct-embeddings/result.json) |
| assign-two-tasks | PASSED | 2 个 Task 均为 RUNNING，两分区向量 p0, p1 已写入。 [证据](evidence/scenarios/assign-two-tasks/result.json) |
| resume-committed-offset | PASSED | 恢复后按 before, after 顺序写入，位点为 [1, 2]。 [证据](evidence/scenarios/resume-committed-offset/result.json) |
| ordered-overwrite | PASSED | 同分区依次写入 [1.0, 2.0]，最终值为 2.0。 [证据](evidence/scenarios/ordered-overwrite/result.json) |
| unavailable-fail | PASSED | 夹具收到 1 次 UNAVAILABLE，Task 为 FAILED，写入向量数为 0，位点为 -1。 [证据](evidence/scenarios/unavailable-fail/result.json) |
| slow-upsert-backpressure | PASSED | 批次大小为 [1, 2, 2, 1]，最短响应延迟 2602 毫秒，延迟期间采样位点为 -1，最终位点为 6。 [证据](evidence/scenarios/slow-upsert-backpressure/result.json) |
| struct-schema-versions | PASSED | 两个输入 schema 版本为 [1, 2]，两条向量均保留坐标 [0.25, -0.5]。 [证据](evidence/scenarios/struct-schema-versions/result.json) |
| worker-observability | PASSED | Task 为 RUNNING，已写入 3 条向量并采集空闲与吞吐 JMX。 [证据](evidence/scenarios/worker-observability/result.json) |
| endpoint-recovery | PASSED | gRPC 依次返回 UNAVAILABLE, OK，重启后 Task 为 RUNNING。 [证据](evidence/scenarios/endpoint-recovery/result.json) |
| connect-worker-restart | PASSED | worker 重启后最终位点为 2，只写入 before-worker, after-worker。 [证据](evidence/scenarios/connect-worker-restart/result.json) |
| kafka-broker-recovery | PASSED | broker 恢复后最终位点为 2，只写入 before-kafka, after-kafka。 [证据](evidence/scenarios/kafka-broker-recovery/result.json) |

## 测试产物

ZIP 的 SHA-256 为 `12a78baff833452b97b26d73e6ab02455b2375b0c64d29ecf6f843a7c8223307`。测试前、测试后与保留副本的校验和一致。 [实际测试的 ZIP](outputs/tested-artifact.zip) [Maven 构建](evidence/build/maven.log) [分发清单](evidence/build/zip-contents.txt) [校验记录](evidence/build/artifact-verification.json)

已清理本次的四个 Docker 容器、一个网络、测试夹具、Maven target 与专用临时目录。 工程指纹为 `efad76d4dd04ed91970a0cf987896c889d29fbe6660875feb9c70e58dd85f581`，与运行前一致。 [清理证据](evidence/cleanup/verified.json) [临时目录清理](evidence/cleanup/runtime.json)
