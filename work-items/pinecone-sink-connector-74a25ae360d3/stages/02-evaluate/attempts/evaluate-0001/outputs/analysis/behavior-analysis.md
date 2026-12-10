# Pinecone Sink Connector 行为分析

原始发行包由 Confluent 提供，归档 descriptor 为 1.1.1-preview，主 Jar 实现版本为 1.1.1。主 JAR 没有 Kafka Connect Connector 的 SPI 注册项，原版 worker 以 hybrid discovery 扫描类路径。Connector 通过随包的许可证流程和本地 Kafka 命令 topic 启动。 [来源证据](../../evidence/static/package-origin.txt) [插件发现](../../evidence/environment/plugin-discovery.json)

## 记录与目标系统

- Task 按 Kafka value 类型处理 Connect Struct、无 schema Map 和 JSON String。静态路径显示空白或缺失向量 ID 时使用 UUID，当前基线用固定 ID 验证 JSON 与两个 Struct schema 版本。 [转换字节码](../../evidence/static/VectorConverter.txt) [JSON 映射](../../evidence/scenarios/map-json-vector/result.json) [Schema 版本](../../evidence/scenarios/struct-schema-versions/result.json)
- Pinecone VectorService 接收同步 TLS gRPC Upsert。测试夹具按照 namespace 和向量 ID 保留最新值。本次同分区覆盖测试检查写入顺序与最后坐标。 [Upsert 证据](../../evidence/scenarios/ordered-overwrite/result.json)
- Azure 模式将记录发送至 Embeddings deployment。Map 直接形成请求 JSON，Struct 的包装字段包括 key、value、timestamp、topic、partition 和 offset。本次结构化输入实际写入 metadata 为 {}。 静态检查中的最大 16 个 embeddings 输入未在本次做边界压测。 [Task 字节码](../../evidence/static/PineconeSinkTask.txt) [Azure Map](../../evidence/scenarios/azure-embeddings/result.json) [Azure Struct](../../evidence/scenarios/azure-struct-embeddings/result.json)

## 交付与故障

- Connector 为每个 Task 提供同样的配置，由 Kafka Connect 消费组负责分区分配。当前用两分区双 Task、暂停与恢复、Connect worker 重启和 Kafka broker 短暂停顿检查外部写入和消费位点。 [双 Task](../../evidence/scenarios/assign-two-tasks/result.json) [暂停恢复](../../evidence/scenarios/resume-committed-offset/result.json) [Worker 重启](../../evidence/scenarios/connect-worker-restart/result.json) [Broker 恢复](../../evidence/scenarios/kafka-broker-recovery/result.json)
- 在 FAIL 模式注入 UNAVAILABLE，观察 Task 失败和未写入向量，恢复后手动重启 Task 验证重读。LOG、IGNORE 和独立 DLQ 仍未动态覆盖。 [原版失败](../../evidence/scenarios/unavailable-fail/result.json) [目标系统恢复](../../evidence/scenarios/endpoint-recovery/result.json)
- 外部延迟测试向同一分区发送六条记录，通过 poll 上限控制批大小，并检查最终位点。各批次分别测得 2606, 2605, 2605, 2605 毫秒响应时间，延迟期间采样位点为 -1（-1 表示尚未提交），最终位点为 6。 [响应和位点](../../evidence/scenarios/slow-upsert-backpressure/result.json)

## 依赖和可观测性

原版引用 Confluent 的字符串、formatter 和许可证组件。Pinecone SDK、Azure SDK、gRPC、Jackson、Netty 和其他依赖的坐标及来源见依赖清单。动态 REST 和 JMX 证据归属 Connect worker 与运行时。Pinecone 和 Azure 使用本地协议夹具，真实云端容量、服务端指标和配额尚未覆盖。 [依赖清单](dependencies.yaml) [加载入口](dynamic-loading.yaml) [指标分析](metrics-analysis.md)
