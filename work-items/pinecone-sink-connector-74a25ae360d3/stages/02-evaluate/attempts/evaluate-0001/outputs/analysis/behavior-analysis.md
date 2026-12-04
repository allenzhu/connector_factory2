# Pinecone Sink Connector 行为分析

原始归档由 Confluent 发行，外层 descriptor 版本为 1.1.1-preview，插件 JAR 实现版本为 1.1.1。通过 Confluent Connect 7.9.6 的兼容类路径扫描发现 Connector。Connector 使用原有许可证流程和本地 Kafka 命令 topic 启动，Task 通过配置的 HTTPS endpoint 建立 TLS gRPC 连接。依据见 evidence/static/package-origin.txt、evidence/static/PineconeSinkConnector.txt、evidence/static/PineconeGrpc.txt 和 evidence/environment/plugin-discovery.json。

## 数据映射

- Task 按 Kafka value 的运行时类型分派到 Connect Struct、无 schema 的 Map 和 JSON String 的解析路径。向量 ID 来自 value 的 id，缺失或空白时使用 UUID。Map 和 String 路径将数组元素按字符串表示转为 float，Struct 路径直接读取 Float 列表。证据见 evidence/static/VectorConverter.txt 以及 evidence/scenarios/map-json-vector 和 evidence/scenarios/struct-schema-versions。
- Pinecone 数据面接收 namespace 和向量列表，经 VectorService/Upsert 同步返回。测试服务按 namespace 和向量 ID 保存最后写入，可验证请求内容和在该模型下的覆盖顺序。证据见 evidence/scenarios/ordered-overwrite/result.json。
- Azure 模式先通过 Azure OpenAI SDK 生成 embeddings，按批内索引关联记录与向量。静态检查表明每组 embeddings 请求最多 16 项。Map 在转换为向量时将顶层输入字段并入 metadata。Struct 发给 Azure 时，JSON 顶层包括 key、value、timestamp、topic、partition、offset。原版 Struct 转向量的 value_string 序列化分支可失败后继续，实测该夹具的最终 Pinecone metadata 为空。证据见 evidence/static/PineconeSinkTask.txt、evidence/static/VectorConverter.txt、evidence/scenarios/azure-embeddings/result.json 和 evidence/scenarios/azure-struct-embeddings/result.json。

## 交付与故障语义

- Connector 为每个 Task 返回一份相同配置，由 Connect/Kafka 消费组分配分区。Task 的 preCommit 委托父类。测试观察单分区的 Upsert 顺序、消费组位点及运行状态，包含两个 Task、暂停与恢复、worker 重启和 Kafka 短暂停顿。证据见 evidence/scenarios/assign-two-tasks、evidence/scenarios/resume-committed-offset、evidence/scenarios/connect-worker-restart 和 evidence/scenarios/kafka-broker-recovery。
- Task 在每次 put 中调用一次同步 Upsert。外部响应延迟使记录与位点分批推进。FAIL 模式遇到 Upsert 异常时抛出 ConnectException，原始日志保留异常链，外部服务恢复后，手动重启失败 Task 可重读未提交记录。LOG 和 IGNORE 在静态分支均返回，动态基线只验证 FAIL。证据见 evidence/static/PineconeSinkTask.txt、evidence/scenarios/slow-upsert-backpressure、evidence/scenarios/unavailable-fail 和 evidence/scenarios/endpoint-recovery。
- 本地夹具验证连接器发送的数据和可复现的外部响应。真实 Pinecone 配额、索引性能和生产 Azure 服务行为未覆盖。现有失败场景也未涵盖云服务长时间故障、错误记录报告和全部 Kafka Connect 转换器组合。

## 依赖和监控

插件自有代码直接引用 Confluent Connect 的通用字符串与 formatter 工具；许可证检查和对应依赖在静态分类中单列。Pinecone SDK、Azure SDK、gRPC、Jackson、Netty 等使用公开坐标。加载入口和仓库探测见 outputs/analysis/dependencies.yaml、outputs/analysis/dynamic-loading.yaml、evidence/static/confluent-repository-probe.txt。运行时证据和指标归属见 outputs/analysis/metrics-analysis.md。
