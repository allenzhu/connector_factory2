# Pinecone Sink 自定义监控指标

## 结论与范围

静态扫描覆盖归档中全部 JAR 的 class 常量与服务注册文件。插件自身 Connector、Task、配置和向量转换器，以及随包 Pinecone SDK 和 Azure AI SDK，未发现指标注册 API。扫描覆盖 JMX/MBean 注册、Kafka Metrics、Connect REST 扩展、Micrometer、Yammer/Dropwizard、OpenTelemetry 和 Prometheus。gRPC Channelz、OpenCensus 和 metrics-core 在依赖中有服务或代码，当前 Connector/Task 启动与写入路径未发现启用它们的调用，也未在采样中观察到 Pinecone 指标。证据见 evidence/static/metrics-scan.txt 和 evidence/static/PineconeSinkTask.txt。

随包 Kafka broker ServiceLoader 许可证校验器使用 Yammer 注册 confluent.license:type=LicenseValidator,name=licenseStatus。它由 Kafka broker 的 LicenseValidator 接口驱动。Pinecone Connector 的 ConnectLicenseManager 是另一条调用路径。本次 Connect 运行时未发现该 broker Gauge，来源分类见 evidence/static/license-metrics.txt。下面记录的 Kafka consumer、Kafka Connect worker 和 JVM MBean 均为通用指标。

## 指标清单

| 组件 | 完整指标名称 | 类型 | 单位 | 标签 | 生命周期 | 用途与状态 | 证据 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Pinecone Connector、Task 或随插件启动的集成 | 当前版本和测试路径无已观测指标 | 不适用 | 不适用 | 不适用 | 不适用 | 未发现专属吞吐、延迟、积压、失败和重试的指标注册 | evidence/static/metrics-scan.txt、evidence/metrics/throughput-jmx.txt |
| Kafka Connect worker，通用 | kafka.connect:type=sink-task-metrics,connector=worker-observability,task=0 的 sink-record-read-total 和 sink-record-send-total | 累计计数 | 记录 | connector、task | 随 Task 生命周期 | 使用间隔增量对比消费和写入 | evidence/metrics/idle-jmx.txt、evidence/metrics/throughput-jmx.txt |
| Kafka Connect worker，通用 | kafka.connect:type=sink-task-metrics,connector=slow-upsert-backpressure,task=0 的 sink-record-active-count 和 put-batch-avg-time-ms | Gauge、累计聚合平均 | 记录、毫秒 | connector、task | 随 Task 生命周期 | 观察待提交记录与批处理时长 | evidence/metrics/slow-upsert-start-jmx.txt、evidence/metrics/slow-upsert-finished-jmx.txt |

## 暴露方式

| 方式 | ObjectName 或请求路径 | 端口和启用条件 | 实际返回与归属 | 证据 |
| --- | --- | --- | --- | --- |
| JMX | 全量 ObjectName，含 kafka.connect:type=sink-task-metrics,connector=…,task=… 的属性 | 容器内 9999，只在测试 worker 启用 JMX，使用容器内编译后的探针 | Connect、Kafka client、JVM MBean。Pinecone 专属 ObjectName 未出现 | evidence/metrics/before-connectors-jmx.txt、evidence/metrics/throughput-jmx.txt |
| REST | GET /connector-plugins、GET /connectors/{name}/status | worker 8083，宿主动态映射 | 插件发现及 worker 的 connector.state、tasks[].state、失败 trace | evidence/environment/plugin-discovery.json、evidence/scenarios/unavailable-fail/result.json |
| Prometheus、扩展 REST、gRPC 指标服务 | 未从插件入口或随包服务声明发现启用的 scrape、REST 或 Channelz 端点 | 未验证独立部署的候选端点 | 仅有依赖层导出能力的静态证据 | evidence/static/metrics-scan.txt、outputs/analysis/dynamic-loading.yaml |

## 场景变化与问题诊断

### 吞吐

空闲时通用 read-total 和 send-total 都为 0，写入三条向量后两者增量均为 3。REST 仍为 RUNNING。没有 Pinecone 自身的读写速率计数。证据见 evidence/metrics/idle-jmx.txt、evidence/metrics/throughput-jmx.txt 和 evidence/scenarios/worker-observability/result.json。

### 延迟

夹具对 Upsert 注入 2600 毫秒延迟，实际请求响应差由夹具时间戳记录。通用 put-batch-avg-time-ms 从尚未完成时的 NaN 变为毫秒级批平均；该值受 worker 聚合分组影响。Pinecone 专属 p95/p99 未观测。证据见 evidence/metrics/slow-upsert-start-jmx.txt、evidence/metrics/slow-upsert-finished-jmx.txt 和 evidence/scenarios/slow-upsert-backpressure/result.json。

### 积压和反压

延迟初期 worker 已读取记录且 send-total 为 0，任务 active-count 为正。写完六条后 active-count 回落为 0，send-total 及消费组提交位点都达 6。夹具同时记录分批写入的请求时间。证据见同一场景前后两份 JMX 和 evidence/scenarios/slow-upsert-backpressure/result.json。

### 失败

注入 UNAVAILABLE 后 REST 报告 Task FAILED 并返回完整异常链。通用 read-total 增加 1，send-total 仍为 0。无 Pinecone 专属错误计数。证据见 evidence/metrics/after-rpc-failure-jmx.txt 和 evidence/scenarios/unavailable-fail/result.json。

### 重试与恢复

外部恢复后手动重启 Task，外部同一向量的调用记录由 UNAVAILABLE 变为 OK。通用 worker 恢复观测记录 send-total 为 1。本次 FAIL 模式观察到首次调用后 Task 失败，恢复动作由 REST 发起。Pinecone 专属重试计数未观测。证据见 evidence/metrics/after-task-restart-jmx.txt 和 evidence/scenarios/endpoint-recovery/result.json。

## 证据与限制

动态探针命令和退出码在 evidence/metrics 中，JMX 读取全量 ObjectName 并采样 sink-task-metrics 的所有可读属性。Kafka 输入、响应时间与索引模型状态来自确定性夹具。未采集独立 Pinecone 或 Azure 云服务的服务端平台指标，也未验证生产上额外部署 exporter 的情况。
