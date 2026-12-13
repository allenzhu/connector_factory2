# Pinecone Sink 自定义监控指标

## 结论与范围

静态扫描覆盖 123 个归档 JAR。Pinecone Connector、Task、向量转换器、Pinecone SDK 和 Azure OpenAI SDK 未发现插件指标注册调用。随包 gRPC Channelz、OpenCensus 和 Reactor Netty 含候选能力，Connector/Task 的初始化及写入路径没有这些集成的启用证据。Kafka broker 的 LicenseValidator 单独用 Yammer 注册 `confluent.license:type=LicenseValidator,name=licenseStatus` Gauge，生命周期绑定 broker。此 Connect worker 的 ConnectLicenseManager 使用独立路径。静态证据见 [指标扫描](../../evidence/static/metrics-scan.txt)、[许可证 Gauge 字节码](../../evidence/static/license-metrics.txt) 和 [Connector 字节码](../../evidence/static/PineconeSinkConnector.txt)。

JMX 探针采集 7 份快照。采样的 MBean 域包括 JMImplementation, com.sun.management, java.lang, java.nio, java.util.logging, jdk.management.jfr, kafka.admin.client, kafka.connect, kafka.consumer, kafka.producer。采样中未见 Pinecone、Azure、Confluent broker 许可证、OpenCensus 或 Channelz 的 MBean 域。 本次采样未证实 Pinecone Connector 或 Task 注册专属监控指标。Connect worker、Kafka consumer 和 JVM 指标属于各自运行时。

## 指标清单

| 组件 | 指标 | 类型与单位 | 标签及生命周期 | 作用 | 证据 |
| --- | --- | --- | --- | --- | --- |
| Pinecone Connector 与 Task | 无已观测专属指标 | 不适用 | 不适用 | 吞吐、延迟、积压、错误与重试通过 worker 或外部夹具观测 | [静态扫描](../../evidence/static/metrics-scan.txt) |
| Kafka Connect worker | sink-record-read-total 与 sink-record-send-total | Counter，记录 | connector、task，随 Task 重新创建 | 用间隔增量衡量消费与投递 | [空闲](../../evidence/metrics/idle-jmx.txt)、[处理后](../../evidence/metrics/throughput-jmx.txt) |
| Kafka Connect worker | sink-record-active-count | Gauge，记录 | connector、task，随 Task 重新创建 | 反映已消费、等待提交的记录量 | [延迟开始](../../evidence/metrics/slow-upsert-start-jmx.txt)、[延迟结束](../../evidence/metrics/slow-upsert-finished-jmx.txt) |
| Kafka Connect worker | put-batch-avg-time-ms | 批时长均值，毫秒 | connector、task，随 Task 重新创建 | 跟踪完成批次耗时 | [延迟结束](../../evidence/metrics/slow-upsert-finished-jmx.txt) |

## 暴露方式

| 方式 | 入口 | 观测与限制 | 证据 |
| --- | --- | --- | --- |
| JMX | 容器内 9999，`kafka.connect:type=sink-task-metrics,connector=〈名称〉,task=0` | 采样 Connect 指标及 JVM、Kafka client 等全量 ObjectName | [启动前探针](../../evidence/metrics/before-connectors-jmx.txt) |
| Connect 通用 REST | GET /connector-plugins 和 GET /connectors/〈名称〉/status，worker 8083 | 返回插件注册列表、connector.state、tasks[].state 和异常 trace | [插件发现](../../evidence/environment/plugin-discovery.json)、[失败状态](../../evidence/scenarios/unavailable-fail/result.json) |
| 插件 REST 扩展、Prometheus、gRPC 指标服务 | 静态加载入口未识别启用条件或 scrape 路径 | 仅有依赖中的候选服务声明，独立监控端点未验证 | [动态加载清单](dynamic-loading.yaml) |

## 场景变化与问题诊断

### 吞吐

通用 read-total 由 0.0 到 3.0，send-total 由 0.0 到 3.0。正增量对应夹具已接收的向量。累计值可用相邻采样差求吞吐量。

### 延迟

夹具每批注入 2600 毫秒响应延迟。各批次分别测得 2606, 2605, 2605, 2605 毫秒响应时间，延迟期间采样位点为 -1（-1 表示尚未提交），最终位点为 6。 通用 put-batch-avg-time-ms 在两个采样点分别为 NaN 和 2109.2。NaN 表示采样时没有完成批次。未采集 Pinecone 延迟分位数。

### 积压与反压

通用 active-count 由 1.0 到 0.0。send-total 由 0.0 到 6.0。结合测试记录的位点判断投递是否追平。两份离散采样无法确定峰值。

### 失败

夹具调用结果为 UNAVAILABLE，采样时 Task 状态为 FAILED。 失败采样时通用 read-total 为 1.0，send-total 为 0.0。Connector 没有暴露专属错误 Counter。 [失败快照](../../evidence/metrics/after-rpc-failure-jmx.txt)

### 重试与恢复

夹具调用结果为 UNAVAILABLE, OK，采样时 Task 状态为 RUNNING。 恢复由 Connect REST 手动启动失败的 Task。恢复采样时通用 send-total 为 1.0。本次只验证 FAIL 模式，未测得 Pinecone 专属重试 Counter。 [重启快照](../../evidence/metrics/after-task-restart-jmx.txt)

## 证据与限制

JMX 在本次测试 worker 启用。探针通过 java 执行 Connect 容器中的 JmxProbe，每份快照存有命令与退出码。只有当前运行覆盖的空闲、正常写入、延迟、故障及人工重启场景经过动态探测。独立服务指标、生产 exporter、云端配额和索引耗时仍未验证。
