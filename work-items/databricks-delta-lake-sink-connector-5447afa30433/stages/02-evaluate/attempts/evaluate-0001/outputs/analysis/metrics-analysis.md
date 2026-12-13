# 插件自定义监控指标分析

## 结论与范围

原始 Databricks Delta Lake Sink 1.1.0 将每个 `put()` 批次内的耗时与输入记录数写入 DEBUG 日志。shaded S3 staging 实现另外计算文件轮转计数，并把缓冲记录数和活跃输出分区数写入日志。静态检查覆盖插件 JAR 的 Connector、Task、配置类、shaded S3 及 ZIP 内的依赖和服务目录。插件 JAR 没有找到 JMX Bean 注册、Kafka 指标注册、Connect REST 扩展或 Prometheus exporter 的实现引用。Kafka broker、Kafka Connect worker 和 JVM 的通用指标另行归属。安装包中的 AWS SDK、Hadoop、ZooKeeper、Databricks JDBC、Dropwizard 和日志脱敏库也提供各自的指标或上报接口。本次 JMX 动态采样在 JDBC 拒绝后观察到 AWS SDK 管理 Bean。其他依赖的上报仍待验证。参见 `evidence/metrics/static-registration.txt` 与 `evidence/metrics/after-jdbc-boundary.txt`。

## 指标清单

| 组件 | 日志字段 | 类型与单位 | 维度 | 生命周期 | 诊断用途 | 证据 |
| --- | --- | --- | --- | --- | --- | --- |
| `DatabricksDeltaLakeSinkTask` | `Beginning put with … records` 中的记录数 | 每个批次的输入记录数快照，单位为条 | Task 与该次 `put()` 批次 | 每次 `put()` 取输入集合大小 | 结合窗口时长估算传入 Task 的吞吐 | 静态推断，`evidence/metrics/static-task-timing.txt` |
| `DatabricksDeltaLakeSinkTask` | `Cleaning up S3 bucket`、`Sending records to S3SinkTask`、`Getting S3 files after sending new records to S3`、`Starting COPY INTO commands`、`Finished put` 等日志的耗时值 | 离散耗时样本，单位 ms | Task 与该次 `put()` 批次 | 每个批次进入 `put()` 时重启 Stopwatch，日志取从批次起点累积的毫秒数 | 由同批次测点的时间差估算阶段耗时，`Finished put` 对应完成的整次调用 | 静态推断，`evidence/metrics/static-task-timing.txt` |
| shaded S3 `TopicPartitionWriter` 和 `S3SinkTask` | `RotationByInterval`、`RotationByScheduledInterval`、`RotationByFlushSize`、`RotationByPartitionerMaxFiles` | 按原因累计的整数计数，单位为轮转触发次数 | Kafka topic-partition 和日志内的 `OutputPartition`，条目数随 writer 接触的输出分区增加 | 每个新 writer 从零开始，现有 writer 的同一分区用连续两次快照的差值计算期间轮转次数。跟踪器随 writer 创建，关闭或重建 writer 会结束该累计序列 | 分辨达到记录数、打开文件数或时间阈值所触发的轮转 | 静态推断，`evidence/metrics/static-rotation.txt` 中的 `incrementRotationBy*Count` 及 `FileRotationTracker.toString()` |
| 同上 | `RotationByDiffName`、`RotationByDiffSchema`、`RotationByDiffType`、`RotationByDiffVersion`、`RotationByDiffParams`、`RotationByNullSchema` | 同上 | 同上 | 同上 | 定位名称、结构、类型、版本、参数和空 schema 引发的轮转 | 静态推断，`evidence/metrics/static-rotation.txt` 中的 `incrementRotationBySchemaChangeCount` 及 `incrementRotationByNullSchemaCount` |
| shaded S3 `TopicPartitionWriter` | `total buffered records` | 写入器当前批次的记录数，单位为条，日志快照 | Kafka topic-partition | 随写入递增，批次完成流程中可清为零，writer 重建后重新累计 | 定位某个 staging writer 正在处理的批次，以及长时间未回落的缓冲 | 静态推断，`evidence/metrics/static-rotation.txt` 中的 `recordCount` 和 `logDiagnosticInfoIfNeeded` |
| 同上 | `active partitions` | 活跃输出分区数快照，单位为个 | Kafka topic-partition | 每次日志取 writer 内部 `recordCounts` 映射的大小 | 结合 `partitioner max open files limit` 判断 staging 分区增多带来的文件压力 | 静态推断，`evidence/metrics/static-rotation.txt` 中的 `recordCounts` 和 `logDiagnosticInfoIfNeeded` |

## 暴露方式

| 方式 | 位置 | 启用条件 | 实测状态 | 证据 |
| --- | --- | --- | --- | --- |
| 日志 | `io.confluent.connect.databricks.deltalake.DatabricksDeltaLakeSinkTask` 的 `Beginning put`、S3/COPY INTO 阶段及 `Finished put` | DEBUG 可见且执行相应批次。采集前应对 SQL、凭据和记录内容脱敏 | 静态识别 | `evidence/metrics/static-task-timing.txt` |
| 日志 | `io.confluent.connect.s3.shaded.S3SinkTask` 的 `TopicPartition: …, SchemaCompatibility: …, FileRotations: …`，统计文本按 `OutputPartition` 分组 | staging 写入路径调用对应 writer，且该 logger 的 DEBUG 可见 | 静态识别 | `evidence/metrics/static-rotation.txt` |
| 日志 | `io.confluent.connect.s3.shaded.TopicPartitionWriter` 的 `DIAGNOSTIC: Connector has … total buffered records … active partitions: …` | writer 进入 `write()` 时检查距上次诊断是否至少 300000ms。INFO 可见时写入该次快照。首个采样可能出现在首次调用 | 静态识别 | `evidence/metrics/static-rotation.txt` |
| JMX | `com.amazonaws.management:type=AwsSdkMetrics`，属性含 `MetricsEnabled`、`MetricQueueSize`、`RequestMetricCollector`、`ServiceMetricCollector` | 创建 AWS S3 客户端后进入采样 | 实测 AWS SDK 管理 Bean 的 ObjectName 和属性名，其值及上报状态待测 | `evidence/metrics/after-jdbc-boundary.txt` |
| REST 与 Prometheus | 未定位插件 HTTP method、path、字段或 exposition 格式 | Hadoop 依赖携带 Prometheus Servlet 和 Metrics2 sink。未定位插件使用这些端点的入口 | 未验证插件暴露 | `evidence/metrics/static-registration.txt` |
| Databricks JDBC telemetry | 驱动提供遥测类。插件的 Databricks JDBC URL 包含 `EnableTelemetry=0` | 适用于插件使用随包 Databricks JDBC 驱动的分支 | 静态确认传入的配置 | `evidence/metrics/static-registration.txt` |

## 场景变化与问题诊断

### 空闲与吞吐

空闲时预期相同 writer 的轮转计数保持稳定，配置了调度轮转且批次仍有数据时可能触发轮转。正常负载下可累加 `Beginning put` 记录数并除以窗口时长估算 Task 输入速率。staging 配置主要使用计划轮转，`RotationByScheduledInterval` 的同 writer 差值可用于统计计划轮转触发。Delta 表的记录交付速率需要另外采集。未验证该趋势。

### 延迟

同批次多个 DEBUG 测点之间的毫秒差可帮助定位 S3 或 Delta SQL 阶段开销，`Finished put` 提供完成批次的总耗时。未定位专用延迟 Gauge、Histogram、Timer 或预聚合分位数。p95、p99 需由足够的同类耗时样本计算，当前未验证延迟趋势。

### 积压/lag

输入在 staging writer 内累积时，缓冲记录快照可能升高，写入完成后可回落。Kafka consumer lag 由 worker 或 broker 通用指标测量，已 staging 且尚未完成 Delta 写入的数据需要单独观测。未验证减速或恢复时的曲线。

### 失败

shaded S3 Task 有按 Kafka topic-partition 记录异常的路径，Delta Task 有 JDBC 打开失败诊断。未定位插件独立发布的 failure Counter，实际运行状态和错误时间应从 worker 状态及完整日志确认。实测 JDBC 回环拒绝后，Connector 为 RUNNING、Task 为 FAILED，状态追踪返回 SQLState=CONNECTION_ERROR。一次拒绝故障用例证明启动失败的诊断路径，持续失败时的日志量仍待测。参见 `evidence/scenarios/delta-jdbc-local-boundary-status.json`、`evidence/scenarios/delta-jdbc-local-boundary-timeline.json` 与 `evidence/environment/connect.log`。

### 重试

Delta Task 对部分操作调用指数退避重试，S3 client 使用 AWS SDK 重试策略。未定位由插件注册的重试计数、速率或时间分布。重试次数需要依据测试故障时间线、夹具请求次数和 worker 日志实测，当前未验证。

## 动态采样

在 Confluent Kafka Connect 7.9.6 的同一 worker 内运行 JMX 名称和属性探针，采样点为提交 Connector 前和 JDBC 拒绝后的 Task FAILED 状态。采样成功。第二次新增的 Connector、Task、SinkTask 与错误统计 ObjectName 由 Kafka Connect worker 提供，AWS SDK 的新增 Bean 归属 SDK 管理面。两次采样均未定位 Databricks Delta 插件专用的 JMX ObjectName。REST 探针覆盖 `GET /connector-plugins`、`GET /connectors/{name}/status` 和配置验证，返回的是 Kafka Connect 的插件、状态和校验字段。Prometheus 端点仍待确认。测试未向 topic 生产记录，文件轮转计数、缓冲统计及 put 延迟未获得动态样本。

## 证据与限制

- `evidence/metrics/static-registration.txt` 包含 `jar tf`、插件 class 常量标记搜索、Manifest、依赖及服务目录、`jdeps` 与 `javap` 检查。插件常量中未找到 JMX、Kafka 指标、Connect REST 扩展、Micrometer、Dropwizard、OpenTelemetry 或 Prometheus 客户端入口。依赖可能随其配置、动态加载及服务端条件产生单独的遥测。
- `evidence/metrics/static-task-timing.txt` 提取 Task 的 DEBUG 测点、批次输入条数和 Stopwatch 起点及单位。
- `evidence/metrics/static-rotation.txt` 包含 Delta Task 调用 shaded S3 Task 的链路、分区 writer 生命周期、SLF4J 日志调用，以及文件轮转计数的累加、文本输出和缓冲诊断表达式。
- 静态识别的计数和日志格式还需在 Connect worker 中采样。实际暴露、字段标签基数、采样值和场景变化需要动态证据确认。
- `evidence/metrics/before-connector.txt` 和 `evidence/metrics/after-jdbc-boundary.txt` 记录 JMX 原始输出和探针退出码。
