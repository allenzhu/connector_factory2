# 插件自定义监控指标分析

## 结论与范围

检查连接器 JAR、shaded S3 写入器及发行包内随插件加载的依赖。原插件通过日志输出批次条数和耗时，shaded S3 写入器通过日志输出文件轮转计数、缓冲记录和活跃分区。静态扫描覆盖 JMX、Kafka Metrics、REST 扩展、Micrometer、Dropwizard、OpenTelemetry 和 Prometheus 注册点、ServiceLoader 与 Manifest。动态 JMX 名称采集在连接前、Task 空闲、写入、重试、积压排空及 schema 失败后执行，扫描未定位插件自有的 JMX 指标。Connect worker 的 sink-task metrics、Kafka 和 JVM 对象属于运行时，AWS 的 `AwsSdkMetrics` 属于 SDK。

[evidence/metrics/static-registration.txt](../../evidence/metrics/static-registration.txt) · [JMX 观测汇总](../../evidence/metrics/jmx-summary.json)

## 指标清单

| 归属 | 字段 | 类型、单位与维度 | 生命周期 / 作用 | 可定位证据 |
| --- | --- | --- | --- | --- |
| `DatabricksDeltaLakeSinkTask` | `Beginning put with … records` | 各次调用的样本，记录条数，按 Task 和批次 | 进入 `put` 时采集。累计条数除以窗口长度可估算输入吞吐 | `evidence/metrics/static-task-timing.txt`、`evidence/metrics/plugin-log-samples.txt` |
| 同上 | S3 清理、暂存、COPY 前后与 `Finished put` | 从该批次启动到测点的离散毫秒样本，按 Task 和批次 | 每次 `put` 重置 Stopwatch。同批次连续测点之差用于归因延迟 | 同上 |
| shaded S3 写入器 | `RotationByInterval`、`RotationByScheduledInterval`、`RotationByFlushSize`、`RotationByPartitionerMaxFiles` | 按原因计数，以轮转次数为单位，按 Kafka topic-partition 和 writer 的输出分区 | 每个 writer 独立累计，重建重置。同一 writer 用相邻快照差估算轮转频率 | `evidence/metrics/static-rotation.txt`、`evidence/metrics/plugin-log-samples.txt` |
| 同上 | `RotationByDiffName`、`RotationByDiffSchema`、`RotationByDiffType`、`RotationByDiffVersion`、`RotationByDiffParams`、`RotationByNullSchema` | 按 schema 差异类型累计，标签和单位同上 | 定位触发轮转的 schema 变化类别 | `evidence/metrics/static-rotation.txt` |
| 同上 | `total buffered records`、`active partitions` | 记录数和分区数的快照，按 Kafka topic-partition | writer 进入写入路径时按节流间隔记录，提交或关闭 writer 会改变计数 | `evidence/metrics/static-rotation.txt`、`evidence/metrics/plugin-log-samples.txt` |

## 暴露方式

- Worker 日志。试验通过 Connect 管理 REST 调整 Delta Task、shaded S3 Task 和分区写入器的 DEBUG 级别，保留原日志。分区 writer 的 `DIAGNOSTIC` 记录位于 INFO。 [Logger 配置响应](../../evidence/metrics/logger-config-initial.json) · [日志样本](../../evidence/metrics/plugin-log-samples.txt)
- JMX。采样通过 worker 内 JVM 的露出点读取 ObjectName 和属性名。创建 S3 客户端后出现 `com.amazonaws.management:type=AwsSdkMetrics`，包含 `MetricsEnabled`、`MetricQueueSize`、`ServiceMetricCollector` 等属性。该探针只列属性名。 [空闲快照](../../evidence/metrics/tasks-idle.txt)
- REST 和 Prometheus。实测的插件发现、配置校验和状态 API 由 Connect worker 提供。Prometheus exporter 或插件自有 REST 指标注册入口在所检查的发行内容里未定位。原包构建 JDBC URL 时传入 `EnableTelemetry=0`。 [静态扫描](../../evidence/metrics/static-registration.txt) · [配置验证](../../evidence/scenarios/delta-invalid-address.json)

## 场景变化与问题诊断

### 空闲与吞吐

空闲后写入 3 条记录，Delta 表和分区 offset 分别从无到 3 行及 2/1。两个 Kafka 分区在 LocalStack 留下各自的 Parquet。DEBUG 输入条数是单次 Kafka Task 回调的样本，不能作为已写入 Delta 的计数。 [初次写入](../../evidence/scenarios/delta-initial-write.json)

### 延迟

对一次 COPY 注入 8 秒延迟。夹具在调用期间和服务端提交后分别采样。Task 对应的批次总耗时样本为 8208 毫秒。该夹具不估计生产环境延迟分位。 [延迟和排空证据](../../evidence/scenarios/delta-batching-backpressure.json) · [批次日志](../../evidence/metrics/plugin-log-samples.txt)

### 积压/lag

延迟时，分区 0 有新输入，已提交消费组 offset 保持 5，Delta 保持 6 行。延迟解除后分别变为 8 和 9。JMX 只记录通用 sink-task 指标的名字；此处的消费进度来自 Kafka Admin。 [延迟和排空证据](../../evidence/scenarios/delta-batching-backpressure.json)

### 失败

固定 schema 目标拒绝含额外列的 Parquet，Task FAILED，Delta 保留原列和 11 行。状态附带完整异常，记录本次实际失败路径。 [固定 schema 失败和 offsets](../../evidence/scenarios/delta-schema-evolution.json)

### 重试

提交前并发更新错误和提交后响应错误都得到重试。Worker 日志有重试次数和退避毫秒，夹具提供 COPY 请求和提交序列。成功后再次触发的 COPY 跳过已写入文件。 [提交前重试](../../evidence/scenarios/delta-error-retry.json) · [提交后重放](../../evidence/scenarios/delta-external-recovery.json) · [日志原始样本](../../evidence/metrics/plugin-log-samples.txt)

## 证据与限制

- 证据摘录来自 Connect 实测日志。静态依赖扫描保留原始命令和候选引用。日志计数器的生命周期由字节码推断，诊断位置以抽样为准。
- AWS SDK Bean 的可见性和属性名已实测。上报启用值、插件常驻吞吐率与数据库端 p95/p99 需要带指标值的长期生产观测。
- 下游由本地兼容端点模拟。实际 Delta 事务、Kafka offset 和暂存 Parquet 均来自运行数据。
