# 插件自定义监控指标分析

## 结论与范围

在本次原包运行配置下，**未发现 Pinecone Connector/Task 或实际加载的集成依赖对外暴露的自定义监控指标**。检查覆盖 123 个分发 JAR、27310 个 class；主插件只有 6 个 class，其常量池指标注册 Methodref 数为 0，没有自定义 ConnectRestExtension 或监控配置。具体 jar tf、javap -verbose、jdeps、ASCII 常量和方法调用扫描见 `evidence/static-metrics/commands-and-method.txt`、`scan-index.json`、`metrics-method-references.json`。主插件对 upsertedCount 仅写日志，未注册 Counter。

动态在固定 `confluentinc/cp-kafka-connect:7.9.6` 中查询完整 JMX ObjectName 与所有可读属性；启动空闲及正常吞吐、延迟/积压、失败、手动恢复、Connector 活跃空闲均成功采样。采样命令 `java -cp /tmp Probe` 与退出码 0、原始属性值保存在 `evidence/metrics/*-jmx.txt`，汇总在 `evidence/metrics/summary.json`。未出现静态许可候选 `confluent.license:*`、Pinecone 自定义域或 Azure exporter。依赖具备 Yammer/Micrometer/OpenCensus 等能力不等于该 Task 使用了它们。

Kafka producer/consumer/admin、Kafka Connect worker/task 与 JVM memory/thread/GC 是通用指标，全部排除在插件清单之外；许可 Kafka 客户端产生的 Kafka 通用指标也排除。`/connector-plugins` 和 `/connectors/{name}/status` 是通用 Connect REST 状态，不能计作插件指标。

## 指标清单

| 组件 | 指标名称或 JSON 字段 | 类型 | 单位 | 标签与生命周期 | 作用与问题 | 证据与状态 |
| --- | --- | --- | --- | --- | --- | --- |
| Pinecone Connector/Task | 无已观测自定义指标 | 不适用 | 不适用 | 不适用 | 无插件指标可用于检测吞吐、RPC 延迟、积压、失败或重试；应结合通用 Connect 指标、Task 状态与上游响应 | 已观测的负面结论：7 组 `evidence/metrics/*-jmx.txt`，HTTP 探针；静态主插件 API 调用扫描 |
| 随包 ConfluentLicenseValidator（server LicenseValidator SPI） | 候选 `confluent.license:type=LicenseValidator,name=licenseStatus` / 属性 `Value` | 静态 `Gauge<String>`，离散许可状态 | 无 | 固定 type/name，无 connector/task/topic 标签；该类 start 注册、close 从 registry 删除 | 只能表示 trial/active/expired/invalid 等许可状态，不能诊断数据面吞吐或重试 | 静态推断，**运行中未暴露**：`evidence/static-metrics/javap-io.confluent.license.validator.ConfluentLicenseValidator.txt` 与完整动态 bean 清单 |

许可状态的代码候选值包括 trial、trial_expired、free_tier、free_tier_expired、license_active、license_expired、invalid_license；这些不是实际样例。主 Connector 的许可链是 ConnectLicenseManager → LicenseManager，并未调用该 server Validator 的 start。因此不存在可报告的 Gauge 数值变化，不可把其字符串求 delta/rate。未发现插件 Counter、Histogram、Timer 或 Summary；不存在可报告的插件 p95/p99。

## 暴露方式

| 方式 | ObjectName 或 HTTP method/path | 配置/端口与启用条件 | 返回字段/样例与实测状态 | 证据 |
| --- | --- | --- | --- | --- |
| JMX | 全部 ObjectName；专门检查 `confluent.license:*` 与 Pinecone 域 | 测试以本地 9999 JMX/RMI 开启 JVM 通用管理，认证/SSL 关闭且只用于隔离容器；Probe 在容器内查询 localhost | 122 个启动通用 bean，活跃 Task 139 个左右；自定义许可 bean 始终缺失。每个 ObjectName 和属性均保存 | `evidence/metrics/startup-idle-jmx.txt`、`connector-active-idle-jmx.txt` 及其他场景快照 |
| 自定义 REST / Prometheus | GET `/metrics`、`/prometheus`、`/actuator/prometheus` | Connect 8083；原插件没有 exporter/端点配置 | 三者均为 HTTP 404；JSON `error_code=404`, `message=HTTP 404 Not Found`。没有 Prometheus 文本指标或 scrape endpoint | `evidence/metrics/http-probes.json` |
| REST 状态 | GET `/connectors/{name}/status`、`/connector-plugins` | Connect 通用 REST | 用于确认 RUNNING/FAILED 和插件发现；排除出自定义指标 | `evidence/scenarios/*/startup-status.json`、`environment/plugin-discovery.json` |
| Azure/Micrometer/OpenCensus | 无实际 exporter 被发现 | Azure DefaultMeterProvider 找不到 MeterProvider 返回 NoopMeter；主插件不设置 metrics/exporter，未发现 meter-provider 服务 | 静态缺省路径/noop；SDK 独立 exporter 与 OpenCensus 开关未启用、未验证；不加入指标清单 | `evidence/static-metrics/javap-com.azure.core.util.metrics.DefaultMeterProvider.txt`、`meta-*.json`、`metrics-method-references.json` |

## 场景变化与问题诊断

### 吞吐

没有插件累计 Counter/rate。正常写入一条 Map 向量时，**通用** `kafka.connect:type=sink-task-metrics,connector=mapping-map,task=0` 的 read-total/send-total 均为 1，active-count 为 0；空闲 operations Task 的 read/send 为 0。Counter 表示本 Task 生命周期的累计值；只有同一生命周期的前后值可以求 delta，rate 要除以采样间隔，不能把累计值当速率。见 `evidence/metrics/normal-throughput-jmx.txt` 和 `connector-active-idle-jmx.txt`。Pinecone 写入确认仍需模拟器的实际 RPC/最终 namespace-id 状态，见 `evidence/scenarios/mapping-map/result.json`。

### 延迟

没有插件 Timer/Histogram/Summary。对每次 RPC 注入 1200ms 时，原始事件 completed_at-started_at 均不低于 1.1s，Connect 通用 put-batch-max-time-ms 大于 1200ms，说明同步阻塞执行了注入延迟。put-batch-avg-time-ms 的均值可能低于 1200ms，因为 worker 也调用空批次 put；不能把它解释为纯 RPC 均值或 p95/p99。精确值见 `evidence/metrics/delay-drained-jmx.txt` 与 `evidence/scenarios/batching-backpressure/result.json`；RPC 时间戳为模拟器观测，不是插件暴露的指标。

### 积压/lag

没有插件 backlog Gauge。延迟场景的通用 sink-record-active-count 从 1 降至 0，send-total 从 0 增至 9，最终提交 offset=9，九条记录追平。active-count 是 worker 当前待确认批次数量，不能等同于 Kafka 的全部积压。通用 consumer records-lag 即时样本和 records-lag-max 窗口最大值分开保存：首个采样可能尚未包含后续生产的全部数据，drained 样本的历史 max 仍可大于零而即时 lag=0。这不证明连续的积压曲线；仅有快照，不伪造峰值/p95 或完整时间序列。见 `evidence/metrics/delay-backlog-jmx.txt`、`delay-drained-jmx.txt`。

### 失败

注入 gRPC UNAVAILABLE 后 FAIL 模式的 Task FAILED，send-total=0、active-count=1；Connect 通用 task-error-metrics 的 total-record-errors、total-record-failures、total-errors-logged 均为 0。实际失败可由完整 Task exception stack 与 RPC event 证明，而这些通用计数器没有增长：这是 Task.put 抛出的异常，不能假设 Connect 转换/容错层计数器统计了每个外部 RPC 错误。该解释是结合 Task bytecode 与 worker stack 的推断。见 `evidence/metrics/failure-jmx.txt`、`evidence/scenarios/error-fail/result.json`、`evidence/environment/connect-worker.log`。

### 重试

主插件无自定义 retry Counter。UNAVAILABLE 之后没有自动 RPC 重试；手动重启 Task 才再次消费未提交记录并成功写入，RPC 事件为先 UNAVAILABLE、后 OK；total-retries 在前后均为 0。Task 重建可能重置通用累计指标，不能跨实例计算 delta/rate。IGNORE 模式则返回并提交 offset，记录未写入，保持原包语义。见 `evidence/metrics/retry-after-restart-jmx.txt`、`evidence/scenarios/error-fail/result.json` 和 `error-ignore/result.json`。

## 证据与限制

- 静态范围、每个候选的注册/注销和类型证明详见 `outputs/analysis/metrics-static.md` 及其 S1–S11 索引；全 JAR 扫描与 class 常量池审计是实际命令产物。
- JMX Probe 源在测试工程的 sampleMetrics 方法中，运行时宿主 javac --release 11 编译标准 JMX 客户端再复制临时 class 到容器，最终删除；没有持久化原始或 Probe class。第一次尝试镜像 JRE 缺 compiler 的完整异常已保留在 `evidence/candidate-run-01/metrics/`，最终快照全部退出码 0。
- `evidence/metrics/summary.json` 只提取真实值；`*-jmx.txt` 保留全部 ObjectName 与可读属性。空闲、吞吐、延迟、积压、失败、手动恢复均采样，没有自定义 bean；未测试许可证长期到期、云 exporter、生产认证和服务端索引控制面。
- 三个 Azure modular JAR 的 jdeps 因 worker-provided SLF4J JPMS 解析失败；完整栈已保留，针对性的 javap、服务和常量池扫描完成。实际 Azure embeddings 路径在 TLS 模拟器上通过，但不等价于验证云端模型或其独立监控后端。
- 不启用任何 production exporter；其启用条件与趋势为“未验证”。这些不是当前插件运行所必需的信息，不存在 BLOCKED 的行为维度。
