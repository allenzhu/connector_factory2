# 插件指标静态审计（供 metrics-analysis.md 合并）

## 结论与范围

静态分析未发现 `io.confluent.connect.pinecone` 主插件自有 Connector/Task 注册、计算或暴露的监控指标。主 JAR 只有 6 个 class，完整 `javap -p -c -verbose`、`jdeps -verbose:class`、ASCII 常量及 Methodref/InterfaceMethodref 常量池扫描均已保存。扫查覆盖原始 ZIP 的全部 123 个 JAR、27310 个 class，包含 Pinecone、Confluent 许可/格式化/Reporter、Azure OpenAI、gRPC、Netty、Reactor、Yammer Metrics、OpenCensus 集成依赖。

随包 `confluent-licensing-new-7.5.8-14-ce.jar` 的 `ConfluentLicenseValidator` 具有一个许可状态字符串 Gauge 的完整注册代码，但主 Connector 的实际静态许可链是 `LicenseConfigUtil.createLicenseManager` → `ConnectLicenseManager.Builder` → `new LicenseManager` → `registerOrValidateLicense`；没有调用 `ConfluentLicenseValidator.start`。服务声明属于 `org.apache.kafka.server.license.LicenseValidator`，并非 Connect REST extension 或 Connector SPI。因此必须把它保留为**静态候选、动态未验证**，不能仅凭 JAR 随包就加入“已暴露自定义指标”清单。

扫描未发现自定义 `ConnectRestExtension` 实现/服务声明、Prometheus client/exporter、OpenTelemetry meter/exporter 或插件监控端点；主插件配置中没有独立监控开关、端点或标签配置。Reactor 的 Micrometer API 引用、Azure meter 接口、OpenCensus 和 gRPC metric POJO 只表明依赖具备可选能力，不证明 Pinecone Task 已启用/暴露。

Kafka 客户端 producer/consumer/AdminClient、Connect worker/task 的 record/byte/lag/rate/put-batch/offset/error 指标，以及 JVM memory/thread/GC 指标属于运行时通用指标，全部排除在插件自定义清单之外。Connector 启动创建的许可 Kafka 客户端所产生的 Kafka 通用指标同样排除。

## 候选指标清单

| 组件 | 指标名称/属性 | 类型 | 单位 | 标签/基数 | 生命周期 | 可发现问题 | 状态/证据 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 随包 ConfluentLicenseValidator（server LicenseValidator SPI） | `confluent.license:type=LicenseValidator,name=licenseStatus` / `Value` | `Gauge<String>` | 无，许可状态枚举 | ObjectName 固定 `type` 与 `name`，未使用 connector/task/topic 标签；此注册调用的名称基数为 1 | `start` 成功走到末尾时注册；`close` 从默认 registry 删除，JmxReporter 监听移除后注销 MBean；并非每批重置 | 许可 trial/expired/invalid 状态变化，不能诊断写入吞吐、延迟、积压或重试 | 静态推断，实际启用/暴露未验证。S4、S5、S6、S7 |

Gauge 的 `value()` 返回 `licenseStatus.name().toLowerCase(Locale.ROOT)`。静态枚举包含 `trial`、`trial_expired`、`free_tier`、`free_tier_expired`、`license_active`、`license_expired`、`invalid_license`；这些是代码允许的候选值，**不是实测样例**。这是一个离散状态 Gauge，不能求增量/rate，不能按数值上升/下降解释。

## 暴露方式与启用条件

| 方式 | 静态暴露面 | 条件/配置 | 动态状态 | 证据 |
| --- | --- | --- | --- | --- |
| JMX 候选 | `confluent.license:type=LicenseValidator,name=licenseStatus`，属性 `Value` | 必须有 host/server 实例加载并启动 `ConfluentLicenseValidator`；其 `enabled()` 常量为 true；start 成功后 `Metrics.defaultRegistry().newGauge` 注册。Yammer `Metrics` 静态初始化会启动默认 JmxReporter。未发现 Pinecone 主插件显式加载此 SPI | 未验证；主 agent 应查询 `confluent.license:*` 并保留启动前后结果 | S4–S8 |
| 自定义 REST | 无静态发现 | ZIP 中无 `META-INF/services/org.apache.kafka.connect.rest.ConnectRestExtension`，无主插件 HTTP listener/REST extension | 未验证；Connect `/connectors/*/status` 与 `/connector-plugins` 属于通用状态，不能归入插件指标 | S1、S2、S3 |
| Prometheus | 无静态发现 | Methodref/InterfaceMethodref 扫描为 0 个 `io/prometheus/` 引用；无 exporter 服务/配置 | 未验证；如运行 `/metrics`、`/prometheus` 探针，需保存状态码和正文 | S1、S2、S3 |
| OpenTelemetry | 无静态发现 | Methodref/InterfaceMethodref 扫描为 0 个 `io/opentelemetry/` 引用；gRPC xDS 的 proto `OpenTelemetryConfig` 是配置模型 | 未验证 | S1、S2、S3 |
| Micrometer/Reactor | 只有依赖可选能力 | 常量池中 16 个 Reactor 相关 class 引用 Micrometer；ZIP 没有 Micrometer registry/exporter 实现。主插件无 `.metrics(...)` 调用 | 未验证；不把依赖内部候选计入插件清单 | S1、S2、S3 |
| Azure meter | 仅接口/noop 回退 | `DefaultMeterProvider.createMeter` 若 provider 缺失返回 `NoopMeter.INSTANCE`；服务元数据未发现 `com.azure.core.util.metrics.MeterProvider` provider。主插件只使用默认 OpenAIClientBuilder | 未验证，未发现插件注册或 exporter | S9、S1–S3 |

## 场景变化与问题诊断

以下为静态边界，动态结果由主 agent 的 `evidence/metrics/` 采样合并后补充；本附件不声明任何已观测趋势。

- **空闲/启动前后**：许可 Gauge 只有 SPI 实际加载并启动才出现；原始 ZIP 内有 Gauge 类不等于启动即注册。应比较启动前与 Connector/Task RUNNING 后的 ObjectName 与 Value，并在无 bean 时保存完整查询结果。
- **吞吐**：主插件无自定义累计 Counter/rate。`upsertResponse.getUpsertedCount()` 用于日志，不更新 registry；`Successfully upserted` 日志和 `Put N vectors` 不属于指标。许可状态不会因为记录数量增加而单调增长。处理停滞需参照 Connect/Kafka 通用 record/lag 与外部模拟器调用记录。
- **延迟/外部变慢**：主插件无 Timer/Histogram/Summary/p95/p99 指标。同步 blockingStub.upsert 能导致批次执行耗时增加，但不能从许可 Gauge 推断延迟；依赖含 Reactor metrics 不能替代实测暴露证据。
- **积压/背压**：主插件无 queue depth、backlog、lag Gauge。许可 Gauge 不随积压增长；lag 必须注明 Kafka/Connect 通用指标。阻塞写入与处理批次行为可由调用时间线验证。
- **失败**：主 Task 错误处理日志并按 behavior.on.error 决定抛 ConnectException 或返回，未增加自定义失败 Counter；许可 Gauge 只能反映许可失败，不能把数据转换或 Pinecone RPC 失败解释成 `invalid_license`。
- **重试/恢复**：主插件无自定义 retry Counter/rate。任何 gRPC/Azure 依赖内部 retry 和 Connect 的重试仍须动态验证；许可 Gauge 不代表网络 retry。若 bean 未实际出现，所有许可趋势均标“未验证”，不能报告数值变化。

## 证据索引

| ID | 文件/范围 | 内容 |
| --- | --- | --- |
| S1 | `evidence/static-metrics/scan-index.json`、`jar-tf-*.txt`、`meta-*.json` | 123 JAR 清单、SHA-256、class 数、metrics 命名候选、Manifest/pom.properties/服务声明；原始 jar tf 命令与结果 |
| S2 | `evidence/static-metrics/strings-*.json` | 全部 class 中 ASCII 常量扫描；模式覆盖 metric、Micrometer、OTel、Prometheus、MBean/JMX/management、ConnectRestExtension、Yammer/Dropwizard/Codahale |
| S3 | `evidence/static-metrics/metrics-method-references.json`、`dynamic-method-references.json` | 对全部 class 常量池 Methodref/InterfaceMethodref 的静态调用引用审计；主插件 metrics 与反射调用引用都为 0；全包 JMX 4 class、Kafka common metrics 0、Yammer 50、Micrometer 16、OTel 0、Prometheus 0 |
| S4 | `evidence/static-metrics/javap-io.confluent.license.validator.ConfluentLicenseValidator.txt` | enabled/start/registerMetric/close，精确 ObjectName、注册和注销；start 调用点 lines 1018–1022，registerMetric 方法中 `%s:type=%s,name=%s` |
| S5 | `evidence/static-metrics/javap-io.confluent.license.validator.ConfluentLicenseValidator$2.txt` | `Gauge<String>.value()` lowercase 枚举值，无数值累计 |
| S6 | `evidence/static-metrics/javap-io.confluent.license.validator.ConfluentLicenseValidator$LicenseStatus.txt` | 7 个许可状态枚举 |
| S7 | `evidence/static-metrics/javap-com.yammer.metrics.reporting.JmxReporter.txt`、`javap-com.yammer.metrics.reporting.JmxReporter$GaugeMBean.txt`、`javap-com.yammer.metrics.Metrics.txt` | MBean 属性 `getValue`，默认 reporter 自动注册与移除机制 |
| S8 | `evidence/static-metrics/javap-io.confluent.connect.pinecone.PineconeSinkConnector.txt`、`javap-io.confluent.connect.utils.licensing.ConnectLicenseManager.txt`、`javap-io.confluent.connect.utils.licensing.ConnectLicenseManager$Builder.txt`、`javap-io.confluent.connect.utils.licensing.LicenseConfigUtil.txt`、`meta-confluent-licensing-new-7.5.8-14-ce.jar.json` | 主 Connector 许可链 new LicenseManager 并 finally stop；服务声明是 server LicenseValidator，未显式调用 Gauge Validator |
| S9 | `evidence/static-metrics/javap-com.azure.core.util.metrics.DefaultMeterProvider.txt`、`javap-com.azure.core.util.MetricsOptions.txt`、`javap-com.azure.ai.openai.OpenAIClientBuilder.txt` | provider 缺失时 NoopMeter、默认客户端构建；不证明 metric exporter 已启用 |
| S10 | `evidence/static-metrics/jdeps-*.txt` | 主插件/Pinecone/Confluent/Yammer/Reactor 字节码 class 依赖；完整命令和退出码 |
| S11 | `evidence/static-metrics/javap-io.pinecone.configs.PineconeConnection.txt`、`javap-io.netty.handler.ssl.JdkSslClientContext.txt`、`javap-io.netty.handler.ssl.OpenSsl.txt`、`javap-io.grpc.netty.GrpcSslContexts.txt` | TLS 模拟器所需默认 truststore 和关闭 OpenSSL 的本地字节码证据，与指标无关但供动态基线配置复核 |

## 限制与未知项

1. 本附件只处理静态审计；真实 JMX ObjectName/Value、REST 状态码、采样前后值、吞吐/故障/恢复轨迹须由主 agent 动态测试补充。禁止把“静态候选”改写为“已观测”。
2. Azure core/openai/http-netty 的模块化 JAR 在 `jdeps --multi-release base -cp ...` 中触发 JPMS 缺模块错误。隔离 public JAR 后仍缺 worker 提供的 `org.slf4j` 模块；完整栈保存于 `jdeps-azure-*.txt`、`jdeps-module-*.txt`、`jdeps-module-isolated-*.txt`。这些组件的 class 常量池、服务文件、jar tf 与针对性 javap 已检查；错误只限制 jdeps 模块图，不能推定运行时失败。
3. 完整 class 常量池扫描发现大量第三方 reflection/JNI/ServiceLoader 引用；它能识别潜在动态加载，但不证明这些路径在当前配置执行。主插件本身未发现显式反射加载，OpenAI 模式和数据面仍需运行验证。
4. 未执行额外云凭据或网络服务测试，没有为许可到期/长期失效制造真实账户，也不推断 Gauge 的动态变化。原始 JAR/ZIP/class 未复制到 work item，所有保留文件都是文本/JSON/YAML 证据。
