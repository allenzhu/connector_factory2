# Azure Blob Storage Sink 静态行为分析

## 发行包与入口

原 ZIP SHA-256 为 `e1340b6ad5375fa1eb8057b8feedfb9e2bc05892869f7b4d96fdf905bbe2c467`。
`manifest.json` 将包标识为 Confluent Inc. 的商业 Sink Connector，使用 Confluent Software Evaluation License；主 JAR Maven 坐标为 `io.confluent:kafka-connect-azure-blob-storage:2.2.10`。因此原包运行时应使用 Confluent profile。见 [发行证据](../../evidence/static/package-origin.txt)。

Connector 为 `io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector`，Task 为 `io.confluent.connect.azure.blob.AzureBlobStorageSinkTask`。`taskConfigs(int)` 将同一份配置复制给请求的每个 Task；Kafka 分区分配仍由 Connect Sink 运行时处理。`start()` 初始化许可管理器，`doStart()` 调用许可注册或验证。以上仅是字节码结论，不能证明实际启动成功。见 [入口字节码](../../evidence/static/connector-bytecode.txt)。

## 配置与依赖

主 ConfigDef 合并 Azure、存储格式、分区器和许可配置。`azblob.account.name` 无默认值；`azblob.account.key` 和 `credentials.provider.class` 必须选择其一且不能并用。核心写入控制项包括 `flush.size`、`format.class`、`partitioner.class`、`rotate.interval.ms`、`rotate.schedule.interval.ms`、`schema.compatibility`、`behavior.on.null.values` 与 Azure 重试、超时设置。见 [配置字节码](../../evidence/static/configdef.txt) 及 `configuration.yaml`。

发行包包含 211 个 lib JAR。主插件与同版本 `azure-storage-common` 属于插件自身；Confluent storage、utils 组件为共享依赖；`connect-licensing-extensions` 为许可组件，`connect-ak-non-public` 为非公开依赖；Azure SDK、Parquet、Hadoop、Netty 等是第三方依赖。Kafka Connect API/runtime 和 Kafka clients 未随包提供，由 worker 提供。逐项原始 JAR 元数据见 Init 阶段 `component-inventory.yaml`；分类依据见 [依赖证据](../../evidence/static/dependencies.txt)。

## 动态加载与验证策略

主插件及其他 lib JAR 均无 Kafka Connector ServiceLoader 描述文件。quickstart 指定 `connector.class`，所以需用 Connect 插件发现接口核实运行时类扫描。`credentials.provider.class` 会通过 `Class.forName` 和无参构造反射实例化，要求同时实现 Kafka `Configurable` 与 Azure `ICredentials`；`format.class`、`partitioner.class`、`storage.class` 是类配置扩展点。改写时需保持插件类路径与这些 SPI 的类型关系。见 [动态加载证据](../../evidence/static/dynamic-loading.txt)。

动态测试需要先核实 worker 发现 Connector、许可初始化、Connector 和至少一个 Task 启动，再用固定 Kafka 输入和可观察的 Azure Blob 服务验证对象名、内容、offset 与恢复行为。静态资料中的 exactly-once 描述只构成测试假设，不能据此判定基线通过。场景状态应以本次原 ZIP 的运行证据和 `scenario-catalog.yaml` 为准。

## 未确定项

部分默认值由静态初始化计算，未在字节码常量中直接给出，`configuration.yaml` 标为 `unknown`。继承 ConfigDef 的全部配置键尚未在本文件逐项展开；后续可通过运行时 `/connector-plugins/{class}/config/validate` 或完整 ConfigDef 枚举补齐。商业许可、Connect worker 类路径及 Azure SDK 与 Java 模块访问的兼容性都必须以原包动态执行结果为准。
