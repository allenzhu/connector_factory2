# S3 Source 3.1.9 行为分析

## 静态发现

原始 ZIP 是 Confluent 发布的商业 Source Connector，主入口为
`io.confluent.connect.s3.source.S3SourceConnector`。入口根据 `mode` 选择两套实现：
`GENERIC` 使用 `GenericS3SourceConnector`/`GenericS3SourceTask`，默认的
`RESTORE_BACKUP` 使用 `RestoreS3SourceConnector`/`RestoreS3SourceTask`。共享依赖还包含
`SchemaSourceConnector`，Connect 的类扫描会将其作为额外插件暴露，但它不是该发行包声明的
S3 Source 入口。来源、类层次与运行时发现证据分别见
`evidence/static/package-origin.txt`、`evidence/static/connector-bytecode.txt` 和
`evidence/environment/plugin-discovery.json`。

Connector ConfigDef 有 58 个唯一键，其中 `format.class`、`s3.bucket.name` 和
`confluent.topic.bootstrap.servers` 没有默认值。Generic Task 另要求 `earliest`、`files`，
Connector 还会注入 `task.id`；任意 `s3.credentials.provider.*` 子属性可透传到实现
`Configurable` 的凭据提供者。完整类型、默认值、验证器、敏感性和条件可见性见
`evidence/static/configdef.txt` 与 `outputs/analysis/configuration.yaml`。

格式、分区器和凭据提供者通过反射创建；AWS HTTP、Jackson 与 Hadoop 运行路径依赖
ServiceLoader。主 Connector 自身没有 Connector ServiceLoader 描述，只能由 plugin path
类扫描发现。重打包必须合并 `META-INF/services`，并保留反射构造器与类名配置，详见
`outputs/analysis/dynamic-loading.yaml`。

## 动态验证策略与观测范围

原包来源为 Confluent，因此 original profile 使用
`confluentinc/cp-kafka-connect:7.9.6`；Kafka 为 3.9.1，S3 语义由同一测试网络中的 MinIO
提供。测试工程通过 `connector.plugin.zip` 在运行时解包到临时 plugin path，没有把原始
ZIP 或 JAR 写入输出。固定运行时、实际命令、插件发现和清理证据位于
`evidence/environment/`。

动态场景选择 `GENERIC` 模式，覆盖对象到 Kafka record 的映射、两 Task 分配、offset
恢复、对象内顺序、batch 上限、解析错误主题、S3 中断恢复、Connect worker 重启、Kafka
中断恢复、schema 演进和状态/日志可观测性。各场景的原始观测位于
`evidence/scenarios/s3-source-*/result.json`；最终通过/失败分类由
`outputs/scenario-catalog.yaml` 和 `outputs/dimension-assessment.yaml` 管理，本分析不以静态
推断替代动态结论。

## 改写约束

`cloud-storage-source-common-3.1.9.jar` 与
`kafka-connect-storage-partitioner-11.2.37.jar` 包含六个同名但字节码不同的 partitioner
类。现有包行为依赖类路径顺序；改写时应保留 source-common 版本并排除、迁移或显式解决
另一组副本。证据见 `evidence/static/dependencies.txt`。

原配置路径还调用 Confluent Kafka 客户端中存在、Apache Kafka 3.9.1 中不存在的
`Utils.join(Object[], String)`。这在 Apache 3.9.1 探针中表现为 `NoSuchMethodError`，而
Confluent 7.9.6-ccs 可运行。该差异不否定 original profile 基线，但 rewritten profile
必须消除该二进制依赖。证据见 `evidence/static/connector-bytecode.txt`。

## 未覆盖项及影响

动态基线没有覆盖默认 `RESTORE_BACKUP` 模式、CSV、Avro、Parquet、String formatter、
自定义 partitioner、真实 AWS endpoint、IAM/STS 角色链、SSE、代理、WAN endpoint 或商业
许可证失败路径。这些能力只能视为静态识别，不能在 Magic/E2E 阶段当作已验证行为。

`validate()` 会创建 S3 客户端并读取 bucket，因此验证结果同时受网络、凭据、授权和 bucket
存在性影响。敏感 PASSWORD 配置以及凭据标识/自定义 provider 属性不得进入日志或测试
快照。若改写更换 AWS SDK、Jackson、Hadoop 或 Netty 版本，还需单独验证 ServiceLoader、
插件隔离和传递依赖收敛，不能仅依靠编译成功判断兼容。
