# S3 Source Connector Magic 报告

## 结论

Magic `magic-0001` 已完成源码恢复、私有依赖收敛、包迁移、基线测试迁移和干净构建。工程版本为 `3.1.9`，目标运行时为 Apache Kafka Connect `3.9.1`。本阶段不执行改写后 E2E，因此该结论不代表 E2E 已通过。

## 源码恢复

三个插件自有 JAR 分别恢复为 `kafka-connect-s3-source`、`cloud-storage-source-common` 和 `kafka-connect-parquet-formatter` 独立模块。仍被使用且公共仓库不可解析的 `connect-utils-0.6.8.jar` 与 `kafka-connect-storage-core-11.2.37.jar` 按实际引用范围恢复为源码模块；后者仅保留 Evaluate 识别的 `SchemaSourceConnector` 与 `SchemaSourceTask` 入口。

所有插件自有和私有改写实现已从 `io.confluent.*` 迁移到对应的 `io.automq.*`。最终入口包括：

- `io.automq.connect.s3.source.S3SourceConnector`
- `io.automq.connect.s3.source.GenericS3SourceTask`
- `io.automq.connect.storage.tools.SchemaSourceConnector`
- `io.automq.connect.storage.tools.SchemaSourceTask`

## 依赖处置

`kafka-connect-storage-common`、`kafka-connect-storage-format`、`connect-ak-non-public` 和 `provider-integration` 在保留代码及最终运行时中均无引用，已排除。`connect-licensing-extensions` 仅属于已删除的 License 路径，也未进入工程。

`cloud-storage-source-common` 与 `kafka-connect-storage-partitioner` 中六个同名 partitioner 的原始字节码不同；工程保留 source-common 版本并排除 storage-partitioner 副本，避免类路径顺序改变行为。Avro、Parquet、AWS SDK 与 HTTP transport 使用公开 Maven 依赖，实际解析和 distribution 内容均已有证据。

## 兼容性

配置中的 ByteArray、JSON 格式类及 partitioner 类型已迁移到 `io.automq`。两个与 Kafka 3.9.1 不兼容的 `Utils.join(Object[], String)` 调用已替换为 JDK `String.join`。最终生产源码和资源不再引用已迁移实现的旧包名，原始 License 二进制也未进入 distribution。

## E2E 基线迁移

Evaluate 的 11 个 `BASELINE_PASSED` 场景全部迁入 `e2e-tests`，覆盖数据映射、task 分配、offset 恢复、顺序、错误主题、批处理、schema 演进、可观测性、MinIO 恢复、Connect worker 恢复和 Kafka 恢复。Java 执行路径仅允许 `rewritten` profile 和 `apache/kafka:3.9.1`；原始 Confluent 镜像只保留在 `test-contract.yaml` 的审计元数据中。

## 构建与归一化

OpenRewrite `6.46.1` 按顺序执行 `RemoveUnusedImports` 与 `AutoFormat`，解析失败数为 0。最终 Java 源码满足四空格、无制表符和 120 列门禁。随后执行全 reactor `clean package -DskipTests` 成功，E2E 测试源码也完成编译。distribution 包含全部五个源码模块产物及所需 ServiceLoader 依赖；清单已在清理构建目录前保存。

## 后续阶段

下一阶段应由 Optimize 执行初始收敛，再由 E2E 在 Kafka 与 Kafka Connect 3.9.1 上运行全部 11 个基线场景。
