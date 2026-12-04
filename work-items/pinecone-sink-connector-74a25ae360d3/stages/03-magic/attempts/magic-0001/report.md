# Pinecone Sink Connector 源码恢复

Pinecone Sink 1.1.1 的 Maven 多模块工程已恢复并通过干净构建。13 个 Evaluate 基线场景已迁入 Apache Kafka Connect 3.9.1 测试工程。

## 恢复内容

- 恢复 Connector、Task、配置定义与向量转换器。迁移后的入口为 `io.automq.connect.pinecone.PineconeSinkConnector`。
- 对原包实际调用的三个私有依赖恢复所需工具和 JSON Formatter 源码。原版与改写工具的对照检查覆盖配置校验、版本查询、JSON 输出和 ServiceLoader。
- 使用 Maven Central 上的 Pinecone、Azure OpenAI 等公共依赖，并由 Kafka Connect worker 提供 Kafka API、Connect API、JsonConverter 和 SLF4J。
- 保留 Pinecone TLS gRPC、Azure OpenAI embeddings 与向量及元数据转换路径。移除原始归档的 Confluent 许可证专用调用和依赖。

## 验证与产物

使用 OpenRewrite 执行 import 清理和 Java 格式规范化。Maven reactor 编译生产和测试源码并生成 distribution ZIP，随后保存清单和证据并清理构建产物。测试保留 Evaluate 已验证的断言，等待 E2E 在 Apache Kafka Connect 3.9.1 上实际执行。
