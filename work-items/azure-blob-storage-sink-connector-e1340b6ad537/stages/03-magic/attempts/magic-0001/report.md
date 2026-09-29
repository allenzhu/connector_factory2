# Magic 报告：azure-blob-storage-sink-connector 2.2.10

## 结论

Magic attempt `magic-0001` 状态为 `SUCCEEDED`。两个插件自有 JAR 已恢复为独立 Maven
源码模块，四个仍被使用且无法从公共仓库解析的私有依赖已按实际调用闭包源码化；
`connect-ak-non-public` 已确认无静态、动态或资源引用并按 `removed_unused` 处置。Connector、
Task 和相关私有实现已迁移到 `io.automq.*`。工程完成干净构建并生成 distribution；清单留证后
删除构建产物。

该状态只说明 Magic 契约完成，不表示 rewritten E2E 已通过。本阶段没有运行 Optimize、完整
E2E 或 Publish。

## 输入与基线

- 源 ZIP SHA-256：`e1340b6ad5375fa1eb8057b8feedfb9e2bc05892869f7b4d96fdf905bbe2c467`
- Evaluate attempt：`evaluate-0001`
- Evaluate 行为基线：11/11 场景为 `BASELINE_PASSED`
- 生成工程：`project/azure-blob-storage-sink-connector`

## 源码恢复

使用 Vineflower 1.12.0 在临时 runtime 中恢复源码；CFR 0.152 仅对 ByteArray/Json provider
做交叉核对，未替代主恢复结果。`azure-storage-common-2.2.10.jar` 与
`kafka-connect-azure-blob-storage-2.2.10.jar` 分别对应同名 source module。原公共模块内嵌的
四个 `io.confluent.connect.storage.format` 接口与公开
`kafka-connect-storage-format:12.0.14` 字节码一致，工程删除重复源码并直接依赖公开构件。

最终恢复 54 个生产 Java 文件（`azure-storage-common` 32 个、
`kafka-connect-azure-blob-storage` 22 个），并保留 3 个测试 Java 文件。恢复范围、工具和未复制内容见
`outputs/analysis/decompilation.yaml` 与 `evidence/decompilation/source-recovery.txt`。

## 依赖处置

四个 `kafka-connect-storage-*` 12.0.14 构件在 Maven Central 返回 404、在 Confluent Public
返回 200，因此保留为公开依赖。以下四个构件在两个公共仓库均稳定返回 404，但保留代码或
运行时仍使用其能力，故按 `private_rewritten` 处理：

- `connect-utils:0.6.6`
- `common-utils:7.5.17-2`
- `credential-providers:0.180.0`
- `provider-integration:0.194.0`

`connect-ak-non-public:0.24.0` 虽不可公开解析，但配置逻辑已改用 JDK `String.join`，静态、
动态和资源扫描均无剩余引用，按 `removed_unused` 处置且未恢复其源码或二进制。
`connect-licensing-extensions:0.8.22` 只服务于已删除的 License 创建、注册和配置路径，最终
源码与 ZIP 均不再引用。详细分类、解析结果及使用闭包见 `outputs/analysis/component-map.yaml`、
`outputs/analysis/dependencies.yaml` 与 `evidence/dependencies/`。

Kafka Connect API、Connect JSON 和 `kafka-clients` 由目标 worker 提供；源码模块使用
`provided`，distribution 明确排除 `kafka-clients`。最终分发还将 Netty 统一到
`4.1.137.Final`、Bouncy Castle 统一到 `1.86`、Jackson 主族统一到 `2.21.x`，与原发行包
的对应版本一致。修复前可复现的 Netty `NoClassDefFoundError` 已消失，详见
`evidence/dependencies/runtime-convergence.txt`。

## 入口与兼容性

新入口为：

- `io.automq.connect.azure.blob.AzureBlobStorageSinkConnector`
- `io.automq.connect.azure.blob.AzureBlobStorageSinkTask`
- `io.automq.credentialproviders.azure.AzureICredentialsTokenProvider`

生产源码和资源未保留旧私有 `io.confluent.*` 实现或薄兼容入口。公开 storage、Avro 和
serializer 依赖继续使用其真实包名。quickstart、Format 类名、storage 默认类和凭据反射入口
均已同步；凭据 provider 仍要求公共无参构造并实现 Kafka `Configurable` 与 Azure
`ICredentials`。

## 工程与构建

Maven reactor 包含：

- `azure-storage-common`：源码模块
- `kafka-connect-azure-blob-storage`：源码模块
- `distribution`：生成 `azure-blob-storage-sink-connector-2.2.10.zip`
- `e2e-tests`：迁移后的行为基线测试

执行 `mvn -B clean package -DskipTests`，5/5 reactor module 成功。随后执行凭据模块离线测试，
2 个测试全部通过：反射入口/接口契约和注入 Kubernetes client 的配置路径均通过；工程共保留
3 个测试 Java 源文件。最终 ZIP
包含两个 source module JAR、Avro 7.9.6 构件和四个 storage 12.0.14 构件，不含 worker 提供的
`kafka-clients`，也不含四个已改写私有 JAR、`connect-ak-non-public` 或 License JAR。

## E2E 基线迁移

Evaluate 的 11 个 `BASELINE_PASSED` 场景已完整迁移至
`e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/AzureBlobStorageSinkE2ETest.java`。
场景、测试夹具、输入、故障注入、规范化和断言语义保持不变。

测试以 `connector.runtime.profile` 区分运行时：original profile 使用 Confluent Kafka Connect
7.9.6 与原入口；rewritten profile 使用 Apache Kafka Connect 3.9.1 与新入口。License 配置仅在
original profile 添加。逐场景映射见 `outputs/e2e-migration.yaml`。

## 风险与后续验证

- 未执行真实 Kubernetes TokenRequest 或 Azure token exchange；离线测试不能替代实际工作负载
  身份环境验证。
- 本阶段未执行 rewritten 完整 E2E；Azurite、Connect worker、Kafka 恢复及 DLQ 等行为仍应由
  `connector-e2e` 阶段验证。
- Netty 的类链接烟测已通过，但当前 macOS 宿主不能验证 Linux epoll native transport 的实际
  可用性，该路径仍需后续容器 E2E 覆盖。
- 旧 `io.confluent.*` 私有入口被有意移除，已有部署配置必须更新为对应 `io.automq.*` 类名。

当前没有阻止 Magic 成功提交的未解决组件、依赖或兼容性引用。
