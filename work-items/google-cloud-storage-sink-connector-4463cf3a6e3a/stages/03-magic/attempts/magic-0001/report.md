# Magic 报告：google-cloud-storage-sink-connector 11.0.20

## 结论

Magic attempt `magic-0001` 状态为 `SUCCEEDED`。插件主 JAR 已恢复为可读源码，仍被使用但无法
公开解析的三个私有依赖已按实际闭包源码化，插件自有入口和实现已迁移至 `io.automq.*`。
工程完成全 reactor 源码归一化、干净构建和 distribution 审计，并在留证后清除了全部构建产物。

该状态只说明 Magic 契约完成，不表示 rewritten E2E 已通过。本阶段没有运行 Optimize、完整
E2E 或 Publish。

## 输入与基线

- 源 ZIP SHA-256：`4463cf3a6e3aa12ae0e7a5466ee2e43b0a0384f8db85966002ab6a464b8199e8`
- Evaluate attempt：`evaluate-0001`
- Evaluate 场景：10 个 `BASELINE_PASSED`，1 个 `ORIGINAL_FAILED`
- 生成工程：`project/google-cloud-storage-sink-connector`

`gcs-error-retry-dlq` 在原插件上已失败，因此按契约没有迁移，也没有把原失败行为伪装为改写
基线。其余 10 个场景均逐项映射到 rewritten-only Java 测试。

## 源码恢复

使用 CFR 0.152 恢复 `kafka-connect-gcs-11.0.20.jar`。最终 source module 包含 26 个生产 Java
文件：主 JAR 的 22 个顶层类型，以及私有依赖中实际需要的 `Utils`、`GcpCredentials`、`Time`
和 `SystemTime` 四个支撑类型。恢复范围和逐类来源记录在
`outputs/analysis/decompilation.yaml`。

恢复后的私有包迁移如下：

- `io.confluent.connect.gcs.*` -> `io.automq.connect.gcs.*`
- `io.confluent.connect.ak.*` -> `io.automq.connect.ak.*`
- `io.confluent.connect.utils.*` -> `io.automq.connect.utils.*`
- `io.confluent.common.*` -> `io.automq.common.*`

最终入口为 `io.automq.connect.gcs.GcsSinkConnector` 和
`io.automq.connect.gcs.GcsSinkTask`。Storage、四种 Format 和默认凭据提供器等动态类名也已同步。

## 依赖处置

四个 `kafka-connect-storage-*` 12.0.12 构件在 Confluent Public 可解析且与发行包组件一致，作为
公开依赖保留。以下三个原组件无法从 Maven Central 或 Confluent Public 解析，但保留代码仍
实际使用，因此仅恢复所需源码：

- `connect-ak-non-public:0.24.0`：`Utils`
- `connect-utils:0.6.8`：`GcpCredentials`
- `common-utils:7.5.17-2`：`Time`、`SystemTime`

`connect-licensing-extensions:0.9.54` 的许可证创建、注册和配置路径已删除；未被静态、动态或
基线使用的 `provider-integration:0.185.0` 也未保留。最终 ZIP 不含这些原私有组件、License
组件或 Kafka worker 提供的 JAR。Schema Registry 公开依赖链带入的 `common-utils:7.7.8` 是
不同的公开运行时构件，不是被源码化的原私有 `7.5.17-2` 组件。

## 工程与构建

Maven reactor 包含 `kafka-connect-gcs`、`distribution` 和 `e2e-tests` 三个子模块。使用固定版本
OpenRewrite 6.46.1 对全 reactor 执行 RemoveUnusedImports 与 AutoFormat，解析失败数为 0；
全部 Java 源码使用四空格缩进，最大物理行宽为 120。

最终执行 `mvn -B clean package -DskipTests`，4/4 reactor module 成功，重新编译 26 个生产
源码和 1 个 E2E 测试源码。生成 ZIP 共 144 个条目，包含 rewritten 主 JAR 和四个 storage
12.0.12 JAR；不含 Kafka worker、License、provider-integration 或三个原私有 JAR。清单留证后
执行 `mvn -B clean`，工程中不再保留 `target/`、JAR、class 或 ZIP。

所有新增或修改的异常日志均保留完整堆栈，异常作为 logger 最后参数；未发现仅记录
`getMessage()` 的 warn/error，也未记录凭据或 credential JSON。

## E2E 基线迁移

迁移测试固定使用 `apache/kafka:3.9.1` 和 rewritten Connector、Task、Storage、Format 类名。
公开分区器仍使用 `io.confluent.connect.storage.partitioner.DefaultPartitioner`。测试 Java 中已
删除 original runtime、Confluent License 和 cp-kafka-connect 执行分支；原 Confluent profile
只作为 `test-contract.yaml` 的审计元数据保留。

10 个基线测试保留数据内容、对象路径、offset、顺序、schema、REST 状态和故障恢复断言。
逐场景说明见 `outputs/e2e-migration.yaml`。Magic 只执行了编译，没有启动 Kafka、Connect 或
GCS emulator；完整行为验证留给后续 `connector-e2e` 阶段。

## 风险与后续验证

- 旧 `io.confluent.connect.gcs.*` 私有入口被有意移除，现有部署配置必须切换到 `io.automq.*`。
- GCS 请求中的原 user-agent 字符串和 `confluent.user.agent.tag.prefix` 系统属性为保持未覆盖行为
  而保留；若产品要求改变外部品牌标识，应在 Optimize 中修改并由 E2E 验证。
- 当前只验证源码解析、编译、分发边界和基线测试迁移；外部系统恢复、worker/Kafka 重启、
  schema 演进和对象内容仍需完整 rewritten E2E 覆盖。

当前没有阻止 Magic 成功提交的未解决组件、依赖或兼容性引用。
