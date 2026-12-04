# Pinecone Sink 私有依赖源码范围

通过原 JAR 的 Maven 元数据定位坐标。CFR 0.152 用于恢复程序结构。使用
`java -jar /Users/jiezhu/.m2/repository/org/benf/cfr/0.152/cfr-0.152.jar <jar> --outputdir <临时目录> --silent true`
读取下列三个 JAR，通过 Evaluate 的 javap/jdeps 结果核对保留方法和调用点。

| 原 JAR | 原类和改写范围 |
| --- | --- |
| lib/connect-utils-0.5.0.jar | `io.confluent.connect.utils.Strings.isNullOrBlank`、`Version.forClass`、`validators.Validators.validUri/oneOfAnyCase`、`recommenders.Recommenders.enumValues`。原 URI 验证支撑逻辑归入 Validators。 |
| lib/connect-formatters-api-0.2.3.jar | `io.confluent.connect.formatter.api.Formatter` 的 value 路径以及 `FormatterProvider` 的发现和构造契约。 |
| lib/connect-formatters-json-0.2.3.jar | `io.confluent.connect.formatter.json.JsonFormatter`、`JsonFormatterConfig` 和 `JsonFormatterProvider`，保留 schema 默认值、cache 边界和 Kafka JsonConverter 实际输出。 |

三组源码都迁移到 `io.automq`，保留前缀之后的包名。原始 API 及通用库中与插件无关的
keys、各类 formatter、ConfigKeys 构建器和配置辅助功能未引入。JsonFormatter 的
key 方向无插件调用。Kafka Connect 3.9.1 worker 提供 connect-json、connect-api、kafka-clients
和 SLF4J，改写类不需要额外运行时依赖。插件 JAR 的版本来源为相同相对位置的
version.properties，也支持 JAR Manifest 的 Implementation-Version。

迁移 ServiceLoader 文件
`META-INF/services/io.automq.connect.formatter.api.FormatterProvider`，provider 为
`io.automq.connect.formatter.json.JsonFormatterProvider`。原始记录位于 Evaluate 的
`service_loaders[24]`。

使用 `javac --release 17` 和 Kafka 3.9.1 编译。以原 JAR 为对照进行 JVM 测试，比较 URI
验证、枚举大小写与推荐顺序、空白字符串、版本资源回退、原始 Struct 与 Map 的 JSON 字节，
并通过 JDK ServiceLoader 发现迁移后的 JSON formatter。对照进程退出码为 0。
