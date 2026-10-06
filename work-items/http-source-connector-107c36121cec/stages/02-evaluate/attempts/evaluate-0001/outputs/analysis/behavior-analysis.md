# HTTP Source 1.0.5 行为分析

## 静态发现

实际入口为 `io.confluent.connect.http.HttpSourceConnector` / `HttpSourceTask`；发行包 quickstart 中的旧类名不可用。Connector 按 `entity.names` 将实体分给不超过 `tasks.max` 个 Task，Source partition 为 `entity`，offset 支持 simple incrementing、chaining 和 cursor pagination。详细类与配置证据见 `evidence/static/connector-bytecode.txt`、`configdef.txt`。

HTTP 请求支持 GET/POST、headers、敏感 headers、参数和 body 模板。响应由 JSON pointer 选择数组、对象或 scalar 并转为 schemaful Connect value。单实体内保持数组顺序，不承诺跨实体全局顺序。重试由 `max.retries`、`retry.backoff.ms` 和状态码集合控制；无插件专属 DLQ。

## 动态策略与结果

测试在 `confluentinc/cp-kafka-connect:7.9.6` 中加载原 ZIP，以 Kafka 3.9.1 和隔离的 Python HTTP fixture 执行。11 个维度各有一个真实场景，均通过；Maven 原始日志、Connect/Kafka/fixture 日志、REST 状态、HTTP 请求与 Kafka record 均保存在 evidence。测试工程在运行时解压外部传入的 ZIP，未内嵌插件二进制。

## 未知项与风险

本次正向基线验证了带 JSON body 的 HTTP 500 重试，但未把静态发现的“非 2xx 空 entity 可能绕过状态检查”和“未检查 JSON/offset 异常可能占住 in-flight slot”作为通过结论；它们应在 Optimize/E2E 增加负向场景。Cursor pagination 的空页、模板 replacement 中 `$`/反斜杠以及 OAuth/TLS/代理也未纳入当前固定基线。

包内 license 文档与实际多个 JAR 版本不一致；依赖恢复必须依据实际 JAR、内嵌 POM 和 Manifest，见 `evidence/static/dependencies.txt`。
