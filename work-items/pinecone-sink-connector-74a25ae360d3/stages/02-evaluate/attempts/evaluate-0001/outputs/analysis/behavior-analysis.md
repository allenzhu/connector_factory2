# Pinecone Sink 1.1.1 行为分析

## 发行包、入口与配置

ZIP 描述中的 owner 为 Confluent, Inc.，评估许可及描述明确说明发行来源；主 JAR 的 Maven 坐标是 `io.confluent:kafka-connect-pinecone-sink:1.1.1`，与用户指定版本一致。归档名和 descriptor 里的 `1.1.1-preview` 属于发行描述，工作项版本为用户明确指定的 1.1.1。证据：`evidence/static/package-origin.txt`、`evidence/static-metrics/meta-kafka-connect-pinecone-sink-1.1.1.jar.json`。

主插件只有六个 class。Connector 为 `io.confluent.connect.pinecone.PineconeSinkConnector`，返回 `PineconeSinkTask.class`，通过扫描发现（没有 Connector ServiceLoader 声明）；原包在固定 cp-kafka-connect:7.9.6 中实际发现，Connector 与至少一 Task RUNNING。见 `evidence/environment/plugin-discovery.json`、`evidence/scenarios/mapping-map/startup-status.json`。

八个插件配置是 pinecone.endpoint/api.key/namespace/azure.openai/openai.endpoint/openai.api.key/openai.deployment、behavior.on.error。endpoint 必填且只接受 HTTPS，API key 为 PASSWORD；namespace 默认空，Azure mode 默认 false，OpenAI 配置默认空，错误策略默认 FAIL。有效 ConfigDef 动态验证 error_count=0，HTTP endpoint 被明确拒绝，37 个配置同时包含 Connect 通用和 Confluent 许可字段，归属详见 `configuration.yaml` 与 `evidence/static/configdef-dynamic-valid.json`。敏感值在 evidence 中脱敏，测试只使用合成 fixture key。

Connector 给每个 Task 相同原始配置，Kafka 分区分配由 worker 完成；许可注册在 Connector start 发生。原包需要镜像提供的许可实现，测试启动命令从同一 cp-kafka-connect:7.9.6 镜像已有 acl-7.9.6.jar 中取许可类到**容器临时目录**加入 CLASSPATH；没有替换、patch 或复制原始插件 JAR到工作项。测试命令/worker日志保留该运行环境。依赖分类及潜在 ServiceLoader/JNI/反射入口见 `dependencies.yaml`、`dynamic-loading.yaml`。

## 数据与外部协议

Task 对 Map、Struct 或 JSON String 取 `id`、`values`、`metadata`，使用 protobuf `Vector` 与 `UpsertRequest(namespace,vectors)` 通过真实 TLS gRPC `/VectorService/Upsert` 同步写入。id 缺失/空白时生成随机 UUID；key、header 不作为向量字段。Map 数值转 float；标量 metadata 的 string/number/bool 类型保留，List 等未直接支持类型调用 toString。**实测 metadata.tags=["a","b"] 变为字符串 "[a, b]"**。这不是 mock 预设：模拟器解析真实 protobuf metadata kind 后保存；完整 `actual.json` 与失败断言见 `evidence/diagnostic-metadata-list/scenarios/mapping-list-preservation/`。基线的 mapping-map 场景固定该原包字符串语义，数组保留候选单独分类 ORIGINAL_FAILED 并排除出默认门禁。

Azure mode 使用 Azure SDK HTTPS embeddings 接口，先取 embedding，再把原 Map value 的字段加入 metadata。Map 模式实际获得固定 `[0.25,0.5,0.75]` 并写入 Pinecone。静态 Task 将 OpenAI embedding 请求按16条拆分；此批次边界和非Map Azure变体没有动态验证。首次模拟 HTTP endpoint 被 Azure KeyCredentialPolicy 正确拒绝；补模拟 HTTPS 8443 后通过，这属于测试环境协议修正，不是原包失败。见 `evidence/candidate-run-02/` 与最终 `evidence/scenarios/mapping-azure-embeddings/result.json`。

协议模拟器源在 `outputs/e2e-tests/src/test/resources/pinecone_simulator.py`，使用 Python 3.12-slim + grpcio 1.70.0。字段编号来自原包 public protocol 常量（UpsertRequest vectors=1、namespace=2；Vector id=1、values=2、metadata=3；UpsertResponse count=1）。它解析原包发出的 protobuf，维护 namespace/id 的 overwrite 状态，验证 metadata 到达类型，支持 UNAVAILABLE、同步延迟及 pause/unpause；TLS证书/私钥与 worker truststore仅存临时runtime并删除。Netty使用 JVM 默认 truststore，测试关闭 OpenSSL避免其独立信任路径；该选择已有JdkSslClientContext/GrpcSslContexts字节码证明。

## 交付、错误和恢复

一次 put 的 records 构成一次 upsert；测试通过 consumer max.poll.records=3 验证九条消息各批不超过3条。1200ms外部延迟使同步批次阻塞，外部全部确认后 offset=9，未引入异步排队。相同分区同id的两个upsert按顺序执行，后值覆盖前值；不声称跨分区总序或 exactly-once。

FAIL 在 gRPC UNAVAILABLE 后抛 ConnectException，Task FAILED，消费记录未成功写入；手动重启Task后从未提交offset再次消费并成功。IGNORE记录错误后直接返回，worker提交offset但外部没有该id；这也是必须保留的原包行为。LOG路径与IGNORE共享返回分支仅经静态确认，没有插件原生自动retry、DLQ或ErrantRecordReporter调用。完整异常堆栈保留，不仅记录e.getMessage。见 `evidence/scenarios/error-fail/result.json`、`error-ignore/result.json` 和 worker日志。

Connector重启、worker容器真实重启都在已有提交offset后恢复，新记录成功、旧记录没有新增成功调用。外部服务暂停1200ms恢复后原同步RPC继续完成。Kafka单broker暂停2000ms后继续处理新记录，已提交位置保留；不将此结果外推为多broker故障转移、长时网络分裂或云服务SLA。Struct schema v1/v2和新增可选字段已通过，任意破坏性schema变更未验证。

## 监控与证据边界

当前运行配置没有已观测插件自定义指标。全JAR静态扫描和七组完整JMX快照、三个HTTP404指标端点证据详见 `metrics-analysis.md`。ConfluentLicenseValidator 的 licenseStatus 是未被Connect许可链调用的静态候选，不能冒充实际暴露；Kafka/Connect/JVM通用指标单独排除。

14个通过场景进入 `behavior-baseline.yaml`，另有1个实际原包候选失败和2个不适用场景。默认Maven门禁只执行通过基线，已知候选需显式 `connector.include.original.failed=true` 才运行。工程同时保留 original（Confluent 7.9.6）与 rewritten（Kafka/Connect 3.9.1）profile；rewritten须只发现一个类名以 `.PineconeSinkConnector` 结尾的Connector，允许后续源码恢复改变命名空间。

没有生产凭据、真实Pinecone云账号、Azure模型或搜索/索引管理操作。模拟器足以建立Sink调用的TLS/upsert/metadata/错误/恢复语义，未覆盖索引服务端检索、稀疏向量管理、许可长期到期和生产监控exporter。每个行为维度都已分类，无 BLOCKED；这些限制不能被当作动态成功声明。
