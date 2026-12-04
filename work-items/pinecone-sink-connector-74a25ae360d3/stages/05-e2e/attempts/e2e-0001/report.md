# Pinecone Sink Connector 1.1.1 E2E 报告

work_item_id: `pinecone-sink-connector-74a25ae360d3`  
attempt_id: `e2e-0001`  
status: `SUCCEEDED`

本次只执行一个 E2E attempt。固定输入为 `magic-0001`、`optimize-0001` 与 `evaluate-0001`；14 个 `BASELINE_PASSED` 场景全部在 Apache Kafka/Connect 3.9.1 的 `rewritten` profile 运行通过，0 failures、0 errors、0 skipped。没有修改源码、POM、测试断言或行为基线。

## 构建与实际测试产物

构建命令：`mvn -B -pl kafka-connect-pinecone-sink,distribution -am clean verify`，退出码 0；15 个生产模块单元测试通过，依赖收敛通过。ZIP 在 E2E 开始前从本次 distribution 构建复制为 `outputs/tested-artifact.zip`，后续测试命令直接使用此文件，测试后没有重构建或替换产物。ZIP 完整性检查通过，共 118 entries、63,183,167 bytes。

SHA-256：`4bed0cd93ee200e89064b8e74d34bb09cdcfa4c6a0a15b2dfbb4ac6265d9328f`。

测试命令（工作目录 `project/pinecone-sink-connector/e2e-tests`）：

```text
mvn -B verify -Dconnector.runtime.profile=rewritten -Dconnector.plugin.zip=/Users/jiezhu/github/connector_factory2/work-items/pinecone-sink-connector-74a25ae360d3/stages/05-e2e/attempts/e2e-0001/outputs/tested-artifact.zip -Dconnector.evidence.dir=/Users/jiezhu/github/connector_factory2/work-items/pinecone-sink-connector-74a25ae360d3/stages/05-e2e/attempts/e2e-0001/evidence
```

Maven 退出码 0，JUnit E2E 用时 59.004 秒。关键证据：`evidence/build/maven.log`、`evidence/build/build-result.json`、`evidence/build/distribution-contents.json`、`evidence/runtime/maven-e2e.log` 和 `evidence/runtime/TEST-io.automq.connectorfactory.evaluate.PineconeSinkE2ETest.xml`。

## 首次启动

精确发现 `io.automq.connect.pinecone.PineconeSinkConnector`，首次 Connector 与至少一个 Task 均为 RUNNING；双 Task 场景两 Task 均 RUNNING。REST 根路径确认 Kafka Connect `version=3.9.1`、`commit=f745dfdcee2b9851`。broker 与 worker 使用 `apache/kafka:3.9.1`，worker 执行 Apache `connect-distributed.sh`。Pinecone fixture 使用 TLS gRPC protobuf Upsert，Azure 分支使用独立 HTTPS embeddings 端点与合成凭据。

证据：`evidence/runtime/connect-version.yaml`、`evidence/environment/plugin-discovery.json`、`evidence/environment/connect-version.json`、各场景的 `startup-status.json`。

## 场景结果

| scenario_id | status | 实际观察 |
|---|---|---|
| mapping-map | PASSED | id=map-1、values=[0.25,1.5,-2] 与 scalar metadata 正确，tags="[a, b]"；gRPC API-key header 存在，key/header 不参与映射。 |
| mapping-string-uuid | PASSED | 产生 canonical UUID，values=[0.5,1.0]，metadata.text=string-fixture；UUID 字段按固定规则规范化。 |
| task-assignment | PASSED | 两个 Task RUNNING，两个分区各交付一条向量，消费组两个分区 offset 均为 1。 |
| offset-recovery | PASSED | Connector/Task 重启后 before 仅成功调用一次、after 成功，最终 offset=2。 |
| delivery-ordering | PASSED | 同分区相同 id 顺序上送两次，最终 values=[0.5] 覆盖 [0.25]。 |
| error-fail | PASSED | 先 UNAVAILABLE，Task FAILED 并保存完整异常栈；手动重启后 OK、RUNNING，offset=1。 |
| error-ignore | PASSED | UNAVAILABLE 记录未进入外部状态，Task 保持 RUNNING，offset=1。 |
| batching-backpressure | PASSED | 九个 id 全部交付，五个 RPC 批次大小最多 3，各 RPC 耗时至少 1.1s（实际 1.200–1.207s），最终 offset=9。 |
| schema-evolution | PASSED | Struct v1/v2 均交付 values=[0.25]，metadata 为空，新增可选字段未进入向量映射。 |
| observability-operations | PASSED | 有效配置 error_count=0；HTTP endpoint 被 HTTPS-only validator 拒绝；七次 JMX 采样成功，仅见通用指标，三个 metrics 路径均为 404。 |
| external-system-recovery | PASSED | gRPC fixture 暂停 1200ms 后恢复，external-recover 成功交付，offset=1。 |
| connect-worker-recovery | PASSED | 真实 worker 容器重启后 RUNNING，worker-before 成功仅一次、worker-after 成功，offset=2。 |
| kafka-recovery | PASSED | 单 broker 暂停 2000ms 恢复后继续交付，kafka-before 成功仅一次、kafka-after 成功，offset=2。 |
| mapping-azure-embeddings | PASSED | 真实 Azure SDK 请求本地 HTTPS embeddings API，Pinecone TLS gRPC 接收 values=[0.25,0.5,0.75]，metadata.text=hello-fixture。 |

各场景保留配置、输入（存在写入时）、结果、启动状态、时间线与共享 worker 日志引用。FAIL 场景保存 Task FAILED 的完整异常栈；synthetic fixture credentials 在持久化证据中脱敏。

## 基线范围与观察限制

仅消费 task 引用的基线、规范化、catalog、dimension assessment 和当前工程。14 个迁移测试主体与原 Evaluate 方法保持一致，原有等待上限为交付/offset/FAILED 75s、Connector/Task 启动及恢复 120s，背压 RPC 最小 1.1s；UUID 是唯一规范化字段。额外只读核对结果文件中的 UUID canonical 格式、String values、Struct values/metadata、精确 FQCN、版本和指标暴露，没有改写测试或扩大容差。

`mapping-list-preservation` 是 `ORIGINAL_FAILED`，不加入门禁；`mapping-map` 保留原包 `metadata.tags="[a, b]"` 字符串语义。`plugin-native-dlq` 与 `pinecone-control-plane-search` 是 `NOT_APPLICABLE`，未执行。迁移只适配 FQCN 与原 Confluent licensing topic 配置，实际运行不依赖许可配置。

Kafka recovery 只覆盖单 broker 2000ms 暂停恢复；顺序只覆盖单分区，schema 只覆盖新增可选字段。FAIL/IGNORE 已动态验证，LOG 未被列为独立动态基线。模拟器验证真实 TLS 协议与 SDK 数据路径，不覆盖真实 Pinecone/Azure 云认证、模型语义、搜索或控制面。 原有 `awaitOffset` 是 `>= expected`，本次持久化 offset 实际分别为 1/2/9 等精确预期值。

七次 JMX 采样退出码均为 0；只发现 Kafka/Connect/JVM 通用域，未发现插件自定义指标。有效配置 `error_count=0`，HTTP endpoint 验证 `error_count=1`；三个 metrics endpoint 均 404，与原包观察相符。证据为 `evidence/metrics/summary.json`、七个 `*-jmx.txt`、动态配置与 HTTP probe JSON。

## 清理与项目指纹

Testcontainers teardown 移除本次 broker、worker、simulator 和 network，删除临时插件解压、TLS 私钥、证书、truststore 与 Probe class。Docker 前后快照确认无新增容器/网络残留，保留已有资源。复制纯文本测试报告后删除 `distribution/target, kafka-connect-pinecone-sink/target, e2e-tests/target`；project、outputs 与 evidence 没有 target、散落 JAR/class 或符号链接，唯一保留二进制为实际测试 ZIP。没有额外 E2E runtime，因此无需额外 runtime cleanup。

prepare 冻结指纹与清理后指纹均为 `f20b702048f15be18201cb14f966c87c9534a6882b160c4e6955fa2f0c9fc399`。ZIP 测试前后 SHA-256 一致。证据：`evidence/environment/cleanup.json`、`evidence/runtime/host-before.json`、`evidence/cleanup/host-after.json`、`evidence/cleanup/cleanup-result.json`。

issues: `[]`。无需人工动作。本 attempt 不触发 Optimize 或 Publish；结果通过正式 commit 入口提交。
