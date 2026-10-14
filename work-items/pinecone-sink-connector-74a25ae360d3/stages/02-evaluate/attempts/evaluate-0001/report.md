# Pinecone Sink Connector 1.1.1 Evaluate

## 目标与执行概要

工作项 `pinecone-sink-connector-74a25ae360d3`，attempt `evaluate-0001`。固定 run_id 为 `pinecone-1.1.1-20261014T164142-9a34fefd`，引用 Init `init-0001`；所有prepare输入由正式入口冻结，没有修改task或pipeline。

原ZIP SHA-256为 `74a25ae360d3e6a20833acffcaf9b4b20b5032c551faea1c8fffb1f80826b653`。用户明确版本1.1.1与主JAR版本一致；preview归档名保留在来源证据中。发行来源Confluent，原包固定运行 `confluentinc/cp-kafka-connect:7.9.6` + Kafka 3.9.1，成功发现Connector并启动Task。

最终基线门禁：**15 tests，14 passed，0 failures，0 errors，1 skipped，Maven exit 0**。跳过的是仅用于诊断的原包metadata数组保留候选；该候选已另行实际执行，1 test/1 failure/exit1，准确分类ORIGINAL_FAILED。目录共17场景：14 BASELINE_PASSED、1 ORIGINAL_FAILED、2 NOT_APPLICABLE、0 BLOCKED。本次阶段结论SUCCEEDED；无待处理人工动作。

## 关键发现

- Map、JSON String、Struct映射、随机UUID、双Task、schema v1/v2、新增可选字段、Azure HTTPS embeddings均取得真实原包动态证据。
- 原包metadata List转字符串；输入tags数组成为 `"[a, b]"`。数组保留候选未进入基线；已通过的映射基线明确固定原包字符串行为。
- FAIL导致Task FAILED，手动重启重放未提交记录；IGNORE保持RUNNING并提交offset，错误记录未写入。没有插件原生自动retry或DLQ。LOG仅经静态确认。
- 同步TLS gRPC upsert在1200ms延迟下产生背压；同分区相同id按调用顺序覆盖。Connector/worker重启、外部pause恢复及Kafka短时暂停均已验证。
- 123 JAR/27310 class静态指标审计与7组完整JMX采样未发现实际插件自定义指标；三个候选指标HTTP路径均404。许可Gauge仅为未调用的静态候选。Kafka/Connect/JVM通用指标明确排除，详见指标分析。

## 11个维度验收

| 维度 | 结果与场景 |
| --- | --- |
| data_mapping | Map、String/UUID、Struct及Azure分支通过；List保留候选ORIGINAL_FAILED，原包字符串语义已入基线 |
| task_assignment | 两分区、tasks.max=2，两个Task RUNNING并交付两分区数据 |
| offset_recovery | 提交offset后Connector重启，已提交id无新增成功调用，新记录offset前进 |
| delivery_ordering | 同分区同id两次upsert，后值覆盖；不声称跨分区总序 |
| error_retry_dlq | FAIL失败后手动恢复与IGNORE丢弃/提交均通过；插件原生DLQ不适用 |
| batching_backpressure | max.poll.records=3、1200ms延迟、九条数据排空且offset=9 |
| schema_evolution | Struct v1/v2、新增可选字段忽略，无metadata仍成功 |
| observability_operations | ConfigDef验证、HTTPS限制、JMX及REST负面暴露证据完成 |
| external_system_recovery | 服务pause/unpause后同步RPC完成；search/control-plane不适用 |
| connect_worker_recovery | worker容器真实重启，配置、Task、已提交offset恢复并交付新记录 |
| kafka_recovery | 单broker暂停2000ms恢复后继续交付；没有验证多broker切换或长时网络分裂 |

## 原包失败、环境修正与限制

`mapping-list-preservation`已独立实际重现：期望metadata.tags为数组，实际字符串；完整原始输入、protobuf解析结果、Task状态与断言栈在 `evidence/diagnostic-metadata-list/`。默认门禁显式排除该失败候选，不把它作为改写后必须新增支持的功能。

候选执行期间两个测试环境问题已修正：镜像JRE不能运行source-mode JMX probe，改为宿主编译标准JMX客户端；Docker restart后宿主REST动态端口变化，重新读取映射。首次Azure测试使用HTTP被SDK正确拒绝，补TLS HTTP模拟端点后通过。候选原始证据保留在 `evidence/candidate-run-01/` 和 `candidate-run-02/`。第一轮Maven纯文本日志在启动第二轮时被覆盖，但第一轮完整Surefire XML/text、所有场景输入/结果/异常栈与worker日志均保留；最终门禁及独立失败诊断的命令日志和退出码完整。

本地模拟器精确覆盖连接器实际使用的protobuf upsert与Azure embeddings响应合同，不覆盖生产认证、云端模型、索引搜索/管理、稀疏向量管理、多broker failover和长期许可到期。额外OpenAI16条批次边界与非Map Azure变体仅静态确认。没有将上述未验证项写成成功场景，没有BLOCKED维度。

## 输出、证据与清理

- 分析：`outputs/analysis/{connectors,configuration,dependencies,dynamic-loading}.yaml`、`behavior-analysis.md`、`metrics-analysis.md`。
- 场景/验收：`dimension-assessment.yaml`、`scenario-catalog.yaml`、`behavior-baseline.yaml`、`normalization-rules.yaml`、`original-test-summary.yaml`。
- 可复用测试：`outputs/e2e-tests/`，Maven/JUnit5/Testcontainers；ZIP只通过绝对系统属性传入，original与rewritten profile同时保留。
- 运行证据：`evidence/environment/{execution.yaml,runtime.yaml,connect-version.json,plugin-discovery.json,maven-original.log,connect-worker.log,surefire-reports/}`；场景 `evidence/scenarios/*/`；指标 `evidence/metrics/*`；独立失败 `evidence/diagnostic-metadata-list/`。
- 所有本次Testcontainers容器、network、runtime插件解包、TLS私钥/证书/truststore已删除，见两组 `environment/cleanup.json`。正式提交前删除Maven target；原始ZIP/JAR/class只在正式Evaluate临时runtime，提交后调用安全cleanup入口删除整个临时目录。

## 下一步

本阶段不触发下游。由持有租约的Orchestrator校验result与lineage后，使用本次14场景行为基线推进Magic。阶段issue列表为空，不需要用户补凭据。
