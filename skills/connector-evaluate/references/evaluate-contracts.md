# Evaluate 输出契约

本文件定义 `connector-evaluate` 提交脚本校验的机器契约。所有路径均相对于当前
Evaluate attempt。YAML 文件必须包含 `schema_version: 1`；机器字段和值使用英文，
面向人工的摘要、理由和报告正文使用中文。

## 必需结构

```text
report.md
outputs/
├── analysis/
│   ├── connectors.yaml
│   ├── configuration.yaml
│   ├── dependencies.yaml
│   ├── dynamic-loading.yaml
│   ├── behavior-analysis.md
│   └── metrics-analysis.md
├── dimension-assessment.yaml
├── scenario-catalog.yaml
├── behavior-baseline.yaml
├── normalization-rules.yaml
├── original-test-summary.yaml
└── e2e-tests/
    ├── pom.xml
    ├── test-contract.yaml
    └── src/test/java/...
evidence/
└── ...
```

`outputs/` 和 `evidence/` 中不得保存 ZIP、JAR、class 或 Maven `target/`。测试运行时
通过临时目录中的原始 ZIP 路径传参；捕获日志和测试报告后删除构建产物。所有场景
引用的 evidence 和测试源码必须真实存在。

## 静态分析输出

`analysis/connectors.yaml` 至少记录一个 Connector：

```yaml
schema_version: 1
package_origin:
  type: confluent
  rationale: Manifest 和官方插件描述均表明该 ZIP 是 Confluent 发行包。
  evidence:
    - evidence/static/package-origin.txt
connectors:
  - class: com.example.ExampleSourceConnector
    type: source
    task_class: com.example.ExampleSourceTask
    discovery:
      mechanisms: [service_loader]
      evidence:
        - evidence/static/service-loader.txt
```

`package_origin.type` 通常是 `confluent` 或 `open_source`，并必须给出理由和证据。
分类针对 ZIP 的发行来源，而不是某个依赖的包名；仅发现 `io.confluent.*` 类或依赖
不足以判定为 Confluent 发行包。无法可靠分类时使用 `unknown`，`original` runtime
的 `connect_distribution` 写为 `unresolved`，将相关场景标记为 `BLOCKED`，本次
Evaluate 返回 `NEEDS_HUMAN`。`unknown` 不得与 `SUCCEEDED` 组合。

`analysis/configuration.yaml` 记录配置键、类型、默认值、重要性、敏感性、验证器、
推荐值和证据。无法确定的值明确写为 `unknown` 并解释，不得猜测。

```yaml
schema_version: 1
connector_class: com.example.ExampleSourceConnector
configurations:
  - name: endpoint
    type: STRING
    required: true
    default: null
    importance: HIGH
    sensitive: false
    validators: []
    recommended_values: []
    evidence: [evidence/static/configdef.txt]
```

`analysis/dependencies.yaml` 区分插件自有组件、公开依赖、Kafka/Connect 提供依赖、
License 组件和未识别依赖，并记录坐标候选、依据和置信度。

```yaml
schema_version: 1
dependencies:
  - archive_path: lib/example-client-1.0.jar
    classification: public_dependency
    coordinates: com.example:example-client:1.0
    confidence: high
    evidence: [evidence/static/dependencies.txt]
```

`analysis/dynamic-loading.yaml` 记录 ServiceLoader、反射、类名配置、Manifest 入口、
资源文件和动态加载风险。没有发现时保留空列表及检查方法。

```yaml
schema_version: 1
service_loaders: []
reflection_sites: []
class_name_configs: []
manifest_entries: []
risks: []
inspection_evidence: [evidence/static/dynamic-loading.txt]
```

`analysis/behavior-analysis.md` 汇总静态发现、动态验证策略、未知项及其影响。结论必须
指向对应 evidence，不能把反编译源码本身当作行为证明。

`analysis/metrics-analysis.md` 是插件自定义监控指标的必需审计附件。自定义指标仅包括
插件代码或其随包加载的集成依赖注册、计算或暴露的指标；Kafka、Kafka Connect worker
和 JVM 的通用指标必须单独说明并排除在清单之外。即使没有发现自定义指标，也必须记录扫描范围、探测方法、
负面证据和未知项。不能因为 ZIP 含有 metrics/JMX/Prometheus 依赖，或反编译出一个
名为 `Metric` 的 POJO，就断言指标已经暴露。

正文至少使用以下结构（表格可以按插件语义扩展）：

```markdown
# 插件自定义监控指标分析

## 结论与范围
说明 Connector/Task/REST extension、扫描的 JAR 和是否存在自定义指标，并列出排除
的通用 Kafka/Connect/JVM 指标。

## 指标清单
| 组件 | 指标名称（完整路径或 JSON 字段） | 类型 | 单位 | 标签 | 生命周期/重置 | 作用与可发现问题 | 证据 |
| --- | --- | --- | --- | --- | --- | --- | --- |

## 暴露方式
| 方式 | JMX ObjectName 或 HTTP method+path | 端口/配置 | 返回字段或样例 | 启用条件 | 实测状态 | 证据 |
| --- | --- | --- | --- | --- | --- | --- |

## 场景变化与问题诊断
### 吞吐
### 延迟
### 积压/lag
### 失败
### 重试
逐指标说明预期趋势和已观测变化；Counter 使用增量或 rate，Gauge 说明上升/下降，
Histogram/Timer/Summary 说明 p95/p99 或其他统计量。

通常，吞吐 Counter/rate 随处理量增加，持续为零或骤降提示消费停滞；延迟 Gauge 或
Histogram/Timer 的 p95/p99 在外部变慢、批次变大或重试时上升；积压/lag 在输入速率高于
输出速率时上升、追平后下降；失败 Counter 单调增长且可能伴随 Task FAILED；重试
Counter/rate 在暂时故障时突增，持续故障时可能伴随退避、积压或最终失败。若实际观察
不同，必须引用证据并解释原因。

## 证据与限制
列出静态命令、动态探针、不可测原因，以及“已观测”“静态推断”“未验证”的边界。
```

指标名称、类型、单位、标签和暴露方式必须有可定位的静态或动态证据。JMX 要记录
ObjectName 与属性，REST 要记录 method/path/JSON 字段，Prometheus 要记录 endpoint 和
文本格式；只观察到 Connect 通用 REST 状态时，不能把它写成插件指标。对适用且可安全
执行的空闲、正常吞吐、延迟、积压/背压、失败和重试场景应提供动态证据；无法注入或
不适用时记录 `NOT_APPLICABLE`/“未验证”、原因和负面证据。原始采样放在
`evidence/metrics/`。无法确认的类型、单位、标签或变化趋势写 `unknown`/“未验证”，
不得从字段名猜测。

## 行为维度

`dimension-assessment.yaml` 必须且只能包含下列 11 个 ID，每个维度至少关联一个场景：

1. `data_mapping`
2. `task_assignment`
3. `offset_recovery`
4. `delivery_ordering`
5. `error_retry_dlq`
6. `batching_backpressure`
7. `schema_evolution`
8. `observability_operations`
9. `external_system_recovery`
10. `connect_worker_recovery`
11. `kafka_recovery`

```yaml
schema_version: 1
dimensions:
  - id: data_mapping
    assessment: 已验证记录 key、value、header 与 schema 映射。
    scenario_ids: [source-basic-record]
  - id: task_assignment
    assessment: max.tasks=2 时按外部对象稳定分配。
    scenario_ids: [source-task-split]
```

每个场景只能属于一个维度。若多个维度共享一次运行，仍应建立不同场景 ID，并可
引用相同 evidence。

## 场景目录

`scenario-catalog.yaml` 覆盖全部场景：

```yaml
schema_version: 1
scenarios:
  - id: source-basic-record
    dimension: data_mapping
    status: BASELINE_PASSED
    connector_class: com.example.ExampleSourceConnector
    rationale: 原插件已从固定夹具生成预期 Kafka record。
    test_source: outputs/e2e-tests/src/test/java/com/example/BasicRecordTest.java
    expected: 生成固定 key、value、header 和 schema 的一条记录。
    actual: 实际结果与规范化后的预期一致。
    evidence:
      - evidence/scenarios/source-basic-record/result.json
      - evidence/scenarios/source-basic-record/connect-worker.log
```

状态要求：

- `BASELINE_PASSED`：需要 `test_source`、`expected`、`actual` 和非空 evidence。
- `NOT_APPLICABLE`：需要非空 `rationale` 和判断依据 evidence。
- `ORIGINAL_FAILED`：需要 `test_source`、`expected`、`actual` 和非空 evidence。
- `BLOCKED`：需要 `blocker.reason` 和 `blocker.disposition`；后者只能是
  `FAILED`、`NEEDS_HUMAN` 或 `UNSUPPORTED`。

示例：

```yaml
  - id: cloud-failover
    dimension: external_system_recovery
    status: BLOCKED
    connector_class: com.example.CloudSourceConnector
    rationale: 官方服务没有本地语义充分的模拟器。
    evidence: []
    blocker:
      reason: 缺少可用于故障注入的测试账户和凭据。
      disposition: NEEDS_HUMAN
```

## 行为基线

`behavior-baseline.yaml` 的场景集合必须与 `scenario-catalog.yaml` 中全部
`BASELINE_PASSED` 场景完全一致，不能漏掉通过场景，也不能纳入其他状态。

```yaml
schema_version: 1
source_zip_sha256: <work-item.yaml 中的 SHA-256>
scenarios:
  - scenario_id: source-basic-record
    connector_class: com.example.ExampleSourceConnector
    fixed_configuration:
      tasks.max: "1"
    environment:
      kafka_version: "3.9.1"
      runtime_profile: original
      package_origin: confluent
      connect_distribution: confluent
      image: confluentinc/cp-kafka-connect:7.9.6
      external_system: example:1.0
    initial_data: fixtures/basic/input.json
    operations: [启动 Connector, 等待一条记录]
    fault_injection: []
    expected: 生成规范化后与夹具一致的记录。
    normalization_rules: [timestamp-window]
    tolerance: 时间戳允许与注入时钟相差 1000ms。
    actual: 已通过。
    evidence: [evidence/scenarios/source-basic-record/result.json]
```

## 规范化规则

`normalization-rules.yaml` 可以包含空规则列表。每条规则必须限定字段和理由；禁止用
删除整个 record、忽略所有 headers 等宽泛规则掩盖差异。

```yaml
schema_version: 1
rules:
  - id: timestamp-window
    applies_to: source-basic-record
    field: value.observed_at
    operation: compare_with_tolerance
    tolerance_ms: 1000
    rationale: 该字段由插件读取当前时钟生成。
```

## 可执行测试工程

测试工程使用 Maven、JUnit 5 和 Testcontainers，并满足：

- 通过系统属性 `connector.plugin.zip` 接收绝对 ZIP 路径。
- 通过系统属性 `connector.runtime.profile` 在 `original` 与 `rewritten` 间切换。
- `original` 根据 `package_origin` 选择运行时：Confluent 发行包固定使用
  `confluentinc/cp-kafka-connect:7.9.6`；开源发行包使用 Kafka Connect 3.9.1。
- `rewritten` 始终使用 Kafka 与 Kafka Connect 3.9.1，供后续 E2E 阶段复用。
- 在运行时解压 ZIP 到临时 `plugin.path`，不得把 ZIP 放入测试源码或资源。
- Connector 专属环境、夹具、故障注入和清理逻辑包含在本工程中。
- 默认门禁只执行基线场景；保留 `NOT_APPLICABLE` 和 `ORIGINAL_FAILED` 的元数据。
- 测试结果能回溯到 scenario ID，并把原始观测写入指定 evidence 目录。

`e2e-tests/test-contract.yaml`：

```yaml
schema_version: 1
plugin_zip_property: connector.plugin.zip
runtime_profile_property: connector.runtime.profile
original_test_command: >-
  mvn -B verify -Dconnector.plugin.zip=/absolute/path/source.zip
  -Dconnector.runtime.profile=original
rewritten_test_command: >-
  mvn -B verify -Dconnector.plugin.zip=/absolute/path/rewritten.zip
  -Dconnector.runtime.profile=rewritten
runtime_profiles:
  original:
    package_origin: confluent
    connect_distribution: confluent
    image: confluentinc/cp-kafka-connect:7.9.6
    kafka_version: 3.9.1
  rewritten:
    connect_distribution: apache
    kafka_version: 3.9.1
    kafka_connect_version: 3.9.1
```

开源原包的 `original` profile 改为：

```yaml
  original:
    package_origin: open_source
    connect_distribution: apache
    kafka_version: 3.9.1
    kafka_connect_version: 3.9.1
```

至少需要一个 `src/test/**/*.java` 测试源码。实际执行命令、退出码、依赖版本、容器
镜像和清理结果写入 evidence。

## 原始测试摘要

`original-test-summary.yaml` 决定最终阶段状态：

```yaml
schema_version: 1
status: SUCCEEDED
summary: 原插件已启动，所有无阻塞场景完成分类，基线场景均通过。
source_zip_sha256: <work-item.yaml 中的 SHA-256>
test_command: >-
  mvn -B verify -Dconnector.plugin.zip=/tmp/.../source.zip
  -Dconnector.runtime.profile=original
runtime:
  profile: original
  package_origin: confluent
  connect_distribution: confluent
  image: confluentinc/cp-kafka-connect:7.9.6
  kafka_version: 3.9.1
  evidence: [evidence/environment/runtime.yaml]
plugin:
  discovered: true
  connector_started: true
  task_started: true
scenario_counts:
  BASELINE_PASSED: 7
  NOT_APPLICABLE: 2
  ORIGINAL_FAILED: 2
  BLOCKED: 0
issues: []
```

一致性规则：

- `SUCCEEDED` 要求插件三个启动布尔值均为 `true`、至少一个
  `BASELINE_PASSED`、没有 `BLOCKED` 且 `issues` 为空。
- `runtime` 必须与 `connectors.yaml` 的包来源和 `test-contract.yaml` 的 `original`
  profile 一致，并引用实际容器镜像或 Connect 版本证据。
- `FAILED`、`NEEDS_HUMAN` 和 `UNSUPPORTED` 至少包含一个结构化 issue。
- `scenario_counts` 必须与场景目录逐项一致。
- issue 至少包含 `id`、`category`、`summary`；建议同时提供 `severity`、
  `expected`、`actual`、`reproducible`、`evidence` 和 `suggested_action`。

## Evidence 与报告

Evidence 按用途组织，例如：

```text
evidence/
├── source-verification.yaml
├── static/
├── environment/
└── scenarios/<scenario-id>/
```

记录原始命令输出时保留完整错误栈和上下文，但必须脱敏密码、访问令牌、连接串中的凭据
及敏感 payload。不要只保留人工总结。

`report.md` 至少包含目标、执行概要、关键发现、11 个维度的验收结果、失败或不支持
原因、输出与证据索引、下一步建议。报告不替代 YAML 契约。
