---
name: connector-evaluate
description: 评估已完成 Init 的 Kafka Connect 插件工作项，通过静态分析和原始 ZIP 动态执行生成可复用的 E2E 测试与行为基线。用于 Evaluate 阶段；不负责初始化、源码恢复或评估生成后的插件。
---

# 连接器评估（Evaluate）

对指定 `work_item_id` 完成一次可审计的 Evaluate attempt。只有已在原始 ZIP 上
实际通过的场景才能进入行为基线。

## 准备

1. 在仓库根目录运行：

   ```text
   uv run python skills/connector-evaluate/scripts/prepare_evaluate.py --work-item <工作项ID>
   ```

   非默认工作项目录时追加 `--work-root <目录>`。
2. 若输出状态不是 `READY`，该脚本已提交本次终态结果；解释其中的问题并停止。
3. 保存返回的 `attempt_id`、`attempt_dir`、`runtime_dir` 和 `source_zip`。读取
   `task.yaml` 及其中明确引用的 Init 输出。不要改写 `task.yaml`。
4. 在生成任何产物前读取
   [references/evaluate-contracts.md](references/evaluate-contracts.md)。

## 分析与测试

- 原始 ZIP 只允许存在于返回的 `runtime_dir`。解包的临时文件也放在该目录；
  不得把 ZIP、解包出的原始 JAR 或 class 复制到工作项、`outputs/` 或 `evidence/`。
- 结合归档元数据、ServiceLoader、Manifest、`pom.properties`、字节码、明确提供的
  官方文档和动态观测识别 Connector、Task、配置、依赖及运行语义。优先使用
  `jar`、`javap`、`jdeps` 等可复现命令；反编译结果只能作为分析线索，不能替代
  动态证据。
- 在静态分析和动态测试期间单独分析插件自定义监控指标，并将结果写入
  `outputs/analysis/metrics-analysis.md`。只把插件代码注册、计算或暴露的指标算作
  自定义指标；Kafka、Kafka Connect worker 和 JVM 自带指标必须明确标为通用指标并
  排除在插件清单之外。若没有发现自定义指标，也必须写明扫描范围、探测方法、负面
  证据和仍无法确认的未知项，不能只写“无指标”。
  - 静态检查插件自有及随插件分发、由插件加载的集成依赖 JAR 的 `jar tf`、
    `javap -verbose`、`jdeps` 和字符串/常量，覆盖 `javax.management`/`MBeanServer`/`ObjectName`、Kafka
    `org.apache.kafka.common.metrics`、`ConnectRestExtension`、Micrometer、
    Dropwizard、OpenTelemetry、Prometheus client，以及 `META-INF/services`、Manifest
    和配置中的指标开关、端点、名称、单位和标签。记录指标归属（Connector、Task
    或 REST extension）、注册/注销生命周期、标签基数和启用条件。
  - 动态检查实际暴露面：记录 JMX 的 ObjectName 和属性，REST 的 method/path/JSON
    字段，Prometheus 的 endpoint、文本格式和 scrape 配置，或其他真实暴露方式。
    `/connector-plugins`、`/connectors/{name}/status` 等 Connect 通用 REST 状态不能
    冒充插件自定义指标；只有探测到插件实现或实际指标字段时才列入清单。对未发现的
    JMX bean 或端点保留探测命令、状态码或查询结果作为负面证据。
  - 对适用且可安全执行的空闲、正常吞吐、外部系统变慢/延迟、积压或背压、失败和
    重试场景采集指标快照或时间序列，至少比较启动前后和场景前后。无法注入或不适用
    的场景记录 `NOT_APPLICABLE`/“未验证”、原因和负面证据，不得伪造趋势。对 Counter
    说明累计值与 delta/rate 的区别，对 Gauge、Histogram、Timer、Summary 分别说明取值
    或分位数的含义；不要把反编译字段或依赖存在推断成已暴露指标。原始采样和命令
    输出放入 `evidence/metrics/`，按现有脱敏规则处理凭据和敏感 payload。
  - `metrics-analysis.md` 至少包含：识别范围与结论；指标清单（名称、类型、单位、
    标签/示例值、归属和证据）；暴露方式（JMX、REST、Prometheus 或其他，以及启用
    条件）；逐指标的作用和可发现问题；吞吐、延迟、积压、失败、重试场景下的变化
    分析；静态/动态证据索引和未知项。对每个指标都要区分“已观测”“静态推断”与
    “未验证”，并引用可定位的 evidence。
  - 判读场景变化时，吞吐类 Counter/rate 应随处理量增加，持续为零或骤降提示消费
    停滞；延迟 Gauge 或 Histogram/Timer 的 p95/p99 在外部变慢、批次变大或重试时通常
    上升；积压/lag 在输入速率高于输出速率时上升、追平后下降；失败 Counter 单调
    增长且可能伴随 Task FAILED；重试 Counter/rate 在暂时故障时突增，持续故障时可能
    伴随退避、积压或最终失败。实际结果与这些预期不一致时必须写出证据和解释。
- 根据发行包本身的 Manifest、插件描述、Maven 坐标和官方来源证据，将原始包分类为
  `confluent` 或 `open_source`。仅包含 `io.confluent.*` 依赖不足以单独证明它是
  Confluent 发行包；证据冲突或无法可靠分类时，记录 `BLOCKED` 并返回
  `NEEDS_HUMAN`，不得猜测运行时。
- 对 reference 中列出的 11 个行为维度逐一形成结论。每个维度至少关联一个场景，
  即使结论是 `NOT_APPLICABLE` 或 `BLOCKED`，也不能省略。
- 在 `outputs/e2e-tests/` 生成 Maven、JUnit 5、Testcontainers 测试工程。测试通过
  `-Dconnector.plugin.zip=<绝对路径>` 接收待测 ZIP；测试工程不得内嵌原始 ZIP。
- 原始包分类为 `confluent` 时，原包评估固定使用
  `confluentinc/cp-kafka-connect:7.9.6`；分类为 `open_source` 时，原包评估使用
  Kafka Connect 3.9.1。测试工程必须同时保留 `original` 和 `rewritten` runtime
  profile，后者始终使用 Kafka 与 Kafka Connect 3.9.1，供后续改写产物 E2E 复用。
  Connector 专属外部系统在测试工程内定义，优先使用本地 Testcontainers 或语义
  充分的模拟器，并记录镜像、版本和配置。
- 先对返回的 `source_zip` 执行候选场景，再根据真实结果分类。不得根据预期行为、
  文档或静态分析直接标记 `BASELINE_PASSED`。
- 保存可定位的原始证据：测试命令和退出码、Connect 状态、worker/Task 日志、输入、
  输出、offset、schema、故障时间线及外部系统最终状态。凭据和敏感配置必须脱敏。
- 测试结束后清理本次创建的容器、网络和临时资源。不得复用会污染结果的运行状态。
  捕获所需日志和报告后删除 Maven `target/`，不要把构建产物纳入 Evaluate 输出。

## 分类与终态

- `BASELINE_PASSED`：场景适用，测试已在原 ZIP 上通过；必须进入基线。
- `NOT_APPLICABLE`：不适用，保留判断依据和证据。
- `ORIGINAL_FAILED`：场景已执行但原插件未通过，保留期望、实际结果和证据；不进入基线。
- `BLOCKED`：环境、配置、凭据或工具能力不足。存在此状态时不得返回 `SUCCEEDED`。

只有原插件在与包来源匹配的 `original` runtime 中被发现、Connector 和至少一个
Task 成功启动，至少一个场景为 `BASELINE_PASSED`，全部维度均完成分类且不存在
`BLOCKED` 时，才能返回 `SUCCEEDED`。无法自动取得必要信息时使用 `NEEDS_HUMAN`；
明确超出当前能力时使用 `UNSUPPORTED`；可重试的执行或工具故障使用 `FAILED`。

## 提交

1. 生成 reference 规定的全部输出、`outputs/analysis/metrics-analysis.md`、
   `report.md` 和 evidence；在 `observability_operations` 维度的结论中引用指标分析
   或明确说明该插件没有自定义指标。
2. 先执行只读校验：

   ```text
   uv run python skills/connector-evaluate/scripts/commit_evaluate.py \
     --work-item <工作项ID> --attempt <attempt_id> --dry-run
   ```

3. 修复所有契约错误后，去掉 `--dry-run` 提交不可变的 `result.yaml`。不要手工写入
   `result.yaml` 或修改 `pipeline.yaml`。
4. 无论成功或失败，都清理临时目录：

   ```text
   uv run python skills/connector-evaluate/scripts/cleanup_runtime.py \
     --runtime-dir <runtime_dir>
   ```

5. 返回本次状态、关键发现、报告路径和需要的人工动作。不要触发 Magic 或后续阶段，
   也不要修改 `project/` 或 `releases/`。
