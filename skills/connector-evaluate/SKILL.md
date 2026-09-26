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

1. 生成 reference 规定的全部输出、`report.md` 和 evidence。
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
