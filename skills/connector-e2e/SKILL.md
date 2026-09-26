---
name: connector-e2e
description: 在 Kafka 和 Kafka Connect 3.9.1 上执行 Magic 生成工程的全部已验证行为基线 E2E 测试，保存实际测试过的 distribution ZIP，并为失败生成 Optimize 可消费的问题记录。用于已完成 Magic 的工作项；不负责修改源码或建立原始插件基线。
---

# 连接器端到端验证（E2E）

对指定工作项执行一次可审计的 E2E attempt。E2E 只验证 Evaluate 的
`BASELINE_PASSED` 场景，不把 `NOT_APPLICABLE`、`ORIGINAL_FAILED` 或未验证的新场景
加入门禁，也不修改 Evaluate 的历史结果。

## 准备

1. 在仓库根目录运行：

   ```text
   uv run python skills/connector-e2e/scripts/prepare_e2e.py --work-item <工作项ID>
   ```

   非默认工作项目录时追加 `--work-root <目录>`。
2. 保存返回的 `attempt_id`、`attempt_dir`、`project_root` 和
   `project_fingerprint_before`，读取 Core 生成的 `task.yaml`。不要修改
   `task.yaml`、`outputs/project-fingerprint.txt` 或 `evidence/project-before.yaml`。
3. 开始执行前读取
   [references/e2e-contracts.md](references/e2e-contracts.md)，并且只消费 `task.yaml`
   明确引用的 Magic、Optimize 和 Evaluate 输出；执行断言时同时读取 task 引用的
   行为基线、规范化规则和场景目录。
4. 只有 `SUCCEEDED` 的 Magic 作为必需前置；若 task 引用了成功的 Optimize，使用其当前
   项目状态，但不要把 Optimize 的工程检查当作 E2E 结果替代品。

## 执行

- 在 `task.inputs.project_root` 指向的当前 `project/` 中工作。E2E 不修改源码、POM、
  测试断言或行为基线；Maven 生成的 `target/` 只能在测试期间存在，收集证据和 ZIP 后
  必须删除。
- 先执行干净构建并生成 distribution ZIP。构建命令、退出码、依赖/测试摘要和 ZIP
  内容清单写入 `evidence/`。不要把构建目录、JAR、class 或临时 ZIP 留在 project、
  outputs 或 evidence 中。
- 使用项目迁移的 `e2e-tests` 模块启动 Kafka、Kafka Connect 3.9.1 和 Connector 专属
  外部依赖。优先复用测试工程已有的 Testcontainers、模拟器和夹具；不要引入跨
  Connector 的共享环境 Provider。测试必须使用 `rewritten` profile，并通过
  `-Dconnector.plugin.zip=<绝对路径>` 指向正在测试的 distribution ZIP。
- 在测试开始前确认插件可发现、Connector 创建成功且至少一个 Task 启动。随后按
  Evaluate 行为基线中的固定配置、初始数据、操作、故障注入、规范化规则和容差逐一
  执行全部场景。每个场景保存输入、输出、offset/schema、状态和相关日志；凭据和
  敏感 payload 必须脱敏。
- 将**实际被测试的同一个 ZIP**复制为
  `outputs/tested-artifact.zip`，并生成 `outputs/tested-artifact.zip.sha256`。不能在
  测试完成后重新构建另一个 ZIP 作为结果。
- 清理本次创建的容器、网络、外部系统和临时目录。保留所需日志后删除 Maven
  `target/`，再检查 project 指纹没有变化。

## 结果分类

- 所有基线场景通过、插件已启动、构建成功且结果符合明确容差时写入 `SUCCEEDED`。
- 任一基线场景失败、构建失败或运行时检查失败时写入 `FAILED`，并在
  `outputs/issues.yaml` 为每个可修复差异建立稳定 ID、期望/实际结果、复现性、证据和
  建议动作。Optimize 会直接消费这些 issue。
- 缺少凭据、环境或人工决策时使用 `NEEDS_HUMAN`；明确超出当前测试能力时使用
  `UNSUPPORTED`。两者都必须有结构化 issue。
- `outputs/test-summary.yaml` 的场景集合必须与 Evaluate 行为基线完全一致；成功时所有
  场景状态为 `PASSED`，失败时不得通过删除场景、跳过断言或扩大容差来制造成功。

## 提交

1. 生成 reference 规定的 `test-summary.yaml`、`issues.yaml`、报告和 evidence。
2. 先执行只读校验：

   ```text
   uv run python skills/connector-e2e/scripts/commit_e2e.py \
     --work-item <工作项ID> --attempt <attempt_id> --dry-run
   ```

3. 修复契约错误后去掉 `--dry-run` 提交。不要手工写入 `result.yaml`、修改
   `pipeline.yaml` 或触发 Optimize/Publish。
4. 若使用了额外的临时 E2E runtime，按其 `runtime.json` 使用：

   ```text
   uv run python skills/connector-e2e/scripts/cleanup_runtime.py \
     --runtime-dir <runtime_dir>
   ```

5. 返回状态、测试过的场景、实际 ZIP 路径和 SHA-256、报告路径、关键证据以及需要的
   人工动作。
