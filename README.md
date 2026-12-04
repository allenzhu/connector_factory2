# connector_factory2

用于改写 Kafka Connect 插件的文件型 Harness。它从原始插件 ZIP 建立行为基线，恢复可构建的 Maven 工程，并验证、发布改写后的产物。

- **自动执行流水线**时，在 Codex 中使用 [`$connector-orchestrator`](#执行自动编排orchestrator)。
  可以从连接器名称和 ZIP URI 开始，也可以继续已有工作项。
- **单独执行阶段**时，按下表查找对应的命令和 Skill。

| 阶段 | 用途 |
| --- | --- |
| [Init](#执行初始化init) | 初始化工作项 |
| [Evaluate](#执行评估evaluate) | 分析并运行原插件，生成行为基线 |
| [Magic](#执行源码恢复magic) | 恢复源码，生成 Maven 多模块工程并迁移基线测试 |
| [Optimize](#执行工程优化optimize) | 检查工程并修复残余问题或 E2E 发现的行为差异 |
| [E2E](#执行端到端验证e2e) | 验证改写后的工程，保存实际测试的 distribution ZIP |
| [Publish](#执行发布publish) | 校验项目指纹，保存 E2E 验证过的 ZIP 并发布对应工程 |

## 前置条件

| 适用阶段 | 依赖 |
| --- | --- |
| 通用 | `uv`。仓库通过 `.python-version` 固定使用 CPython 3.12.12 |
| Init、Evaluate | 可通过 HTTP(S) 访问源 ZIP |
| Evaluate、E2E | JDK 17、Maven、可用的 Docker daemon |
| Publish 的 GitHub 操作 | 已安装并登录 `github.com` 的 GitHub CLI（`gh`） |

命令示例中的尖括号占位符需要替换为实际值。

## 执行初始化（Init）

安装开发依赖并初始化工作项。

```bash
uv sync --dev
uv run harness init --name '<连接器名称>' --zip '<http(s)-URI>'
```

- 可重复传入 `--document` 补充文档，也可用 `--version` 提供人工确认的版本。
- 工作项状态写入 `work-items/`。下载的 ZIP 只保存在临时目录。
- 在 Codex 中也可使用 [`$connector-init`](skills/connector-init/SKILL.md)。

### 常用命令

```bash
# 查看工作项状态
uv run harness status --work-item '<工作项ID>'

# 运行仓库测试
uv run pytest
```

## 执行评估（Evaluate）

Init 成功后，在 Codex 中对同一工作项调用 [`$connector-evaluate`](skills/connector-evaluate/SKILL.md)。Skill 会创建新的 Evaluate attempt，重新下载并校验源 ZIP，在工作项之外的临时目录中进行静态分析、运行原插件并生成行为基线。

| 测试对象 | 运行环境 |
| --- | --- |
| Confluent 原始发行包 | `confluentinc/cp-kafka-connect:7.9.6` |
| 开源原始发行包 | Kafka Connect 3.9.1 |
| 改写后产物的 E2E profile | Kafka Connect 3.9.1 |

也可以单独运行准备脚本。

```bash
uv run python skills/connector-evaluate/scripts/prepare_evaluate.py \
  --work-item '<工作项ID>'
```

后续分析、测试生成、dry-run 提交和临时目录清理由 Skill 完成。提交前会检查 11 个行为维度，并核对场景分类、原插件启动证据和行为基线的一致性。

## 执行源码恢复（Magic）

Evaluate 成功后，在 Codex 中对同一工作项调用 [`$connector-magic`](skills/connector-magic/SKILL.md)，或单独运行准备脚本。

```bash
uv run python skills/connector-magic/scripts/prepare_magic.py \
  --work-item '<工作项ID>'
```

- 原始 ZIP 存入系统临时 runtime，Evaluate 输出引用写入不可变的 `task.yaml`。
- 源码工程写入 `work-items/<id>/project/<normalized_name>/`。
- 模块名和 Maven `artifactId` 去掉已确认的版本号片段。`source_jar`、POM `<version>` 和 distribution ZIP 名保留真实版本。

提交前检查源码恢复、依赖收敛、动态类名迁移、保守的 OpenRewrite AST 源码归一化、Maven 构建、distribution 结构、E2E 基线迁移和项目内容指纹。

```bash
uv run python skills/connector-magic/scripts/commit_magic.py \
  --work-item '<工作项ID>' --attempt '<attempt_id>' --dry-run
```

无论结果如何，都应使用准备脚本返回的 runtime 路径运行 `cleanup_runtime.py`，清理临时源归档。单独运行 Magic 时，Optimize 和 E2E 需另行调用。

## 执行工程优化（Optimize）

Magic 成功后，在 Codex 中对同一工作项调用 [`$connector-optimize`](skills/connector-optimize/SKILL.md)。也可以单独运行准备脚本，它会保存修改前的项目清单和指纹，并选择模式。

| 触发条件 | 模式 | 处理内容 |
| --- | --- | --- |
| 尚未出现 E2E 失败 | `initial` | 首次工程收敛，检查 Magic 的格式归一化结果 |
| 最近一次 E2E 为 `FAILED` | `repair` | 修复结构化问题，要求当前项目指纹与该次 E2E 实际测试的源码一致 |

```bash
uv run python skills/connector-optimize/scripts/prepare_optimize.py \
  --work-item '<工作项ID>'
```

Magic 完成格式归一化后，Optimize 只在发现残余格式或其他工程问题时修改源码、POM、测试或打包配置。提交脚本对比修改前清单和当前工程来推导 change-set，并校验工程检查结果、repair issue 是否已解决以及行为基线是否受到保护。

```bash
uv run python skills/connector-optimize/scripts/commit_optimize.py \
  --work-item '<工作项ID>' --attempt '<attempt_id>' --dry-run
```

本阶段的 distribution ZIP 仅用于结构检查。记录清单和 SHA-256 后，需随 Maven `target/` 一并清理。完整 E2E 验证需另行调用。

## 执行端到端验证（E2E）

Magic 成功后，在 Codex 中对同一工作项调用 [`$connector-e2e`](skills/connector-e2e/SKILL.md)。也可以单独运行准备脚本，记录最新的 Magic 和 Optimize 引用、Evaluate 行为基线及测试前项目指纹。

```bash
uv run python skills/connector-e2e/scripts/prepare_e2e.py \
  --work-item '<工作项ID>'
```

完成构建、通过 Testcontainers 运行 Kafka Connect 3.9.1 并验证全部 `BASELINE_PASSED` 场景后，将实际测试的 ZIP 复制到当前 attempt 的 `outputs/tested-artifact.zip`，再运行只读契约校验。

```bash
uv run python skills/connector-e2e/scripts/commit_e2e.py \
  --work-item '<工作项ID>' --attempt '<attempt_id>' --dry-run
```

- **校验通过**后，去掉 `--dry-run` 提交。Publish 可在 E2E 成功后另行调用。
- **E2E 失败**时，必须生成 `outputs/issues.yaml`，供下一次 Optimize 的 `repair` 模式使用。单独执行 E2E 时，修复需另行调用。

## 执行发布（Publish）

E2E 成功后，在 Codex 中对同一工作项调用 [`$connector-publish`](skills/connector-publish/SKILL.md)，或直接运行发布入口。

### 本地 release

```bash
uv run python skills/connector-publish/scripts/run_publish.py \
  --work-item '<工作项ID>'
```

Publish 重新计算当前项目指纹，并与最近一次成功 E2E 的项目指纹核对。通过后，将该次 E2E 的 `tested-artifact.zip` 原样写入以下路径，同时生成 checksum 和 `release.yaml`。

```text
work-items/<id>/releases/<normalized_name>/<normalized_name>_<version>.zip
```

同名同版本的 release 会由最新内容替换。省略 `--confirm-github-write` 时，入口写完本地 release 后以 `NEEDS_HUMAN` 停止。

### GitHub 发布

只有当前请求明确授权了相应的 GitHub 写操作，才可以传入 `--confirm-github-write`。

```bash
uv run python skills/connector-publish/scripts/run_publish.py \
  --work-item '<工作项ID>' \
  --confirm-github-write
```

Publish 从 `project/<normalized_name>/` 的临时副本发布，固定目标为 `https://github.com/allenzhu/<normalized_name>`。Git 操作使用 HTTPS，由当前 `gh` 登录身份向临时 Git 子进程提供凭据，无需修改全局 Git 配置。

任何有权执行本次操作的协作者均可发布。向已有仓库发布无需创建仓库权限。创建仓库、推送和创建 PR 的权限按对应操作的实际响应判断，权限不足时返回 `NEEDS_HUMAN`。

### GitHub 发布结果

- **目标仓库已存在**时，返回的 canonical `full_name` 必须与固定目标一致。发现重命名或转移产生的重定向时暂停处理。
- **远端 `main` 的工程指纹匹配**当前 E2E 项目指纹时，返回 `SUCCEEDED`。
- **远端 `main` 的工程指纹不匹配**时，从最新 `main` 创建发布分支并创建或复用 PR，
  返回 `NEEDS_HUMAN` 和 PR URL。此时本地 release 已写入。
  等待人工审批并合并 PR 后，重新运行 Publish 校验远端指纹。
- **已认证 GET 返回 HTTP `404`** 时，才会尝试在固定目标创建仓库。
  `404` 也可能表示私有仓库对当前账号不可见。创建失败时返回 `NEEDS_HUMAN`。
  新仓库默认 private，用户明确要求时可设为 public。首次提交直接推送到 `main`，成功后返回 `SUCCEEDED`。
- **其他 GET 错误**按实际原因处理，包括认证、权限、限流、网络或服务端错误。

## 执行自动编排（Orchestrator）

在 Codex 中调用 [`$connector-orchestrator`](skills/connector-orchestrator/SKILL.md)，传入新的连接器名称和 HTTP(S) ZIP URI，或传入已有的 `work_item_id`。默认运行到 Publish，也可指定较早的目标阶段。

### 阶段执行与并发

- 每条流水线按顺序执行。每个阶段 attempt 都由新的 subagent 执行，包括每轮 repair Optimize 和随后的 E2E。
  阶段 agent 仅在写入范围完全互斥时并行执行子任务。
- 当前仓库 checkout 内，编排租约按 `connector.normalized_name` 互斥。
  同一连接器的 ZIP、工作项或 `work_root` 即使不同，也适用同一租约。
  新工作项在 Init 前按连接器名称获取租约，并持有至汇总完成。已有工作项从 `work-item.yaml` 确定租约身份。
- 不同连接器可以并行。仓库级 guard 仅在短时原子操作期间保护租约元数据。
- 人工直接执行阶段时不参与编排租约。编排会在每个阶段前后核对所有 attempt 集合和 `pipeline_version`，发现意外并发修改即停止。

### 重试与停止条件

- E2E 失败后，自动执行 `Optimize → E2E`，每次编排最多 10 轮 repair。
- 连续两次失败的 issue ID 集合和项目指纹都相同时，提前暂停。
- 任一阶段需要人工处理、不受支持、普通失败或留下未提交 attempt 时，编排停止。
- 运行到 Publish 时，GitHub 写操作仍需当前请求明确授权。PR 由人工审批和合并。

成功取得连接器编排租约和 `work_item_id` 的运行，会在结束后于工作项根目录生成不可覆盖的 `pipeline-summary-<run_id>.md`，记录本次 attempt、repair 次数、停止原因、问题和下一步。
