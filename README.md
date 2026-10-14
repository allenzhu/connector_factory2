# connector_factory2

Kafka Connect 插件改写 Harness。当前已实现基于文件的 Harness Core、
`connector-init`、`connector-evaluate`、`connector-magic`、`connector-optimize`、
`connector-e2e`、`connector-publish` 垂直切片，以及串联这些阶段的
`connector-orchestrator`。
Evaluate 负责静态分析、原插件动态执行和行为基线生成；Magic 负责源码恢复、依赖收敛、
保守的 OpenRewrite AST 源码归一化、Maven 多模块工程生成和基线测试迁移；Optimize 负责
首次工程收敛、验证 Magic 的格式结果、处理残余问题，以及根据失败 E2E 的结构化问题修复
行为差异；E2E 负责在 Kafka Connect 3.9.1 上验证改写工程并保存实际
测试过的 distribution ZIP；Publish 负责对项目指纹和 E2E 产物做最终门禁，并将实际
测试过的 ZIP 写入版本化 release，同时把该 E2E 验证过的 Maven 工程发布到固定 GitHub
仓库。Orchestrator 为每次阶段执行创建独立 subagent；单个连接器的流水线严格串行推进，
不同连接器可并行，并在 E2E 失败时执行有界的 Optimize/E2E 修复闭环。

## 前置条件

- `uv`
- 可以通过 HTTP(S) 访问源 ZIP

执行 Evaluate 还需要：

- JDK 17 和 Maven
- 可用的 Docker daemon

执行 E2E 同样需要 JDK 17、Maven 和可用的 Docker daemon。

执行 Publish 的 GitHub 部分还需要已安装并对 `github.com` 完成认证的 GitHub CLI（`gh`），
登录账号可以是任何具备本次操作权限的协作者，无须是 `allenzhu` 或仓库 owner/admin。
目标仍固定为 `allenzhu/<normalized_name>`；已有仓库发布不要求创建仓库权限，创建、推送
和创建 PR 的权限由各自操作的真实响应判断，权限不足时返回 `NEEDS_HUMAN`。每次外部
写操作都必须来自当前请求的明确授权。Publish 固定使用 HTTPS，并通过当前 `gh` 身份
为临时 Git 子进程提供凭据，不要求修改用户的全局 Git 配置。

仓库通过 `.python-version` 固定使用 CPython 3.12.12。

## 执行初始化（Init）

```text
uv sync --dev
uv run harness init --name <连接器名称> --zip <http(s)-URI>
```

可以通过重复传入 `--document` 提供补充文档，也可以通过 `--version` 提供
人工确认的版本。状态会写入 `work-items/`，下载的 ZIP 只保存在临时目录中，
不会持久化到工作项目录。

查看工作项状态：

```text
uv run harness status --work-item <工作项ID>
```

运行测试：

```text
uv run pytest
```

## 执行评估（Evaluate）

在 Codex 中对已成功完成 Init 的工作项调用 `$connector-evaluate`。Skill 会创建新的
Evaluate attempt，重新下载并校验源 ZIP，在工作项之外的临时目录中运行分析，并在
提交前校验 11 个行为维度、场景分类、原插件启动证据和行为基线的一致性。
Confluent 发行包的原包评估使用 `confluentinc/cp-kafka-connect:7.9.6`，开源发行包
使用 Kafka Connect 3.9.1；改写后产物的 E2E profile 始终使用 Kafka Connect 3.9.1。

确定性的准备入口也可以单独执行：

```text
uv run python skills/connector-evaluate/scripts/prepare_evaluate.py \
  --work-item <工作项ID>
```

后续分析、测试生成、dry-run 提交和临时目录清理由 Skill 按其 `SKILL.md` 完成。

## 执行源码恢复（Magic）

在 Evaluate 成功后，在 Codex 中对同一工作项调用 `$connector-magic`。确定性的准备入口
也可以单独执行：

```text
uv run python skills/connector-magic/scripts/prepare_magic.py \
  --work-item <工作项ID>
```

准备脚本会把原始 ZIP 放在系统临时 runtime 中，并将 Evaluate 输出引用写入不可变的
`task.yaml`。源码工程写入 `work-items/<id>/project/<normalized_name>/`；Magic 提交前
会校验源码恢复、依赖、动态类名迁移、OpenRewrite 源码归一化、Maven 构建、distribution
结构、E2E 基线迁移和项目内容指纹。module 名和 Maven `artifactId` 去掉已确认的
版本号片段；`source_jar`、POM `<version>` 和 distribution ZIP 名保留真实版本：

```text
uv run python skills/connector-magic/scripts/commit_magic.py \
  --work-item <工作项ID> --attempt <attempt_id> --dry-run
```

Magic 不会自动触发 Optimize 或 E2E。无论结果如何，都应使用返回的 runtime 路径执行
`cleanup_runtime.py` 清理临时源归档。

## 执行工程优化（Optimize）

在 Magic 成功后，在 Codex 中对同一工作项调用 `$connector-optimize`。准备入口会根据
最近一次 E2E 状态自动选择模式：未出现失败 E2E 时使用 `initial`，最近一次 E2E 为
`FAILED` 时使用 `repair`，并要求当前项目指纹与该 E2E 实际测试的源码一致。

```text
uv run python skills/connector-optimize/scripts/prepare_optimize.py \
  --work-item <工作项ID>
```

准备脚本会将修改前项目清单和指纹固化到当前 attempt。Magic 已完成格式归一化后，Optimize
只在发现残余格式或其他工程问题时修改源码、POM、测试或打包配置；提交入口会从修改前清单
和当前项目实际推导 change-set，并校验所有工程检查、repair issue 闭环和行为基线保护：

```text
uv run python skills/connector-optimize/scripts/commit_optimize.py \
  --work-item <工作项ID> --attempt <attempt_id> --dry-run
```

Optimize 不执行完整 rewritten E2E，也不会自动触发 E2E。distribution ZIP 只用于本阶段
结构检查，记录清单和 SHA-256 后必须随 Maven `target/` 一并清理。

## 执行端到端验证（E2E）

在 Magic 成功后，在 Codex 中对同一工作项调用 `$connector-e2e`。准备入口会记录最新
Magic/Optimize 引用、Evaluate 行为基线和测试前项目指纹：

```text
uv run python skills/connector-e2e/scripts/prepare_e2e.py \
  --work-item <工作项ID>
```

完成构建、Testcontainers 运行和全部 `BASELINE_PASSED` 场景后，将实际测试的 ZIP 复制到
当前 attempt 的 `outputs/tested-artifact.zip`，再执行只读契约校验：

```text
uv run python skills/connector-e2e/scripts/commit_e2e.py \
  --work-item <工作项ID> --attempt <attempt_id> --dry-run
```

校验通过后去掉 `--dry-run` 提交。失败 E2E 必须生成 `outputs/issues.yaml`，供下一次
`connector-optimize` 的 repair 模式消费；E2E 不会自动触发 Optimize 或 Publish。

## 执行发布（Publish）

E2E 成功后，在 Codex 中对同一工作项调用 `$connector-publish`。确认当前请求已明确授权
向 GitHub 写入后，也可以直接运行入口：

```text
uv run python skills/connector-publish/scripts/run_publish.py \
  --work-item <工作项ID> \
  --confirm-github-write
```

Publish 会重新计算当前项目指纹，校验它仍与最近一次成功 E2E 相同，然后把该 E2E 的
`tested-artifact.zip` 原样写入
`work-items/<id>/releases/<normalized_name>/<normalized_name>_<version>.zip`，同时生成
checksum 和 `release.yaml`。它不会重新构建产物；同名同版本的已有 release 会由最新
内容替换。

随后 Publish 从临时副本把 `project/<normalized_name>/` 发布到
`https://github.com/allenzhu/<normalized_name>`，不会修改源工程。只有已认证 GitHub GET
查询返回 HTTP `404` 时才尝试在固定目标创建仓库；`404` 也可能表示私有仓库对当前账号
不可见，创建失败时停止并返回 `NEEDS_HUMAN`，不得改投登录者的空间。已有仓库的
canonical `full_name` 必须与固定目标一致，重命名或转移产生的重定向会暂停处理。新仓库
默认 private，除非用户明确要求 public，并将首次提交直接推送到 `main` 后返回
`SUCCEEDED`。非 `404` 的认证、权限、限流、网络或服务端错误不能当作仓库不存在。

`--confirm-github-write` 只能在当前请求已明确授权外部写操作时使用。省略该参数时，入口仍
写入已验证的本地 release，但会在任何 GitHub 写操作前以 `NEEDS_HUMAN` 停止。

目标仓库已存在且 `main` 内容不一致时，Publish 从最新 main 创建发布分支并创建或复用 PR，
随后以 `NEEDS_HUMAN` 返回 PR URL 等待人工审批；它不会批准或合并 PR，此时本地 release
已经写入。PR 合并后重新运行 Publish，远端 main 的工程指纹与当前 E2E 项目指纹一致时才
返回 `SUCCEEDED`。

## 执行自动编排（Orchestrator）

在 Codex 中调用 `$connector-orchestrator`，提供新的连接器名称与 HTTP(S) ZIP URI，或提供
已有的 `work_item_id`。默认运行到 Publish，也可以指定较早的目标阶段。每个阶段 attempt、
包括每轮 repair Optimize 和后续 E2E，都由一个新的 subagent 执行。长生命周期编排租约在当前
仓库 checkout 内共享，并按 `connector.normalized_name` 互斥：新工作项在 Init 前按连接器名称
取得租约，并一直持有到汇总完成；已有工作项由 `work-item.yaml` 确定同一租约身份。同一连接器
即使来自不同 ZIP、不同工作项或不同 `work_root` 也不能并行；不同连接器可以同时改写。仓库级
guard 只保护租约元数据的短时原子操作，不会覆盖整条流水线。每条流水线内部的阶段仍串行；
阶段 agent 只有在写入范围
完全互斥时才可并行子任务。人工直接运行阶段不参与这些租约，因此编排仍会在每阶段
前后核对所有 attempt 集合和 `pipeline_version`，发现意外并发修改即停止。

E2E 失败后自动执行 `Optimize -> E2E`，每次编排最多允许 10 个 repair 轮次；连续两次失败
的 issue ID 集合和项目指纹都相同时会提前暂停。任一阶段需要人工处理、不受支持、普通失败或
留下未提交 attempt 时，编排都会停止，不会伪造成功或绕过阶段契约。

成功取得连接器编排租约且已经取得 `work_item_id` 的运行结束后，会在工作项根目录生成不可覆盖的
`pipeline-summary-<run_id>.md`，记录本次 attempt、repair 次数、停止原因、问题和下一步。
运行到 Publish 并不自动授权 GitHub 写操作；仍需在当前请求中明确授权创建仓库、推送或创建
PR，且 Orchestrator 不会批准或合并 PR。
