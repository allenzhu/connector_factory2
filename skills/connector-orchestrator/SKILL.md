---
name: connector-orchestrator
description: 按连接器隔离地编排 Kafka Connect 插件改写流水线，为 Init、Evaluate、Magic、Optimize、E2E、Publish 的每次执行启动独立 subagent，在同一连接器内串行推进并处理有界的 Optimize/E2E 修复闭环，不同连接器可并行。用于从新插件输入运行完整流程、恢复现有工作项或运行到指定阶段；不实现阶段领域逻辑，也不自动批准或合并 Pull Request。
metadata:
  short-description: 按连接器隔离驱动改写流水线
---

# Kafka Connect 流程编排

只负责调度现有阶段 Skill。每个阶段的分析、源码修改、测试和发布规则仍由对应的
`connector-*` Skill 负责；不要在编排器中复制或替代这些规则。

## 输入与范围

接受以下一种起点：

- 新工作项：连接器名称、HTTP(S) ZIP URI，以及用户明确提供的文档 URI 或版本。
- 现有工作项：`work_item_id`，可选非默认 `work_root`。

目标阶段默认为 `publish`。用户指定 `until` 或明确列出较短范围时，在最后一个指定阶段
成功后停止。新工作项默认执行：

```text
Init -> Evaluate -> Magic -> Optimize(initial) -> E2E -> Publish
                                         ^          |
                                         +-- FAILED-+
```

现有工作项从第一个缺失、非成功或与当前上游引用不一致的目标阶段恢复。不要仅因历史上存在
`latest_successful_attempt` 就跳过最新一次已经失败或暂停的阶段。

## 运行身份与租约

开始时生成一次不可变的 `run_id`（首字符为字母或数字，后续只含字母、数字、点、下划线和
连字符）并记录带时区的开始时间。整个运行，包括所有阶段 trigger、租约和最终汇总，都使用
同一个 `run_id`；不得在恢复、重试或生成汇总时重新生成。

长生命周期编排租约在当前仓库 checkout 内共享，统一以 `connector.normalized_name` 为互斥键；
`--work-root` 只选择工作项数据和旧版锁的位置，不改变连接器租约的互斥域。同一连接器在同一
时刻只能有一次 Orchestrator 运行，即使不同源 ZIP 产生了不同 `work_item_id`，或工作项位于
不同 `work_root` 也一样；不同 `normalized_name` 的 Orchestrator 可以并行。仓库级 guard 只
保护租约的短时原子检查和更新，不得在 Init、阶段执行或汇总期间持有。

已有工作项必须先通过工作项获取该连接器的编排租约，再做预检或启动阶段 agent：

```text
uv run python skills/connector-orchestrator/scripts/orchestration_lock.py acquire \
  --work-item <工作项ID> [--work-root <目录>] --run-id <run_id>
```

该入口从 `work-item.yaml` 读取 `connector.normalized_name`，因此不同工作项只要属于同一
连接器就会互斥。保存返回的不可伪造 `token` 和 `connector_key`，不要传给阶段 agent。后续
释放时显式传回 `connector_key`，即使运行中 `work-item.yaml` 被外部损坏也能释放原租约。`LOCKED` 或
锁文件损坏时不启动 agent、不写工作项汇总，也不删除或抢占现有锁；报告连接器和 owner，
交由人工确认陈旧运行。

怀疑是崩溃遗留的租约时，可先用 `orchestration_lock.py inspect --work-item <工作项ID>
--connector-name <connector_key> [--work-root <目录>]` 只读查看。只有当前用户明确确认返回的
owner `run_id` 已陈旧时，才可用 `break --work-item <工作项ID>
--connector-name <connector_key> [--work-root <目录>] --expected-run-id <owner>
--confirm-stale` 解除；不得根据时间长短自动过期或自动 break。

新工作项尚无 ID。启动 Init agent 前使用用户给出的连接器名称获取同一种长生命周期租约：

```text
uv run python skills/connector-orchestrator/scripts/orchestration_lock.py acquire-init \
  --connector-name <连接器名称> [--work-root <目录>] --run-id <run_id>
```

命令会先将名称归一化；正常情况下只有同一 `normalized_name` 已被任一 Orchestrator 租约
持有时才返回 `LOCKED`，其他连接器不构成 blocker。升级期间，命令还会检查本次指定
`work_root` 中的旧版锁；旧版全局 Init 租约或无法确定连接器身份的旧版工作项租约会保守地
阻塞获取。切换到本版本前，应先停止旧版 Orchestrator 的新任务，并清理所有已知自定义
`work_root` 中仍在途的旧版租约。持有租约时才启动 Init agent。Init 返回
`work_item_id` 后不再获取或交接另一份租约；继续持有 `acquire-init` 返回的连接器租约，
直到预检、所有后续阶段和最终汇总完成。确认创建或复用的工作项其
`connector.normalized_name` 与租约返回的归一化身份一致；不一致时停止。

新工作项的预检、阶段执行和汇总必须与 Init 租约放在同一个 `try/finally` 生命周期内。
汇总完成或任意提前退出后，在 `finally` 使用原 token 释放：

```text
uv run python skills/connector-orchestrator/scripts/orchestration_lock.py release-init \
  --connector-name <连接器名称> [--work-root <目录>] \
  --run-id <run_id> --token <init_token>
```

怀疑新工作项的租约已陈旧时，先按同一连接器名称只读查看：

```text
uv run python skills/connector-orchestrator/scripts/orchestration_lock.py inspect-init \
  --connector-name <连接器名称> [--work-root <目录>]
```

只有当前用户明确确认 owner 已陈旧，才可解除：

```text
uv run python skills/connector-orchestrator/scripts/orchestration_lock.py break-init \
  --connector-name <连接器名称> [--work-root <目录>] \
  --expected-run-id <owner> --confirm-stale
```

若检查结果通过 `blocking_legacy_lease` 或 `blocking_legacy_leases` 指向旧版 blocker，按返回的
`legacy_scope` 和 `work_item_id` 管理该旧租约：旧版全局 Init 租约使用不带
`--connector-name` 的 `inspect-init`/`break-init`，旧版工作项租约使用其实际
`work_item_id` 的 `inspect`/`break`。带 `--connector-name` 的 release/break 只管理连接器租约。

已有工作项同样将预检、阶段执行和汇总放在 `acquire` 返回租约的同一个
`try/finally` 生命周期中，并在 `finally` 用原 token 释放：

```text
uv run python skills/connector-orchestrator/scripts/orchestration_lock.py release \
  --work-item <工作项ID> --connector-name <connector_key> \
  [--work-root <目录>] --run-id <run_id> --token <token>
```

即使阶段、检查或汇总失败也必须尝试释放。释放失败时报告锁路径和错误，不得直接删除锁。
这些租约只约束遵守本 Skill 的 Orchestrator；因此仍要通过前后状态差异识别外部或人工并发
修改。

## 预检

1. 定位仓库根目录和工作项根目录。对现有工作项先运行：

   ```text
   uv run python skills/connector-orchestrator/scripts/inspect_pipeline.py \
     --work-item <工作项ID> [--work-root <目录>]
   ```

2. `healthy: false` 时停止。尤其不得绕过以下状态：有 `task.yaml` 而无 `result.yaml`、有结果但
   未登记到 `pipeline.yaml`、pipeline 引用不存在的结果，或状态与结果不一致。Core 当前没有
   安全的自动 reconcile 入口；不要伪造结果、覆盖 attempt 或直接修补 pipeline。
3. 只复用连续且引用链一致的成功前缀。若本次运行重跑某个上游阶段，其后所有指定下游阶段
   都必须创建新 attempt。E2E/Publish 还必须使用当前项目指纹和本次选中的上游结果。
4. 使用检查结果的 `lineage.current_attempts` 和 `recommended_resume_stage` 选路。若目标阶段已在
   当前成功链中，可直接以 `TARGET_REACHED` 结束。最新 E2E 为 `FAILED` 且尚未被成功 repair
   Optimize 消费时，从 Optimize 恢复；若该失败已被成功 repair Optimize 消费但尚无后续 E2E，
   从 E2E 恢复。
5. 记录目标阶段、GitHub 授权、阶段 attempt 和停止原因，供最终汇总使用。

若 Init 在创建工作项之前失败，报告原始错误；由于没有 `work_item_id`，不要虚构汇总路径。

## 调度阶段

每次阶段执行都必须通过 `spawn_agent` 创建一个**新的** subagent，包括每一轮 repair Optimize
和重跑 E2E。不要通过 `followup_task` 复用完成过其他 attempt 的 agent。

每条连接器流水线内一次只允许一个阶段 agent 运行。等待它完成并验证磁盘结果后，才能启动
该流水线的下一个阶段；持有不同 `normalized_name` 租约的其他 Orchestrator 可同时推进。阶段
agent 内部可以按实际任务需要继续创建 subagent，但必须满足：

- 不为形式而拆分；
- 并行任务的写入文件、attempt 目录和运行时资源完全互斥；
- 任何会触碰同一文件或 `project/` 的操作必须串行；
- 阶段主 agent 负责最终契约校验、结果提交和临时资源清理。

阶段 prompt 必须包含：

- 明确使用 `$connector-<stage>` 及其仓库内路径；
- 仓库绝对路径、工作项输入或 `work_item_id`、可选 `work_root`；
- 只执行该阶段的一次 attempt，不触发下游；
- 固定 `run_id`，并要求所有 prepare/run 入口传
  `--trigger-mode orchestrated --requested-by connector-orchestrator:<run_id>`；
- 上述内部并发约束；
- 完成前提交合法 `result.yaml`，并回报 `work_item_id`、`attempt_id`、精确状态、报告路径、
  issue、项目指纹和所需人工动作；
- Evaluate/Magic 无论终态如何都使用其安全 cleanup 入口清理 runtime。

不要由编排器预先创建 attempt。Init agent 使用名称和 URI；其他阶段 agent 只接收工作项身份，
由阶段自己的 prepare 入口冻结输入。Optimize 的 `initial`/`repair` 模式必须由
`prepare_optimize.py` 决定，编排器不得指定或改写。

## 验证阶段结果

启动 agent 前保存 `pipeline_version`，以及所有阶段已登记和文件系统中存在的 attempt ID
集合。新工作项在 Init 前还没有 ID，因此先按工作项 ID 保存 work-root 中所有已有工作项的同类
快照；Init 返回 ID 后选用对应快照。若该 ID 在快照中不存在，则以前置
`pipeline_version: 1`、所有阶段 attempt 集合为空计算差异。agent 结束后重新检查工作项，并
要求：

1. 只有目标阶段恰好新增一个文件系统 attempt，其他阶段的 attempt 集合完全不变；
2. 正常提交时该 attempt 也恰好新增到目标阶段的 pipeline 集合，`pipeline_version` 精确增加
   `1`；未创建 attempt 时版本必须不变，只有 task 而无合法结果时不得伪装成正常提交；
3. 新 attempt 同时存在不可变 `task.yaml` 和已提交 `result.yaml`；
4. task/result 的工作项、阶段和 attempt 身份一致；
5. `pipeline.yaml` 的 `latest_attempt` 和 `status` 与该结果一致；
6. task 引用了本次运行所期望的上游 attempt；
7. task 的 trigger 精确为 `mode: orchestrated` 和
   `requested_by: connector-orchestrator:<run_id>`；
8. 临时 runtime 已清理。

以新 attempt 的 `result.yaml.status` 为唯一推进依据。不要用 shell 退出码、agent 自述、旧的
`latest_successful_attempt` 或汇总文档代替。新增 attempt 不完整、数量异常或引用错误时立即
停止，不要再启动阶段 agent。`pipeline_version` 出现其他增量、非目标阶段发生变化或一次新增
多个 attempt 时，以 `STATE_INCONSISTENT` 停止。

## 状态转移

- `SUCCEEDED`：执行下一个指定阶段；达到目标阶段则停止。
- E2E 的 `FAILED`：先确认 `outputs/issues.yaml` 存在且可供 Optimize 消费，再按下述顺序检查
  无进展和轮数限制，然后进入修复闭环。
- 非 E2E 的 `FAILED`：停止。Publish 指纹失败也不自动跳回 E2E。
- `NEEDS_HUMAN`：停止并报告精确人工动作。Publish 的该状态可能已经写入本地 release、远端
  分支或 PR，不能假设没有副作用，也不能在同一次运行中自动重试。
- `UNSUPPORTED`：停止并保留全部证据。
- agent 异常退出且未创建 attempt：停止为 `SUBAGENT_FAILED`；若已经创建 task 但没有合法结果，
  停止为 `INCOMPLETE_ATTEMPT`。两者都不得伪造阶段终态。

## Optimize/E2E 闭环

首次 E2E 前执行一次 initial Optimize；它不计入 repair 轮次。一次 repair 轮次在 E2E
`FAILED` 后创建新的 repair Optimize task 时开始；正常完成时还包含该 Optimize 成功后的新
E2E attempt。

- 每次运行最多允许 **10** 个 repair 轮次；用户可以指定 `0..10` 的更小限制，不能提高到
  10 以上。历史运行的 repair 不计入本次限制；本次每创建一个 `mode: repair` 的 Optimize
  task 就将计数加一，并把该 attempt 纳入汇总，即使它随后未成功。
- 只有属于当前 Magic/Evaluate/project 链的 `FAILED` E2E 才进入 repair 判断并受本次轮数限制。
  旧链失败不消耗 repair 额度，应先运行由 `prepare_optimize.py` 判定的 initial Optimize；即使
  `max-repair-rounds=0`，也不能跳过这次 initial Optimize。
- 进入或恢复闭环时保存最近失败 E2E 的签名。每次新 E2E 失败后，先与紧邻的上一次失败
  E2E 比较排序后的 issue ID 集合和 `project_fingerprint`；两者均相同表示没有可辨识进展，
  停止为 `REPAIR_STALLED`。
- 若签名有变化但本次 repair 计数已达到限制，停止为 `REPAIR_LIMIT_REACHED`；否则开始下一轮。
- repair Optimize 非 `SUCCEEDED` 时立即停止；成功后必须使用新的 E2E agent 验证，不能把
  Optimize 的局部检查当成 E2E 成功。
- E2E 的 `NEEDS_HUMAN` 或 `UNSUPPORTED` 不进入修复闭环。

## Publish 授权

“运行完整流水线”或“运行到 Publish”只指定阶段范围，不等于授权 GitHub 写操作。只有当前
请求明确授权向该工作项的固定 GitHub 仓库创建仓库、推送或创建 PR 时，Publish agent 才能
传 `--confirm-github-write`。只有用户明确要求时才使用 public；否则保持 private。永远不要
批准或合并 PR。

## 流水线汇总

在达到目标阶段或因任意原因停止后，只要已经取得 `work_item_id`，都运行：

```text
uv run python skills/connector-orchestrator/scripts/write_pipeline_summary.py \
  --work-item <工作项ID> \
  [--work-root <与阶段执行相同的目录>] \
  --run-id <run_id> \
  --started-at <ISO-8601> \
  --target-stage <阶段> \
  --stop-reason <原因代码> \
  --repair-rounds <已执行轮数> \
  --max-repair-rounds <本次限制，最大10> \
  --attempt <stage:attempt_id> [...] \
  --next-action <下一步>
```

若当前请求明确授权 GitHub 写入，追加 `--github-write-authorized`；可见性用
`--github-visibility private|public`。脚本会在工作项根目录创建不可覆盖的
`pipeline-summary-<run_id>.md`，并输出路径。若本次包含 Publish attempt，这两个参数必须与
该 task 冻结的实际授权和可见性一致，否则脚本拒绝生成误导性汇总。

按实际调度顺序为本次创建的每个 attempt 各传一次 `--attempt <stage:attempt_id>`，包括失败、
损坏或未完成的 attempt；不要混入历史运行的 attempt。汇总必须在租约内生成，随后才释放
租约。若汇总失败，报告错误并仍执行 `finally` 释放租约，不得手写一份冒充脚本输出。

停止原因优先使用：`TARGET_REACHED`、`STAGE_FAILED`、`NEEDS_HUMAN`、`UNSUPPORTED`、
`REPAIR_STALLED`、`REPAIR_LIMIT_REACHED`、`INCOMPLETE_ATTEMPT`、`STATE_INCONSISTENT` 或
`SUBAGENT_FAILED`。汇总记录本次实际 attempt、repair 次数、最终 issue、release/PR 状态和
下一步；它只供审计和阅读，不是流水线状态源。
