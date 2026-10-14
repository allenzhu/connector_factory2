---
name: connector-publish
description: 发布已完成 E2E 的 Kafka Connect 插件工作项：保存实际测试的 ZIP，并将对应 Maven 工程发布到固定 GitHub 仓库。用于 Publish 阶段；不重新构建、不修改源码，也不自动合并 Pull Request。
---

# 连接器发布（Publish）

对指定 `work_item_id` 执行一次 Publish attempt。本地发布内容始终来自最近一次
`SUCCEEDED` E2E 的 `outputs/tested-artifact.zip`；源码发布内容始终来自同一次 E2E
验证过的 `project/<normalized_name>/` Maven 工程。

## 执行

1. 在仓库根目录运行：

   ```text
   uv run python skills/connector-publish/scripts/run_publish.py \
     --work-item <工作项ID> \
     --confirm-github-write
   ```

   非默认工作项目录时追加 `--work-root <目录>`。
2. 只有当前请求明确授权把该工作项写入 GitHub 时，才能创建仓库、推送分支或创建 PR。
   仅要求生成本地 release、检查发布条件或解释状态，不构成外部写操作授权。缺少授权时
   不传 `--confirm-github-write`；入口会保留本地 release，以 `NEEDS_HUMAN` 在第一次外部
   写操作前暂停并请求授权。
3. 该入口负责创建 attempt、校验输入、写入本地 release、发布 GitHub 工程、生成报告并
   通过 Harness Core 提交结果。不要手工创建 `task.yaml`、`result.yaml`、checksum、
   `release.yaml` 或伪造 GitHub 发布证据。
4. 返回 `SUCCEEDED` 时报告 release ZIP、SHA-256、仓库 URL 和 main commit；返回
   `NEEDS_HUMAN` 时同时说明本地 release 是否已写入、待审批 PR 及重跑条件；返回
   `FAILED` 或 `UNSUPPORTED` 时解释结构化 issue 及下一步动作。

需要审查任务输入、attempt 输出或发布元数据时，读取
[references/publish-contracts.md](references/publish-contracts.md)。

## 不变量

- 在外部写入前重新计算当前 `project/` 指纹，并要求它与最近一次成功 E2E 的
  `project_fingerprint` 一致；不一致时提交 `FAILED`，要求重新执行 E2E。GitHub 操作完成后
  若源码发生变化或无法复核，则保留已知远端证据并返回 `NEEDS_HUMAN`，不得误报成功。
- 校验 E2E `result.yaml`、`tested-artifact.zip.sha256` 和 ZIP 当前内容一致后，复制
  **同一个 ZIP**；Publish 不执行 Maven，也不重新构建 distribution。
- 发布到 `releases/<normalized_name>/`，文件名为
  `<normalized_name>_<version>.zip`。同名同版本已经存在时，用本次最新内容替换，并
  同步替换 checksum 和 `release.yaml`。
- `release.yaml` 记录源 ZIP SHA-256、项目指纹、发布产物 SHA-256，以及 Evaluate、
  E2E 和 Publish attempt 引用。
- GitHub 目标固定为 `allenzhu/<normalized_name>`。只把 Maven 工程内容复制到临时工作区
  后执行 Git 操作；不得在 `project/` 中初始化 Git、切换分支、生成构建文件或留下远端元数据。
  clone 和 origin 固定使用 HTTPS；每次推送和远端验证前都必须确认 Git 展开后的 origin
  fetch/push URL 精确指向该固定仓库，不接受 SSH remote。
- 当前有效 GitHub 登录账号可以是具备相应权限的协作者，无须是 `allenzhu` 或仓库
  owner/admin；已有仓库发布不要求创建仓库权限。权限按本次实际操作需要判断，创建、
  推送和创建 PR 的真实响应决定操作能否完成；权限不足时返回 `NEEDS_HUMAN`，不得
  仅因登录账号不同而要求切换到 `allenzhu`。
- 只有已认证 GitHub GET 返回 HTTP `404` 时才尝试在固定目标创建仓库；`404` 也可能
  表示私有仓库对当前账号不可见，创建失败时停止并返回 `NEEDS_HUMAN`，不得改投
  登录者的空间。非 `404` 的认证、授权、限流、网络或服务端错误不得解释为“不存在”。
  新仓库默认创建为 private，只有用户明确要求时才能创建为 public；首次提交直接推送到
  `main`，完成后返回 `SUCCEEDED`。
- 仓库已存在时，从最新 `main` 创建发布分支，提交并推送工程内容，然后创建或复用一个
  合并到 `main` 的 PR。不得批准或合并 PR；只要 PR 尚待人工审批，本次 attempt 返回
  `NEEDS_HUMAN`，且已写入的本地 release 保持有效并记录 `release_written: true`。
- PR 合并后重新运行 Publish；仅当远端 `main` 的工程内容指纹与当前 E2E 项目指纹一致时
  返回 `SUCCEEDED`。若已一致，不创建空提交、分支或重复 PR。
- 不修改 `project/`、历史 attempt 或 `pipeline.yaml`；流水线更新只通过 Harness Core
  完成。Publish 完成后不要触发其他阶段，也不要上传到其他外部制品库。
