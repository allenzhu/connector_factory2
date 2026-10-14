# Publish 输出契约

`connector-publish` 同时完成两项发布：把最近一次成功 E2E 实际测试的 ZIP 写入工作项的
`releases/`，并把同一次 E2E 验证过的 Maven 工程发布到
`https://github.com/allenzhu/<normalized_name>`。`run_publish.py` 创建 attempt、执行门禁并
通过 Harness Core 提交结果；所有 YAML 均包含 `schema_version: 1`。

## 输入门禁

Publish task 固定引用：

- 当前工作项的规范化连接器名称、版本和源 ZIP SHA-256；
- 最近一次成功 E2E 的 `task.yaml` 与 `result.yaml`；
- 该 E2E 的 `outputs/tested-artifact.zip`、checksum 和项目指纹；
- E2E 实际测试的 `project_root` 与 Evaluate attempt；
- 当前连接器的标准 release 目录；
- 固定 GitHub owner `allenzhu` 和仓库名 `<normalized_name>`。

成功发布前必须同时满足：

- E2E result 状态为 `SUCCEEDED`；
- 当前 `project/` 指纹等于 E2E result、E2E 指纹文件和 Publish task 中的固定值；
- `tested-artifact.zip` 是可读取且完整的 ZIP；
- ZIP 当前 SHA-256 同时匹配 E2E checksum 和 E2E `result.yaml` 的 output 引用；
- 连接器版本可以安全地作为单个文件名组件使用；
- GitHub 上的 `main` 最终承载与该项目指纹一致的工程内容。

创建仓库、推送 commit 或创建 PR 都是外部写操作。当前请求必须明确授权把这个工作项发布
到 GitHub；授权不能从一次本地 release、只读检查或此前无关操作中推断。缺少授权时不得
传入 `--confirm-github-write`，入口会写入本地 release 后以 `NEEDS_HUMAN` 停止；不得执行
外部写操作，也不得伪造已经发布的结果。

## Attempt 结构

```text
<publish-attempt>/
├── task.yaml
├── result.yaml
├── report.md
├── outputs/
│   └── release-summary.yaml
└── evidence/
    └── publish-verification.yaml
```

`release-summary.yaml` 记录状态、关键 attempt、源 ZIP SHA-256、项目指纹、E2E 测试产物、
本地 release 路径及 `release_written`。GitHub 结果至少包含 `repository_url`、`branch`、
`commit_sha`、`pull_request_url`、`repository_created`、`branch_created`、
`pull_request_created`、`pending_approval`、`no_changes`、实际 `visibility` 和
`remote_state_verified`。远端操作中途失败时，还要尽量保留已经确认的 branch、commit、PR URL
和 `operation_phase`；未知状态必须明确标记为未验证。

`publish-verification.yaml` 记录发布前后的产物 SHA-256、ZIP 校验结果、是否重新构建、
是否替换已有 release，以及 GitHub 仓库存在性判断、工程副本指纹、远端 main 指纹和
外部操作结果。`report.md` 和 `result.yaml` 必须与这些状态一致。证据不得包含 token、
凭据、敏感请求头或其他认证材料。

输入门禁失败时不创建新的 release 文件。GitHub 本地预检和远端步骤都发生在本地 release
写入之后，因此项目不能无损进入 Git、远端发布失败或等待 PR 审批时，均不会回滚已经写入的
release；attempt 必须准确记录 `release_written: true`、issue 和已知远端状态，不得把部分
完成报告为 `SUCCEEDED`。

## 本地 Release

```text
releases/<normalized_name>/
├── <normalized_name>_<version>.zip
├── <normalized_name>_<version>.zip.sha256
└── release.yaml
```

同名同版本 release 已存在时，脚本先在 release 父目录下的同文件系统 staging 目录写入 ZIP、
checksum 和 `release.yaml`，完整校验三者后再切换整个 release 目录。若目录切换或切换后的
校验失败，脚本恢复原 release；新 release 校验成功即视为提交完成，随后尽力删除临时备份，
备份清理失败不得破坏或回滚已验证的新 release。脚本不把旧 release 作为正式版本长期保留；
历史 Publish attempt 仍保留各次发布摘要和证据。

`release.yaml` 格式保持兼容：

```yaml
schema_version: 1
connector_name: demo
version: 1.2.3
published_at: 2026-09-26T12:00:00Z
artifact: demo_1.2.3.zip
artifact_sha256: <64 位小写 SHA-256>
source_zip_sha256: <64 位小写 SHA-256>
project_fingerprint: <64 位小写 SHA-256>
evaluate_attempt: evaluate-0001
e2e_attempt: e2e-0002
publish_attempt: publish-0001
```

发布 ZIP 必须与该 E2E attempt 的 `tested-artifact.zip` 内容一致。checksum 文件只包含
发布 ZIP 的 64 位小写 SHA-256 和结尾换行。GitHub 发布状态属于 attempt 证据，不要求
写入 `release.yaml`。

## GitHub 发布

目标仓库固定为 `allenzhu/<normalized_name>`，不得因当前 GitHub 登录用户、已有 remote 或
命令行参数而改投其他 owner 或仓库。所有 Git 操作必须在临时副本或临时 clone 中完成；
不得在工作项的 `project/` 下初始化 `.git`、切换分支、修改文件或留下构建和远端元数据。
外部操作前后都要验证源工程指纹未变化。

当前 GitHub 登录账号只需认证有效并具备本次实际操作所需权限，可以是任意协作者，
无须是 `allenzhu` 或仓库 owner/admin。已有仓库发布不要求创建仓库权限；若 main 已
匹配或复用已有 PR 无需写入，也不额外要求推送或创建 PR 的权限。创建、推送和创建 PR
的权限由各自操作的真实响应判断；权限不足时保留已知远端证据并返回 `NEEDS_HUMAN`，
不得仅因登录账号不同而要求切换到 `allenzhu`。此规则不改变固定仓库、origin 和 PR head
仓库的身份校验，也不改变外部写操作必须获得当前请求明确授权的要求。

Git 发布前必须确认 E2E 指纹覆盖的每个项目条目都能由 Git 无损表示：现有 `.git` 目录属于
指纹排除项，不复制到临时快照；符号链接、`.git` pointer 文件以及 Git 无法往返保留的文件
权限必须拒绝。若仓库的 ignore 规则排除任何受项目指纹覆盖的文件，也必须停止，而不能强制
加入或静默漏发。新 commit 必须从干净 checkout 重新计算指纹；已推送分支还必须从远端重新
clone、校验 commit SHA 和项目指纹。
所有 clone、fetch、push 和远端 ref 校验还必须检查 Git 展开后的全部 origin fetch/push URL；
clone 和 origin 固定使用 HTTPS，不接受 SSH remote；`insteadOf`、`pushInsteadOf` 或额外 push
URL 将目标改写到固定 GitHub 仓库之外时必须停止。clone 前还要先以无网络方式展开 canonical
HTTPS URL，确认未被改写后才能读取远端内容。

Git/GitHub 子进程固定 `github.com`、禁用交互和调试泄漏，并隔离用户与系统 Git config、模板
和可重定向仓库或 transport 的环境变量。HTTPS Git 凭据由当前已认证的
`gh auth git-credential` 以 host-scoped helper 提供，不修改用户全局配置，也不把 token 写入
命令、日志或 attempt 证据。

仓库查询和身份校验必须使用已认证的 GitHub GET。只有查询返回 HTTP `404` 时，才进入
固定目标的新建仓库路径；`404` 也可能表示私有仓库对当前账号不可见，不证明仓库真正
不存在。创建失败时停止并返回 `NEEDS_HUMAN`，不得改投登录者或其他 owner 的空间。
成功响应的 canonical `full_name` 必须精确等于目标仓库。重命名或转移产生的重定向、
非 `404` 的认证或权限错误、限流、网络错误和 GitHub 服务端错误都不能等价为仓库不存在，
也不能触发创建或写入其他仓库。

### 仓库查询返回 404

1. 通过 GitHub API 创建 `allenzhu/<normalized_name>`，默认 visibility 为 private；只有用户
   明确要求 public 时才可创建 public 仓库。建仓命令本身不配置 Git remote，也不携带 push。
2. 从经过指纹校验的临时工程副本创建首次 commit；重新查询 canonical 仓库身份和 visibility，
   显式添加并校验 HTTPS origin 后，才单独推送到 `main`。
3. 重新读取远端 main，记录仓库 URL、visibility 和 commit SHA，并验证工程内容指纹。
4. 本地 release 已写入且 main 指纹一致时，attempt 返回 `SUCCEEDED`。

### 仓库已存在

1. 获取远端最新 `main`。仓库存在但没有可用 `main` 时不得当作新仓库处理，应保留证据并
   返回 `NEEDS_HUMAN`。
2. 若 main 工程内容指纹已经与当前 E2E 项目指纹一致，记录 main commit 后直接返回
   `SUCCEEDED`，不创建空 commit、发布分支或重复 PR。这也是 PR 合并后重跑 Publish 的
   完成路径。
3. 若指纹不同，从最新 main 创建
   `publish/<sanitized-version>-<project_fingerprint 前 12 位>` 分支，把临时工程副本提交并
   推送，然后创建或复用一个以 main 为 base 的开放 PR。不得 force-push 或删除已有分支，
   重跑不得制造内容相同的重复 PR。
   创建或复用的 PR 必须逐项校验 URL、head owner、head repository、head branch、head commit、
   base branch 和非跨仓库属性；任何身份不一致都必须停止。
4. Publish 不批准也不合并 PR。PR 创建或复用成功后，本次 attempt 返回 `NEEDS_HUMAN`，
   `release_written: true`，并报告 PR URL，等待人工审批。
5. PR 合并后重新运行 Publish；只有远端 main 指纹与当前项目指纹一致时才返回
   `SUCCEEDED`。

## 状态与命令结果

- `SUCCEEDED`：退出码 `0`。本地 release 已写入，并且 GitHub main 已包含当前 E2E 验证
  的工程；适用于新仓库首次推送、已有仓库 main 原本一致或 PR 合并后重跑。
- `NEEDS_HUMAN`：退出码 `2`。典型情况包括已有仓库的 PR 等待审批、缺少明确外部写授权、
  缺少可用版本、认证或权限问题、网络或远端服务状态不明确，以及已有分支或 PR 冲突。
  若本地 release 已写入，必须明确记录 `release_written: true`，不能笼统声明“未发布”；非
  `404` 的仓库查询失败不得转入新建仓库路径。
- `FAILED` 或 `UNSUPPORTED`：退出码 `1`。输入契约、项目指纹、E2E 产物或本地工程不满足
  发布条件时，应保留结构化 issue 和证据。
- 无法创建 attempt 的前置条件或工作项错误：输出 `ERROR` 并使用退出码 `1`。

项目指纹变化使用 `PUBLISH-PROJECT-001`，E2E 产物损坏或指纹不一致使用
`PUBLISH-ARTIFACT-001`。GitHub 相关 issue 必须区分仓库查询、授权、创建、推送、PR 和
远端验证阶段，以便安全重试；其中仓库查询失败、同名分支内容冲突、已关闭且未合并的同名
PR、其他 PR 历史冲突分别使用 `repository_probe_failed`、`branch_content_conflict`、
`closed_pull_request` 和 `pull_request_history_conflict` 分类。不得仅凭一次失败推断此前的
远端写操作没有发生。
