---
name: connector-publish
description: 发布已完成 E2E 的 Kafka Connect 插件工作项，在项目指纹门禁通过后复制最近一次成功 E2E 实际测试的 ZIP，并生成 checksum 与 release 元数据。用于 Publish 阶段；不重新构建、不修改源码或上传外部仓库。
---

# 连接器发布（Publish）

对指定 `work_item_id` 执行一次确定性的 Publish attempt。发布内容始终来自最近一次
`SUCCEEDED` E2E 的 `outputs/tested-artifact.zip`。

## 执行

1. 在仓库根目录运行：

   ```text
   uv run python skills/connector-publish/scripts/run_publish.py \
     --work-item <工作项ID>
   ```

   非默认工作项目录时追加 `--work-root <目录>`。
2. 该脚本负责创建 attempt、校验输入、写入 release、生成报告并通过 Harness Core
   提交结果。不要手工创建 `task.yaml`、`result.yaml`、checksum 或 `release.yaml`。
3. 返回 `SUCCEEDED` 时报告发布 ZIP 路径和 SHA-256；返回 `FAILED` 或
   `NEEDS_HUMAN` 时解释结构化 issue 及下一步动作。

需要审查任务输入、attempt 输出或发布元数据时，读取
[references/publish-contracts.md](references/publish-contracts.md)。

## 不变量

- 重新计算当前 `project/` 指纹，并要求它与最近一次成功 E2E 的
  `project_fingerprint` 一致；不一致时提交 `FAILED`，要求重新执行 E2E。
- 校验 E2E `result.yaml`、`tested-artifact.zip.sha256` 和 ZIP 当前内容一致后，复制
  **同一个 ZIP**；Publish 不执行 Maven，也不重新构建 distribution。
- 发布到 `releases/<normalized_name>/`，文件名为
  `<normalized_name>_<version>.zip`。同名同版本已经存在时，用本次最新内容替换，并
  同步替换 checksum 和 `release.yaml`。
- `release.yaml` 记录源 ZIP SHA-256、项目指纹、发布产物 SHA-256，以及 Evaluate、
  E2E 和 Publish attempt 引用。
- 不修改 `project/`、历史 attempt 或 `pipeline.yaml`；流水线更新只通过 Harness Core
  完成。
- Publish 完成后不要触发其他阶段，也不要上传到外部制品库。
