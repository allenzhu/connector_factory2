---
name: connector-init
description: 从 HTTP(S) ZIP URI 初始化 Kafka Connect 插件工作项，记录内容指纹、归档清单、元数据候选和可审计的 Init 执行尝试。
---

# 连接器初始化（Init）

当用户希望从一个可访问的 Kafka Connect 插件 ZIP 开始创建改写工作项时，
使用此 Skill。

## 工作流程

1. 收集连接器名称和 `http://` 或 `https://` ZIP URI。只有用户明确提供时，
   才接收补充文档 URI 和明确的版本覆盖值。
2. 运行仓库提供的确定性入口：

   ```text
   uv run harness init --name <连接器名称> --zip <URI>
   ```

   每份补充文档使用一个 `--document <uri>`，只有人工明确覆盖版本时才使用
   `--version <版本值>`。
3. 读取命令输出的工作项 ID、尝试 ID、状态和生成的 `report.md`。需要更多
   上下文时，使用 `harness status --work-item <id>`。
4. 如果结果为 `NEEDS_HUMAN`，解释已记录的问题，只询问缺失的确认信息。
   不要猜测版本，也不要手工修改生成的 YAML。
5. 不要触发评估（Evaluate）或后续阶段。Harness Core 提交结果后，初始化阶段才算完成。

## 不变量

- 源 URI 只支持 HTTP(S)。
- 协议字段、目录名、命令名和机器状态值保持英文；报告、证据摘要、错误摘要和其他面向人工的说明使用中文。
- 源 ZIP 是临时文件，不得复制到 `work-items/`、attempt 的 `outputs/` 或
  `evidence/`。
- 工作项由规范化连接器名称和源 ZIP SHA-256 共同确定，因此相同内容可以用
  不同名称分别初始化。
- `result.yaml` 提交后 attempt 不可变。重试必须通过 CLI 创建新的 attempt。
- 将 `NEEDS_HUMAN`、`FAILED` 和 `UNSUPPORTED` 视为本次调用的终态，保留
  attempt 及其证据。
