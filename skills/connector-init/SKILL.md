---
name: connector-init
description: 当用户提供 Kafka Connect 插件名称和 HTTP(S) ZIP URI，并希望创建或复用工作项、执行一次可审计的 Init 阶段时使用。只处理 Init，不运行 Evaluate 或后续阶段。
metadata:
  short-description: 初始化 Kafka Connect 插件工作项
---

# 连接器初始化（Init）

使用仓库中的确定性 CLI，从可访问的插件 ZIP 创建或复用工作项，并完成一次
Init 尝试。不要手工重建下载、归档检查、版本检测或结果提交逻辑。

## 输入

- 必需：连接器名称、`http://` 或 `https://` ZIP URI。
- 可选：用户明确提供的补充文档 URI。
- 可选：用户明确确认的版本覆盖值。不要推测版本。

## 执行

在仓库根目录运行：

```text
uv run harness init --name <连接器名称> --zip <URI>
```

每份补充文档追加一个 `--document <URI>`。只有用户明确确认版本时才追加
`--version <版本值>`。

读取命令输出的工作项 ID、尝试 ID、状态、摘要和工作项路径。当前报告位于：

```text
<工作项路径>/stages/01-init/attempts/<尝试ID>/report.md
```

需要查看完整状态时运行：

```text
uv run harness status --work-item <工作项ID>
```

## 结果处理

- 命令返回非零退出码时，不要只依据退出码判断是否创建了结果。如果输出包含工作项 ID、尝试 ID 和状态，继续读取该尝试的 `result.yaml` 与报告。
- `SUCCEEDED`：从状态或 `work-item.yaml` 读取确定的版本，向用户报告工作项 ID、尝试 ID、版本和报告路径，然后停止。
- `NEEDS_HUMAN`：解释 `result.yaml` 中记录的问题，只询问继续执行所缺的关键信息。版本得到确认后，使用 `--version` 创建新的 Init 尝试。
- `FAILED` 或 `UNSUPPORTED`：说明摘要、问题和证据位置，不触发后续阶段。
- 如果命令在创建工作项前失败且没有输出工作项 ID 或尝试 ID，原样说明 CLI 错误，并只询问修正输入所需的信息；不要虚构工作项或结果文件。

不要手工修改生成的 YAML，也不要把一次失败尝试覆盖为成功。

## 不变量

- 源 URI 只支持 HTTP(S)。
- 协议字段、目录名、命令名和机器状态值保持英文；报告、证据摘要、错误摘要和其他面向人工的说明使用中文。
- 源 ZIP 是临时文件，不得复制到 `work-items/`、尝试的 `outputs/` 或
  `evidence/`。
- 工作项身份由规范化连接器名称和源 ZIP SHA-256 共同确定。相同名称和内容复用工作项；相同 ZIP 使用不同名称时创建独立工作项。
- 每次执行都创建新的尝试；`result.yaml` 提交后不可变。
- Init 完成后停止，不运行 Evaluate 或任何后续阶段。
