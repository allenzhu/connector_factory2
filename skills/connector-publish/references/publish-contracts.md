# Publish 输出契约

`connector-publish` 是确定性阶段。`run_publish.py` 创建 attempt、验证最近一次成功 E2E、
写入 release，并通过 Harness Core 提交结果。所有 YAML 均包含 `schema_version: 1`。

## 输入门禁

Publish task 固定引用：

- 当前工作项的规范化连接器名称、版本和源 ZIP SHA-256；
- 最近一次成功 E2E 的 `task.yaml` 与 `result.yaml`；
- 该 E2E 的 `outputs/tested-artifact.zip`、checksum 和项目指纹；
- E2E 实际测试的 `project_root` 与 Evaluate attempt；
- 当前连接器的标准 release 目录。

成功发布前必须同时满足：

- E2E result 状态为 `SUCCEEDED`；
- 当前 `project/` 指纹等于 E2E result、E2E 指纹文件和 Publish task 中的固定值；
- `tested-artifact.zip` 是可读取且完整的 ZIP；
- ZIP 当前 SHA-256 同时匹配 E2E checksum 和 E2E `result.yaml` 的 output 引用；
- 连接器版本可以安全地作为单个文件名组件使用。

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

`release-summary.yaml` 记录状态、关键 attempt、源 ZIP SHA-256、项目指纹、E2E 测试产物
及 release 路径。`publish-verification.yaml` 记录发布前后的产物 SHA-256、ZIP 校验结果、
是否重新构建以及是否替换已有 release。

Publish 结果为非成功状态时不会创建新的 release 文件；attempt 仍保留结构化 issue、报告
和验证证据。项目指纹变化使用 `PUBLISH-PROJECT-001`，E2E 产物损坏或指纹不一致使用
`PUBLISH-ARTIFACT-001`。

## Release 结构

```text
releases/<normalized_name>/
├── <normalized_name>_<version>.zip
├── <normalized_name>_<version>.zip.sha256
└── release.yaml
```

同名同版本 release 已存在时，脚本使用原子文件替换写入最新成功 E2E 对应的内容；不要求
先修改版本，也不保留旧 release 副本。历史 Publish attempt 仍保留各次发布摘要和证据。

`release.yaml` 格式：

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
发布 ZIP 的 64 位小写 SHA-256 和结尾换行。

## 命令结果

`run_publish.py` 将机器可读 JSON 写到标准输出：

- `SUCCEEDED`：退出码 `0`，包含发布路径和 SHA-256；
- `NEEDS_HUMAN`：退出码 `2`，例如工作项缺少可用版本；
- `FAILED` 或 `UNSUPPORTED`：退出码 `1`；
- 无法创建 attempt 的前置条件或工作项错误：输出 `ERROR` 并使用退出码 `1`。
