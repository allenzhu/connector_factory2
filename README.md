# connector_factory2

Kafka Connect 插件改写 Harness。当前已实现基于文件的 Harness Core、
`connector-init` 垂直切片，以及用于静态分析、原插件动态执行和行为基线生成的
`connector-evaluate` Skill 与提交门禁。

## 前置条件

- `uv`
- 可以通过 HTTP(S) 访问源 ZIP

执行 Evaluate 还需要：

- JDK 17 和 Maven
- 可用的 Docker daemon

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
