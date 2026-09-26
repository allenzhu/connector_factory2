# connector_factory2

Kafka Connect 插件改写 Harness。当前首个垂直切片已经实现基于文件的
Harness Core 和 `connector-init` 阶段。

## 前置条件

- `uv`
- 可以通过 HTTP(S) 访问源 ZIP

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
