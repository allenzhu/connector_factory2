# Harness Core

`harness-core` 是各阶段 Skill 共用的、基于文件的 Python 实现，负责工作项
持久化、YAML 契约、attempt 创建、前置条件检查、结果校验和流水线登记。

该包通过仓库级 `harness` 命令提供入口。当前实现的第一个阶段是
`harness init`（初始化），只接受 HTTP(S) ZIP URI。

本地运行：

```text
uv run harness init --name <连接器名称> --zip <http(s)-URI>
```

源 ZIP 会下载到宿主机临时目录，绝不会写入 `work-items/`。
