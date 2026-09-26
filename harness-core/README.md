# Harness Core

`harness-core` 是各阶段 Skill 共用的、基于文件的 Python 实现，负责工作项
持久化、YAML 契约、attempt 创建、前置条件检查、结果校验和流水线登记。

它还提供稳定的项目路径和 `fingerprint_project()`，用于 Magic/Optimize/E2E 对当前源码工程做
可复现内容指纹；指纹排除 Maven `target/`、IDE/缓存和临时日志，并拒绝符号链接。
Optimize 使用同一算法记录修改前后状态，并由阶段契约从两份文件清单推导真实 change-set。
Core 还提供稳定的 connector release 路径和原子文件复制能力，供 Publish 在校验 E2E
产物后替换 ZIP、checksum 和发布元数据。

该包通过仓库级 `harness` 命令提供入口。`harness init`（初始化）只接受 HTTP(S)
ZIP URI。后续阶段可通过 `HarnessCore.acquire_source()` 按工作项中的源引用重新获取
ZIP；Core 会验证内容必须与工作项 SHA-256 一致，并只返回宿主机临时文件。

本地运行：

```text
uv run harness init --name <连接器名称> --zip <http(s)-URI>
```

源 ZIP 会下载到宿主机临时目录，绝不会写入 `work-items/`。
