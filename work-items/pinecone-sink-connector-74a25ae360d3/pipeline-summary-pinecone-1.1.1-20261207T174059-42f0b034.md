# 流水线汇总：pinecone-sink-connector-74a25ae360d3

- 连接器：pinecone-sink-connector
- 工作项：`pinecone-sink-connector-74a25ae360d3`
- Run ID：`pinecone-1.1.1-20261207T174059-42f0b034`
- 开始时间：`2026-12-07T17:40:59+08:00`
- 结束时间：`2026-12-07T10:13:20.685885+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | Kafka 3.9.1 与 Confluent Connect 7.9.6 完成原始 ZIP 验证。11 个维度完成分类，13 个场景纳入行为基线，0 个场景阻塞。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | Pinecone Sink 1.1.1 的源码和必要私有工具已迁移，Maven 工程构建与分发检查通过，已迁入 13 个基线场景。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 已恢复 Azure 纯文本回落与 metadata 行为，并完成依赖收敛及七项工程检查。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | SUCCEEDED | Kafka 和 Kafka Connect 3.9.1 验证通过，改写后的 ZIP 通过全部 13 个基线场景。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip`
- GitHub 仓库：https://github.com/allenzhu/pinecone-sink-connector

## 编排备注

- 工作项使用明确指定版本 1.1.1，源 ZIP 描述版本为 1.1.1-preview。
- 当前运行在本地 Pinecone 与 Azure 夹具上重跑了全部 13 个原版和改写场景。
- 保留了开始时已有的 298 项 Git 暂存删除，产物由本次流水线写入工作区。

## 下一步

已保存 1.1.1 本地发布 ZIP。若需继续发布，明确授权对固定 GitHub 仓库 allenzhu/pinecone-sink-connector 执行所需写操作后恢复 Publish。
