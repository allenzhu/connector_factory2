# 流水线汇总：pinecone-sink-connector-74a25ae360d3

- 连接器：pinecone-sink-connector
- 工作项：`pinecone-sink-connector-74a25ae360d3`
- Run ID：`pinecone-1.1.1-20261204T212813-8cm90d2d`
- 开始时间：`2026-12-04T21:28:13+08:00`
- 结束时间：`2026-12-04T13:58:10.256972+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | 由 Confluent Connect 7.9.6 运行原始 ZIP，11 个维度完成分类，13 个场景纳入行为基线、0 个原版未通过、0 个阻塞。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | Pinecone Sink 1.1.1 的 Maven 工程已恢复并通过干净构建，13 个 Evaluate 基线场景已迁入。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 恢复两处与原版一致的向量转换行为，收敛传递依赖，七项工程检查通过。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | SUCCEEDED | Apache Kafka 和 Kafka Connect 3.9.1 上的 13 个行为基线场景全部通过。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip`
- GitHub 仓库：https://github.com/allenzhu/pinecone-sink-connector

## 下一步

如需 GitHub 发布，请明确授权写入固定仓库 allenzhu/pinecone-sink-connector，随后从 Publish 恢复。
