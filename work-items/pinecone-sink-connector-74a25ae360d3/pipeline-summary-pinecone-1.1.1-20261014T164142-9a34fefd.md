# 流水线汇总：pinecone-sink-connector-74a25ae360d3

- 连接器：pinecone-sink-connector
- 工作项：`pinecone-sink-connector-74a25ae360d3`
- Run ID：`pinecone-1.1.1-20261014T164142-9a34fefd`
- 开始时间：`2026-10-14T16:41:42.524553+08:00`
- 结束时间：`2026-10-14T10:07:19.190900+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | 原始 1.1.1 插件在固定 Confluent original runtime 成功发现并启动，14个通过场景覆盖11个维度；1个原包metadata数组保留失败候选及2个不适用场景完成分类，无阻塞。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | 已完成主插件及实际使用的私有工具源码恢复、io.automq包迁移、14个基线场景迁移、OpenRewrite归一化和干净Maven构建。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 已收敛依赖与静态问题，15 个单元测试及全部七项工程检查通过，14 个行为基线保持完整。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | SUCCEEDED | Apache Kafka/Connect 3.9.1 rewritten runtime 下，实际同一 ZIP 的 14 个行为基线场景全部通过；项目指纹未变化，资源已清理。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip`
- GitHub 仓库：https://github.com/allenzhu/pinecone-sink-connector

## 下一步

明确授权向 allenzhu/pinecone-sink-connector（private）创建仓库、推送工程或创建 PR 后，从 Publish 恢复；不自动批准或合并 PR。
