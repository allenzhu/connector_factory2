# 流水线汇总：pinecone-sink-connector-74a25ae360d3

- 连接器：pinecone-sink-connector
- 工作项：`pinecone-sink-connector-74a25ae360d3`
- Run ID：`pinecone-publish-20261204T220318-ioh5hv20`
- 开始时间：`2026-12-04T22:03:18+08:00`
- 结束时间：`2026-12-04T14:04:43.821965+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`true`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | publish | [publish-0002](stages/06-publish/attempts/publish-0002/) | NEEDS_HUMAN | 本地 release 已写入，GitHub Pull Request 正在等待人工审批。 | [report.md](stages/06-publish/attempts/publish-0002/report.md) |

## 停止问题

- `PUBLISH-GITHUB-APPROVAL-001` (`github_pull_request_approval`)：GitHub Pull Request 需要人工审批并合并到 main。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip`
- GitHub 仓库：https://github.com/allenzhu/pinecone-sink-connector
- GitHub 分支：`publish/1.1.1-96a2f9aed821`
- GitHub commit：`2e32788762e4b9b4f4ee7fc03ca2846992e05894`
- Pull Request：https://github.com/allenzhu/pinecone-sink-connector/pull/1
- 等待审批：`true`

## 下一步

审查并合并 GitHub PR #1，随后恢复 Publish 以验证 main。
