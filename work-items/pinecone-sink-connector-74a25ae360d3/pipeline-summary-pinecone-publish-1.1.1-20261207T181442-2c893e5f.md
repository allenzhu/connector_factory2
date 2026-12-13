# 流水线汇总：pinecone-sink-connector-74a25ae360d3

- 连接器：pinecone-sink-connector
- 工作项：`pinecone-sink-connector-74a25ae360d3`
- Run ID：`pinecone-publish-1.1.1-20261207T181442-2c893e5f`
- 开始时间：`2026-12-07T18:14:42+08:00`
- 结束时间：`2026-12-07T10:16:14.808599+00:00`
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
- GitHub 分支：`publish/1.1.1-efad76d4dd04`
- GitHub commit：`7afcefa66671740a86f262c3dde6b4802a470924`
- Pull Request：https://github.com/allenzhu/pinecone-sink-connector/pull/2
- 等待审批：`true`

## 编排备注

- 复用已验证的 E2E e2e-0001。本次实测 ZIP 与本地发布 ZIP 逐字节一致。
- 已通过 GitHub API 复核 PR #2 为 OPEN，目标分支为 main，提交为 7afcefa66671740a86f262c3dde6b4802a470924。

## 下一步

审查并合并 GitHub PR #2 至 main，然后恢复 Publish，核验 main 的项目指纹。
