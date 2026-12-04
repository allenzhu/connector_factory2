# 流水线汇总：http-source-connector-107c36121cec

- 连接器：http-source-connector
- 工作项：`http-source-connector-107c36121cec`
- Run ID：`http-source-publish-20261006T082731-resume`
- 开始时间：`2026-10-06T08:27:31+08:00`
- 结束时间：`2026-10-06T00:30:39.646401+00:00`
- 目标阶段：`publish`
- 停止原因：`TARGET_REACHED`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`true`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | publish | [publish-0002](stages/06-publish/attempts/publish-0002/) | SUCCEEDED | 已发布 E2E 验证的插件 ZIP，并将 Maven 工程发布到 GitHub main。 | [report.md](stages/06-publish/attempts/publish-0002/report.md) |

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/http-source-connector/http-source-connector_1.0.5.zip`
- GitHub 仓库：https://github.com/allenzhu/http-source-connector
- GitHub 分支：`main`
- GitHub commit：`2236565952a9aed6e9224d884e952bfd6c09540b`
- 等待审批：`false`

## 编排备注

- 本次运行恢复先前授权暂停的 Publish；历史 publish-0001 保留，本次仅新增 publish-0002。GitHub main 已验证承载当前 E2E 指纹。

## 下一步

发布已完成；使用 GitHub main commit 2236565952a9aed6e9224d884e952bfd6c09540b。未创建或等待 PR，无需后续流水线阶段。
