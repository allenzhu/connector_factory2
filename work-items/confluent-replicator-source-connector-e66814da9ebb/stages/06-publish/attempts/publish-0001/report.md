# 发布尝试（Publish）：publish-0001

## 目标
发布 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`NEEDS_HUMAN`
- 本地 release 已写入且完整：`true`
- GitHub 仓库：`https://github.com/allenzhu/confluent-replicator-source-connector`
- 摘要：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 问题
- `PUBLISH-GITHUB-AUTHORIZATION-001`：github_write_authorized=false

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/confluent-replicator-source-connector/confluent-replicator-source-connector_8.3.2.zip`
- `releases/confluent-replicator-source-connector/confluent-replicator-source-connector_8.3.2.zip.sha256`
- `releases/confluent-replicator-source-connector/release.yaml`

## 下一步建议
- 确认要把该工作项发布到固定 GitHub 仓库后，使用 --confirm-github-write 重新运行 Publish。
