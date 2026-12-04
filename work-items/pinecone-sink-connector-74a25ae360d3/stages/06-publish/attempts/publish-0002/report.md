# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`pinecone-sink-connector`
- 版本：`1.1.1`
- E2E attempt：`e2e-0001`
- 项目指纹：`f20b702048f15be18201cb14f966c87c9534a6882b160c4e6955fa2f0c9fc399`
- 发布 SHA-256：`4bed0cd93ee200e89064b8e74d34bb09cdcfa4c6a0a15b2dfbb4ac6265d9328f`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/pinecone-sink-connector`
- GitHub 分支：`main`
- GitHub commit：`6686bf44ba7cdf934a6a2680a5f3fd4b923a5012`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip`
- `releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip.sha256`
- `releases/pinecone-sink-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
