# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`NEEDS_HUMAN`
- 连接器：`pinecone-sink-connector`
- 版本：`1.1.1`
- E2E attempt：`e2e-0001`
- 项目指纹：`96a2f9aed8218e6d587e94f2ce33aaa2ac44e739e4edcceca22d18b55d40d6a6`
- 发布 SHA-256：`49fcd1ab6128d493f84db7eb47c2b0f3404249f27b060462ff113042ebbf206a`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/pinecone-sink-connector`
- GitHub 分支：`publish/1.1.1-96a2f9aed821`
- GitHub commit：`2e32788762e4b9b4f4ee7fc03ca2846992e05894`
- Pull Request：`https://github.com/allenzhu/pinecone-sink-connector/pull/1`

## 验收结果
本地 release 与 E2E 产物一致；GitHub PR 已创建或复用，等待人工审批。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip`
- `releases/pinecone-sink-connector/pinecone-sink-connector_1.1.1.zip.sha256`
- `releases/pinecone-sink-connector/release.yaml`

## 下一步建议
人工审查并合并 Pull Request，然后重新运行 Publish。
