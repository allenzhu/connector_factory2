# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`NEEDS_HUMAN`
- 连接器：`azure-blob-storage-sink-connector`
- 版本：`2.2.10`
- E2E attempt：`e2e-0003`
- 项目指纹：`ab94fe4fa094dca4b8c543cac4b0b6e8073b2454a7e9f2da13991485df942a84`
- 发布 SHA-256：`48726ceb331677f41b57d070eeca446680efc1b70948dee3eeb39bc475c9f511`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/azure-blob-storage-sink-connector`
- GitHub 分支：`publish/2.2.10-ab94fe4fa094`
- GitHub commit：`ef4d0ad185a5fa5591deb1d5cfe3e360e3d7d125`
- Pull Request：`https://github.com/allenzhu/azure-blob-storage-sink-connector/pull/1`

## 验收结果
本地 release 与 E2E 产物一致；GitHub PR 已创建或复用，等待人工审批。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/azure-blob-storage-sink-connector/azure-blob-storage-sink-connector_2.2.10.zip`
- `releases/azure-blob-storage-sink-connector/azure-blob-storage-sink-connector_2.2.10.zip.sha256`
- `releases/azure-blob-storage-sink-connector/release.yaml`

## 下一步建议
人工审查并合并 Pull Request，然后重新运行 Publish。
