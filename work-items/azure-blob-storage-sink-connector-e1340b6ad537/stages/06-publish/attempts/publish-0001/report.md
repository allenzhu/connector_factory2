# 发布尝试（Publish）：publish-0001

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`azure-blob-storage-sink-connector`
- 版本：`2.2.10`
- E2E attempt：`e2e-0003`
- 项目指纹：`ab94fe4fa094dca4b8c543cac4b0b6e8073b2454a7e9f2da13991485df942a84`
- 发布 SHA-256：`48726ceb331677f41b57d070eeca446680efc1b70948dee3eeb39bc475c9f511`
- 覆盖已有 release：`false`
- GitHub 仓库：`https://github.com/allenzhu/azure-blob-storage-sink-connector`
- GitHub 分支：`main`
- GitHub commit：`78c1abc1ee45eca7c96a3f0a5ffcb6358608ef53`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/azure-blob-storage-sink-connector/azure-blob-storage-sink-connector_2.2.10.zip`
- `releases/azure-blob-storage-sink-connector/azure-blob-storage-sink-connector_2.2.10.zip.sha256`
- `releases/azure-blob-storage-sink-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
