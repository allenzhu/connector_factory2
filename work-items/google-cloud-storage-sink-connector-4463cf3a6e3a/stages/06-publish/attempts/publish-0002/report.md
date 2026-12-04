# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`google-cloud-storage-sink-connector`
- 版本：`11.0.20`
- E2E attempt：`e2e-0001`
- 项目指纹：`7f7886053df9216f46a66d14c7e0e928b3617ae45aa06c5cf12ef83481b92d92`
- 发布 SHA-256：`2b8b14809cf59f299d1109b6edf5445e64706ed0799fb5bc4dbe7fdcbba272c8`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/google-cloud-storage-sink-connector`
- GitHub 分支：`main`
- GitHub commit：`7bf34c78e7d77c42a4ed8ee2c71989a3df09714d`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/google-cloud-storage-sink-connector/google-cloud-storage-sink-connector_11.0.20.zip`
- `releases/google-cloud-storage-sink-connector/google-cloud-storage-sink-connector_11.0.20.zip.sha256`
- `releases/google-cloud-storage-sink-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
