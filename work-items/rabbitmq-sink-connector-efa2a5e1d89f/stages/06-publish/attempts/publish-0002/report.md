# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`rabbitmq-sink-connector`
- 版本：`1.8.11`
- E2E attempt：`e2e-0001`
- 项目指纹：`e4fa084d33b3065b82f7c66fe6e5b6be2c8effea1d959e5f3cc88197ab3a2e70`
- 发布 SHA-256：`8ed5399bf7e1b892f388c7bb7c6b425de5b6c10296fad31e56afb80edfab7816`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/rabbitmq-sink-connector`
- GitHub 分支：`main`
- GitHub commit：`50a11c6b07ab705360b4b970e0375e4f4e374d57`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/rabbitmq-sink-connector/rabbitmq-sink-connector_1.8.11.zip`
- `releases/rabbitmq-sink-connector/rabbitmq-sink-connector_1.8.11.zip.sha256`
- `releases/rabbitmq-sink-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
