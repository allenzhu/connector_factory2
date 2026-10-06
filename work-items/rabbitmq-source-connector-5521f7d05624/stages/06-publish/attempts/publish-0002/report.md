# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`rabbitmq-source-connector`
- 版本：`1.8.11`
- E2E attempt：`e2e-0001`
- 项目指纹：`e470191b7013dd6aa46bbf39a4066b25f3b4acbe5cd39a6dac9b2f5ece5f505a`
- 发布 SHA-256：`c5222fefdbc7849df59de3022f714d4c1b28ef52314d46e8e07a1576354dc6e2`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/rabbitmq-source-connector`
- GitHub 分支：`main`
- GitHub commit：`0563e206b0817a07a64f0ef64f059b2c9f382efc`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/rabbitmq-source-connector/rabbitmq-source-connector_1.8.11.zip`
- `releases/rabbitmq-source-connector/rabbitmq-source-connector_1.8.11.zip.sha256`
- `releases/rabbitmq-source-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
