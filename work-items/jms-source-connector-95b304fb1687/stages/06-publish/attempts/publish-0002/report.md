# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`jms-source-connector`
- 版本：`13.0.12`
- E2E attempt：`e2e-0001`
- 项目指纹：`4c55bb7eff3230611bbcd30038ed4e3bd831c440eb7dedb0a87b7ebb372655b6`
- 发布 SHA-256：`2780b634028495839c9c282fe03f9af3c9b4d5ed4b23b534d2c3de9140838a5f`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/jms-source-connector`
- GitHub 分支：`main`
- GitHub commit：`a2c458d72e654e2699b5ee565c3e92b3d17aac4e`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/jms-source-connector/jms-source-connector_13.0.12.zip`
- `releases/jms-source-connector/jms-source-connector_13.0.12.zip.sha256`
- `releases/jms-source-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
