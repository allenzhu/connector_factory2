# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`confluent-replicator-source-connector`
- 版本：`8.3.2`
- E2E attempt：`e2e-0002`
- 项目指纹：`8d17499cda130041669a12080a71996d92d54c3df3f1bff545cad0cd14593f59`
- 发布 SHA-256：`92a344fef30b968957248484c8d67da7a1f29a15bae44762d4ea017cf31a1efb`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/confluent-replicator-source-connector`
- GitHub 分支：`main`
- GitHub commit：`39e109b77157e6d9d82589be3f0874f40f92be43`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/confluent-replicator-source-connector/confluent-replicator-source-connector_8.3.2.zip`
- `releases/confluent-replicator-source-connector/confluent-replicator-source-connector_8.3.2.zip.sha256`
- `releases/confluent-replicator-source-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
