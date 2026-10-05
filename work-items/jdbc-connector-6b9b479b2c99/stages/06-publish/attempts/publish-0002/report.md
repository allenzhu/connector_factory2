# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`jdbc-connector`
- 版本：`10.9.9`
- E2E attempt：`e2e-0003`
- 项目指纹：`f1583baafec75dce045b2295b52032a76bea3a41c2facc8e9f6d7df7ccb4ec9c`
- 发布 SHA-256：`572f70f93165fbec967be7235619c0d3592cb0c213dff00da0d4c2b7bd13db09`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/jdbc-connector`
- GitHub 分支：`main`
- GitHub commit：`b7c080898093fefda2034666d3b2321941ce2c76`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/jdbc-connector/jdbc-connector_10.9.9.zip`
- `releases/jdbc-connector/jdbc-connector_10.9.9.zip.sha256`
- `releases/jdbc-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
