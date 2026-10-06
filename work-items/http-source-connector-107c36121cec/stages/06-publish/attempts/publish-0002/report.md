# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`http-source-connector`
- 版本：`1.0.5`
- E2E attempt：`e2e-0001`
- 项目指纹：`e71d24bfb792e97f368ad7544b398bc35eae592ea6d55772c1b085ff49f866c6`
- 发布 SHA-256：`98a0745002807de2d7faedd6d7def9b95481c9320960bd7efc087b831da2123c`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/http-source-connector`
- GitHub 分支：`main`
- GitHub commit：`2236565952a9aed6e9224d884e952bfd6c09540b`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/http-source-connector/http-source-connector_1.0.5.zip`
- `releases/http-source-connector/http-source-connector_1.0.5.zip.sha256`
- `releases/http-source-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
