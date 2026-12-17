# 发布尝试（Publish）：publish-0001

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`amazon-redshift-sink-connector`
- 版本：`1.2.12`
- E2E attempt：`e2e-0001`
- 项目指纹：`017bda1b7e9c8e24b66adf11ed3a5e22c5e1a789980fb0947962acd0e10012cb`
- 发布 SHA-256：`d695862261ba3b9859bc79e3c12abe30d373f1ec4da34d1ada44a01296e93111`
- 覆盖已有 release：`false`
- GitHub 仓库：`https://github.com/allenzhu/amazon-redshift-sink-connector`
- GitHub 分支：`main`
- GitHub commit：`53330dbfee11ad10710414861e8af4919beb057a`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/amazon-redshift-sink-connector/amazon-redshift-sink-connector_1.2.12.zip`
- `releases/amazon-redshift-sink-connector/amazon-redshift-sink-connector_1.2.12.zip.sha256`
- `releases/amazon-redshift-sink-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
