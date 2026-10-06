# 发布尝试（Publish）：publish-0002

## 目标
发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`SUCCEEDED`
- 连接器：`http-sink-connector`
- 版本：`1.7.14`
- E2E attempt：`e2e-0001`
- 项目指纹：`3c8e6e0f79963653468acc02000de45ae2c81383a2f92715da3536e87e3db62c`
- 发布 SHA-256：`89b255e2a235e551af30d3946c3797612e214b41831220c927e31add6c241f22`
- 覆盖已有 release：`true`
- GitHub 仓库：`https://github.com/allenzhu/http-sink-connector`
- GitHub 分支：`main`
- GitHub commit：`41d49e7b910067e8a02f1c9b05ab9e837e5026de`
- Pull Request：`无`

## 验收结果
本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/http-sink-connector/http-sink-connector_1.7.14.zip`
- `releases/http-sink-connector/http-sink-connector_1.7.14.zip.sha256`
- `releases/http-sink-connector/release.yaml`

## 下一步建议
使用 release.yaml、checksum 和 GitHub main 分发该插件工程。
