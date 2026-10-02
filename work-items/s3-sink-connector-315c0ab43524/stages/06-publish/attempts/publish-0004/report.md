# 发布尝试（Publish）：publish-0004

## 目标
发布 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。

## 执行概要
- 状态：`NEEDS_HUMAN`
- 本地 release 已写入且完整：`true`
- GitHub 仓库：`https://github.com/allenzhu/s3-sink-connector`
- 摘要：GitHub 认证不可用。

## 问题
- `PUBLISH-GITHUB-AUTH-001`：Command failed (gh auth status --hostname github.com): github.com
  X Failed to log in to github.com account allenzhu (keyring)
  - Active account: true
  - The token in keyring is invalid.
  - To re-authenticate, run: gh auth login -h github.com
  - To forget about this account, run: gh auth logout -h github.com -u allenzhu

## 输出和证据
- `outputs/release-summary.yaml`
- `evidence/publish-verification.yaml`
- `releases/s3-sink-connector/s3-sink-connector_12.1.13.zip`
- `releases/s3-sink-connector/s3-sink-connector_12.1.13.zip.sha256`
- `releases/s3-sink-connector/release.yaml`

## 下一步建议
- 人工检查 GitHub 远端状态、认证和权限；确认不会覆盖已有状态后再重试。
