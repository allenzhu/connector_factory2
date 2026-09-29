# 源码格式验证说明

最终组合 OpenRewrite dry-run 使用 `RemoveUnusedImports`、`AutoFormat` 和 `MagicFormatting`，退出码为 0 且未生成 patch，但 OpenRewrite 6.46.1 的 `WrappingAndBracesVisitor` 在三个包含 classic `for` loop 的文件上产生已定位 warning：

- `RetryUtils.java`
- `AzureBlobStorageSinkConnector.java`
- `AzureBlobStorageSinkE2ETest.java`

完整异常位于 `evidence/static/openrewrite-source-errors.csv`。为排除未覆盖的格式差异，验证期间把三个 loop 临时改写为等价形式，执行完整 `AutoFormat` dry-run；该次无 warning、无 patch。随后恢复原始 classic loop，并在最终源码上分别执行 `TabsAndIndents` 与 `RemoveUnusedImports` dry-run，两者均退出 0、无 patch。最终组合 dry-run 也退出 0、无 patch。

临时 loop 改写不属于最终项目变化；只读差异复核确认最终源码保留全部 classic `for` loop，且没有临时 `while`/`do` 或索引初始化残留。综合完整覆盖验证、最终局部 recipe 验证和无 patch 结果，格式检查判定为 `PASSED`，同时保留上游工具异常作为审计限制。
