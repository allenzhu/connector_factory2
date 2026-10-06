# OpenRewrite format verification

执行 OpenRewrite 6.46.1 `dryRunNoFork`，启用 Magic `rewrite.yml` 中的
`io.automq.magic.MagicFormatting`、`RemoveUnusedImports` 和 `AutoFormat`，退出码为 0。

最终 dry-run 对本次新增的 Connector、Task 和回归测试均未提出修改。它仍对
`ReplicatorSourceConnectorConfig.java` 与 `ReplicatorSourceTaskConfig.java` 的既有
`ConfigDef` 链触发 `WrappingAndBracesVisitor` child-not-found warning，并产生数百列缩进的
非语义 patch；该已知错误 patch 未写回。完整异常堆栈记录在
`evidence/static/openrewrite-format.log`，实际 patch 保存在 `evidence/static/openrewrite.patch`。
源码保持 Magic 已生成的四空格可读格式。
