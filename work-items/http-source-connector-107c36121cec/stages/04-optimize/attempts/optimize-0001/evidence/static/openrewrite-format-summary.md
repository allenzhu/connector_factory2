# 格式检查说明

Magic attempt 已记录 OpenRewrite 6.46.1 的 `RemoveUnusedImports` 和 `AutoFormat` 执行，
并通过其 Java source audit。Optimize 在临时副本以完全相同的配置执行 dry-run，退出码为
`0`，但 OpenRewrite `WrappingAndBracesVisitor` 对若干反编译生成的 `for` 控制结构报告
`SourcePositionService` child-not-found warning，同时生成格式 patch。该诊断没有写回工作项
的 `project/`，以避免把不稳定且非语义的全量格式漂移混入本次依赖修复。

当前项目仍满足 Magic audit 的确定性门槛（无旧包名、无制表符、行宽不超过 120），且干净
编译成功。原始诊断日志见 `openrewrite-format.log`，Magic 阶段的成功审计见其
`evidence/build/java-source-audit.txt`。

