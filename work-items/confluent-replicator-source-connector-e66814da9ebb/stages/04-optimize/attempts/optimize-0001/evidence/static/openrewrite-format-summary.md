# OpenRewrite format verification

命令：

`mvn -B org.openrewrite.maven:rewrite-maven-plugin:6.46.1:dryRunNoFork -Drewrite.configLocation=<Magic rewrite.yml> -Drewrite.activeRecipes=org.openrewrite.java.RemoveUnusedImports,org.openrewrite.java.format.AutoFormat -Drewrite.activeStyles=io.automq.magic.MagicFormatting -Drewrite.checkstyleDetectionEnabled=false -Drewrite.failOnInvalidActiveRecipes=true -Drewrite.skip=false`

退出码为 0。诊断发现 `ReplicatorSourceConnectorConfig.java` 与
`ReplicatorSourceTaskConfig.java` 的 `ConfigDef` 链会触发 OpenRewrite
`WrappingAndBracesVisitor` 的 child-not-found warning，并生成把链式调用缩进到数百列的非语义
patch。该 patch 未写回项目；当前源码保留 Magic 已生成的 4 空格格式。完整 warning、stack
trace 和 patch 位置见 `openrewrite-format.log`。源码审计见 `reference-audit.md`，确认没有
旧 `io.confluent`/`com.confluent` 包名或仅记录异常消息的日志调用。
