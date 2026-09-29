# 源码格式验证

使用 Magic 生成阶段保存的 `rewrite.yml` 执行：

```text
mvn -B org.openrewrite.maven:rewrite-maven-plugin:6.46.1:dryRunNoFork
-Drewrite.configLocation=stages/03-magic/attempts/magic-0001/evidence/build/rewrite.yml
-Drewrite.activeRecipes=org.openrewrite.java.RemoveUnusedImports,org.openrewrite.java.format.AutoFormat
-Drewrite.activeStyles=io.automq.magic.MagicFormatting
-Drewrite.checkstyleDetectionEnabled=false
-Drewrite.failOnInvalidActiveRecipes=true
-Drewrite.skip=false
```

退出码为 0，日志明确记录 `Applying recipes would make no changes. No patch file generated.`。
OpenRewrite 6.46.1 对三个包含 classic `for` loop 的文件报告已知的内部 warning；没有生成
patch，也没有因此修改源码。完整日志和退出码见
`evidence/static/openrewrite-format-dry-run.log` 与其同名 `.exit-code` 文件。
