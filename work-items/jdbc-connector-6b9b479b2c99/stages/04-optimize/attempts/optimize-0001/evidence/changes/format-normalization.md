# 格式归一化证据

本次 initial Optimize 只处理 Magic 产物中残留的源码格式问题，不改变业务逻辑、入口类、配置或测试断言。

## 观测

- 原始自定义 `MagicFormatting` dry-run 在 `ExpressionBuilder.java`、`RecordDestination.java` 等文件触发 OpenRewrite 6.46.1 的 `SourcePositionService` child-not-found 异常，完整日志见 `evidence/static/openrewrite-format-dry-run.log`、`evidence/static/openrewrite-format-module.log` 和 `evidence/static/openrewrite-format-excluded.log`。
- 同版本默认 `org.openrewrite.java.format.AutoFormat` 成功处理源码；应用后再次 dry-run 报告 `Applying recipes would make no changes`，见 `evidence/static/openrewrite-format-apply.log` 和 `evidence/static/openrewrite-format-final.log`。
- 变更仅涉及 Java 源文件的缩进、Javadoc 和换行。ServiceLoader 资源、POM、distribution 描述和 E2E 测试没有变化。

## 验证

- `mvn -B clean verify -Dconnector.plugin.zip=<absolute ZIP> -Dconnector.runtime.profile=rewritten -DskipITs` exit code 0。
- SpotBugs 4.9.8.3（Max effort、High threshold）报告 0 个 bug。
- ServiceLoader 动态加载到 sink、source 和 11 个 dialect provider。

