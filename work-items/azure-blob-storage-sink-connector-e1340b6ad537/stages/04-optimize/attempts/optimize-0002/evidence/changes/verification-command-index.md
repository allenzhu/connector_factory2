# 验证命令索引

| 检查 | 方法 | 退出码 | 证据 |
| --- | --- | ---: | --- |
| clean_build | `mvn -B clean verify -DskipTests` | 0 | `evidence/build/maven-clean-verify.log` |
| dependency_convergence | Maven Enforcer 3.5.0 `dependencyConvergence`，五模块 reactor | 0 | `evidence/build/dependency-convergence.log` |
| formatting | OpenRewrite 6.46.1 MagicFormatting dry-run | 0 | `evidence/static/openrewrite-format-dry-run.log`, `evidence/changes/formatting-review.md` |
| unit_tests | `mvn -B -pl azure-storage-common,kafka-connect-azure-blob-storage -am test` | 0 | `evidence/tests/unit-tests.log` |
| static_analysis | SpotBugs 4.9.8.3，Max effort、High threshold | 0 | `evidence/static/spotbugs.log` |
| dynamic_loading | JShell 17，ZIP-only plugin classpath 与 Kafka Connect worker 依赖 | 0 | `evidence/compatibility/dynamic-loading-jshell.log` |
| distribution | `unzip -t`、SHA-256、条目安全性、必需类和 quickstart 检查 | 0 | `evidence/distribution/distribution-validation.log` |
| jvm_option_propagation | 比较 rewritten fixture 与 Evaluate fixture 的两个 JVM module opens 参数 | 0 | `evidence/compatibility/jvm-option-propagation.log` |
| cleanup | `mvn -B clean` 与 target/JAR/class/ZIP/symlink 扫描 | 0 | `evidence/build/maven-cleanup.log`, `evidence/build/residual-scan.log` |
