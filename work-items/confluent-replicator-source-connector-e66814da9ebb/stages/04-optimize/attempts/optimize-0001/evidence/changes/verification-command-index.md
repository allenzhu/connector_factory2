# 验证命令索引

- `clean_build`: `mvn -B clean verify -DskipTests -DskipITs`，见 `evidence/build/maven-clean-verify.log`。
- `dependency_convergence`: `mvn -B org.apache.maven.plugins:maven-enforcer-plugin:3.5.0:enforce -Drules=dependencyConvergence -DskipTests`，见 `evidence/build/dependency-convergence.log`。
- `formatting`: OpenRewrite 6.46.1 `dryRunNoFork`，见 `evidence/static/openrewrite-format.log` 和 `evidence/static/openrewrite-format-summary.md`。
- `unit_tests`: `mvn -B -pl e2e-tests -am test`，见 `evidence/tests/unit-tests.log`。
- `static_analysis`: SpotBugs 4.9.8.3 Max/High，见 `evidence/static/spotbugs-high.log` 和 `evidence/static/reference-audit.md`。
- `dynamic_loading`: Java 17 JShell ZIP-only classpath，见 `evidence/compatibility/dynamic-loading.log`。
- `distribution`: `unzip -t`、条目审计、SHA-256，见 `evidence/distribution/`。
