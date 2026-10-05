# 最终验证命令索引

| 检查 | 最终命令 | 退出码 | 证据 |
| --- | --- | ---: | --- |
| clean_build | `mvn -B clean package -DskipTests` | 0 | `evidence/build/maven-clean-package.log` |
| dependency_convergence | `mvn -B maven-enforcer-plugin:3.5.0:enforce -Drules=dependencyConvergence -DskipTests` | 0 | `evidence/static/dependency-convergence.log` |
| formatting | OpenRewrite 6.46.1 final dry-run + `formatting-core-check.sh` | 0 | `evidence/static/openrewrite-post-refactor-dry-run.log`, `evidence/static/formatting-core-check.log` |
| unit_tests | `mvn -B -pl <five production modules> -am test -DskipITs` | 0 | `evidence/tests/unit-tests.log` |
| static_analysis | SpotBugs 4.8.6.6 `check`, Max effort, High threshold | 0 | `evidence/static/spotbugs.log` |
| dynamic_loading | `javac` + `java DynamicLoadingCheck` against final ZIP and Kafka Connect 3.9.1 host jars | 0 | `evidence/compatibility/dynamic-loading.log` |
| distribution | `unzip -t`, entry listing, SHA-256 | 0 | `evidence/distribution/zip-integrity.log`, `sha256.txt` |

完整 E2E 未在 Optimize 阶段执行。最终验证 ZIP 收集证据后已由 `mvn clean` 删除。
