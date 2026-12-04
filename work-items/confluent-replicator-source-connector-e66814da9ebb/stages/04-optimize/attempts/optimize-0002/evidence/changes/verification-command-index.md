# Verification command index

- `clean_build`: `mvn -B clean verify -DskipTests -DskipITs`，见 `evidence/build/maven-clean-verify.log`。
- `dependency_convergence`: Maven Enforcer 3.5.0 `dependencyConvergence`，见 `evidence/build/dependency-convergence.log`。
- `formatting`: OpenRewrite 6.46.1 `dryRunNoFork` 与源码审计，见 `evidence/static/`。
- `unit_tests`: `mvn -B -pl e2e-tests -am test`，见 `evidence/tests/unit-tests.log`。
- `static_analysis`: SpotBugs 4.9.8.3 Max/High，见 `evidence/static/spotbugs-high.log`。
- `dynamic_loading`: Java 17 JShell ZIP-only plugin classpath，见 `evidence/compatibility/`。
- `distribution`: `unzip -t`、路径/符号链接/必需条目审计和 SHA-256，见 `evidence/distribution/`。
