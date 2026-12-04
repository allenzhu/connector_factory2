# 最终验证命令与退出码

本索引把最终成功日志与实际验证方法对应起来。所有列出的最终检查退出码均为 0。

| 检查 | 方法 | 退出码 | 最终日志 |
| --- | --- | ---: | --- |
| 单元测试 | `mvn -B -pl azure-storage-common,kafka-connect-azure-blob-storage -am test` | 0 | `evidence/tests/unit-tests-final.log` |
| SpotBugs | 对两个生产模块执行 `spotbugs-maven-plugin:4.9.8.3:check`，effort=Max、threshold=High | 0 | `evidence/static/spotbugs-final.log` |
| 依赖收敛 | 五模块执行 Maven Enforcer `dependencyConvergence` | 0 | `evidence/build/dependency-convergence-final.log` |
| 干净构建 | `mvn -B clean verify -DskipTests`；编译全部模块但不执行 E2E | 0 | `evidence/build/maven-clean-verify-final.log` |
| 格式 | OpenRewrite 6.46.1 `dryRunNoFork`，Magic recipes/styles 与交叉验证见格式审查 | 0 | `evidence/static/openrewrite-format-dry-run-final.log` |
| 动态加载 | JShell 17 仅使用解压 ZIP 类路径及 Kafka Connect 3.9.1 worker 依赖进行反射验证 | 0 | `evidence/compatibility/dynamic-loading-jshell.log` |
| Distribution | `unzip -t`、SHA-256、结构/路径/重复项/符号链接检查、类与配置入口扫描 | 0 | `evidence/distribution/distribution-validation.log` |
| 清理 | `mvn -B clean`，随后只读扫描 target/JAR/class/ZIP/symlink | 0 | `evidence/build/maven-cleanup.log` |

早期探索日志 `evidence/tests/maven-unit-tests.log` 因范围过宽进入 E2E 模块，并因缺少 `connector.runtime.profile` 立即失败；没有启动外部环境。该日志不作为任何 PASSED 检查的证据，最终单元测试只引用限定生产模块范围的日志。
