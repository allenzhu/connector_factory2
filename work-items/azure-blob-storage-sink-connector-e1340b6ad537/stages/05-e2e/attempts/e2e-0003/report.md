# Azure Blob Storage Sink Connector E2E 报告

## 结论

- 状态：`SUCCEEDED`
- 场景：11 个 Evaluate `BASELINE_PASSED` 场景全部通过（11 PASSED / 0 FAILED / 0 BLOCKED / 0 NOT_RUN）。
- 构建：`mvn -B clean package -DskipTests` 成功，distribution ZIP 完整性校验通过。
- 插件：Apache Kafka Connect 3.9.1 的 rewritten 运行时成功发现插件，Connector 和至少一个 Task 均为 RUNNING。
- 修复验证：Optimize-0002 恢复的 `java.util` 与 `java.lang` JVM module opens 生效，未再出现历史 `InaccessibleObjectException`。

## 测试范围

本次 attempt 使用 Magic 迁移的 `e2e-tests` 模块，在 Apache Kafka 与 Kafka Connect 3.9.1 的
`rewritten` profile 下执行 Evaluate 行为基线中的全部 11 个场景。测试命令通过
`connector.plugin.zip` 固定指向本 attempt 保存的同一个 distribution ZIP；Testcontainers
启动 Apache Kafka、Kafka Connect 和 Azurite，并在每个场景结束后删除 Connector。

## 场景结果

基本写入、任务分配、offset 恢复、分区内顺序、错误 DLQ、批量阈值、schema 演进、可观测性、
Azurite 故障恢复、Connect worker 重启恢复及 Kafka 故障恢复均符合基线期望。Surefire 原始结果为：
`Tests run: 11, Failures: 0, Errors: 0, Skipped: 0`。

## 产物与证据

- 测试 ZIP：`outputs/tested-artifact.zip`
- SHA-256：`48726ceb331677f41b57d070eeca446680efc1b70948dee3eeb39bc475c9f511`
- ZIP 内容：173 个条目，`unzip -t` 完整性检查通过。
- 项目指纹：`ab94fe4fa094dca4b8c543cac4b0b6e8073b2454a7e9f2da13991485df942a84`
- 运行时日志、插件发现、Connector/Task 状态、每个场景的输入输出和故障时间线均保存在 `evidence/runtime/`。
- 构建命令、依赖树、ZIP 清单和完整性结果保存在 `evidence/build/`；Surefire 原始报告保存在 `evidence/runtime/surefire-reports/`。

本 attempt 未生成可修复 issue；凭据和认证头已在证据中脱敏。测试完成后 Kafka、Connect、Azurite、网络、
临时插件解压目录及 Maven `target/` 均已清理，清理后项目指纹与测试前一致。
