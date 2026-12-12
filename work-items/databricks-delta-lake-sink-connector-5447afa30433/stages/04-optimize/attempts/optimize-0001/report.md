# Databricks Delta Lake Sink Connector 1.1.0 工程检查

`optimize-0001` 以 `initial` 模式验证 `magic-0001` 生成的工程，状态为 `SUCCEEDED`。项目指纹为 `8b47838fd168b407be8af8bef8adffee6b89aadc4a7faf8dec467a1d759d0263`。

## 依赖调整

根 POM 固定原版 ZIP 所用的 JAXB API 2.3.0。调整前的间接 JAXB API 2.2.2 引入了旧 Activation 1.1，和现有 Jakarta Activation API 有 27 个同名异字节类。最终 ZIP 保留 Jakarta Activation API 1.2.1，旧 Activation 1.1 与其上游 JAXB API 2.2.2 引入的 StAX 1.0-2 已移除。项目文件清单中只有根 POM 发生变化。[依赖调整证据](evidence/changes/jaxb-api.md) · [文件差异](outputs/change-set.yaml)

## 验证结果

| 检查 | 结果 | 证据 |
| --- | --- | --- |
| 干净构建 | Maven 五模块构建及测试源码编译通过 | [构建日志](evidence/build/maven-clean-verify-final.log) |
| 依赖 | Maven 解析到的 117 个运行时 JAR 与 ZIP 逐项相同 | [运行时清单](evidence/build/dependency-convergence.txt) |
| 格式 | 76 个 Java 文件通过格式复核，最长 119 列 | [格式审计](evidence/static/format-audit.log) |
| 单元检查 | 对实际打包类执行 8 项 Java 断言，全部通过 | [断言日志](evidence/tests/unit-tests.log) |
| 静态分析 | SpotBugs 高优先级分析完成，无发现、缺类或工具错误 | [静态结果](evidence/static/spotbugs-summary.txt) |
| 动态加载 | Apache Kafka 3.9.1 的 Connect 插件加载器创建 Connector 和 Task，并加载格式、分区器、S3 存储和 JDBC 驱动 | [加载日志](evidence/compatibility/plugin-discovery.log) |
| 分发 | ZIP 完整，SHA-256 为 `0fdc2ae3c25857a990b66292b6734ef37d9a3385e4f66476202817ef436cfa82`。验证后清理构建目录和二进制产物 | [分发清单](evidence/distribution/zip-listing.txt) · [清理日志](evidence/build/maven-cleanup.log) |

实际 worker 与隔离类路径上的 JAXB、Activation 和 StAX 基本探针均通过。[兼容探针](evidence/compatibility/activation-jaxb-probe.log)

首次直接运行 `mvn clean verify -DskipITs` 时，Surefire 要求传入被测 ZIP。工程构建随后使用 `-DskipTests` 通过，单元检查单独运行。插件加载使用隔离的 Apache Kafka 3.9.1 容器。

## 基线保护

`evaluate-0002` 冻结的 11 个场景、断言、容差和本地 Thrift、LocalStack、Delta 表夹具保持完整。下一阶段在 Kafka 与 Connect 3.9.1 上对实际构建的 ZIP 执行完整 E2E。[基线保护](outputs/baseline-guard.yaml)
