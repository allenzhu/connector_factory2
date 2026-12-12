# Databricks Delta Lake Sink 分区器修复

## 修复范围

本次 Optimize 以 `repair` 模式处理 `e2e-0001` 的 `E2E-PARTITIONER-CAST-001`。两个改写 Task 在初始化默认 S3 分区器时触发 `ClassCastException`。对其实际受测 ZIP 运行局部回归探针，直接重现同一异常。[修复前日志](evidence/tests/partitioner-before.log)

`S3SinkTask.newPartitioner` 现在通过 `Partitioner<?>` 接口接收配置指定的实例，再按原条件添加 schema 和 tombstone 装饰器。项目文件清单显示本次只改动 `S3SinkTask.java`。[源码差异](evidence/changes/E2E-PARTITIONER-CAST-001.diff)

## 验证结果

| 检查 | 实际结果 | 证据 |
| --- | --- | --- |
| `clean_build` | Maven reactor 干净构建通过，包含测试源码编译和 ZIP 组装。 | [日志](evidence/build/maven-clean-verify.log) |
| `dependency_convergence` | ZIP 中 117 个 JAR 与解析所得 117 个运行时坐标逐项一致。 | [日志](evidence/distribution/dependency-zip-match.txt) |
| `formatting` | 76 个 Java 文件符合已冻结的格式规则，最长 119 列。 | [日志](evidence/static/format-audit.log) |
| `unit_tests` | 旧 ZIP 重现类型转换异常，修复后相同探针的 12 项断言全部通过。 | [日志](evidence/tests/partitioner-after.log) |
| `static_analysis` | 迁移引用、ServiceLoader 和异常日志通过审计，SpotBugs 无高优先级发现或分析错误。 | [日志](evidence/static/run-spotbugs.py) |
| `dynamic_loading` | 隔离插件类加载器发现迁移入口，默认分区器可构造并编码 partition=1。 | [日志](evidence/compatibility/probe-cleanup.txt) |
| `distribution` | ZIP 完整性、运行时清单和类重叠基线验证通过，已删除 ZIP 和目标目录。 | [日志](evidence/build/maven-cleanup.log) |

修复后共通过 12 项分区器断言，覆盖默认 Kafka 分区路径、schema 前后缀、tombstone 专用路径及两种装饰器的组合。[探针源码](evidence/tests/PartitionerRegression.java) · [修复后日志](evidence/tests/partitioner-after.log)

本次针对冻结的 `evaluate-0002` 基线保留了全部 11 个场景。当前文件指纹为 `c73b9430df16ec324e7f479ea7978cb741a7af29dc2f8398b7f6a0ceab3cd841`，验证过的临时 ZIP SHA-256 为 `1ecfcc9b8c220f132c00277d274a93fcc819dbfb8dc7335540397852a20d85c8`。容器、临时类路径和所有 Maven `target` 目录已清理。[基线保护](outputs/baseline-guard.yaml) · [清理日志](evidence/build/maven-cleanup.log)

下一阶段应使用新的分发 ZIP 重跑完整 E2E。
