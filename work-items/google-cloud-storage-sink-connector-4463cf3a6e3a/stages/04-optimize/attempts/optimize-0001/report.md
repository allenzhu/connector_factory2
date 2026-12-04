# Google Cloud Storage Sink Connector Optimize 报告

## 目标与模式

本次为 `initial` Optimize，输入来自 `magic-0001` 与 `evaluate-0001`。目标是收敛 Magic
生成工程的编译、依赖、格式、动态加载和 distribution，不执行完整 E2E 或 Publish。

## 执行概要

初始干净构建成功，但 Maven Enforcer 复现出 Google、Jackson、Hadoop 与 Confluent 传递
依赖版本分叉。父 POM 通过 `dependencyManagement` 统一这些实际冲突版本。动态加载初测还
发现 ZIP 同时包含 SLF4J 2.0 API 和面向 1.7 的 reload4j binding；Connector 改为使用宿主
SLF4J，assembly 排除了日志 API 与 binding。

Magic 的 OpenRewrite 归一化仍留下 10 个 Java 文件的格式差异。使用 Magic 固定 recipe/style
执行两轮后，最终 dry-run 无待应用变化。审阅初始 patch 确认 Java 变化只有缩进和换行，没有
改变表达式、异常处理、日志参数或 Throwable。工程共修改 13 个文件，未修改 `e2e-tests/`。

## 工程检查

- clean build：`mvn -B clean verify -DskipTests`，四模块通过。
- dependency convergence：Enforcer `DependencyConvergence`，四模块通过。
- formatting：OpenRewrite 6.46.1 最终 dry-run 无变化。
- unit tests：生产模块测试生命周期通过；当前无单元测试源码，Surefire 报告 0 tests。
- static analysis：SpotBugs Max/High，0 bug、0 error。
- dynamic loading：迁移 Connector/Task 可实例化，版本一致，ConfigDef 42 项，旧入口缺失。
- distribution：ZIP 完整，SHA-256 为
  `674d6cd7fdcb2a06fde4de8cb0cba1770acd4778fc6aef2bb98137036b63e765`。

分发依赖扫描记录到 Confluent `kafka-connect-storage-format` fat JAR 与 Parquet/Jackson 等依赖
存在 1,680 个外部重复 class path，其中 528 个字节不同；迁移后的 `io/automq/**` 重复数为
0，旧 Connector 类条目为 0。该外部依赖风险已完整留证，并由后续完整 E2E 覆盖实际运行行为。

## 基线保护

Evaluate 的 10 条 `BASELINE_PASSED` 场景全部保留。没有删除场景、修改迁移测试、削弱断言、
扩大容差或重新引入 `io.confluent.connect.gcs.*` 兼容入口，因此不要求重新验证原始基线。

## 输出与证据

- 真实变更：`outputs/change-set.yaml`
- 工程检查：`outputs/verification-summary.yaml`
- 基线保护：`outputs/baseline-guard.yaml`
- 依赖收敛：`evidence/build/dependency-convergence-post-distribution.log`
- 格式验证：`evidence/static/openrewrite-format-pass.log`
- 动态加载：`evidence/compatibility/dynamic-loading-final.log`
- distribution：`evidence/distribution/zip-listing-final.txt`
- 清理：`evidence/build/post-cleanup-artifact-audit.txt`

## 结论与下一步

全部强制工程检查通过，项目最终指纹为
`7f7886053df9216f46a66d14c7e0e928b3617ae45aa06c5cf12ef83481b92d92`。无需人工动作；下一阶段
应使用新的 E2E attempt 在 Kafka/Kafka Connect 3.9.1 上执行 10 条迁移基线。
