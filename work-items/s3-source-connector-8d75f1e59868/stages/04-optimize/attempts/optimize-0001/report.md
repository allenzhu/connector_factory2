# S3 Source Connector Optimize 报告

## 目标与模式

本次执行 `optimize-0001`，模式为 `initial`。输入来自 `magic-0001` 与
`evaluate-0001`，不消费 E2E 失败问题。目标是收敛 Magic 生成工程的依赖、格式、静态质量、
动态入口和 distribution，并证明 Evaluate 行为基线未被削弱。

- 修改前项目指纹：`701d51398b5cdc642a84df96c74391ea260df0e83a74ac6d998a7339b0da767b`
- 修改后项目指纹：`169b4c50d6c78ef6b5d5cac14d4ad170e6ee8643649fd5ee58c19604c1e4d9fa`
- 真实变化：45 个文件，均为修改；没有新增或删除项目文件
- 源 E2E issue：无

## 执行概要

父 POM 通过 `dependencyManagement` 统一 Guava、Jackson annotations、Commons Compress、
Commons Codec、Commons Lang、Hadoop/Parquet 以及 AWS SDK 带入的 Netty 版本；Netty 组件族使用
BOM 管理。最终八个 reactor 模块全部通过 Maven Enforcer `dependencyConvergence`。

Magic 使用的 OpenRewrite 配置在输入工程上仍产生纯格式 patch。本次按同一配置执行两轮机械
归一化后收敛为零 patch，共修改 43 个 Java 文件；另外对 AWS STS provider 的反编译强转与
builder 排版、E2E Testcontainers 长链做了等价局部整理。最终 84 个 Java 文件的 tab、尾随空白
和超过 120 列的行均为零。

## 问题与修改映射

本次为 initial 模式，没有 E2E issue。`outputs/change-set.yaml` 精确记录 45 个变化路径：

- `pom.xml`：集中依赖版本并引入 Netty BOM，解决全 reactor 的传递依赖冲突。
- 42 个生产 Java 文件：按 Magic 相同 OpenRewrite 配置收敛残余格式；其中 AWS provider 同时清理
  反编译残留强转，并由 SpotBugs 与动态加载验证行为。
- 1 个 E2E Java 文件：将同一容器实例的 fluent 配置改为等价顺序调用并完成格式归一化。

## 工程检查

| 检查 | 结果 | 实际验证 |
| --- | --- | --- |
| `clean_build` | PASSED | 八模块 `mvn -B clean package -DskipTests` 成功 |
| `dependency_convergence` | PASSED | Maven Enforcer 3.5.0 在全 reactor 通过 |
| `formatting` | PASSED | OpenRewrite 最终无 patch；84 个 Java 文件通过核心格式门禁 |
| `unit_tests` | PASSED | 五个生产模块 test 生命周期成功；这些模块当前无单元测试源码 |
| `static_analysis` | PASSED | SpotBugs 4.8.6.6，Max effort、High threshold，零 finding |
| `dynamic_loading` | PASSED | 对 Kafka Connect 3.9.1 host jars 加载并实例化迁移入口，旧入口不可加载 |
| `distribution` | PASSED | ZIP 168 个条目，完整性与 SHA-256 验证成功，随后已清理 |

验证 ZIP 的 SHA-256 为
`dc6a57f9de72eabdff6cf706849a6504a4ab84f0d341cf94a54ab26c7c9386fa`。
完整 E2E 属于下一阶段，本次 Optimize 未执行也未触发 E2E 或 Publish。

## 基线保护

Evaluate 的 11 个场景 ID 全部保留。唯一变化的 E2E 路径为
`e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/S3SourceE2ETest.java`，审查结果为
`ENVIRONMENT_ONLY`：测试方法、输入、Connector 配置、断言、镜像、端口、等待条件、启动超时、
重试和容差均未删除、削弱或扩大。`baseline_revalidation_required` 为 `false`。

## 已知限制

OpenRewrite 6.46.1 的 `WrappingAndBracesVisitor` 在 7 个 classic for-loop 位置保留 cursor warning，
但两轮收敛后的 dry-run 未生成 patch，Maven reactor 成功，独立核心格式门禁也全部通过。该工具
限制及补充验证记录在 `evidence/changes/formatting-review.md`。

## 输出与证据索引

- 变更清单：`outputs/change-set.yaml`
- 工程验证摘要：`outputs/verification-summary.yaml`
- 基线保护：`outputs/baseline-guard.yaml`
- 依赖审查：`evidence/changes/dependency-convergence-review.md`
- 格式审查：`evidence/changes/formatting-review.md`
- 基线审查：`evidence/changes/baseline-review.md`
- 最终命令索引：`evidence/changes/verification-command-index.md`

## 结论与下一步

本次 Optimize 满足 `SUCCEEDED` 条件，无需人工动作。下一步由 Orchestrator 启动独立 E2E attempt
验证完整行为；本 attempt 不负责且未触发该阶段。
