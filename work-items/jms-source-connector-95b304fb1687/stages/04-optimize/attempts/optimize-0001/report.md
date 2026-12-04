# JMS Source Connector Optimize 报告

## 目标与模式

本次执行 `optimize-0001`，由准备脚本判定为 `initial`。输入固定为 `magic-0001`、`evaluate-0001` 与修改前项目指纹 `46dcddc615e1ead0af32ee58cb15ff02a507002e3d3893e7d501c102de0835e5`。未运行 E2E 或 Publish。

## 执行概要

初始工程可以编译，但普通 reactor 会误启动完整容器 E2E，测试 SLF4J binding 与 Kafka 依赖的 API 不兼容，且缺少 Kafka 3.9 `service_load` provider。恢复源码还存在 Task 初始化失败关闭、异步有界队列背压、BytesMessage partial read、JNDI Context 清理和敏感 TRACE payload 等明确问题。

本次增加默认 E2E 阶段隔离和 6 个非容器回归测试，注册迁移后的 Connector SPI，并完成上述定向修复。OpenRewrite 修复两处缩进残余；最终项目指纹为 `4c55bb7eff3230611bbcd30038ed4e3bd831c440eb7dedb0a87b7ebb372655b6`，共 19 个文件发生真实变化。

## 问题与修改映射

- 工程生命周期：E2E 默认仅编译，提供 `connector.plugin.zip` 后启用；SLF4J binding 对齐 1.7.36。
- 动态发现：新增 `META-INF/services/org.apache.kafka.connect.connector.Connector`，只注册 `io.automq.connect.jms.JmsSourceConnector`。
- 生命周期：`JmsSourceTask.stop()` 支持未完成初始化的关闭路径；JNDI Context 在 lookup 后关闭。
- 背压与中断：`MessageChannel` 使用 blocking `put()`；中断路径恢复线程标志。
- 数据转换：BytesMessage 分块读取并验证长度，避免 partial read 覆盖、静默补零或非法数组分配。
- 日志安全：移除完整 JMS Message/SourceRecord 的 TRACE 输出，仅保留稳定 ID 与类型。
- 恢复残余：清理 raw collection、无用变量与反编译标签；PMD priority 1-2 gate 通过。

## 工程检查

- `clean_build`：全五模块 `mvn -B clean verify -DskipITs` 通过。
- `dependency_convergence`：五模块 Enforcer dependencyConvergence 通过。
- `formatting`：最终 OpenRewrite dry-run 无变化。
- `unit_tests`：6 个测试全部通过，无失败或跳过。
- `static_analysis`：两个生产源码模块 PMD priority 1-2 零 violation。
- `dynamic_loading`：实际 distribution ZIP 中的 Connector 通过 ServiceLoader 实例化，版本/Task/Config 正确，旧入口不可加载。
- `distribution`：ZIP 完整性通过，SHA-256 为 `f2ff957aee20bbad54f302562f5230a7233968d5b2f523ed11d1b2e098be54fe`；记录后已删除 ZIP 与全部 Maven `target/`。

## 基线保护

10 个 Evaluate 基线场景均保留。迁移 E2E 测试源码只调整缩进；模块 POM 的变化仅用于生命周期隔离和日志绑定对齐。没有删除或跳过场景、削弱断言、扩大容差或修改 test-contract。完整 Kafka Connect 3.9.1 容器行为验证仍由后续 E2E 阶段负责。

## 输出与证据索引

- 工程变化：`outputs/change-set.yaml`、`evidence/changes/change-review.md`
- 构建与依赖：`evidence/build/maven-clean-verify-final.log`、`evidence/build/dependency-convergence-final.log`
- 单元测试：`evidence/tests/unit-tests-final.log`
- 格式与静态分析：`evidence/static/openrewrite-final-dry-run.log`、`evidence/static/pmd-priority-2-check.log`
- 动态加载：`evidence/compatibility/DynamicLoadingSmoke.java`、`evidence/compatibility/dynamic-loading.log`
- 分发验证：`evidence/distribution/zip-listing.txt`、`evidence/distribution/zip-integrity.log`、`evidence/distribution/zip-sha256.txt`

## 结论与下一步

本次 Optimize 可提交为 `SUCCEEDED`，无待处理 issue 或人工动作。下一步由 Orchestrator 启动独立 E2E attempt，使用 Kafka Connect 3.9.1 执行全部迁移基线。
