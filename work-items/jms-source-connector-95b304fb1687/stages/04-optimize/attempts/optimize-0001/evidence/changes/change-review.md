# Optimize change review

本次 initial Optimize 保留迁移后的 Connector/Task 类名、配置键和 Evaluate 场景，只收敛工程与明确的恢复残余。

## 构建、发现与测试

- 父 POM 统一 JUnit 版本；两个源码模块增加 JUnit 5 单测依赖和兼容 SLF4J 1.7.36 的 test binding。
- E2E 模块默认只编译、不启动容器；提供 `connector.plugin.zip` 时自动启用既有测试，未删除或跳过任何场景。
- E2E test binding 从 SLF4J 2.0.16 对齐到 worker 依赖使用的 1.7.36。
- 新增 Kafka Connector SPI provider，并用单元测试和实际 distribution ZIP 的 ServiceLoader smoke 双重验证。

## 正确性与安全性

- 同步 Task 在初始化失败后调用 `stop()` 不再空指针，JNDI lookup 后关闭 Context；异常链保留完整 Throwable。
- 有界异步通道改用阻塞 `put()`，并在中断时恢复线程中断标志；并发单测覆盖队列背压。
- BytesMessage 使用 chunk 加显式 offset 累积读取，拒绝负长度、超大数组、非法读取长度和提前 EOF；回归测试覆盖 partial read 与 negative length。
- TRACE 日志不再格式化完整 JMS Message 或 SourceRecord，只保留 message ID 和类型，避免记录 payload/properties。

## 恢复残余与格式

- 清理实际入口中的 raw collection、无用赋值、标签和无用循环变量。
- 使用 Magic 相同 OpenRewrite recipe 修复两处缩进残余；最终 dry-run 为零变化。
- PMD priority 1-2 gate 为零发现。`BaseJmsSourceTask.poll()` 的窄 suppression 仅针对达到 pending 上限后必须立即返回的循环尾分支。

## 基线边界

唯一变更的迁移 E2E 文件只有 OpenRewrite 缩进，不改变场景、断言、容差或运行逻辑。完整容器 E2E 仍由后续 E2E 阶段执行。
