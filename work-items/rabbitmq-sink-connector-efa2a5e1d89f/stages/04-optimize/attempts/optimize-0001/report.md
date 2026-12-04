# RabbitMQ Sink Connector Optimize 报告

## 目标与模式

本次 `optimize-0001` 以 `initial` 模式处理 `magic-0001` 生成的 RabbitMQ Sink Connector 1.8.11 工程，不引用失败 E2E attempt。目标是收敛构建、依赖、格式、静态分析、动态入口和 distribution，并修复 Evaluate 已识别的危险配置边界及恢复后的零重试策略不一致。

## 执行概要

修改前项目指纹为 `72cdffd7e3c42d88707d43db4ccce653886fcef2938a3f19770a41f2cd89ae2a`，修改后为 `e4fa084d33b3065b82f7c66fe6e5b6be2c8effea1d959e5f3cc88197ab3a2e70`，真实变化为 7 个文件。

- `rabbitmq.publish.max.batch.size` 的最小值从 0 收紧为 1，避免非空 `put()` 使用零步长后永久循环。
- `rabbitmq.publish.max.retries=0` 现在构造合法的单次尝试策略；正值仍只对 `IOException` 和 `TimeoutException` 执行即时重试。
- sink 模块增加 JUnit Jupiter 和 3 个定向测试，覆盖零批次、零重试和一次重试。
- 使用 Magic 相同的 OpenRewrite 6.46.1 配方收敛 4 个生产源码文件的残余格式差异。

逐文件变化、理由和证据映射见 `outputs/change-set.yaml` 与 `evidence/changes/`。

## 工程检查

五模块 `clean verify` 和 Maven Enforcer 依赖收敛通过。生产模块 SpotBugs 使用 Max effort、High threshold 分别执行，均为 0 个 BugInstance 和 0 个分析错误。单元测试执行 3 项，失败、错误和跳过均为零；完整 E2E 按 Optimize 阶段边界未执行。

OpenRewrite 最终 dry-run 无 patch。工具在现有 classic `for` 循环上保留 3 个 `SourcePositionService` 上游 warning，但没有解析失败；独立检查确认全部 15 个 Java 文件无 Tab、尾随空白或超过 120 列的行。

distribution ZIP 的 SHA-256 为 `14f641b819d34fa3d4b78ba656fea8fdd4da01de7a89cea14a388c28e07b8a73`。ZIP-only 动态加载确认迁移后的 Connector 和 Task、版本、`taskClass()` 与配置边界；旧 `io.confluent.connect.rabbitmq.sink.RabbitMQSinkConnector` 不可加载。ZIP 共 17 个条目，无重复、不安全路径或符号链接。

## 基线保护

`e2e-tests` 模块没有变化，Evaluate 的 11 个场景 ID 全部保留；没有删除场景、削弱断言、扩大容差或要求重新验证行为基线。批次大小正值和正重试次数的已验证场景保持不变，新增测试只位于生产模块的单元测试目录。

## 清理与结论

保存 ZIP 清单与哈希后已执行 Maven clean。项目、attempt 输出和 evidence 中没有残留 `target/`、JAR、class、ZIP、符号链接或临时动态加载目录。

本 attempt 可提交为 `SUCCEEDED`，无需人工动作。本阶段未触发 E2E 或 Publish；后续由编排器决定是否进入 E2E。
