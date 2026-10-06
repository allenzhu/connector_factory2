# 流水线汇总：jms-source-connector-95b304fb1687

- 连接器：jms-source-connector
- 工作项：`jms-source-connector-95b304fb1687`
- Run ID：`jms-6b43ab20-5325-4c05-b998-9f7c218b092c`
- 开始时间：`2026-10-06T13:49:06+08:00`
- 结束时间：`2026-10-06T07:53:45.852080+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | 原始 Confluent JMS Source Connector 已在匹配的 Confluent Connect 7.9.6 runtime 中发现， Connector 和 Task 成功启动；10 个适用场景全部通过，1 个 connector-owned DLQ 维度不适用， 无 BLOCKED 或 ORIGINAL_FAILED 场景。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | JMS Source Connector 13.0.12 的源码恢复、私有工具改写、License 路径移除、包迁移、基线测试迁移与干净构建均已完成。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 已完成 JMS Source Connector 初始工程收敛；构建、依赖、格式、单测、静态分析、动态加载和分发检查均通过。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | SUCCEEDED | 10 个已验证行为基线场景全部通过；插件发现、Connector/Task 启动、Apache Kafka Connect 3.9.1 运行时和故障恢复检查均成功。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/jms-source-connector/jms-source-connector_13.0.12.zip`
- GitHub 仓库：https://github.com/allenzhu/jms-source-connector

## 下一步

明确授权向固定 GitHub 仓库 allenzhu/jms-source-connector 写入后，使用新的 Orchestrator run 恢复 Publish，并保持 private 可见性；不得自动批准或合并 PR。
