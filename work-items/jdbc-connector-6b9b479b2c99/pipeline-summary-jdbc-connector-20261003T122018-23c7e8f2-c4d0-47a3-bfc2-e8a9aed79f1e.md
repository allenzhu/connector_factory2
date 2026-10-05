# 流水线汇总：jdbc-connector-6b9b479b2c99

- 连接器：jdbc-connector
- 工作项：`jdbc-connector-6b9b479b2c99`
- Run ID：`jdbc-connector-20261003T122018-23c7e8f2-c4d0-47a3-bfc2-e8a9aed79f1e`
- 开始时间：`2026-10-03T12:20:18+08:00`
- 结束时间：`2026-10-03T11:03:19.878085+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`2 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | 原始 Confluent JDBC 10.9.9 已在匹配的 Confluent Connect runtime 中发现并启动 source/sink Connector 与 Task；9 个场景通过基线，2 个场景保留原始失败观测， 1 个外部系统故障维度因本地 SQLite 语义限制标记为不适用。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | 源码恢复、依赖收敛、包迁移、基线场景迁移和 Maven 分发构建均已完成。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 已完成 JDBC 连接器初始工程收敛；源码格式归一化、构建、依赖、测试、静态分析、动态入口和分发检查均通过。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | FAILED | 构建和 rewritten Apache Kafka Connect 3.9.1 运行时 smoke 检查成功，插件可发现且 source/sink Connector 与 Task 均可启动；但迁移后的 e2e-tests 只包含两个 ZIP/manifest 合约测试，无法执行其余七个行为基线场景，因此本次 E2E 未达到完整门禁。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | optimize | [optimize-0002](stages/04-optimize/attempts/optimize-0002/) | SUCCEEDED | 已补齐 JDBC source/sink 的九个 Evaluate 行为场景，并完成全部 Optimize 工程检查。 | [report.md](stages/04-optimize/attempts/optimize-0002/report.md) |
| 7 | e2e | [e2e-0002](stages/05-e2e/attempts/e2e-0002/) | FAILED | rewritten Apache Kafka Connect 3.9.1 runtime 中 9 个行为基线场景均已实际执行；8 个场景通过， offset-recovery 在 task 重启后未收到新增记录，因此本次 E2E 失败。 | [report.md](stages/05-e2e/attempts/e2e-0002/report.md) |
| 8 | optimize | [optimize-0003](stages/04-optimize/attempts/optimize-0003/) | SUCCEEDED | 修复 source task 重启时后台 querier 资源释放时序，offset-recovery 重启后仅继续发送新增 id=4，并完成全部工程检查。 | [report.md](stages/04-optimize/attempts/optimize-0003/report.md) |
| 9 | e2e | [e2e-0003](stages/05-e2e/attempts/e2e-0003/) | SUCCEEDED | rewritten Apache Kafka Connect 3.9.1 runtime 中全部九个行为基线场景和两个 contract tests 均已通过。 | [report.md](stages/05-e2e/attempts/e2e-0003/report.md) |
| 10 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/jdbc-connector/jdbc-connector_10.9.9.zip`
- GitHub 仓库：https://github.com/allenzhu/jdbc-connector

## 下一步

用户明确授权 GitHub 写入后，重新运行 Publish 并传入 --confirm-github-write；当前本地 release 已可用。
