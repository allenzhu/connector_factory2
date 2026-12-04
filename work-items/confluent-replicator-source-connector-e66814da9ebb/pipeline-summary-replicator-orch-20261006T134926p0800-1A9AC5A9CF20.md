# 流水线汇总：confluent-replicator-source-connector-e66814da9ebb

- 连接器：confluent-replicator-source-connector
- 工作项：`confluent-replicator-source-connector-e66814da9ebb`
- Run ID：`replicator-orch-20261006T134926p0800-1A9AC5A9CF20`
- 开始时间：`2026-10-06T13:49:26+08:00`
- 结束时间：`2026-10-06T08:50:43.091335+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`1 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | Confluent Replicator 8.3.2 原始 ZIP 已在匹配的 Confluent Kafka Connect 7.9.6 runtime 中被发现，Connector 与两个 Task 均成功启动；固定原始 runtime 的手工 动态场景完成 8 个基线通过、3 个不适用和 1 个原始兼容性失败，无 BLOCKED 场景。 可复用 Maven harness 已执行并保存证据；其在 Connect 容器重启后的状态轮询处超时， 不改变已由独立原始 runtime 证实的 Replicator 行为结论。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | 源码恢复、包迁移、依赖收敛、基线迁移和干净 Maven 构建均已完成。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 已完成 Replicator Source Connector 初始工程验证；依赖收敛、构建、格式诊断、单元测试、静态分析、动态加载和 distribution 检查均通过，未发现需要安全修改的残余问题。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | FAILED | 改写产物在 Apache Kafka/Connect 3.9.1 中成功加载并启动两个 Task；8 个基线场景中 3 个通过、5 个出现可复现行为差异。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | optimize | [optimize-0002](stages/04-optimize/attempts/optimize-0002/) | SUCCEEDED | 已修复目标分区同步、Kafka Connect offset 恢复及其引发的 Task 饥饿问题，并通过全部工程检查。 | [report.md](stages/04-optimize/attempts/optimize-0002/report.md) |
| 7 | e2e | [e2e-0002](stages/05-e2e/attempts/e2e-0002/) | SUCCEEDED | Apache Kafka 与 Kafka Connect 3.9.1 上的 8 个行为基线场景全部通过，三个修复项均已在真实运行时验证。 | [report.md](stages/05-e2e/attempts/e2e-0002/report.md) |
| 8 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/confluent-replicator-source-connector/confluent-replicator-source-connector_8.3.2.zip`
- GitHub 仓库：https://github.com/allenzhu/confluent-replicator-source-connector

## 下一步

用户明确授权向固定 private GitHub 仓库 allenzhu/confluent-replicator-source-connector 写入后，重新运行 Publish 并传 --confirm-github-write；在此之前使用已保存且通过 E2E 的本地 release ZIP。
