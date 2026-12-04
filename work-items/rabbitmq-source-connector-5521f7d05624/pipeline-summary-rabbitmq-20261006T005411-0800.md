# 流水线汇总：rabbitmq-source-connector-5521f7d05624

- 连接器：rabbitmq-source-connector
- 工作项：`rabbitmq-source-connector-5521f7d05624`
- Run ID：`rabbitmq-20261006T005411-0800`
- 开始时间：`2026-10-06T00:54:11+08:00`
- 结束时间：`2026-10-05T19:55:21.077845+00:00`
- 目标阶段：`publish`
- 停止原因：`NEEDS_HUMAN`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`false`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | 原始 Confluent RabbitMQ source connector 已在匹配的 Confluent Connect runtime 中发现并启动； 9 个适用行为场景通过，2 个维度按连接器原生语义标记为不适用，无阻塞或原始失败。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | RabbitMQ Source Connector 1.8.11 已完成源码恢复、依赖收敛、包迁移、基线测试迁移和干净构建。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | RabbitMQ Source Connector 1.8.11 已完成依赖收敛、干净构建、格式、静态、动态加载和 distribution 检查。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | SUCCEEDED | 全部 9 个 Evaluate BASELINE_PASSED 行为场景在 rewritten Apache Kafka Connect 3.9.1 runtime 中通过。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | NEEDS_HUMAN | 本地 release 已写入，但当前请求未明确授权 GitHub 写操作。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 停止问题

- `PUBLISH-GITHUB-AUTHORIZATION-001` (`github_authorization`)：本地 release 已写入，但当前请求未明确授权 GitHub 写操作。

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/rabbitmq-source-connector/rabbitmq-source-connector_1.8.11.zip`
- GitHub 仓库：https://github.com/allenzhu/rabbitmq-source-connector

## 下一步

明确授权 GitHub 写入后，重新运行 Publish；当前本地 release 已可审阅。
