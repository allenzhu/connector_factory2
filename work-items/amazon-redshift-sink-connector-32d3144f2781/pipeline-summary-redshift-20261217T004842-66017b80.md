# 流水线汇总：amazon-redshift-sink-connector-32d3144f2781

- 连接器：amazon-redshift-sink-connector
- 工作项：`amazon-redshift-sink-connector-32d3144f2781`
- Run ID：`redshift-20261217T004842-66017b80`
- 开始时间：`2026-12-17T00:48:42.174020+08:00`
- 结束时间：`2026-12-16T17:23:29.067854+00:00`
- 目标阶段：`publish`
- 停止原因：`TARGET_REACHED`
- Repair 轮次：`0 / 10`
- GitHub 写入授权：`true`
- GitHub 可见性：`private`

## 本次执行

| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |
| ---: | --- | --- | --- | --- | --- |
| 1 | init | [init-0001](stages/01-init/attempts/init-0001/) | SUCCEEDED | 源归档初始化成功。 | [report.md](stages/01-init/attempts/init-0001/report.md) |
| 2 | evaluate | [evaluate-0001](stages/02-evaluate/attempts/evaluate-0001/) | SUCCEEDED | 原包 1.2.12 在 Confluent Connect 7.9.6 上完成 11 项本地场景验证，16 行有序写入并提交 offset 16。 | [report.md](stages/02-evaluate/attempts/evaluate-0001/report.md) |
| 3 | magic | [magic-0001](stages/03-magic/attempts/magic-0001/) | SUCCEEDED | 已生成 Redshift Sink 1.2.12 三模块 Maven 工程，5 项单测和独立加载检查通过，11 项基线已迁移。 | [report.md](stages/03-magic/attempts/magic-0001/report.md) |
| 4 | optimize | [optimize-0001](stages/04-optimize/attempts/optimize-0001/) | SUCCEEDED | 修复 SQL 异常链脱敏时丢失堆栈及未知连接失败未报告的问题。12 项单元测试、依赖收敛、格式与静态检查、隔离加载和打包验证通过，11 个基线场景保持原样。 | [report.md](stages/04-optimize/attempts/optimize-0001/report.md) |
| 5 | e2e | [e2e-0001](stages/05-e2e/attempts/e2e-0001/) | SUCCEEDED | 改写 ZIP 在 Apache Kafka 和 Kafka Connect 3.9.1 上通过全部 11 个基线场景。按序写入 16 行，events-0 提交位置为 16。 | [report.md](stages/05-e2e/attempts/e2e-0001/report.md) |
| 6 | publish | [publish-0001](stages/06-publish/attempts/publish-0001/) | SUCCEEDED | 已发布 E2E 验证的插件 ZIP，并将 Maven 工程发布到 GitHub main。 | [report.md](stages/06-publish/attempts/publish-0001/report.md) |

## 发布状态

- 本地 release 已写入：`true`
- Release 产物：`releases/amazon-redshift-sink-connector/amazon-redshift-sink-connector_1.2.12.zip`
- GitHub 仓库：https://github.com/allenzhu/amazon-redshift-sink-connector
- GitHub 分支：`main`
- GitHub commit：`53330dbfee11ad10710414861e8af4919beb057a`
- 等待审批：`false`

## 编排备注

- 单元测试 12 项及原包基线 11 个场景全部通过。测试使用单分区、单 Task 和 PostgreSQL 16.4 本地协议适配器，未连接 AWS。入口为 io.automq.connect.aws.redshift.RedshiftSinkConnector，保留 29 个业务配置项，未移植原授权组件及其 4 个配置项。新建私有仓库，main 指纹与 E2E 一致。已获用户授权清理未使用的 Docker 构建缓存，按 ID 回收 307.3 MB。

## 下一步

本次流程已完成。投产前建议在 AWS Redshift 测试环境复验目标配置、IAM、分布键与排序键、多分区和多 Task、DLQ，并核实原包与第三方组件的使用和分发条款。
