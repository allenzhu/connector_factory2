# Optimize 阶段报告

## 目标与模式

- 工作项：`confluent-replicator-source-connector-e66814da9ebb`
- Attempt：`optimize-0002`
- 模式：`repair`（由 `prepare_optimize.py` 判定）
- 上游：Magic `magic-0001`、Evaluate `evaluate-0001`、失败 E2E `e2e-0001`
- 修改前指纹：`48aa801f6bf9850aed39b369a0a0f47cc370b21e90b2caf24dafc72aa6aa4395`
- 修改后指纹：`8d17499cda130041669a12080a71996d92d54c3df3f1bff545cad0cd14593f59`

## 执行概要

本次逐项处理 `e2e-0001` 固定的三个 critical issue。Connector 现在在返回 Task 配置前，
按照源 metadata 显式创建或扩展目标 topic，并重新验证目标分区数；Task 在
`offset.start=connect` 时读取 Kafka Connect offset store，并从已提交 offset 的下一条继续；
由缺失目标分区引发的 producer metadata 等待和同 Task 其他分区饥饿随根因一并消除。

项目真实变化为三个生产 Java 文件和一个新增回归测试。没有修改历史 attempt、pipeline、
Evaluate 行为基线、release 或现有 E2E 场景。

## 问题与修改映射

| Issue | 状态 | 修复与回归 |
| --- | --- | --- |
| `E2E-REPLICATOR-PARTITION-PRESERVATION-001` | `RESOLVED` | 创建/扩展/验证目标分区；回归测试固定两分区规划。 |
| `E2E-REPLICATOR-OFFSET-RECOVERY-001` | `RESOLVED` | 从 Connect offset store seek 到 `offset+1`；MockConsumer 验证 17 恢复到 18。 |
| `E2E-REPLICATOR-TASK-STARVATION-001` | `RESOLVED` | Task 启动前消除不可投递分区，避免 producer metadata 阻塞同批其他 assignment。 |

逐项定位、修改和证据见 `evidence/changes/` 与 `outputs/issue-resolution.yaml`。

## 工程检查

| 检查 | 状态 | 结果 |
| --- | --- | --- |
| `clean_build` | `PASSED` | 七个 reactor 项目完成干净 verify 和 distribution 打包。 |
| `dependency_convergence` | `PASSED` | 全模块 Maven Enforcer dependencyConvergence 通过。 |
| `formatting` | `PASSED` | 新增源码无建议修改；既有两个 ConfigDef 链的 OpenRewrite 误报留存。 |
| `unit_tests` | `PASSED` | 既有 2 项与新增 2 项，共 4 项通过。 |
| `static_analysis` | `PASSED` | SpotBugs Max/High 为 0 bugs、0 errors；包名和异常日志审计通过。 |
| `dynamic_loading` | `PASSED` | 迁移后 Connector/Task 可加载，版本 8.3.2，旧入口不可加载。 |
| `distribution` | `PASSED` | ZIP 完整、安全、条目齐全，SHA-256 已记录并清理。 |

系统 `shasum` 因宿主 locale 配置在计算前失败，完整错误已保留；随后使用可用的
`/sbin/sha256sum` 成功得到 distribution SHA-256
`82484cd092da94993764afa94486c5483c43f810e1d87f03b88bca68f5ef7248`。

## 基线保护与清理

Evaluate 的八个场景全部保留；未删除场景、削弱断言、扩大容差或要求重新验证原始基线。
新增测试只提供 repair 回归覆盖。提交前已删除 Maven `target/`、distribution ZIP、JAR、
class、符号链接和临时 runtime；`outputs/` 与 `evidence/` 不含构建二进制。

## 结论与下一步

本次 Optimize 状态为 `SUCCEEDED`，三个源 issue 均已处理，没有未处理 issue 或所需人工动作。
完整 E2E 按阶段边界未在本 attempt 执行；下一步应由编排器启动新的 E2E attempt，使用修改后
项目指纹运行全部八个行为基线。
