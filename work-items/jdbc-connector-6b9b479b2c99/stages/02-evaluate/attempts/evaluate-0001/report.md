# JDBC Connector Evaluate：evaluate-0001

## 目标

评估 Confluent Kafka Connect JDBC 10.9.9 原始 ZIP（SHA-256
`6b9b479b2c99f7dafa1053d4a3ffa19d7421d4322ead7071cabee1c55f923308`），同时覆盖
JDBC source 和 sink，并产出可由后续 E2E 复用的 Maven/JUnit/Testcontainers 测试工程。

## 执行概要

- 原始包来源：Confluent。`manifest.json` 明确声明 Confluent, Inc.、版本 10.9.9、`sink`/`source`。
- Runtime：Kafka 3.9.1 KRaft 单节点 + `confluentinc/cp-kafka-connect:7.9.6`。
- REST 插件枚举发现 `JdbcSinkConnector` 和 `JdbcSourceConnector`，版本均为 10.9.9。
- source 使用 SQLite incrementing 模式产生带 schema 的记录；sink 使用 `auto.create` 和
  `auto.evolve` 写入同一 SQLite 文件。
- Maven 原始 profile 命令退出码 0，JUnit 3 个契约测试通过、1 个可选容器测试跳过；
  完整命令输出见 `evidence/environment/maven-test.log`。

## 场景结果

| 维度 | 场景 | 结果 | 关键证据 |
| --- | --- | --- | --- |
| data_mapping | source-basic-record / sink-auto-create | BASELINE_PASSED | `evidence/scenarios/source-basic-record/result.json`、`sink-auto-create/database-result.txt` |
| task_assignment | task-assignment | BASELINE_PASSED | `evidence/scenarios/task-assignment/*status.json` |
| offset_recovery | offset-recovery | BASELINE_PASSED | `evidence/scenarios/offset-recovery/records-after-restart.json` |
| delivery_ordering | delivery-ordering | ORIGINAL_FAILED | `evidence/scenarios/delivery-ordering/records.json`（跨分区交错） |
| error_retry_dlq | error-retry | ORIGINAL_FAILED | `evidence/scenarios/error-retry/connect-readonly-retry.log` |
| batching_backpressure | batching-backpressure | BASELINE_PASSED | `evidence/scenarios/batching-backpressure/connect-log.txt` |
| schema_evolution | schema-evolution | BASELINE_PASSED | `evidence/scenarios/schema-evolution/database-result.txt` |
| observability_operations | observability-operations | BASELINE_PASSED | `evidence/environment/plugin-discovery.json`、worker log |
| external_system_recovery | external-system-recovery | NOT_APPLICABLE | `evidence/scenarios/external-system-recovery/observation.txt` |
| connect_worker_recovery | connect-worker-recovery | BASELINE_PASSED | `evidence/scenarios/connect-worker-recovery/connect-restart.log` |
| kafka_recovery | kafka-recovery | BASELINE_PASSED | `evidence/scenarios/kafka-recovery/broker-restart.log`、`recovered-row.txt` |

## 关键发现

1. Source offset 协议在 task/worker 重启后恢复，日志显示已保存 incrementing offset，新增行只继续向前读取。
2. Sink 自动建表和自动演进保留了 SQLite 字段类型、nullable 信息及新列 `category`。
3. 无 key 记录跨多个 Kafka 分区时没有全局顺序保证；该事实作为 `ORIGINAL_FAILED` 保存，不能作为改写后的隐含契约。
4. `errors.tolerance=none` 且未配置 DLQ 时，SQLite 只读目录故障会按 `max.retries` 重试并最终停止 task；修复权限并重启后可恢复。
5. Oracle、SQL Server 等驱动已静态盘点但未在本地真实数据库运行，后续发布前需要补充外部数据库矩阵。

## 输出与证据索引

- 静态分析：`outputs/analysis/`。
- 行为契约：`outputs/dimension-assessment.yaml`、`outputs/scenario-catalog.yaml`、
  `outputs/behavior-baseline.yaml`、`outputs/normalization-rules.yaml`。
- 可复用测试工程：`outputs/e2e-tests/`，通过 `connector.plugin.zip` 和
  `connector.runtime.profile` 参数选择原始/改写运行时。
- 运行时、命令、Connect/Kafka 日志和 SQLite 查询：`evidence/environment/` 与
  `evidence/scenarios/`。

## 下一步

Magic 阶段应保持两个 ServiceLoader 入口、dialect provider 和所有 JDBC 驱动的插件隔离，
并将 9 个 `BASELINE_PASSED` 场景作为后续改写 E2E 门禁；发布前补充真实 PostgreSQL、
SQL Server 和 Oracle 连接故障/恢复测试。
