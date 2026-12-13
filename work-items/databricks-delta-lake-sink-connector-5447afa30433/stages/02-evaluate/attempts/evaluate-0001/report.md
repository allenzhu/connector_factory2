# Databricks Delta Lake Sink 1.1.0 原始插件评估

## 目标

在 Confluent Kafka Connect 7.9.6 和 Apache Kafka 3.9.1 上按原始发布 ZIP 建立行为基线。

## 执行结果

- 阶段状态 NEEDS_HUMAN，问题 EVAL-DELTA-ENV-001。原 Connector 已发现并启动，JDBC 拒绝行为已验证。完整评估缺少可执行 Delta COPY INTO 的测试环境。
- Connector 状态 RUNNING，Task 状态 FAILED。Task 到达 JDBC 会话打开点，由容器内回环地址拒绝连接。
- Maven 退出码为 0，2 个场景通过，11 个场景阻塞。LocalStack 日志记录了 HeadBucket 和 GetBucketAcl 成功。
- 初次容器层写入空间不足，改用只读绑定临时解包目录。随后按既有测试方式将官方 worker 镜像自带的许可依赖加入类路径，保留原插件与许可检查路径。

## 关键发现

这是 Confluent 发行包。静态检查表明 Task 先检查 S3 暂存桶，再建立 JDBC 会话；写入路径生成 Parquet 文件并发送 COPY INTO SQL。需要真实测试后端确认交付与恢复语义。

## 11 个行为维度

| 维度 | 结论 | 场景 |
| --- | --- | --- |
| data_mapping | 需核对 Kafka schema 与目标 Delta 表字段及空值。 | delta-record-mapping |
| task_assignment | 需让 Task 保持运行并观测多分区分派。 | delta-task-assignment |
| offset_recovery | 需比对写入后重启前后的 offset 与表数据。 | delta-offset-recovery |
| delivery_ordering | 需对比目标表及 S3 暂存文件中的交付、顺序和重复。 | delta-delivery-ordering |
| error_retry_dlq | 需在实际 COPY INTO 中注入故障并观察重试和 DLQ。 Task 对隔离的 JDBC 拒绝探针按预期报告连接错误。 | delta-live-retry-dlq, delta-jdbc-local-boundary |
| batching_backpressure | 需加入数据及下游延迟，观测轮转、批次和积压。 | delta-batching-backpressure |
| schema_evolution | 需核验自动建表及 schema 变化反映到 Delta 的结果。 | delta-schema-evolution |
| observability_operations | 运行中与负载相关的指标变化待采集。 原包配置校验报告非法 Databricks 主机名及路径。 | delta-runtime-metrics, delta-invalid-address |
| external_system_recovery | 需观察可成功提交的外部服务中断及恢复。 | delta-external-recovery |
| connect_worker_recovery | 需在持续写入中重启 worker 并验证恢复。 | delta-worker-recovery |
| kafka_recovery | 需在任务进行端到端写入时故障注入 Kafka 并验证恢复。 | delta-kafka-recovery |

## 输出和证据

- [行为基线](outputs/behavior-baseline.yaml)、[场景目录](outputs/scenario-catalog.yaml)、[监控分析](outputs/analysis/metrics-analysis.md)
- [connect-version.json](evidence/environment/connect-version.json)
- [container-images.json](evidence/environment/container-images.json)
- [plugin-discovery.json](evidence/environment/plugin-discovery.json)
- [maven-original-command.txt](evidence/environment/maven-original-command.txt)
- [maven-original.log](evidence/environment/maven-original.log)
- [maven-original-exit.txt](evidence/environment/maven-original-exit.txt)
- [cleanup.json](evidence/environment/cleanup.json)
- [post-run-resources.txt](evidence/environment/post-run-resources.txt)
- [early-network-cleanup.txt](evidence/environment/early-network-cleanup.txt)
- [staging.json](evidence/environment/staging.json)
- [s3-fixture.log](evidence/environment/s3-fixture.log)
- [delta-invalid-address.json](evidence/scenarios/delta-invalid-address.json)
- [delta-jdbc-local-boundary-status.json](evidence/scenarios/delta-jdbc-local-boundary-status.json)
- [delta-jdbc-local-boundary-timeline.json](evidence/scenarios/delta-jdbc-local-boundary-timeline.json)
- [connect.log](evidence/environment/connect.log)

## 继续条件

提供经授权的隔离 Databricks SQL Warehouse、仓库可读取的 S3 暂存桶及隔离 catalog/schema，通过 runner 的秘密管理方式注入 JDBC 与 S3 测试凭据。也可提供支持 Databricks HTTPS Thrift JDBC、S3 Parquet 读取及 Delta 事务的本地兼容测试夹具。具备环境后重跑 Evaluate。
