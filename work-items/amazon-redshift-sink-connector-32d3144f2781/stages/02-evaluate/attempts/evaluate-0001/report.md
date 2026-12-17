# Amazon Redshift Sink 1.2.12 评估报告

## 目标和执行概要

原包 1.2.12 在 Confluent Connect 7.9.6 上完成 11 项本地场景验证，16 行有序写入并提交 offset 16。使用未修改 ZIP 和自带 Redshift JDBC 驱动，以 Kafka 3.9.1 单分区、单 Task 测试。外部后端为 PostgreSQL 16.4 与本地协议适配器，未访问 AWS。

## 11 项维度验收

|维度|场景|原包结果|
|---|---|---|
|data_mapping|record-mapping|通过。查询返回 1 至 5，第 2 行保留 SQL NULL。|
|task_assignment|task-start|通过。状态、任务数量和分区位置与期望一致。|
|offset_recovery|offset-resume|通过。旧进度 8，恢复后进度 9，行序列保持完整。|
|delivery_ordering|partition-order|通过。首批 id 顺序为 1、2、3、4、5，最终 16 条同样按顺序写入。|
|error_retry_dlq|transient-retry|通过。第一次 SQLSTATE 40001，第二次写入成功，未测试 DLQ。|
|batching_backpressure|batch-backpressure|通过。首批有双行 INSERT，锁期间积压，解锁后 6 条均按序写入。|
|schema_evolution|add-column|通过。DDL 及数据查询均确认 score 新增，旧 5 行保持空值。|
|observability_operations|monitoring|通过。已观察运行状态和通用指标，未发现插件自定义指标，见 outputs/analysis/metrics-analysis.md。|
|external_system_recovery|database-recovery|通过。数据库拒写和任务重试均有日志，移除约束后数据和进度均恢复。|
|connect_worker_recovery|worker-restart|通过。第二个独立 worker 接管 Task 0 并落库第 9 条。|
|kafka_recovery|broker-resume|通过。暂停和恢复均执行成功，检查表和 Kafka 位置一致。|

## 关键发现与限制

主 JAR 包含重定位的 JDBC 10.8.14 代码，方言 SPI、动态凭据实现与 RE2/J 需要显式核对。记录按批写入，短暂失败出现回滚和重试。单 worker 重启在进度提交完成后执行，结果无法外推到任意崩溃窗口。未覆盖真实 AWS、IAM、Redshift 专属系统目录、分布和排序键、多 Task、多分区、DLQ 或高可用集群切换。

## 执行诊断与证据

所有测试轮次属于同一次 Evaluate。run1 的 Docker 磁盘不足、run2 的容器启动命令分词、run3 和 run4 的 CP 依赖路径以及 run5 的元数据兼容性均已解决。run6 全部通过，run7 在强化断言和调整重平衡等待后再次通过。各轮保留命令、退出码及 Maven 日志。run7 另含 worker1.log、worker2.log、postgres.log、broker.log、输入、状态、进度及 final.txt。凭据仅运行时生成，测试数据为合成夹具。

- [行为分析](outputs/analysis/behavior-analysis.md) 和 [监控指标分析](outputs/analysis/metrics-analysis.md) 记录静态发现、动态证据与适用边界。
- [场景目录](outputs/scenario-catalog.yaml)、[行为基线](outputs/behavior-baseline.yaml) 和 [测试契约](outputs/e2e-tests/test-contract.yaml) 记录 11 个场景及复现配置。
- [最终时间线](evidence/run7/timeline.log)、[外部最终状态](evidence/run7/final.txt) 及 [环境](evidence/environment/runtime.txt) 对应同一次复测。

## 下一步

按当前工作项恢复源码并保持动态加载、批写、异常恢复及测试场景语义。在 Apache Kafka Connect 3.9.1 上对改写 ZIP 独立复验。
